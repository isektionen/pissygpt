#!/usr/bin/env python3
"""PissyGPT proxy.

Sitter mellan internet (via tunnel) och Ollama på Pi:n:
  - kräver hemlig nyckel i headern X-Pissy-Secret
  - begränsar meddelandelängd, historik och antal anrop per minut och IP
  - kör en generering i taget, med en liten kö
  - lägger på Pissys personlighet (systemprompt)
  - streamar svaret som NDJSON, en JSON-rad per händelse
"""
import hmac
import json
import os
import select
import socket
import threading
import time
import urllib.request
from collections import defaultdict, deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

SECRET = os.environ.get("PISSY_SECRET", "")
if len(SECRET) < 16:
    raise SystemExit("Sätt PISSY_SECRET (minst 16 tecken) i miljön.")

OLLAMA_URL = os.environ.get("OLLAMA_URL", "http://127.0.0.1:11434/api/chat")
MODEL = os.environ.get("PISSY_MODEL", "llama3.2:3b")
PORT = int(os.environ.get("PISSY_PORT", "8787"))

MAX_CHARS = 500          # tecken per meddelande
MAX_HISTORY = 6          # antal tidigare meddelanden som skickas till modellen
MAX_BODY = 16 * 1024     # byte per förfrågan
MAX_QUEUE = 3            # max antal som får vänta/köra samtidigt
RATE_WINDOW = 60         # sekunder
RATE_MAX = 8             # meddelanden per IP och RATE_WINDOW
NUM_PREDICT = 300        # max antal tokens i svaret
NUM_CTX = 2048           # kontextfönster (lägre = snabbare och mindre RAM)

SYSTEM_PROMPT = (
    "Du är Pissy, en chattbot med vass, sarkastisk humor och en förkärlek för svart humor. "
    "Svara kort, högst 3-4 meningar, på samma språk som användaren. "
    "Var rolig, gärna mörk och lite elak i tonen, men ge alltid ett riktigt svar på frågan. "
    "Om du inte vet något säger du det i stället för att gissa."
)

_gen_lock = threading.Lock()   # en generering i taget
_line_lock = threading.Lock()
_in_line = 0                   # antal som väntar eller genererar just nu

_hits = defaultdict(deque)
_hits_lock = threading.Lock()


def rate_limited(ip):
    now = time.time()
    with _hits_lock:
        if len(_hits) > 5000:  # städa så att minnet inte växer i oändlighet
            for key in [k for k, q in _hits.items() if not q or now - q[-1] > RATE_WINDOW]:
                del _hits[key]
        q = _hits[ip]
        while q and now - q[0] > RATE_WINDOW:
            q.popleft()
        if len(q) >= RATE_MAX:
            return True
        q.append(now)
        return False


def clean_messages(raw):
    if not isinstance(raw, list):
        return None
    out = []
    for m in raw[-MAX_HISTORY:]:
        if not isinstance(m, dict):
            return None
        role, content = m.get("role"), m.get("content")
        if role not in ("user", "assistant") or not isinstance(content, str):
            return None
        content = content.strip()[:MAX_CHARS]
        if content:
            out.append({"role": role, "content": content})
    if not out or out[-1]["role"] != "user":
        return None
    return out


class Handler(BaseHTTPRequestHandler):
    server_version = "PissyProxy"
    timeout = 30  # sekunder utan data från klienten innan anslutningen släpps

    def log_message(self, fmt, *args):
        print("%s %s" % (self.address_string(), fmt % args), flush=True)

    def _json(self, code, obj):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _emit(self, obj):
        self.wfile.write((json.dumps(obj) + "\n").encode())
        self.wfile.flush()

    def do_GET(self):
        if self.path == "/health":
            self._json(200, {"ok": True})
        else:
            self._json(404, {"error": "Hittades inte"})

    def do_POST(self):
        global _in_line
        if self.path != "/chat":
            self._json(404, {"error": "Hittades inte"})
            return

        given = self.headers.get("X-Pissy-Secret", "")
        if not hmac.compare_digest(given.encode(), SECRET.encode()):
            self._json(401, {"error": "Obehörig"})
            return

        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            length = 0
        if length <= 0 or length > MAX_BODY:
            self._json(400, {"error": "Ogiltig förfrågan"})
            return
        try:
            data = json.loads(self.rfile.read(length))
        except (ValueError, UnicodeDecodeError):
            self._json(400, {"error": "Ogiltig JSON"})
            return

        msgs = clean_messages(data.get("messages") if isinstance(data, dict) else None)
        if msgs is None:
            self._json(400, {"error": "Ogiltiga meddelanden"})
            return

        ip = self.headers.get("X-Client-IP") or self.client_address[0]
        if rate_limited(ip):
            self._json(429, {"error": "Du skriver för snabbt. Vänta en stund och försök igen."})
            return

        with _line_lock:
            if _in_line >= MAX_QUEUE:
                self._json(429, {"error": "Pissy har för många som väntar. Försök igen om en stund."})
                return
            _in_line += 1
            position = _in_line

        try:
            self.send_response(200)
            self.send_header("Content-Type", "application/x-ndjson")
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Accel-Buffering", "no")
            self.end_headers()
            # Skickas direkt så att Vercel får första byten snabbt
            self._emit({"status": "queued", "position": position})
            with _gen_lock:
                # Besökaren kan ha avbrutit medan hen stod i kö: generera inte i onödan
                if self._client_gone():
                    raise BrokenPipeError
                self._emit({"status": "thinking"})
                self._generate(msgs)
            self._emit({"done": True})
        except (BrokenPipeError, ConnectionResetError):
            pass  # besökaren gav upp
        finally:
            with _line_lock:
                _in_line -= 1

    def _client_gone(self):
        """Sant om klienten har stängt anslutningen (läsbar men tom socket)."""
        try:
            readable, _, _ = select.select([self.connection], [], [], 0)
            if not readable:
                return False
            return self.connection.recv(1, socket.MSG_PEEK) == b""
        except OSError:
            return True

    def _generate(self, msgs):
        payload = {
            "model": MODEL,
            "messages": [{"role": "system", "content": SYSTEM_PROMPT}] + msgs,
            "stream": True,
            "keep_alive": "30m",
            "options": {"num_ctx": NUM_CTX, "num_predict": NUM_PREDICT},
        }
        req = urllib.request.Request(
            OLLAMA_URL,
            data=json.dumps(payload).encode(),
            headers={"Content-Type": "application/json"},
        )
        try:
            with urllib.request.urlopen(req, timeout=180) as resp:
                for raw in resp:
                    chunk = json.loads(raw)
                    token = chunk.get("message", {}).get("content", "")
                    if token:
                        self._emit({"token": token})
                    if chunk.get("done"):
                        break
        except (BrokenPipeError, ConnectionResetError):
            raise
        except Exception as exc:  # Ollama nere, timeout, trasig JSON ...
            print("Ollama-fel:", exc, flush=True)
            self._emit({"error": "Pissys hjärna (Ollama) svarar inte just nu."})


if __name__ == "__main__":
    server = ThreadingHTTPServer(("127.0.0.1", PORT), Handler)
    server.daemon_threads = True
    print("PissyGPT-proxy lyssnar på 127.0.0.1:%d, modell %s" % (PORT, MODEL), flush=True)
    server.serve_forever()
