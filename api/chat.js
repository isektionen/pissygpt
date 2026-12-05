// Vercel Edge-funktion: tar emot chatten från sidan och skickar den vidare
// till Pi:n (via tunneln). Webbläsaren pratar aldrig direkt med Pi:n.
export const config = { runtime: 'edge' };

function json(obj, status) {
  return new Response(JSON.stringify(obj), {
    status,
    headers: { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' },
  });
}

export default async function handler(req) {
  if (req.method !== 'POST') return json({ error: 'Endast POST' }, 405);

  const piUrl = (process.env.PI_URL || '').replace(/\/$/, '');
  const secret = process.env.PISSY_SECRET || '';
  if (!piUrl || !secret) return json({ error: 'Servern är inte konfigurerad.' }, 500);

  let body;
  try {
    body = await req.json();
  } catch {
    return json({ error: 'Ogiltig förfrågan.' }, 400);
  }
  const messages = Array.isArray(body && body.messages) ? body.messages.slice(-6) : null;
  if (!messages || messages.length === 0) return json({ error: 'Inga meddelanden.' }, 400);

  const ip = (req.headers.get('x-forwarded-for') || '').split(',')[0].trim() || 'okand';

  // Vänta max 15 s på att Pi:n svarar med headers (proxyn skickar dem direkt).
  // Efter det får svaret strömma fritt.
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), 15000);
  // Om besökaren avbryter: avbryt även anropet till Pi:n så att den slutar generera.
  if (req.signal) req.signal.addEventListener('abort', () => ctrl.abort());
  let upstream;
  try {
    upstream = await fetch(piUrl + '/chat', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'X-Pissy-Secret': secret,
        'X-Client-IP': ip,
      },
      body: JSON.stringify({ messages }),
      signal: ctrl.signal,
    });
  } catch {
    return json({ error: 'Pissy sover just nu (Pi:n är offline).' }, 503);
  } finally {
    clearTimeout(timer);
  }

  if (!upstream.ok) {
    const err = await upstream.json().catch(() => ({}));
    return json({ error: err.error || 'Pissy mår inte bra just nu.' }, upstream.status === 429 ? 429 : 502);
  }

  return new Response(upstream.body, {
    headers: { 'Content-Type': 'application/x-ndjson', 'Cache-Control': 'no-store' },
  });
}
