/*  TARS Service Worker — v2
    ─────────────────────────────────────────────────────────────────────────
    Responsibilities:
      1. Single WebSocket owner — broadcasts every tick to all pages via
         BroadcastChannel('tars_tick'). Pages never open their own WS.
      2. Shell caching — caches all HTML pages and static assets on install
         so the app loads instantly and shows a clean offline screen when
         the trading server is unreachable.
    ─────────────────────────────────────────────────────────────────────────
*/

const CACHE_VERSION  = 'tars-v3';
const CACHE_STATIC   = 'tars-static-v3';

// Shells to pre-cache on install — all served by main.py
const SHELL_URLS = [
  '/',
  '/order',
  '/history',
  '/chart',
  '/report',
  '/monitor',
  '/trades_chart',
  '/offline',           // offline fallback page (see fetch handler below)
];

// Assets that are always fetched fresh (live data — never cache)
const NEVER_CACHE = ['/ws', '/tick', '/vix', '/funds', '/positions',
                     '/pending', '/chart_data', '/place_order', '/config',
                     '/orders', '/cooloff', '/status'];

/* ══════════════════════════════════════════════════════════════════════════
   1. INSTALL — pre-cache all shells
══════════════════════════════════════════════════════════════════════════ */
self.addEventListener('install', e => {
  e.waitUntil(
    caches.open(CACHE_STATIC).then(cache => {
      // addAll fails entirely if any URL 404s — use individual add() to be resilient
      return Promise.allSettled(
        SHELL_URLS.map(url => cache.add(url).catch(() => {}))
      );
    }).then(() => self.skipWaiting())
  );
});

/* ══════════════════════════════════════════════════════════════════════════
   2. ACTIVATE — delete old cache versions
══════════════════════════════════════════════════════════════════════════ */
self.addEventListener('activate', e => {
  e.waitUntil(
    caches.keys().then(keys =>
      Promise.all(
        keys.filter(k => k !== CACHE_STATIC)
            .map(k => caches.delete(k))
      )
    ).then(() => self.clients.claim())
  );
});

/* ══════════════════════════════════════════════════════════════════════════
   3. FETCH — network-first for API/WS, cache-first for shells
══════════════════════════════════════════════════════════════════════════ */
self.addEventListener('fetch', e => {
  const url = new URL(e.request.url);

  // Only handle same-origin requests
  if (url.origin !== self.location.origin) return;

  // Never intercept WebSocket upgrades or live data endpoints
  if (NEVER_CACHE.some(p => url.pathname.startsWith(p))) return;

  // Navigation requests (HTML pages) — network-first, cache fallback
  if (e.request.mode === 'navigate') {
    e.respondWith(
      fetch(e.request)
        .then(res => {
          // Cache fresh copy for offline use
          if (res.ok) {
            const clone = res.clone();
            caches.open(CACHE_STATIC).then(c => c.put(e.request, clone));
          }
          return res;
        })
        .catch(() =>
          caches.match(e.request)
            .then(cached => cached || caches.match('/offline') || offlinePage())
        )
    );
    return;
  }

  // Static assets (fonts, icons, manifest) — cache-first, background update
  if (url.pathname.startsWith('/icons/') ||
      url.pathname === '/manifest.json'  ||
      url.pathname.startsWith('/static/')) {
    e.respondWith(
      caches.match(e.request).then(cached => {
        const fetchFresh = fetch(e.request).then(res => {
          if (res.ok) caches.open(CACHE_STATIC).then(c => c.put(e.request, res.clone()));
          return res;
        }).catch(() => cached);
        return cached || fetchFresh;
      })
    );
    return;
  }
});

/* ══════════════════════════════════════════════════════════════════════════
   4. Offline fallback page — returned when server is unreachable and
      no cached version exists
══════════════════════════════════════════════════════════════════════════ */
function offlinePage() {
  const html = `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8"/>
  <meta name="viewport" content="width=device-width,initial-scale=1"/>
  <meta name="theme-color" content="#090b0f"/>
  <title>TARS — Offline</title>
  <style>
    *{box-sizing:border-box;margin:0;padding:0}
    body{background:#090b0f;color:#c9d1d9;font-family:'Barlow',sans-serif;
         min-height:100vh;display:flex;flex-direction:column;align-items:center;
         justify-content:center;gap:24px;padding:32px;text-align:center}
    .diamond{font-size:3.5rem;color:#00e5ff;line-height:1}
    h1{font-size:1.1rem;letter-spacing:.2em;color:#00e5ff;font-weight:500}
    p{font-size:.85rem;color:#6b7280;max-width:280px;line-height:1.6}
    .dot{display:inline-block;width:8px;height:8px;border-radius:50%;
         background:#ff4d6d;margin-right:8px;vertical-align:middle}
    button{margin-top:8px;padding:10px 28px;background:transparent;
           border:1px solid #1c2230;border-radius:4px;color:#c9d1d9;
           font-family:inherit;font-size:.85rem;cursor:pointer;letter-spacing:.05em}
    button:active{background:#1c2230}
  </style>
</head>
<body>
  <div class="diamond">◈</div>
  <h1>TARS TERMINAL</h1>
  <p><span class="dot"></span>Cannot reach the trading server.<br>
     Check that TARS is running on your device.</p>
  <button onclick="location.reload()">Retry</button>
</body>
</html>`;
  return new Response(html, { headers: { 'Content-Type': 'text/html' } });
}

/* ══════════════════════════════════════════════════════════════════════════
   5. WebSocket relay — single WS, broadcasts ticks to all pages
══════════════════════════════════════════════════════════════════════════ */
const CH = new BroadcastChannel('tars_tick');

let ws          = null;
let lastTick    = null;
let retryMs     = 1000;
let seededOnce  = false;   // only fetch snapshot once per SW lifecycle

// Fetch last-tick snapshot from server — no auth required on that endpoint.
// Called once after first WS failure so we don't spam the server on every retry.
function seedFromSnapshot() {
  if (lastTick || seededOnce) return;
  seededOnce = true;
  fetch('/api/last-tick')
    .then(r => r.ok ? r.json() : null)
    .then(data => {
      if (!data || Object.keys(data).length === 0) return;
      if (lastTick) return;   // live data arrived while we were fetching
      lastTick = data;
      CH.postMessage({ type: 'tick', data: lastTick });
    })
    .catch(() => { seededOnce = false; });  // reset on network error so it can retry
}

function connect() {
  const wsUrl = self.location.origin.replace(/^https/, 'wss').replace(/^http(?!s)/, 'ws') + '/ws';
  ws = new WebSocket(wsUrl);

  ws.onopen = () => {
    retryMs = 1000;
    CH.postMessage({ type: 'status', connected: true });
  };

  ws.onmessage = ({ data }) => {
    try {
      lastTick = JSON.parse(data);
      CH.postMessage({ type: 'tick', data: lastTick });
    } catch(e) {}
  };

  ws.onclose = () => {
    CH.postMessage({ type: 'status', connected: false });
    setTimeout(connect, retryMs);
    retryMs = Math.min(retryMs * 1.5, 10000);
    // Seed from snapshot once — so after-market pages get last-close prices
    seedFromSnapshot();
  };

  ws.onerror = () => { try { ws.close(); } catch(e) {} };
}

// Pages send 'get_last_tick' on load to get immediate data without waiting for a tick
self.addEventListener('message', e => {
  if (e.data !== 'get_last_tick') return;
  if (lastTick) {
    // Have live or seeded data — send directly to the requesting page
    e.source.postMessage({ type: 'tick', data: lastTick });
  } else {
    // Nothing yet — fetch snapshot, seed SW memory, broadcast to all pages
    fetch('/api/last-tick')
      .then(r => r.ok ? r.json() : null)
      .then(data => {
        if (!data || Object.keys(data).length === 0) return;
        lastTick   = data;
        seededOnce = true;
        CH.postMessage({ type: 'tick', data: lastTick });
      })
      .catch(() => {});
  }
});

connect();
