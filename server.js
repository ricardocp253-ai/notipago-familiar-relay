const http = require('http');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = process.env.PORT || 8787;
const MAX_BUFFER_PER_ROOM = 100;
const TTL_MS = 24 * 60 * 60 * 1000;
const ROOM_ID_REGEX = /^[a-zA-Z0-9_-]{16,64}$/;

function isValidEnvelope(payload) {
  if (!payload || typeof payload !== 'object') return false;
  if (payload.type !== 'encrypted_event') return false;
  if (typeof payload.roomId !== 'string' || !ROOM_ID_REGEX.test(payload.roomId)) return false;
  if (typeof payload.eventId !== 'string' || payload.eventId.trim().length === 0) return false;
  if (typeof payload.timestamp !== 'number' || !Number.isFinite(payload.timestamp)) return false;
  if (typeof payload.iv !== 'string' || payload.iv.trim().length === 0) return false;
  if (typeof payload.ciphertext !== 'string' || payload.ciphertext.trim().length === 0) return false;
  return true;
}

function cleanEnvelope(event) {
  return {
    type: event.type,
    roomId: event.roomId,
    eventId: event.eventId,
    timestamp: event.timestamp,
    iv: event.iv,
    ciphertext: event.ciphertext
  };
}

function createServer() {
  const rooms = new Map();

  function getOrCreateRoom(roomId) {
    let room = rooms.get(roomId);
    if (!room) {
      room = {
        events: [],
        eventMap: new Map(),
        clients: new Set()
      };
      rooms.set(roomId, room);
    }
    return room;
  }

  function pruneExpiredEvents(room) {
    const cutoff = Date.now() - TTL_MS;
    while (room.events.length > 0 && room.events[0]._cachedAt < cutoff) {
      const expired = room.events.shift();
      room.eventMap.delete(expired.eventId);
    }
  }

  function addEventToRoom(roomId, event) {
    const room = getOrCreateRoom(roomId);
    pruneExpiredEvents(room);

    if (room.eventMap.has(event.eventId)) {
      return { deduplicated: true };
    }

    const storedEvent = {
      ...cleanEnvelope(event),
      _cachedAt: Date.now()
    };

    room.events.push(storedEvent);
    room.eventMap.set(event.eventId, storedEvent);

    if (room.events.length > MAX_BUFFER_PER_ROOM) {
      const overflow = room.events.splice(0, room.events.length - MAX_BUFFER_PER_ROOM);
      for (const item of overflow) {
        room.eventMap.delete(item.eventId);
      }
    }

    return { deduplicated: false };
  }

  function getEventsSince(roomId, since) {
    const room = rooms.get(roomId);
    if (!room) return [];
    pruneExpiredEvents(room);
    return room.events
      .filter(event => event.timestamp > since)
      .map(cleanEnvelope);
  }

  function countPhonePeers(room) {
    if (!room) return 0;
    let count = 0;
    for (const c of room.clients) {
      if (c.role !== 'WEB_MONITOR' && c.readyState === WebSocket.OPEN) {
        count++;
      }
    }
    return count;
  }

  function broadcastToRoom(roomId, payload, senderWs = null) {
    const room = rooms.get(roomId);
    if (!room) return 0;
    const message = typeof payload === 'string' ? payload : JSON.stringify(payload);
    let deliveredCount = 0;

    for (const client of room.clients) {
      if (client !== senderWs && client.readyState === WebSocket.OPEN) {
        client.send(message);
        deliveredCount++;
      }
    }
    return deliveredCount;
  }

  function cleanupEmptyRoom(roomId) {
    const room = rooms.get(roomId);
    if (room && room.clients.size === 0 && room.events.length === 0) {
      rooms.delete(roomId);
    }
  }

  const server = http.createServer((req, res) => {
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
    res.setHeader('Access-Control-Allow-Headers', 'Content-Type');

    if (req.method === 'OPTIONS') {
      res.writeHead(204);
      res.end();
      return;
    }

    const host = req.headers.host || 'localhost';
    const parsedUrl = new URL(req.url, `http://${host}`);

    if (req.method === 'GET' && (parsedUrl.pathname === '/' || parsedUrl.pathname === '/health')) {
      let activeRooms = 0;
      let connectedClients = 0;
      for (const room of rooms.values()) {
        if (room.clients.size > 0 || room.events.length > 0) {
          activeRooms++;
        }
        connectedClients += room.clients.size;
      }
      const uptime = Math.floor(process.uptime());
      const accept = req.headers.accept || '';

      if (parsedUrl.pathname === '/' && accept.includes('text/html')) {
        res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
        res.end(`<!DOCTYPE html>
<html lang="es">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width,initial-scale=1" />
  <title>NotiPago Familiar — Servidor Relay E2EE</title>
  <style>
    :root { --bg:#130D17; --card:#211627; --border:#382742; --primary:#742384; --accent:#00E5C9; --text:#F7F5F9; --sub:#B6AEC0; }
    body { margin:0; font-family:system-ui,-apple-system,sans-serif; background:var(--bg); color:var(--text); padding:24px; }
    .wrap { max-width:640px; margin:0 auto; }
    .card { background:var(--card); border:1.5px solid var(--border); border-radius:18px; padding:22px; margin-bottom:16px; }
    .pill { display:inline-block; background:#00A86B; color:#fff; font-weight:700; padding:6px 14px; border-radius:99px; font-size:14px; }
    h1 { margin:12px 0 4px; font-size:24px; }
    p { color:var(--sub); margin:4px 0 14px; font-size:14px; }
    .stats { display:grid; grid-template-columns:repeat(3,1fr); gap:10px; margin-top:14px; }
    .stat { background:rgba(255,255,255,0.04); padding:12px; border-radius:12px; text-align:center; }
    .stat b { display:block; font-size:22px; color:var(--accent); }
    label { display:block; font-size:13px; color:var(--sub); margin-top:12px; margin-bottom:4px; }
    input, select { width:100%; box-sizing:border-box; padding:11px 12px; border-radius:10px; border:1px solid var(--border); background:#170E1C; color:#fff; font-size:15px; }
    button { margin-top:14px; width:100%; padding:13px; border:0; border-radius:12px; background:var(--accent); color:#062925; font-weight:700; font-size:15px; cursor:pointer; }
    .log { margin-top:12px; font-family:monospace; font-size:13px; background:#0d0810; padding:12px; border-radius:10px; color:#2EE59D; white-space:pre-wrap; }
  </style>
</head>
<body>
  <div class="wrap">
    <div class="card">
      <span class="pill" id="statusBadge">● CONECTADO A RENDER CLOUD + LOCAL</span>
      <h1>NotiPago Familiar — Panel de Control E2EE</h1>
      <p>Tus celulares usan por defecto el servidor en la nube (<b>https://notipago-familiar-relay.onrender.com</b>). Este panel monitorea y envía pruebas directamente a tu sala en la nube y en red local.</p>
      <label>Servidor Destino donde están conectados tus celulares</label>
      <select id="targetServer">
        <option value="https://notipago-familiar-relay.onrender.com" selected>Nube Render (https://notipago-familiar-relay.onrender.com) — Por defecto en el APK</option>
        <option value="">Servidor Local PC (http://192.168.18.5:8787)</option>
      </select>
      <div class="stats">
        <div class="stat"><b id="stOk">EN LÍNEA</b><span>Estado Servidor</span></div>
        <div class="stat"><b id="stRooms">...</b><span>Salas Activas</span></div>
        <div class="stat"><b id="stPeers">0</b><span>Celulares en tu Sala</span></div>
      </div>
    </div>
    <div class="card">
      <h2 style="margin:0 0 4px;font-size:18px;">1. Visor Receptor en Vivo (Simula el Samsung A9 de tu Papá en tu PC)</h2>
      <p>Escribe aquí la misma <b>Clave Secreta Familiar</b> de tu celular. Cuando a tu celular (en modo <b>EMISOR</b>) le llegue un Yape real (o toques <i>+ Pago Prueba</i> en el celular), aparecerá aquí al instante y tu PC lo leerá en voz alta.</p>
      <label>Clave Secreta Familiar (la misma configurada en tu celular EMISOR)</label>
      <input id="secret" type="password" placeholder="Escribe tu clave familiar para escuchar a tu celular..." />
      <div id="roomPreview" style="font-family:monospace;font-size:13px;color:var(--accent);margin-top:6px;">Sala: (escribe tu clave para activar el Receptor en tu PC)</div>
      <div id="out" class="log">Escribe arriba tu Clave Secreta Familiar para conectar el Receptor Virtual...</div>
      <div id="liveFeed" style="margin-top:14px;"></div>
    </div>
    <div class="card">
      <h2 style="margin:0 0 4px;font-size:18px;">2. Enviar Pago de Prueba (PC → Celular)</h2>
      <p>También puedes enviar un pago simulado en sentido inverso (desde esta web hacia tu celular).</p>
      <label>Canal de Pago</label>
      <select id="source">
        <option value="YAPE">Abono Yape (con código de 3 dígitos)</option>
        <option value="BCP">Transferencia Banca Móvil BCP</option>
      </select>
      <label>Nombre del Remitente</label>
      <input id="sender" type="text" value="JUAN CARLOS PEREZ" />
      <label>Monto (S/)</label>
      <input id="amount" type="number" step="0.50" value="45.50" />
      <button id="btnSend">Cifrar (AES-256-GCM) y Enviar a la Sala</button>
    </div>
  </div>
  <script>
    const enc = new TextEncoder();
    let monitorWs = null;
    let currentRoomId = null;

    function getBaseUrl() {
      return document.getElementById('targetServer').value || window.location.origin;
    }
    function toWsBase(httpBase) {
      return httpBase.replace(/^https:/i, 'wss:').replace(/^http:/i, 'ws:');
    }
    function toHex(buf) { return [...new Uint8Array(buf)].map(b => b.toString(16).padStart(2,'0')).join(''); }
    function toB64(buf) { return btoa(String.fromCharCode(...new Uint8Array(buf))); }
    function fromB64(str) {
      const bin = atob(str);
      const arr = new Uint8Array(bin.length);
      for (let i = 0; i < bin.length; i++) arr[i] = bin.charCodeAt(i);
      return arr;
    }
    async function sha256(str) { return crypto.subtle.digest('SHA-256', enc.encode(str)); }
    async function deriveRoomId(secret) {
      const h = await sha256('notipago-room:' + secret.trim());
      return toHex(h).slice(0, 24);
    }
    async function deriveAesKey(secret, roomId) {
      const salt = await sha256('notipago-salt:' + roomId);
      const baseKey = await crypto.subtle.importKey('raw', enc.encode(secret.trim()), 'PBKDF2', false, ['deriveKey']);
      return crypto.subtle.deriveKey(
        { name: 'PBKDF2', salt, iterations: 65536, hash: 'SHA-256' },
        baseKey,
        { name: 'AES-GCM', length: 256 },
        false,
        ['encrypt', 'decrypt']
      );
    }
    const seenEventIds = new Set();
    async function decryptAndRenderEnvelope(envelope) {
      if (!envelope || envelope.type !== 'encrypted_event' || seenEventIds.has(envelope.eventId)) return;
      const secret = document.getElementById('secret').value.trim();
      if (secret.length < 6) return;
      try {
        const key = await deriveAesKey(secret, envelope.roomId);
        const iv = fromB64(envelope.iv);
        const cipherBytes = fromB64(envelope.ciphertext);
        const aad = enc.encode(envelope.roomId + '|' + envelope.eventId);
        const plainBuf = await crypto.subtle.decrypt(
          { name: 'AES-GCM', iv, additionalData: aad, tagLength: 128 },
          key,
          cipherBytes
        );
        const evt = JSON.parse(new TextDecoder().decode(plainBuf));
        seenEventIds.add(envelope.eventId);
        const feed = document.getElementById('liveFeed');
        const timeStr = new Date(evt.timestamp || Date.now()).toLocaleTimeString();
        const codeBadge = evt.securityCode
          ? '<span style="background:#123833;color:#4EFAEB;padding:4px 10px;border-radius:99px;font-family:monospace;font-weight:700;font-size:13px;">CÓD: ' + evt.securityCode + '</span>'
          : '';
        const cardHtml = '<div style="background:#170E1C;border:1.5px solid #00E5C9;border-radius:14px;padding:14px;margin-top:10px;display:flex;justify-content:space-between;align-items:center;">' +
          '<div><div style="font-weight:700;font-size:17px;color:#fff;">' + evt.senderName + '</div>' +
          '<div style="color:#B6AEC0;font-size:13px;margin-top:2px;">' + evt.source + ' • ' + timeStr + (evt.isSimulated ? ' (Prueba)' : ' (Notificación Real)') + '</div>' +
          '<div style="color:#9CA3AF;font-size:12px;margin-top:3px;">' + (evt.sanitizedMessage || '') + '</div></div>' +
          '<div style="text-align:right;"><div style="color:#2EE59D;font-weight:700;font-size:22px;">+ ' + (evt.currency || 'S/') + ' ' + Number(evt.amount).toFixed(2) + '</div>' +
          '<div style="margin-top:6px;">' + codeBadge + '</div></div></div>';
        feed.insertAdjacentHTML('afterbegin', cardHtml);
        document.getElementById('out').textContent = '🔔 ¡PAGO RECIBIDO DESDE TU CELULAR! (' + timeStr + ')\\n' +
          evt.senderName + ' → + ' + (evt.currency || 'S/') + ' ' + Number(evt.amount).toFixed(2);
        if ('speechSynthesis' in window) {
          const msg = new SpeechSynthesisUtterance(
            'Pago ' + evt.source + ' recibido de ' + evt.senderName + ' por ' + Number(evt.amount).toFixed(2) + ' soles' +
            (evt.securityCode ? '. Código ' + evt.securityCode.split('').join(' ') : '')
          );
          msg.lang = 'es-PE';
          window.speechSynthesis.speak(msg);
        }
      } catch (e) {
        console.error('Error descifrando:', e);
      }
    }

    async function refreshServerHealth() {
      try {
        const res = await fetch(getBaseUrl() + '/health');
        const data = await res.json();
        document.getElementById('stOk').textContent = data.ok ? 'ONLINE' : 'ERROR';
        document.getElementById('stRooms').textContent = data.activeRooms ?? 0;
      } catch (e) {
        document.getElementById('stOk').textContent = 'OFFLINE';
      }
    }
    setInterval(refreshServerHealth, 4000);
    refreshServerHealth();

    function connectRoomMonitor(roomId) {
      if (monitorWs) {
        try { monitorWs.close(); } catch {}
        monitorWs = null;
      }
      if (!roomId) {
        document.getElementById('stPeers').textContent = '0';
        return;
      }
      const wsUrl = toWsBase(getBaseUrl()) + '/ws?roomId=' + roomId + '&role=WEB_MONITOR&clientId=web-dashboard&since=' + (Date.now() - 3600000);
      const out = document.getElementById('out');
      monitorWs = new WebSocket(wsUrl);
      monitorWs.onmessage = async (evt) => {
        try {
          const msg = JSON.parse(evt.data);
          if (typeof msg.peersOnline === 'number') {
            const phonesCount = typeof msg.phonePeers === 'number'
              ? msg.phonePeers
              : Math.max(0, msg.peersOnline - 1);
            document.getElementById('stPeers').textContent = String(phonesCount);
            out.textContent = '🟢 Receptor Web Activo en Sala #' + roomId.slice(0, 10) + ' (' + getBaseUrl() + ')' +
              '\\nCelulares conectados en tu sala: ' + phonesCount + ' (Esperando notificaciones de tu celular EMISOR...)';
          }
          if (msg.type === 'encrypted_event') {
            await decryptAndRenderEnvelope(msg);
          } else if (msg.type === 'sync_batch' && Array.isArray(msg.events)) {
            for (const item of msg.events) {
              await decryptAndRenderEnvelope(item);
            }
          }
        } catch {}
      };
    }

    document.getElementById('targetServer').addEventListener('change', () => {
      refreshServerHealth();
      if (currentRoomId) connectRoomMonitor(currentRoomId);
    });

    let debounceTimer = null;
    document.getElementById('secret').addEventListener('input', (e) => {
      clearTimeout(debounceTimer);
      const v = e.target.value.trim();
      if (v.length < 6) {
        currentRoomId = null;
        document.getElementById('roomPreview').textContent = 'Ingresa al menos 6 caracteres';
        connectRoomMonitor(null);
        return;
      }
      debounceTimer = setTimeout(async () => {
        currentRoomId = await deriveRoomId(v);
        document.getElementById('roomPreview').textContent = 'ID de Sala Cifrada: #' + currentRoomId.slice(0, 10);
        connectRoomMonitor(currentRoomId);
      }, 300);
    });

    document.getElementById('btnSend').addEventListener('click', async () => {
      const out = document.getElementById('out');
      const secret = document.getElementById('secret').value.trim();
      if (secret.length < 6) { out.textContent = 'Error: La Clave Familiar debe tener al menos 6 caracteres.'; return; }
      try {
        const roomId = await deriveRoomId(secret);
        const salt = await sha256('notipago-salt:' + roomId);
        const baseKey = await crypto.subtle.importKey('raw', enc.encode(secret), 'PBKDF2', false, ['deriveKey']);
        const aesKey = await crypto.subtle.deriveKey(
          { name: 'PBKDF2', salt, iterations: 65536, hash: 'SHA-256' },
          baseKey,
          { name: 'AES-GCM', length: 256 },
          false,
          ['encrypt']
        );
        const src = document.getElementById('source').value;
        const sender = document.getElementById('sender').value.trim() || 'CLIENTE PRUEBA';
        const amount = parseFloat(document.getElementById('amount').value) || 25.0;
        const code = src === 'YAPE' ? String(Math.floor(100 + Math.random() * 900)) : null;
        const eventId = crypto.randomUUID();
        const timestamp = Date.now();
        const pkg = src === 'YAPE' ? 'com.bcp.innovacxion.yapeapp' : 'com.bcp.bank.bcp';
        const hashRaw = pkg + '|' + sender + '|' + amount.toFixed(2) + '|S/|' + (code || '') + '|' + timestamp;
        const contentHash = toHex(await sha256(hashRaw));
        const eventObj = {
          id: eventId,
          source: src,
          packageName: pkg,
          senderName: sender,
          amount: amount,
          currency: 'S/',
          securityCode: code,
          operationType: src === 'YAPE' ? 'YAPE_RECIBIDO' : 'TRANSFERENCIA_BCP',
          sanitizedMessage: src === 'YAPE'
            ? 'Yape! ' + sender + ' te envió un pago por S/ ' + amount.toFixed(2) + '. El cód. de seguridad es: ' + code
            : 'Recibiste una transferencia de ' + sender + ' por S/ ' + amount.toFixed(2),
          timestamp: timestamp,
          contentHash: contentHash,
          isSimulated: true
        };
        const iv = crypto.getRandomValues(new Uint8Array(12));
        const aad = enc.encode(roomId + '|' + eventId);
        const cipherBuf = await crypto.subtle.encrypt(
          { name: 'AES-GCM', iv, additionalData: aad, tagLength: 128 },
          aesKey,
          enc.encode(JSON.stringify(eventObj))
        );
        const envelope = {
          type: 'encrypted_event',
          roomId,
          eventId,
          timestamp,
          iv: toB64(iv),
          ciphertext: toB64(cipherBuf)
        };
        const target = getBaseUrl();
        const resp = await fetch(target + '/api/events', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(envelope)
        });
        const resJson = await resp.json();
        const phonesDelivered = monitorWs && monitorWs.readyState === 1
          ? Math.max(0, (resJson.deliveredTo || 0) - 1)
          : (resJson.deliveredTo || 0);
        out.textContent = '✅ Pago cifrado enviado a ' + target + ' (Sala #' + roomId.slice(0,10) + ')\\n' +
          'Recibido en tiempo real por: ' + phonesDelivered + ' celular(es) conectado(s).';
      } catch (err) {
        out.textContent = 'Error: ' + err.message;
      }
    });
  </script>
</body>
</html>`);
        return;
      }

      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({
        ok: true,
        service: 'NotiPago Familiar Relay E2EE',
        uptime,
        activeRooms,
        connectedClients
      }));
      return;
    }

    if (req.method === 'POST' && parsedUrl.pathname === '/api/events') {
      let body = '';
      req.on('data', chunk => {
        body += chunk;
        if (body.length > 1e6) {
          req.socket.destroy();
        }
      });

      req.on('end', () => {
        let envelope;
        try {
          envelope = JSON.parse(body);
        } catch {
          res.writeHead(400, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ ok: false, error: 'Invalid JSON payload' }));
          return;
        }

        if (!isValidEnvelope(envelope)) {
          res.writeHead(400, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ ok: false, error: 'Invalid encrypted envelope' }));
          return;
        }

        const sanitized = cleanEnvelope(envelope);
        const { deduplicated } = addEventToRoom(sanitized.roomId, sanitized);
        let deliveredTo = 0;

        if (!deduplicated) {
          deliveredTo = broadcastToRoom(sanitized.roomId, sanitized);
        }

        res.writeHead(201, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({
          ok: true,
          deliveredTo,
          deduplicated
        }));
      });
      return;
    }

    if (req.method === 'GET' && parsedUrl.pathname === '/api/events') {
      const roomId = parsedUrl.searchParams.get('roomId');
      if (!roomId || !ROOM_ID_REGEX.test(roomId)) {
        res.writeHead(400, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ ok: false, error: 'Valid roomId is required' }));
        return;
      }

      const sinceParam = parsedUrl.searchParams.get('since');
      const since = sinceParam !== null ? (Number(sinceParam) || 0) : 0;
      const events = getEventsSince(roomId, since);

      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ ok: true, events }));
      return;
    }

    res.writeHead(404, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ ok: false, error: 'Not Found' }));
  });

  const wss = new WebSocketServer({ noServer: true });

  server.on('upgrade', (request, socket, head) => {
    const host = request.headers.host || 'localhost';
    const parsedUrl = new URL(request.url, `http://${host}`);

    if (parsedUrl.pathname !== '/ws') {
      socket.write('HTTP/1.1 404 Not Found\r\n\r\n');
      socket.destroy();
      return;
    }

    const roomId = parsedUrl.searchParams.get('roomId');
    if (!roomId || !ROOM_ID_REGEX.test(roomId)) {
      socket.write('HTTP/1.1 400 Bad Request\r\n\r\n');
      socket.destroy();
      return;
    }

    const role = parsedUrl.searchParams.get('role') || 'RECEPTOR';
    const clientId = parsedUrl.searchParams.get('clientId') || role;
    const sinceParam = parsedUrl.searchParams.get('since');
    const since = sinceParam !== null ? (Number(sinceParam) || 0) : null;

    try { socket.setNoDelay(true); } catch {}
    wss.handleUpgrade(request, socket, head, ws => {
      wss.emit('connection', ws, request, { roomId, role, clientId, since });
    });
  });

  wss.on('connection', (ws, request, { roomId, role, clientId, since }) => {
    ws.roomId = roomId;
    ws.role = role;
    ws.clientId = clientId;
    ws.isAlive = true;

    const room = getOrCreateRoom(roomId);
    // Evitar conexiones fantasma duplicadas del mismo dispositivo o rol
    for (const existing of [...room.clients]) {
      if (existing.clientId === clientId || (existing.role === role && role === 'WEB_MONITOR')) {
        room.clients.delete(existing);
        try { existing.close(1000, 'Reemplazado por reconexión'); } catch {}
      }
    }
    room.clients.add(ws);
    const phonePeers = countPhonePeers(room);

    ws.send(JSON.stringify({
      type: 'connected',
      roomId,
      peersOnline: phonePeers,
      phonePeers
    }));

    if (since !== null || role === 'RECEPTOR') {
      const threshold = since !== null ? since : 0;
      const events = getEventsSince(roomId, threshold);
      ws.send(JSON.stringify({
        type: 'sync_batch',
        events
      }));
    }

    broadcastToRoom(roomId, {
      type: 'presence',
      peersOnline: phonePeers,
      phonePeers
    }, ws);

    ws.on('pong', () => {
      ws.isAlive = true;
    });

    ws.on('message', data => {
      let message;
      try {
        message = JSON.parse(data.toString());
      } catch {
        return;
      }

      if (message.type === 'ping') {
        ws.send(JSON.stringify({ type: 'pong', ts: Date.now() }));
        return;
      }

      if (message.type === 'encrypted_event') {
        if (!isValidEnvelope(message) || message.roomId !== ws.roomId) {
          ws.send(JSON.stringify({ type: 'error', message: 'Invalid envelope or roomId mismatch' }));
          return;
        }

        const sanitized = cleanEnvelope(message);
        const { deduplicated } = addEventToRoom(ws.roomId, sanitized);
        if (!deduplicated) {
          broadcastToRoom(ws.roomId, sanitized, ws);
        }

        ws.send(JSON.stringify({
          type: 'ack',
          eventId: sanitized.eventId
        }));
      }
    });

    ws.on('close', () => {
      room.clients.delete(ws);
      if (room.clients.size > 0) {
        const phonePeers = countPhonePeers(room);
        broadcastToRoom(roomId, {
          type: 'presence',
          peersOnline: phonePeers,
          phonePeers
        });
      } else {
        cleanupEmptyRoom(roomId);
      }
    });

    ws.on('error', () => {
      ws.terminate();
    });
  });

  const heartbeat = setInterval(() => {
    for (const ws of wss.clients) {
      if (ws.isAlive === false) {
        ws.terminate();
        continue;
      }
      ws.isAlive = false;
      ws.ping();
    }
  }, 15000);
  heartbeat.unref();

  const originalClose = server.close.bind(server);
  server.close = function (cb) {
    clearInterval(heartbeat);
    for (const client of wss.clients) {
      client.terminate();
    }
    wss.close(() => {
      originalClose(cb);
    });
  };

  server.rooms = rooms;
  server.wss = wss;
  return server;
}

if (require.main === module) {
  const server = createServer();
  server.listen(PORT, () => {
    console.log(`Relay server running on port ${PORT}`);
  });
}

module.exports = { createServer, isValidEnvelope };
