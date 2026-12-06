// Простой сервер для викторины: раздаёт страницу и пересылает сообщения между устройствами.
// Без зависимостей: только встроенные модули Node.js (нужна версия 18+).
// Сервер -> браузер: Server-Sent Events (/events). Браузер -> сервер: POST /send.
const http = require("http"), fs = require("fs"), path = require("path");
const PORT = process.env.PORT || 3000;
const rooms = new Map(); // код комнаты -> Map(id -> { res, tok, presence })

// Рассылаем всем в комнате актуальный список участников
function broadcastPeers(code) {
  const r = rooms.get(code); if (!r) return;
  const list = [...r].map(([peer, p]) => ({ peer, presence: p.presence }));
  for (const p of r.values()) p.res.write(`event: peers\ndata: ${JSON.stringify(list)}\n\n`);
}

http.createServer((req, res) => {
  const u = new URL(req.url, "http://localhost");
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Methods", "GET,POST,OPTIONS");
  res.setHeader("Access-Control-Allow-Headers", "Content-Type");
  if (req.method === "OPTIONS") { res.writeHead(204).end(); return; }

  if (req.method === "GET" && u.pathname === "/") {
    res.writeHead(200, { "Content-Type": "text/html; charset=utf-8", "Cache-Control": "no-store" });
    return fs.createReadStream(path.join(__dirname, "index.html")).pipe(res);
  }

  // Простая проверка, что сервер жив и видит комнаты
  if (req.method === "GET" && u.pathname === "/health") {
    const info = { ok: true, rooms: [...rooms.keys()], peers: [...rooms.entries()].map(([k,v])=>({room:k, count:v.size})) };
    res.writeHead(200, { "Content-Type": "application/json; charset=utf-8", "Cache-Control": "no-store" });
    return res.end(JSON.stringify(info));
  }

  // Подключение устройства к комнате (поток событий)
  if (req.method === "GET" && u.pathname === "/events") {
    const code = u.searchParams.get("room"), id = u.searchParams.get("id"), tok = u.searchParams.get("tok");
    if (!/^\d{4}$/.test(code || "") || !id || !tok || id.length > 40 || tok.length > 40) { res.writeHead(400).end(); return; }
    res.writeHead(200, { "Content-Type": "text/event-stream", "Cache-Control": "no-cache", "Connection": "keep-alive", "X-Accel-Buffering": "no" });
    res.write(": ok\n\n");
    let r = rooms.get(code); if (!r) { r = new Map(); rooms.set(code, r); }
    r.set(id, { res, tok, presence: {} });
    broadcastPeers(code);
    const ka = setInterval(() => res.write(": ka\n\n"), 15000); // чтобы соединение не обрывалось
    req.on("close", () => {
      clearInterval(ka); r.delete(id);
      if (!r.size) rooms.delete(code); else broadcastPeers(code);
    });
    return;
  }

  // Сообщение от устройства: смена presence или событие для остальных
  if (req.method === "POST" && u.pathname === "/send") {
    let body = "";
    req.on("data", c => { body += c; if (body.length > 8192) req.destroy(); });
    req.on("end", () => {
      try {
        const m = JSON.parse(body), r = rooms.get(m.room), me = r && r.get(m.id);
        if (!me || me.tok !== m.tok) { res.writeHead(403).end(); return; } // чужой id подделать нельзя
        if (m.type === "presence") { me.presence = m.data || {}; broadcastPeers(m.room); }
        else if (m.type === "emit") {
          const out = `event: msg\ndata: ${JSON.stringify({ topic: m.topic, data: m.data, peer: m.id })}\n\n`;
          for (const [pid, p] of r) if (pid !== m.id) p.res.write(out);
        }
        res.writeHead(204).end();
      } catch (e) { res.writeHead(400).end(); }
    });
    return;
  }
  res.writeHead(404).end();
}).listen(PORT, "0.0.0.0", () => {
  console.log("Викторина запущена: http://localhost:" + PORT);
  try {
    const nets = require("os").networkInterfaces();
    for (const n of Object.values(nets)) for (const a of n) if (a.family === "IPv4" && !a.internal) console.log("В этой же Wi-Fi сети открывайте: http://" + a.address + ":" + PORT);
  } catch (e) {}
});
