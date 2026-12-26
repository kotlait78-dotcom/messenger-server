// server.js — сигнальный сервер для WebRTC
// Запуск: node server.js
// Нужен: npm install ws

const { WebSocketServer } = require('ws');
const wss = new WebSocketServer({ port: 8080 });

const clients = new Map(); // userId -> ws

wss.on('connection', (ws) => {
  let userId = null;

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }

    // регистрация
    if (msg.type === 'register') {
      userId = msg.user;
      clients.set(userId, ws);
      console.log('online:', userId);
      broadcastOnline();
      return;
    }

    // пересылка сигналов звонка адресату
    if (msg.type && msg.type.startsWith('call_')) {
      const target = clients.get(msg.to);
      if (target && target.readyState === 1) {
        target.send(JSON.stringify({ ...msg, from: userId }));
      }
      return;
    }

    // обычные сообщения чата (если хочешь через сервер)
    if (msg.type === 'message') {
      const target = clients.get(msg.to);
      if (target && target.readyState === 1) {
        target.send(JSON.stringify({ ...msg, from: userId }));
      }
    }
  });

  ws.on('close', () => {
    if (userId) {
      clients.delete(userId);
      console.log('offline:', userId);
      broadcastOnline();
    }
  });
});

function broadcastOnline() {
  const list = Array.from(clients.keys());
  const payload = JSON.stringify({ type: 'online', users: list });
  clients.forEach(ws => { if (ws.readyState === 1) ws.send(payload); });
}

console.log('Signal server on ws://localhost:8080');