const http = require('http');
const { WebSocketServer } = require('ws');
const { Pool } = require('pg');

const PORT = process.env.PORT || 8080;
const DATABASE_URL = process.env.DATABASE_URL;

const pool = new Pool({
  connectionString: DATABASE_URL,
  ssl: DATABASE_URL && DATABASE_URL.includes('render.com') ? { rejectUnauthorized: false } : false
});

// онлайн-клиенты (userId -> ws), объявлены ДО http-сервера,
// чтобы /register мог рассылать new_user
const clients = new Map();

async function initDb() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS users (
      id SERIAL PRIMARY KEY,
      username TEXT UNIQUE NOT NULL,
      password TEXT NOT NULL,
      display_name TEXT,
      color TEXT,
      avatar TEXT,
      created_at TIMESTAMPTZ DEFAULT now()
    );
    CREATE TABLE IF NOT EXISTS messages (
      id SERIAL PRIMARY KEY,
      from_user TEXT NOT NULL,
      to_user TEXT NOT NULL,
      text TEXT NOT NULL,
      created_at TIMESTAMPTZ DEFAULT now()
    );
  `);
  console.log('DB ready');
}

const server = http.createServer(async (req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
  if (req.method === 'OPTIONS') { res.writeHead(204); res.end(); return; }

  const url = new URL(req.url, 'http://x');
  const path = url.pathname;

  try {
    if (path === '/' && req.method === 'GET') {
      res.writeHead(200, { 'Content-Type': 'text/plain' });
      res.end('Signal + API server is running');
      return;
    }

    if (path === '/register' && req.method === 'POST') {
      const body = await readJson(req);
      const { username, password } = body;
      if (!username || !password) return json(res, 400, { error: 'Заполните поля' });
      const exists = await pool.query('SELECT id FROM users WHERE username=$1', [username]);
      if (exists.rowCount) return json(res, 400, { error: 'Логин занят' });
      const colors = ['#e17076','#7bc862','#65aadd','#a695e7','#ee7aae','#6ec9cb','#faa774','#64b5ef'];
      const color = colors[Math.floor(Math.random() * colors.length)];
      await pool.query(
        'INSERT INTO users (username, password, display_name, color) VALUES ($1,$2,$3,$4)',
        [username, password, username, color]
      );

      // рассылаем всем онлайн-пользователям, что появился новый аккаунт
      const payload = JSON.stringify({ type: 'new_user', user: username });
      clients.forEach(ws => { if (ws.readyState === 1) ws.send(payload); });

      return json(res, 200, { ok: true, username });
    }

    if (path === '/login' && req.method === 'POST') {
      const body = await readJson(req);
      const { username, password } = body;
      const r = await pool.query('SELECT * FROM users WHERE username=$1', [username]);
      if (!r.rowCount) return json(res, 400, { error: 'Не найден' });
      if (r.rows[0].password !== password) return json(res, 400, { error: 'Неверный пароль' });
      return json(res, 200, { ok: true, username });
    }

    if (path === '/users' && req.method === 'GET') {
      const r = await pool.query('SELECT username, display_name, color, avatar FROM users ORDER BY username');
      return json(res, 200, r.rows.map(u => ({
        username: u.username,
        displayName: u.display_name,
        color: u.color,
        avatar: u.avatar
      })));
    }

    if (path === '/search' && req.method === 'GET') {
      const q = (url.searchParams.get('q') || '').trim().toLowerCase();
      if (!q) return json(res, 200, []);
      const r = await pool.query(
        `SELECT username, display_name, color, avatar
         FROM users
         WHERE LOWER(username) LIKE $1 OR LOWER(display_name) LIKE $1
         ORDER BY username
         LIMIT 20`,
        ['%' + q + '%']
      );
      return json(res, 200, r.rows.map(u => ({
        username: u.username,
        displayName: u.display_name,
        color: u.color,
        avatar: u.avatar
      })));
    }

    if (path === '/profile' && req.method === 'POST') {
      const body = await readJson(req);
      const { username, displayName, color, avatar } = body;
      await pool.query(
        'UPDATE users SET display_name=$1, color=$2, avatar=$3 WHERE username=$4',
        [displayName, color, avatar, username]
      );
      return json(res, 200, { ok: true });
    }

    if (path === '/messages' && req.method === 'GET') {
      const a = url.searchParams.get('a');
      const b = url.searchParams.get('b');
      const r = await pool.query(
        `SELECT from_user, to_user, text, created_at FROM messages
         WHERE (from_user=$1 AND to_user=$2) OR (from_user=$2 AND to_user=$1)
         ORDER BY created_at ASC`,
        [a, b]
      );
      return json(res, 200, r.rows.map(m => ({
        from: m.from_user,
        to: m.to_user,
        text: m.text,
        time: m.created_at
      })));
    }

    if (path === '/messages' && req.method === 'POST') {
      const body = await readJson(req);
      const { from, to, text } = body;
      await pool.query(
        'INSERT INTO messages (from_user, to_user, text) VALUES ($1,$2,$3)',
        [from, to, text]
      );
      return json(res, 200, { ok: true });
    }

    json(res, 404, { error: 'Not found' });
  } catch (e) {
    console.error(e);
    json(res, 500, { error: e.message });
  }
});

function readJson(req) {
  return new Promise((resolve, reject) => {
    let data = '';
    req.on('data', chunk => data += chunk);
    req.on('end', () => { try { resolve(JSON.parse(data || '{}')); } catch { reject(new Error('bad json')); } });
    req.on('error', reject);
  });
}

function json(res, code, obj) {
  res.writeHead(code, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify(obj));
}

const wss = new WebSocketServer({ server });

wss.on('connection', (ws) => {
  let userId = null;

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { return; }

    if (msg.type === 'register') {
      userId = msg.user;
      clients.set(userId, ws);
      console.log('online:', userId);
      return;
    }

    if (msg.type && msg.type.startsWith('call_')) {
      const target = clients.get(msg.to);
      if (target && target.readyState === 1) {
        target.send(JSON.stringify({ ...msg, from: userId }));
      }
      return;
    }

    if (msg.type === 'chat_message') {
      const target = clients.get(msg.to);
      if (target && target.readyState === 1) {
        target.send(JSON.stringify({ type: 'chat_message', from: userId, to: msg.to, text: msg.text }));
      }
      return;
    }
  });

  ws.on('close', () => {
    if (userId) {
      clients.delete(userId);
      console.log('offline:', userId);
    }
  });
});

initDb().then(() => {
  server.listen(PORT, () => console.log('Server on port ' + PORT));
}).catch(e => { console.error('DB init failed:', e); process.exit(1); });
