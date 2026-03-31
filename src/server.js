require('dotenv').config();

const express = require('express');
const http = require('http');
const cors = require('cors');
const { Server } = require('socket.io');
const axios = require('axios');
const Redis = require('ioredis');
const { createAdapter } = require('@socket.io/redis-adapter');

const app = express();
app.use(cors());
app.use(express.json());

const server = http.createServer(app);

const io = new Server(server, {
  cors: { origin: process.env.SOCKET_CORS_ORIGIN || '*' },
});

const redisHost = process.env.REDIS_HOST || '127.0.0.1';
const redisPort = Number(process.env.REDIS_PORT || 6379);
const redisPassword = process.env.REDIS_PASSWORD || undefined;

const pubClient = new Redis({
  host: redisHost,
  port: redisPort,
  password: redisPassword,
});
const subClient = pubClient.duplicate();
io.adapter(createAdapter(pubClient, subClient));

const eventSub = pubClient.duplicate();

const api = axios.create({
  baseURL: process.env.LARAVEL_API_BASE_URL || 'http://127.0.0.1:8000',
  timeout: 10000,
});

async function authUserFromToken(token) {
  const res = await api.get('/api/support/socket/me', {
    headers: { Authorization: `Bearer ${token}`, Accept: 'application/json' },
  });
  return res.data?.data;
}

async function authorizeRoom(token, ticketId) {
  const res = await api.post(
    `/api/support/socket/tickets/${ticketId}/authorize-room`,
    {},
    {
      headers: { Authorization: `Bearer ${token}`, Accept: 'application/json' },
    }
  );
  return !!res.data?.data?.allowed;
}

async function fetchMissedMessages(token, ticketId, afterMessageId) {
  const res = await api.get(`/api/support/socket/tickets/${ticketId}/missed-messages`, {
    params: { after_message_id: afterMessageId || 0 },
    headers: { Authorization: `Bearer ${token}`, Accept: 'application/json' },
  });
  return res.data?.data || [];
}

async function sendMessage(token, ticketId, payload) {
  const res = await api.post(`/api/support/tickets/${ticketId}/messages`, payload, {
    headers: { Authorization: `Bearer ${token}`, Accept: 'application/json' },
  });
  return res.data?.data;
}

async function markSeen(token, messageId) {
  await api.post(`/api/support/messages/${messageId}/seen`, {}, {
    headers: { Authorization: `Bearer ${token}`, Accept: 'application/json' },
  });
}

async function markDelivered(token, messageId) {
  await api.post(`/api/support/messages/${messageId}/delivered`, {}, {
    headers: { Authorization: `Bearer ${token}`, Accept: 'application/json' },
  });
}

io.use(async (socket, next) => {
  try {
    const bearer = socket.handshake.auth?.token || socket.handshake.headers?.authorization || '';
    const token = bearer.replace(/^Bearer\s+/i, '');
    if (!token) return next(new Error('unauthorized'));

    const user = await authUserFromToken(token);
    if (!user?.id) return next(new Error('unauthorized'));

    socket.data.user = user;
    socket.data.token = token;
    return next();
  } catch (e) {
    return next(new Error('unauthorized'));
  }
});

io.on('connection', (socket) => {
  const user = socket.data.user;
  socket.join(`user:${user.id}`);

  io.emit('ticket:user-online', { user_id: user.id, online: true, ts: new Date().toISOString() });

  socket.on('join-ticket-room', async (payload, ack) => {
    try {
      const ticketId = Number(payload?.ticket_id);
      if (!ticketId) throw new Error('ticket_id_required');
      const allowed = await authorizeRoom(socket.data.token, ticketId);
      if (!allowed) throw new Error('forbidden');

      const room = `ticket:${ticketId}`;
      socket.join(room);
      if (ack) ack({ ok: true, room });
    } catch (e) {
      if (ack) ack({ ok: false, error: e.message || 'join_failed' });
    }
  });

  socket.on('leave-ticket-room', (payload, ack) => {
    const ticketId = Number(payload?.ticket_id);
    if (ticketId) socket.leave(`ticket:${ticketId}`);
    if (ack) ack({ ok: true });
  });

  socket.on('send-message', async (payload, ack) => {
    try {
      const ticketId = Number(payload?.ticket_id);
      if (!ticketId) throw new Error('ticket_id_required');

      const data = await sendMessage(socket.data.token, ticketId, {
        type: payload?.type || 'text',
        body: payload?.body || null,
        reply_to_message_id: payload?.reply_to_message_id || null,
        is_internal: !!payload?.is_internal,
      });

      if (ack) ack({ ok: true, data });
    } catch (e) {
      if (ack) ack({ ok: false, error: e.message || 'send_failed' });
    }
  });

  socket.on('typing-start', (payload) => {
    const ticketId = Number(payload?.ticket_id);
    if (!ticketId) return;
    socket.to(`ticket:${ticketId}`).emit('ticket:typing', {
      ticket_id: ticketId,
      user_id: user.id,
      typing: true,
      ts: new Date().toISOString(),
    });
  });

  socket.on('typing-stop', (payload) => {
    const ticketId = Number(payload?.ticket_id);
    if (!ticketId) return;
    socket.to(`ticket:${ticketId}`).emit('ticket:typing', {
      ticket_id: ticketId,
      user_id: user.id,
      typing: false,
      ts: new Date().toISOString(),
    });
  });

  socket.on('mark-message-seen', async (payload, ack) => {
    try {
      const messageId = Number(payload?.message_id);
      const ticketId = Number(payload?.ticket_id);
      if (!messageId) throw new Error('message_id_required');
      await markSeen(socket.data.token, messageId);
      if (ack) ack({ ok: true });
      if (ticketId) {
        io.to(`ticket:${ticketId}`).emit('ticket:seen', {
          ticket_id: ticketId,
          message_id: messageId,
          seen_by: user.id,
          ts: new Date().toISOString(),
        });
      }
    } catch (e) {
      if (ack) ack({ ok: false, error: e.message || 'seen_failed' });
    }
  });

  socket.on('mark-message-delivered', async (payload, ack) => {
    try {
      const messageId = Number(payload?.message_id);
      const ticketId = Number(payload?.ticket_id);
      if (!messageId) throw new Error('message_id_required');
      await markDelivered(socket.data.token, messageId);
      if (ack) ack({ ok: true });
      if (ticketId) {
        io.to(`ticket:${ticketId}`).emit('ticket:delivered', {
          ticket_id: ticketId,
          message_id: messageId,
          delivered_by: user.id,
          ts: new Date().toISOString(),
        });
      }
    } catch (e) {
      if (ack) ack({ ok: false, error: e.message || 'delivered_failed' });
    }
  });

  socket.on('fetch-missed-messages', async (payload, ack) => {
    try {
      const ticketId = Number(payload?.ticket_id);
      const afterMessageId = Number(payload?.after_message_id || 0);
      if (!ticketId) throw new Error('ticket_id_required');
      const messages = await fetchMissedMessages(socket.data.token, ticketId, afterMessageId);
      if (ack) ack({ ok: true, data: messages });
    } catch (e) {
      if (ack) ack({ ok: false, error: e.message || 'sync_failed' });
    }
  });

  socket.on('disconnect', () => {
    io.emit('ticket:user-offline', { user_id: user.id, online: false, ts: new Date().toISOString() });
  });
});

app.get('/health', (_, res) => res.json({ ok: true }));

eventSub.subscribe('support.realtime', (err) => {
  if (err) {
    // eslint-disable-next-line no-console
    console.error('Failed to subscribe support.realtime', err);
  }
});

eventSub.on('message', (channel, message) => {
  if (channel !== 'support.realtime') return;
  try {
    const data = JSON.parse(message);
    const event = data.event;
    const payload = data.payload || {};
    const ticketId = payload.ticket_id;

    if (ticketId) {
      io.to(`ticket:${ticketId}`).emit(event, payload);
    } else {
      io.emit(event, payload);
    }
  } catch (_) {
    // swallow malformed message
  }
});

const port = Number(process.env.SOCKET_PORT || 4001);
server.listen(port, () => {
  // eslint-disable-next-line no-console
  console.log(`Support socket server running on :${port}`);
});

