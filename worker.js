// TunFlix Watch Party — Cloudflare Worker + Durable Object (WebSocket Hibernation)
// الراحة: كل غرفة = Durable Object واحد. يسجل الحالة + الشات + لوغ الأحداث.
export class Room {
  constructor(state, env) { this.s = state; this.env = env; }

  async fetch(req) {
    const url = new URL(req.url);
    if (url.pathname.endsWith('/log')) {                       // قراءة اللوغ (للأدمين فقط)
      if (url.searchParams.get('k') !== this.env.ADMIN_KEY) return new Response('no', { status: 403 });
      return Response.json((await this.s.storage.get('log')) || []);
    }
    if (req.headers.get('Upgrade') !== 'websocket') return new Response('ws only', { status: 426 });
    const [client, server] = Object.values(new WebSocketPair());
    const name = (url.searchParams.get('n') || 'ضيف').slice(0, 20);
    if (this.s.getWebSockets().length >= 6) return new Response('room full', { status: 403 });
    this.s.acceptWebSocket(server);
    server.serializeAttachment({ name });
    server.send(JSON.stringify({
      t: 'hello', st: (await this.s.storage.get('st')) || null,
      hist: ((await this.s.storage.get('hist')) || []).slice(-30)
    }));
    await this.log('join', name);
    this.bc({ t: 'peers', n: this.s.getWebSockets().length, who: name, ev: 'join' });
    return new Response(null, { status: 101, webSocket: client });
  }

  async webSocketMessage(ws, raw) {
    let m; try { m = JSON.parse(raw); } catch { return; }
    const name = ws.deserializeAttachment().name;
    if (m.t === 'chat') {
      const text = String(m.text || '').slice(0, 300); if (!text) return;
      const msg = { t: 'chat', name, text, at: Date.now() };
      const h = ((await this.s.storage.get('hist')) || []); h.push(msg);
      await this.s.storage.put('hist', h.slice(-100));
      await this.log('chat', name, text);
      this.bc(msg);                                            // للكل (حتى المرسل: يشوف رسالتو مأكدة)
    } else if (m.t === 'ctl' || m.t === 'open') {              // play / pause / seek / فتح فيلم
      const st = { key: m.key, ep: m.ep | 0, pos: +m.pos || 0, playing: !!m.playing, at: Date.now() };
      await this.s.storage.put('st', st);
      await this.log(m.t, name, JSON.stringify(st));
      this.bc({ ...m, name }, ws);
    }
  }

  async webSocketClose(ws) {
    const name = ws.deserializeAttachment()?.name || '?';
    await this.log('leave', name);
    this.bc({ t: 'peers', n: Math.max(0, this.s.getWebSockets().length - 1), who: name, ev: 'leave' }, ws);
  }

  bc(obj, except) {
    const d = JSON.stringify(obj);
    for (const w of this.s.getWebSockets()) if (w !== except) { try { w.send(d); } catch {} }
  }
  async log(type, name, data) {
    const l = (await this.s.storage.get('log')) || [];
    l.push({ at: new Date().toISOString(), type, name, data: data || '' });
    await this.s.storage.put('log', l.slice(-500));
  }
}

export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    const m = url.pathname.match(/^\/room\/([A-Za-z0-9]{4,8})(\/log)?$/);
    if (!m) return new Response('TunFlix party', { status: 200 });
    const id = env.ROOM.idFromName(m[1].toUpperCase());
    return env.ROOM.get(id).fetch(req);
  }
};
