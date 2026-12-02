const ROOM_PATH = /^\/room\/([A-Za-z0-9]{4,8})(\/log)?$/;
const MAX_PEERS = 6;
const DEFAULT_NAME = "ضيف";

export class Room {
  constructor(state, env) {
    this.s = state;
    this.env = env;
  }

  async fetch(req) {
    const url = new URL(req.url);

    if (url.pathname.endsWith("/log")) {
      if (url.searchParams.get("k") !== this.env.ADMIN_KEY) {
        return new Response("no", { status: 403 });
      }
      return Response.json((await this.s.storage.get("log")) || []);
    }

    if (req.headers.get("Upgrade") !== "websocket") {
      return new Response("ws only", { status: 426 });
    }
    if (this.s.getWebSockets().length >= MAX_PEERS) {
      return new Response("room full", { status: 403 });
    }

    const name = (url.searchParams.get("n") || DEFAULT_NAME).slice(0, 20);
    const isHost = this.s.getWebSockets().length === 0;

    const [client, server] = Object.values(new WebSocketPair());
    this.s.acceptWebSocket(server);
    server.serializeAttachment({ name, host: isHost });

    // وقت الحالة المحفوظة نحسبو الوقت الحالي باش اللي يدخل بعد يلقى الفيلم في نفس الثانية
    const saved = (await this.s.storage.get("st")) || null;
    const st = saved && saved.playing ? { ...saved, pos: saved.pos + (Date.now() - saved.at) / 1000 } : saved;
    const hist = ((await this.s.storage.get("hist")) || []).slice(-30);
    server.send(JSON.stringify({ t: "hello", host: isHost, st, hist }));

    await this.log("join", name);
    this.bc({ t: "peers", n: this.s.getWebSockets().length, who: name, ev: "join" });
    return new Response(null, { status: 101, webSocket: client });
  }

  async webSocketMessage(ws, raw) {
    let m;
    try {
      m = JSON.parse(raw);
    } catch {
      return;
    }
    const att = ws.deserializeAttachment() || {};
    const name = att.name || "?";

    if (m.t === "chat") {
      const text = String(m.text || "").trim().slice(0, 300);
      if (!text) return;
      const msg = { t: "chat", name, text, at: Date.now() };
      const hist = (await this.s.storage.get("hist")) || [];
      hist.push(msg);
      await this.s.storage.put("hist", hist.slice(-100));
      await this.log("chat", name, text);
      this.bc(msg);
      return;
    }

    // المتفرج ما يقدرش يشغل ولا يوقف ولا يبدّل الفيلم: غير الـ host
    if (!att.host) return;

    if (m.t === "ctl" || m.t === "open") {
      const st = {
        key: String(m.key || "").slice(0, 200),
        ep: m.ep | 0,
        pos: Number.isFinite(+m.pos) ? +m.pos : 0,
        playing: !!m.playing,
        lobby: !!m.lobby,
        at: Date.now(),
      };
      await this.s.storage.put("st", st);
      await this.log(m.t, name, JSON.stringify(st));
      this.bc({ t: m.t, a: String(m.a || "").slice(0, 10), ...st, name }, ws);
    } else if (m.t === "tick") {
      // نبعثو الوقت الحالي كل شوية باش الكل يبقاو متزامنين بدون ما نكتبو في الـ storage
      this.bc(
        {
          t: "tick",
          key: String(m.key || "").slice(0, 200),
          ep: m.ep | 0,
          pos: Number.isFinite(+m.pos) ? +m.pos : 0,
          playing: !!m.playing,
        },
        ws
      );
    }
  }

  async webSocketClose(ws) {
    const att = ws.deserializeAttachment() || {};
    const name = att.name || "?";
    try {
      ws.close(1000);
    } catch {}
    await this.log("leave", name);

    const rest = this.s.getWebSockets().filter((w) => w !== ws);
    let newHost = null;
    if (att.host && rest.length) {
      // إذا الـ host خرج، أول واحد باقي يولّي الـ host
      const next = rest[0];
      const nextAtt = next.deserializeAttachment() || {};
      next.serializeAttachment({ ...nextAtt, host: true });
      next.send(JSON.stringify({ t: "role", host: true }));
      newHost = nextAtt.name || "?";
    }
    this.bc({ t: "peers", n: rest.length, who: name, ev: "leave", newHost }, ws);
  }

  async webSocketError(ws) {
    await this.webSocketClose(ws);
  }

  bc(obj, except) {
    const data = JSON.stringify(obj);
    for (const w of this.s.getWebSockets()) {
      if (w === except) continue;
      try {
        w.send(data);
      } catch {}
    }
  }

  async log(type, name, data) {
    const entries = (await this.s.storage.get("log")) || [];
    entries.push({ at: new Date().toISOString(), type, name, data: data || "" });
    await this.s.storage.put("log", entries.slice(-500));
  }
}

export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    const match = url.pathname.match(ROOM_PATH);
    if (!match) {
      return new Response("TunFlix party", { status: 200 });
    }
    const id = env.ROOM.idFromName(match[1].toUpperCase());
    return env.ROOM.get(id).fetch(req);
  },
};
