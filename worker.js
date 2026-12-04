// TunFlix party worker v3 — host-only control, numeric rooms
export class Room {
  constructor(state, env) {
    this.s = state;
    this.env = env;
  }
  async fetch(req) {
    const url = new URL(req.url);
    if (url.pathname.endsWith("/log")) {
      if (!this.env.ADMIN_KEY || url.searchParams.get("k") !== this.env.ADMIN_KEY) return new Response("no", { status: 403 });
      return Response.json(await this.s.storage.get("log") || []);
    }
    if (req.headers.get("Upgrade") !== "websocket") return new Response("ws only", { status: 426 });

    const p = url.searchParams;
    const name = (p.get("n") || "ضيف").slice(0, 20);
    const hk = (p.get("hk") || "").slice(0, 60);
    const wantNew = p.get("new") === "1";
    const live = this.s.getWebSockets();
    if (live.length >= 6) return new Response("room full", { status: 403 });

    const [client, server] = Object.values(new WebSocketPair());
    this.s.acceptWebSocket(server);

    const hostKey = await this.s.storage.get("hk");
    let isHost = false;
    const reject = (c) => {
      server.send(JSON.stringify({ t: "err", c }));
      server.close(1000, c);
      return new Response(null, { status: 101, webSocket: client });
    };

    if (hk && hostKey === hk) isHost = true;                       // host reconnect
    else if (wantNew && hk && (!hostKey || live.length === 0)) {   // fresh room
      await this.s.storage.delete(["st", "hist", "hn"]);
      await this.s.storage.put("hk", hk);
      isHost = true;
    } else if (wantNew) return reject("taken");                    // code already used
    else if (!hostKey) return reject("noroom");                    // joining nonexistent room

    if (isHost) { await this.s.storage.put("hn", name); await this.s.storage.deleteAlarm(); }
    server.serializeAttachment({ name, host: isHost });

    let st = await this.s.storage.get("st") || null;
    if (st && st.playing && !st.lobby) st = { ...st, pos: st.pos + (Date.now() - st.at) / 1000 };

    server.send(JSON.stringify({
      t: "hello",
      host: isHost,
      hostName: await this.s.storage.get("hn") || "",
      peers: live.length + 1,
      names: [...this.names(server), name],
      st,
      hist: (await this.s.storage.get("hist") || []).slice(-30)
    }));
    await this.log("join", name);
    this.bc({ t: "peers", n: live.length + 1, who: name, ev: "join", names: [...this.names(server), name] }, server);
    return new Response(null, { status: 101, webSocket: client });
  }

  names(except) {
    return this.s.getWebSockets().filter(w => w !== except && w.readyState === 1).map(w => (w.deserializeAttachment() || {}).name || "?");
  }

  async webSocketMessage(ws, raw) {
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    const att = ws.deserializeAttachment() || {};
    const name = att.name || "?";

    if (m.t === "chat") {
      const text = String(m.text || "").slice(0, 300);
      if (!text) return;
      const msg = { t: "chat", name, text, at: Date.now() };
      const h = await this.s.storage.get("hist") || [];
      h.push(msg);
      await this.s.storage.put("hist", h.slice(-100));
      await this.log("chat", name, text);
      this.bc(msg);
    } else if (m.t === "react") {
      const e = String(m.e || "").slice(0, 8);
      if (e) this.bc({ t: "react", e, name });
    } else if (m.t === "status") {
      this.bc({ t: "status", s: m.s === "back" ? "back" : "away", name }, ws);
    } else if (m.t === "end" && att.host) {
      this.bc({ t: "end" }, ws);
      await this.s.storage.delete(["hk", "st", "hist", "hn"]);
      await this.s.storage.deleteAlarm();
      for (const x of this.s.getWebSockets()) if (x !== ws) { try { x.close(1000, "end"); } catch {} }
    } else if ((m.t === "ctl" || m.t === "open") && att.host) {   // host only
      const st = { key: m.key, ep: m.ep | 0, pos: +m.pos || 0, playing: !!m.playing, at: Date.now() };
      if (m.t === "open") st.lobby = !!m.lobby;
      await this.s.storage.put("st", st);
      if (m.a !== "sync") await this.log(m.t, name, JSON.stringify(st));
      this.bc({ ...m, name }, ws);
    }
  }

  async webSocketClose(ws) {
    const att = ws.deserializeAttachment() || {};
    const name = att.name || "?";
    await this.log("leave", name);
    if (att.host) await this.s.storage.setAlarm(Date.now() + 120000);
    const n = this.s.getWebSockets().filter(w => w !== ws && w.readyState === 1).length;
    this.bc({ t: "peers", n, who: name, ev: "leave", hostLeft: !!att.host, names: this.names(ws) }, ws);
  }
  async webSocketError(ws) { await this.webSocketClose(ws); }

  async alarm() {   // المنشئ غاب أكثر من دقيقتين → تتسكّر الغرفة
    const hostOn = this.s.getWebSockets().some(w => w.readyState === 1 && (w.deserializeAttachment() || {}).host);
    if (hostOn) return;
    this.bc({ t: "end" });
    await this.s.storage.delete(["hk", "st", "hist", "hn"]);
    for (const x of this.s.getWebSockets()) { try { x.close(1000, "end"); } catch {} }
  }

  bc(obj, except) {
    const d = JSON.stringify(obj);
    for (const w of this.s.getWebSockets()) if (w !== except) {
      try { w.send(d); } catch {}
    }
  }
  async log(type, name, data) {
    const l = await this.s.storage.get("log") || [];
    l.push({ at: new Date().toISOString(), type, name, data: data || "" });
    await this.s.storage.put("log", l.slice(-500));
  }
}

export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    const m = url.pathname.match(/^\/room\/([A-Za-z0-9]{4,8})(\/log)?$/);
    if (!m) return new Response("TunFlix party", { status: 200 });
    const id = env.ROOM.idFromName(m[1].toUpperCase());
    return env.ROOM.get(id).fetch(req);
  }
};
