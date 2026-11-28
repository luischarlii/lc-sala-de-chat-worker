// Chat en vivo — servidor (Cloudflare Worker + Durable Object). La página vive en GitHub Pages.
// Binding: ROOM -> clase Room. Variables opcionales: ADMIN_KEY (secreto), ALLOWED_ORIGIN (ej. https://usuario.github.io)

export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    if (url.pathname !== "/ws") return new Response("Chat en vivo: servidor activo");
    if (req.headers.get("Upgrade") !== "websocket") return new Response("Se requiere WebSocket", { status: 426 });
    if (env.ALLOWED_ORIGIN && req.headers.get("Origin") !== env.ALLOWED_ORIGIN)
      return new Response("Origen no permitido", { status: 403 });
    const room = (url.searchParams.get("room") || "general").toLowerCase().replace(/[^a-z0-9-]/g, "").slice(0, 30) || "general";
    return env.ROOM.get(env.ROOM.idFromName(room)).fetch(req);
  }
};

export class Room {
  constructor(state, env) { this.state = state; this.env = env; }

  async fetch(req) {
    const pair = new WebSocketPair();
    this.state.acceptWebSocket(pair[1]);
    return new Response(null, { status: 101, webSocket: pair[0] });
  }

  async webSocketMessage(ws, raw) {
    let d;
    try { d = JSON.parse(raw); } catch { return; }
    if (d.t === "hi") {
      const pw = String(d.pw || "").slice(0, 40);
      // El administrador entra a cualquier sala con la clave ADMIN_KEY (secreto del Worker).
      const isAdmin = !!this.env.ADMIN_KEY && pw === this.env.ADMIN_KEY;
      if (!isAdmin) {
        const h = await this.hash(pw);
        let stored = await this.state.storage.get("pw");
        if (stored === undefined) { stored = h; await this.state.storage.put("pw", h); }
        if (stored !== h) { ws.send(JSON.stringify({ t: "deny" })); ws.close(1008, "pw"); return; }
      }
      ws.serializeAttachment({ name: String(d.name || "Anónimo").slice(0, 24), uid: String(d.uid || "").slice(0, 20), admin: isAdmin });
      const msgs = (await this.state.storage.get("msgs")) || [];
      ws.send(JSON.stringify({ t: "hist", msgs }));
      if (isAdmin) ws.send(JSON.stringify({ t: "admin" }));
      this.count();
      return;
    }
    const me = ws.deserializeAttachment();
    if (!me) return;
    if (d.t === "setpw") {
      if (!me.admin) return;
      await this.state.storage.put("pw", await this.hash(String(d.pw || "").slice(0, 40)));
      ws.send(JSON.stringify({ t: "pwok" }));
      return;
    }
    if (d.t === "typ") {
      this.broadcast({ t: "typ", name: me.name, uid: me.uid }, ws);
    } else if (d.t === "msg") {
      const text = String(d.text || "").trim().slice(0, 1000);
      if (!text) return;
      const m = { t: "msg", name: me.name, uid: me.uid, text, ts: Date.now() };
      const msgs = (await this.state.storage.get("msgs")) || [];
      msgs.push(m);
      await this.state.storage.put("msgs", msgs.slice(-100));
      this.broadcast(m);
    }
  }

  async hash(pw) {
    const b = await crypto.subtle.digest("SHA-256", new TextEncoder().encode("chat-en-vivo:" + pw));
    return [...new Uint8Array(b)].map(x => x.toString(16).padStart(2, "0")).join("");
  }

  webSocketClose(ws) { try { ws.close(); } catch {} this.count(); }
  webSocketError() { this.count(); }

  broadcast(obj, except) {
    const s = JSON.stringify(obj);
    for (const w of this.state.getWebSockets()) if (w !== except) { try { w.send(s); } catch {} }
  }
  count() {
    const n = this.state.getWebSockets().filter(w => w.deserializeAttachment()).length;
    this.broadcast({ t: "n", n });
  }
}
