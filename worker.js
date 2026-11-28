// Chat en vivo — servidor (Cloudflare Worker + Durable Objects).
// Bindings: ROOM -> clase Room, REG -> clase Registry (avisos de salas abiertas para el administrador). Variables opcionales: ADMIN_KEY (secreto), ALLOWED_ORIGIN (ej. https://usuario.github.io)

export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    if (url.pathname !== "/ws" && url.pathname !== "/admin-ws") return new Response("Chat en vivo: servidor activo (v10)");
    if (req.headers.get("Upgrade") !== "websocket") return new Response("Se requiere WebSocket", { status: 426 });
    // ALLOWED_ORIGIN admite varios sitios separados por coma. Si está vacía, acepta cualquiera.
    const okOrigins = (env.ALLOWED_ORIGIN || "").split(",").map(x => x.trim()).filter(Boolean);
    if (okOrigins.length && !okOrigins.includes(req.headers.get("Origin") || ""))
      return new Response("Origen no permitido", { status: 403 });
    if (url.pathname === "/admin-ws") return env.REG.get(env.REG.idFromName("main")).fetch(req);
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
      let isNew = false;
      if (!isAdmin) {
        const h = await this.hash(pw);
        let stored = await this.state.storage.get("pw");
        if (stored === undefined) { stored = h; isNew = true; await this.state.storage.put("pw", h); }
        if (stored !== h) { ws.send(JSON.stringify({ t: "deny" })); ws.close(1008, "pw"); return; }
      }
      const tok = String(d.tok || "").slice(0, 40);
      const o = tok.length >= 8 ? await this.hash("tok:" + tok) : "";
      // Aviso al administrador: alguien entra a una sala que estaba vacía (o que se crea por primera vez).
      const others = this.state.getWebSockets().filter(w => w !== ws && w.deserializeAttachment());
      if (!isAdmin && (isNew || others.length === 0)) {
        try {
          const stub = this.env.REG.get(this.env.REG.idFromName("main"));
          this.state.waitUntil(stub.fetch("https://registry/open", { method: "POST", body: JSON.stringify({
            room: String(d.room || "").toLowerCase().replace(/[^a-z0-9-]/g, "").slice(0, 30),
            name: String(d.name || "Anónimo").slice(0, 24), isNew, ts: Date.now() }) }).catch(() => {}));
        } catch {}
      }
      ws.serializeAttachment({ name: String(d.name || "Anónimo").slice(0, 24), uid: String(d.uid || "").slice(0, 20), admin: isAdmin, o, cid: String(d.cid || "").slice(0, 16) });
      const msgs = (await this.state.storage.get("msgs")) || [];
      ws.send(JSON.stringify({ t: "hist", msgs: msgs.map(x => this.pub(x)) }));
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
    if (d.t === "call-join") {
      if (!me.cid) return;
      const live = this.state.getWebSockets().filter(w => { const a = w.deserializeAttachment(); return a && a.call && w !== ws; });
      if (live.length >= 6) { ws.send(JSON.stringify({ t: "call-full" })); return; }
      me.call = true; ws.serializeAttachment(me);
      ws.send(JSON.stringify({ t: "call-peers", peers: live.map(w => { const a = w.deserializeAttachment(); return { cid: a.cid, name: a.name }; }) }));
      return;
    }
    if (d.t === "call-leave") {
      if (me.call) { me.call = false; ws.serializeAttachment(me); this.callBroadcast({ t: "call-left", cid: me.cid }, ws); }
      return;
    }
    if (d.t === "sig") {
      if (!me.call) return;
      const data = d.data;
      if (JSON.stringify(data || "").length > 20000) return;
      const to = String(d.to || "");
      for (const w of this.state.getWebSockets()) {
        const a = w.deserializeAttachment();
        if (a && a.call && a.cid === to) { try { w.send(JSON.stringify({ t: "sig", from: me.cid, name: me.name, data })); } catch {} break; }
      }
      return;
    }
    if (d.t === "clear") {
      if (!me.admin) return;
      const msgs = (await this.state.storage.get("msgs")) || [];
      for (const m of msgs) if (m.id && !m.gone) await this.state.storage.delete("m:" + m.id);
      await this.state.storage.put("msgs", []);
      this.broadcast({ t: "cleared" });
      return;
    }
    if (d.t === "del") {
      const msgs = (await this.state.storage.get("msgs")) || [];
      const i = msgs.findIndex(x => x.ts === d.ts);
      if (i < 0) return;
      const m = msgs[i];
      // Solo puede borrar quien lo escribió (por su clave secreta) o el administrador.
      if (!me.admin && !(m.o && m.o === me.o)) return;
      msgs.splice(i, 1);
      if (m.id && !m.gone) await this.state.storage.delete("m:" + m.id);
      await this.state.storage.put("msgs", msgs);
      this.broadcast({ t: "del", ts: m.ts });
      return;
    }
    if (d.t === "get") {
      const id = String(d.id || "").slice(0, 16);
      ws.send(JSON.stringify({ t: "media", id, data: (await this.state.storage.get("m:" + id)) || null }));
      return;
    }
    if (d.t === "media") {
      const data = String(d.data || "");
      const ok = data.length <= (d.kind === "audio" ? 300000 : 150000) && (
        (d.kind === "image" && /^data:image\/(jpeg|png|webp);base64,[A-Za-z0-9+\/=]+$/.test(data)) ||
        (d.kind === "audio" && /^data:audio\/(webm|mp4|ogg|mpeg|aac|x-m4a)(;codecs=[a-z0-9.,]+)?;base64,[A-Za-z0-9+\/=]+$/i.test(data)));
      if (!ok) { ws.send(JSON.stringify({ t: "err", text: "No se pudo enviar el archivo: es muy pesado o el formato no es válido." })); return; }
      const id = crypto.randomUUID().slice(0, 8);
      await this.state.storage.put("m:" + id, data);
      const m = { t: "msg", name: me.name, uid: me.uid, text: "", kind: d.kind, id, ts: Date.now(), o: me.o };
      let msgs = (await this.state.storage.get("msgs")) || [];
      if (msgs.length) m.ts = Math.max(m.ts, msgs[msgs.length - 1].ts + 1);
      msgs.push(m);
      msgs = await this.trim(msgs);
      await this.state.storage.put("msgs", msgs);
      this.broadcast(this.pub(m));
      return;
    }
    if (d.t === "typ") {
      this.broadcast({ t: "typ", name: me.name, uid: me.uid }, ws);
    } else if (d.t === "msg") {
      const text = String(d.text || "").trim().slice(0, 1000);
      if (!text) return;
      const m = { t: "msg", name: me.name, uid: me.uid, text, ts: Date.now(), o: me.o };
      const msgs = (await this.state.storage.get("msgs")) || [];
      if (msgs.length) m.ts = Math.max(m.ts, msgs[msgs.length - 1].ts + 1);
      msgs.push(m);
      await this.state.storage.put("msgs", await this.trim(msgs));
      this.broadcast(this.pub(m));
    }
  }

  // Guarda los últimos 100 mensajes y los archivos de los últimos 20 mensajes con foto o audio.
  async trim(msgs) {
    while (msgs.length > 100) { const o = msgs.shift(); if (o.id && !o.gone) await this.state.storage.delete("m:" + o.id); }
    const live = msgs.filter(x => x.id && !x.gone);
    while (live.length > 20) { const o = live.shift(); o.gone = true; await this.state.storage.delete("m:" + o.id); }
    return msgs;
  }

  callBroadcast(obj, except) {
    const s = JSON.stringify(obj);
    for (const w of this.state.getWebSockets()) {
      const a = w.deserializeAttachment();
      if (w !== except && a && a.call) { try { w.send(s); } catch {} }
    }
  }

  pub(m) { const { o, ...r } = m; return r; }

  async hash(pw) {
    const b = await crypto.subtle.digest("SHA-256", new TextEncoder().encode("chat-en-vivo:" + pw));
    return [...new Uint8Array(b)].map(x => x.toString(16).padStart(2, "0")).join("");
  }

  webSocketClose(ws) {
    const a = ws.deserializeAttachment();
    if (a && a.call) this.callBroadcast({ t: "call-left", cid: a.cid }, ws);
    try { ws.close(); } catch {}
    this.count(ws);
  }
  webSocketError(ws) { this.webSocketClose(ws); }

  broadcast(obj, except) {
    const s = JSON.stringify(obj);
    for (const w of this.state.getWebSockets()) if (w !== except) { try { w.send(s); } catch {} }
  }
  count(except) {
    // Una persona cuenta una sola vez aunque tenga conexiones viejas abiertas (se agrupa por uid).
    const seen = new Map();
    for (const w of this.state.getWebSockets()) {
      if (w === except) continue;
      const a = w.deserializeAttachment();
      if (a) seen.set(a.uid || a.cid, { name: a.name, cid: a.cid });
    }
    const list = [...seen.values()];
    this.broadcast({ t: "n", n: list.length, list }, except);
  }
}

// Registro central de salas abiertas. El panel del administrador (admin.html) se conecta aquí.
export class Registry {
  constructor(state, env) { this.state = state; this.env = env; }

  async fetch(req) {
    const url = new URL(req.url);
    if (req.method === "POST" && url.pathname === "/open") {
      let e;
      try { e = await req.json(); } catch { return new Response("bad", { status: 400 }); }
      const ev = { room: String(e.room || "").slice(0, 30), name: String(e.name || "").slice(0, 24), isNew: !!e.isNew, ts: Number(e.ts) || Date.now() };
      const log = (await this.state.storage.get("log")) || [];
      log.push(ev);
      await this.state.storage.put("log", log.slice(-100));
      const s = JSON.stringify({ t: "open", ev });
      for (const w of this.state.getWebSockets()) {
        const a = w.deserializeAttachment();
        if (a && a.ok) { try { w.send(s); } catch {} }
      }
      return new Response("ok");
    }
    const pair = new WebSocketPair();
    this.state.acceptWebSocket(pair[1]);
    return new Response(null, { status: 101, webSocket: pair[0] });
  }

  async webSocketMessage(ws, raw) {
    let d;
    try { d = JSON.parse(raw); } catch { return; }
    if (d.t !== "auth") return;
    if (!this.env.ADMIN_KEY || String(d.key || "") !== this.env.ADMIN_KEY) {
      ws.send(JSON.stringify({ t: "deny" })); ws.close(1008, "no"); return;
    }
    ws.serializeAttachment({ ok: true });
    ws.send(JSON.stringify({ t: "log", log: (await this.state.storage.get("log")) || [] }));
  }

  webSocketClose(ws) { try { ws.close(); } catch {} }
  webSocketError() {}
}
