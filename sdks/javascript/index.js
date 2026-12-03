const version = 1;
const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

export class ProtocolError extends Error {
  constructor(code, reason) {
    super(code);
    this.name = "ProtocolError";
    this.code = code;
    this.reason = typeof reason === "string" ? reason : undefined;
  }
}

function nextEvent(target, event, deadline = 8000) {
  return new Promise((resolve, reject) => {
    const cleanup = () => {
      clearTimeout(timer);
      target.removeEventListener(event, ready);
      target.removeEventListener("error", failed);
      target.removeEventListener("close", failed);
    };
    const ready = () => { cleanup(); resolve(); };
    const failed = () => { cleanup(); reject(new Error("RelayDB connection closed")); };
    const timer = setTimeout(failed, deadline);
    target.addEventListener(event, ready);
    target.addEventListener("error", failed);
    target.addEventListener("close", failed);
  });
}

function mailbox(channel, terminate, signal) {
  const queue = [];
  let waiting;
  let failure;
  const cleanup = () => {
    channel.removeEventListener("message", receive);
    channel.removeEventListener("error", close);
    channel.removeEventListener("close", close);
    signal?.removeEventListener("abort", close);
  };
  const close = () => {
    if (failure) return;
    failure = signal?.aborted ? signal.reason : new Error("RelayDB connection closed");
    cleanup();
    const pending = waiting;
    waiting = undefined;
    pending?.reject(failure);
    terminate();
  };
  const receive = (event) => {
    if (typeof event.data !== "string" || queue.length >= 32) { close(); return; }
    let message;
    try { message = JSON.parse(event.data); } catch { close(); return; }
    if (waiting) {
      const pending = waiting;
      waiting = undefined;
      pending.resolve(message);
    } else queue.push(message);
  };
  channel.addEventListener("message", receive);
  channel.addEventListener("error", close);
  channel.addEventListener("close", close);
  signal?.addEventListener("abort", close, { once: true });
  if (signal?.aborted) close();
  return {
    send(command, requestId = "request") {
      if (failure) throw failure;
      if (channel.bufferedAmount > 128 * 1024) { close(); throw failure; }
      channel.send(JSON.stringify({version, request_id: requestId, command}));
    },
    recv() {
      if (failure) return Promise.reject(failure);
      if (queue.length) return Promise.resolve(queue.shift());
      if (waiting) return Promise.reject(new Error("only one receive may be pending"));
      return new Promise((resolve, reject) => { waiting = {resolve, reject}; });
    },
    close,
  };
}

async function iceGather(peer) {
  if (peer.iceGatheringState === "complete") return;
  await new Promise((resolve, reject) => {
    const cleanup = () => {
      clearTimeout(timer);
      peer.removeEventListener("icegatheringstatechange", changed);
    };
    const changed = () => {
      if (peer.iceGatheringState === "complete") { cleanup(); resolve(); }
    };
    const timer = setTimeout(() => { cleanup(); reject(new Error("ICE gathering timed out")); }, 8000);
    peer.addEventListener("icegatheringstatechange", changed);
    changed();
  });
}

export class RelayClient {
  #endpoint;
  #credential;

  constructor(endpoint, credential) {
    this.#endpoint = new URL(endpoint);
    if (!["http:", "https:"].includes(this.#endpoint.protocol)
      || this.#endpoint.username || this.#endpoint.password) throw new TypeError("expected an HTTP(S) endpoint");
    this.#credential = credential;
  }

  async post(path, body, signal) {
    return this.#request(path, "POST", body, signal);
  }

  async #request(path, method, body, signal, timeoutMs = 16000) {
    const url = new URL(path, this.#endpoint);
    if (url.origin !== this.#endpoint.origin) throw new ProtocolError("INVALID_ENDPOINT");
    const data = body === undefined ? undefined : JSON.stringify(body);
    if (data !== undefined && new TextEncoder().encode(data).length > 512 * 1024) {
      throw new ProtocolError("FRAME_TOO_LARGE");
    }
    const response = await fetch(url, {
      method, redirect: "error", signal: signal ? AbortSignal.any([signal, AbortSignal.timeout(timeoutMs)]) : AbortSignal.timeout(timeoutMs),
      headers: { authorization: `Bearer ${this.#credential}`, "content-type": "application/json" },
      body: data,
    });
    const reader = response.body?.getReader();
    if (!reader) throw new ProtocolError("INVALID_RESPONSE");
    const decoder = new TextDecoder();
    let size = 0;
    let text = "";
    for (;;) {
      const {value, done} = await reader.read();
      if (done) break;
      size += value.byteLength;
      if (size > 512 * 1024) {
        await reader.cancel();
        throw new ProtocolError("FRAME_TOO_LARGE");
      }
      text += decoder.decode(value, {stream: true});
    }
    let message;
    try { message = JSON.parse(text + decoder.decode()); }
    catch { throw new ProtocolError(response.ok ? "INVALID_RESPONSE" : "HTTP_ERROR"); }
    if (!message || typeof message !== "object" || Array.isArray(message)) {
      throw new ProtocolError(response.ok ? "INVALID_RESPONSE" : "HTTP_ERROR");
    }
    if (!response.ok || message.type === "error") throw new ProtocolError(message.error?.code ?? "HTTP_ERROR", message.error?.reason);
    return message;
  }

  #agentPath(path) {
    const host = this.#endpoint.hostname;
    if (this.#endpoint.protocol !== "https:" && host !== "localhost" && host !== "[::1]" && !/^127\.\d+\.\d+\.\d+$/.test(host)) {
      throw new ProtocolError("INVALID_ENDPOINT");
    }
    return "/v1/agent/" + path;
  }

  async capabilities(signal) {
    return this.#request(this.#agentPath("capabilities"), "GET", undefined, signal);
  }

  async callTool(name, args, signal) {
    if (!/^relaydb_v1_[a-z0-9_]{1,90}$/.test(name) || !args || typeof args !== "object" || Array.isArray(args)) {
      throw new ProtocolError("INVALID_ARGUMENTS");
    }
    return this.post(this.#agentPath("tools/" + name), args, signal);
  }

  async search(collection, request, signal) {
    const command = {op: "search", collection, request};
    const budget = request.timeout_ms ?? 60000;
    if (request.op === "rebuild" && Number.isInteger(budget) && budget >= 1 && budget <= 300000) {
      const message = await this.#request("/v1/command", "POST", {version, request_id: "request", command},
        signal, Math.max(16000, budget + 2000));
      return message.result;
    }
    return this.command(command, signal);
  }

  graphRag(collection, request, signal) {
    return this.command({op: "graph_rag", collection, request}, signal);
  }

  persistentMemory(collection, request, {scope = "private", signal} = {}) {
    const command = {op: "persistent_memory", collection, scope, request};
    if (request.op === "reindex_embedding") {
      return this.#request("/v1/command", "POST", {version, request_id: "request", command},
        signal, 62000).then(message => message.result);
    }
    return this.command(command, signal);
  }

  queryDocuments(collection, query, signal) {
    return this.command({op: "query_documents", collection, query}, signal);
  }

  graphQuery(collection, query, signal) {
    return this.command({op: "graph_query", collection, query}, signal);
  }

  graphMemoryContext(query, signal) {
    return this.command({op: "graph_memory_context", query}, signal);
  }

  intelligentContext(query, signal) {
    return this.command({op: "intelligent_context", query}, signal);
  }

  graphTransact(collection, mutations, {idempotencyKey, priority = "realtime", signal} = {}) {
    return this.command({op: "graph_transact", collection, mutations, idempotency_key: idempotencyKey, priority}, signal);
  }

  async command(command, signal) {
    return (await this.post("/v1/command", { version, request_id: "request", command }, signal)).result;
  }

  async connect({ signal } = {}) {
    const {ticket} = await this.post("/v1/ws-ticket", {}, signal);
    const endpoint = new URL("/v1/ws", this.#endpoint);
    endpoint.protocol = endpoint.protocol === "https:" ? "wss:" : "ws:";
    const socket = new WebSocket(endpoint, ["relaydb.v1", `ticket.${ticket}`]);
    const wire = mailbox(socket, () => socket.close(), signal);
    try {
      await nextEvent(socket, "open");
      if (socket.protocol !== "relaydb.v1") throw new Error("invalid RelayDB subprotocol");
      return wire;
    } catch (error) { wire.close(); throw error; }
  }

  async connectWebRtc({ iceServers = [], ephemeral = false, signal } = {}) {
    if (typeof RTCPeerConnection !== "function") throw new Error("runtime lacks RTCPeerConnection");
    const peer = new RTCPeerConnection({ iceServers });
    const channel = peer.createDataChannel(
      ephemeral ? "relaydb.ephemeral.v1" : "relaydb.v1",
      ephemeral ? {ordered: false, maxRetransmits: 0} : {ordered: true},
    );
    const wire = mailbox(channel, () => peer.close(), signal);
    try {
      await peer.setLocalDescription(await peer.createOffer());
      await iceGather(peer);
      const {sdp} = await this.post("/v1/rtc/offer", {sdp: peer.localDescription.sdp}, signal);
      const opened = nextEvent(channel, "open");
      try {
        await peer.setRemoteDescription({type: "answer", sdp});
        await opened;
      } catch (error) {
        void opened.catch(() => {});
        throw error;
      }
      return wire;
    } catch (error) { wire.close(); throw error; }
  }

  /** The handler is the acknowledgement boundary. Writes are never retried here. */
  async subscribe({ after, filter = {}, retries = 4, signal, transport } = {}, handler) {
    let cursor = after ?? await this.command({op: "event_head"}, signal);
    let failures = 0;
    while (!signal?.aborted) {
      let wire;
      let heartbeat;
      try {
        wire = transport ? await transport() : await this.connect({signal});
        wire.send({op: "subscribe", after: cursor, filter}, "subscribe");
        if (transport) {
          heartbeat = setInterval(() => {
            try { wire.send({op: "event_head"}, "heartbeat"); } catch { wire.close(); }
          }, 15000);
        }
        while (!signal?.aborted) {
          const message = await wire.recv();
          if (message.type === "error" || message.type === "subscription_error") {
            throw new ProtocolError(message.error.code, message.error.reason);
          }
          if (message.type === "events") {
            try { await handler(message.page); }
            catch (error) { return Promise.reject(error); }
            cursor = message.page.cursor;
            failures = 0;
          }
        }
      } catch (error) {
        if (signal?.aborted) break;
        if (error instanceof ProtocolError || failures >= retries) throw error;
        failures += 1;
        await wait(Math.min(100 * 2 ** (failures - 1), 2000));
      } finally {
        if (heartbeat) clearInterval(heartbeat);
        wire?.close();
      }
    }
    return cursor;
  }
}
