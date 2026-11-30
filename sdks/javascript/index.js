const version = 1;
const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

export class ProtocolError extends Error {
  constructor(code) {
    super(code);
    this.name = "ProtocolError";
    this.code = code;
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
    const response = await fetch(new URL(path, this.#endpoint), {
      method: "POST", redirect: "error", signal: signal ? AbortSignal.any([signal, AbortSignal.timeout(16000)]) : AbortSignal.timeout(16000),
      headers: { authorization: `Bearer ${this.#credential}`, "content-type": "application/json" },
      body: JSON.stringify(body),
    });
    const message = await response.json();
    if (!response.ok || message.type === "error") throw new ProtocolError(message.error?.code ?? "HTTP_ERROR");
    return message;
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
            throw new ProtocolError(message.error.code);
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
