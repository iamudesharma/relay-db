import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { createContext, runInContext } from 'node:vm';

const sockets = [];
const timers = [];
const makeNode = () => ({
  textContent: '', dataset: {}, value: 'local_models', addEventListener() {},
  setAttribute() {},
});
const nodes = new Map();
class Socket {
  static OPEN = 1;
  constructor(url) {
    this.url = url;
    this.sent = [];
    this.readyState = Socket.OPEN;
    sockets.push(this);
  }
  send(text) { this.sent.push(JSON.parse(text)); }
  close() { this.readyState = 3; }
}
const host = '127.0.0.1:8080';
const window = {
  location: { search: '?diagnostics=1&resume=1', host, href: `http://${host}/call` },
  addEventListener() {},
};
let ticks = 0;
const view = createContext({
  URL, URLSearchParams, WebSocket: Socket, window,
  document: { body: {dataset: {}}, getElementById: id => {
    if (!nodes.has(id)) nodes.set(id, makeNode());
    return nodes.get(id);
  } },
  performance: { now: () => ticks++ },
  ArrayBuffer, DataView, Float32Array, Date,
  setTimeout: (fn, delay) => { timers.push({fn, delay}); return timers.length; },
  clearTimeout() {}, cancelAnimationFrame() {}, requestAnimationFrame: () => 0,
});
runInContext(readFileSync(process.argv[2], 'utf8'), view);

const buffers = [];
view.audioCtx = {
  currentTime: 1,
  createBuffer: (_, length) => ({
    length, duration: length / 24000, getChannelData: () => new Float32Array(length),
  }),
  createBufferSource: () => {
    const source = {
      connect() {}, disconnect() {}, start(at) { this.at = at; }, stop() {},
    };
    buffers.push(source);
    return source;
  },
};
runInContext(`
  call = {
    provider: 'local_models', context: audioCtx, ready: true,
    response: {generation: 1, id: 'fixture-response'},
    sources: new Map(), playAt: 0, resumeToken: 'fixture-signed-token',
    analyser: {getFloatTimeDomainData() {}}, outputSamples: [0],
  };
  attachSocket(call, 'ws://127.0.0.1:8080/v1/ws?ticket=fixture-ticket');
  const frame = new ArrayBuffer(20 + 24000);
  new DataView(frame).setBigUint64(12, 1n);
  playAudio(call, frame);
`, view);
assert.equal(buffers[0].at, 1.018);
assert.equal(sockets[0].sent.length, 0);
buffers[0].onended();
assert.deepEqual(sockets[0].sent, [{
  type: 'playback.ack', generation: 1, response_id: 'fixture-response', played_ms: 500,
}]);
runInContext('playAudio(call, frame)', view);
sockets[0].onclose({ code: 1006 });
const reconnect = timers.find(item => item.delay === 300);
assert.ok(reconnect);
reconnect.fn();
assert.equal(sockets[1].url.searchParams.get('ticket'), null);
assert.equal(sockets[1].url.searchParams.get('resume'), 'fixture-signed-token');
sockets[0].onmessage({data: '{"type":"session.ready"}'});
assert.equal(runInContext('call.ready', view), false);
buffers[1].onended();
assert.equal(sockets[0].sent.length, 1);
sockets[1].onopen();
assert.equal(sockets[1].sent[0].resume_token, 'fixture-signed-token');
sockets[1].onmessage({data: '{"type":"session.ready"}'});
assert.equal(runInContext('call.ready', view), true);

const stages = window.voiceDuplexPlaybackTimeline();
for (const expected of ['first_delivered_pcm', 'first_playback_scheduled',
  'consumed_cursor_ack', 'socket_closed', 'reconnect_socket_open', 'ready_after_reconnect']) {
  assert.ok(stages.some(row => row.stage === expected), expected);
}
assert.doesNotMatch(JSON.stringify(stages), /fixture-response|fixture-ticket|fixture-signed-token/);
runInContext('for (let i = 0; i < 200; i++) playbackMark("bounded");', view);
assert.equal(window.voiceDuplexPlaybackTimeline().length, 128);
console.log('Playback schedule/cursor isolation, bounded telemetry, and signed reconnect fixture passed');
