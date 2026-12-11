import { readFile } from 'node:fs/promises';
import { createHash } from 'node:crypto';
import { setTimeout as wait } from 'node:timers/promises';

const [, inputPath, , sessionCount] = process.argv.slice(2);
const slots = Number(sessionCount);
if (![1, 2, 4].includes(slots)) throw Error('Expected a one-, two-, or four-session fixture');
const audio = await readFile(inputPath);
const origin = process.env.VOICE_BENCH_URL;
const silence = Buffer.alloc(640);
const screenSeconds = Number(process.env.VOICE_BENCH_SCREEN_SECONDS ?? 0);
if (![0, 30, 300].includes(screenSeconds)) throw Error('Unexpected screen duration');

function pending() {
  let resolve;
  let reject;
  const event = new Promise((ok, fail) => { resolve = ok; reject = fail; });
  // A transport failure can occur before the next stage attaches its waiter.
  event.catch(() => {});
  return { event, resolve, reject };
}

async function session(trial) {
  const entered = performance.now();
  const response = await fetch(new URL('/v1/sessions', origin), {
    method: 'POST',
    headers: {
      authorization: `Bearer ${process.env.VOICE_DUPLEX_API_KEY}`,
      'content-type': 'application/json',
    },
    body: JSON.stringify({
      provider: 'local_models', model: 'local', turn_detection: 'server_vad',
      audio: { input_sample_rate: 16_000, output_sample_rate: 24_000, channels: 1 },
    }),
    signal: AbortSignal.timeout(10_000),
  });
  if (!response.ok) {
    const problem = await response.json();
    throw Error(`session creation HTTP ${response.status}: ${problem.error}`);
  }
  const created = await response.json();
  const socket = new WebSocket(new URL(created.websocket_url, origin));
  socket.binaryType = 'arraybuffer';
  const ready = pending();
  const closed = pending();
  const trace = createHash('sha256').update('voice-readiness-v1:' + created.session_id).digest('hex').slice(0, 16);
  let readyAt;
  let closeCode;
  let closeReason;
  let current;
  let sequence = 0;
  let failed;
  const watchdog = setTimeout(() => fail(Error('session timed out')), (screenSeconds + 60) * 1000);
  function fail(error) {
    failed ??= error;
    ready.reject(error);
    current?.done.reject(error);
    closed.reject(error);
    socket.close();
  }
  socket.onerror = () => fail(Error('WebSocket transport error'));
  socket.onclose = ({ code, reason }) => {
    closeCode = code;
    closeReason = boundedReason(reason);
    if (code !== 1000 || current) fail(Error(`WebSocket close ${code}`));
    closed.resolve();
  };
  socket.onopen = () => socket.send(JSON.stringify({ type: 'session.start', protocol_version: 2 }));
  socket.onmessage = ({ data }) => {
    const time = performance.now();
    if (typeof data !== 'string') {
      if (current) {
        current.firstPcm ??= time;
        current.output += data.byteLength - 20;
      }
      return;
    }
    const event = JSON.parse(data);
    if (['session.created', 'session.ready'].includes(event.type) && event.session_id !== created.session_id) {
      fail(Error('session IDs diverged on the WebSocket'));
    } else if (event.type === 'session.ready') {
      ready.resolve(time);
    } else if (event.type === 'error') {
      fail(Error(`${event.code}: ${boundedReason(event.message)}`));
    } else if (current && event.type === 'input_audio.stopped') {
      current.end = time;
    } else if (current && event.type === 'transcript.delta' && event.role === 'user' && event.final_chunk) {
      current.hasTranscript ||= /\byellow lamps\b/i.test(event.text);
    } else if (current && event.type === 'response.done' && event.status === 'completed') {
      current.done.resolve(time);
    }
  };

  function send(payload) {
    if (failed) throw failed;
    const header = Buffer.alloc(20);
    header.writeUInt32BE(sequence++);
    header.writeBigUInt64BE(BigInt(Date.now()), 4);
    socket.send(Buffer.concat([header, payload]));
  }

  const turns = [];
  try {
    readyAt = await ready.event;
    const endOfScreen = readyAt + screenSeconds * 1000;
    for (let turn = 0; screenSeconds ? performance.now() < endOfScreen : turn < 2; turn++) {
      const began = performance.now();
      current = { done: pending(), output: 0, hasTranscript: false };
      for (let offset = 0; offset < audio.length; offset += 640) {
        await wait(Math.max(0, began + offset / 32 - performance.now()));
        send(audio.subarray(offset, offset + 640));
      }
      for (let frame = 0; frame < 30 && current.end === undefined; frame++) {
        await wait(20);
        send(silence);
      }
      const ended = await current.done.event;
      const { output, firstPcm, end, hasTranscript } = current;
      if (!(end <= firstPcm && firstPcm <= ended && output > 0 && hasTranscript)) {
        throw Error('turn lacked ordered PCM, endpoint or its expected synthetic transcript');
      }
      turns.push({
        endpoint_ms: Math.round(end - began),
        first_pcm_ms: Math.round(firstPcm - end),
        response_ms: Math.round(ended - end),
        output_bytes: output,
      });
      current = undefined;
    }
    socket.send(JSON.stringify({ type: 'session.end' }));
    await closed.event;
    return {
      trial, outcome: 'ok', ready_ms: Math.round(readyAt - entered), turns,
      ...(screenSeconds ? {
        active_ms: Math.round(performance.now() - readyAt),
        trace,
      } : {}),
    };
  } catch (error) {
    return {
      trial, outcome: 'failed', error: error.message, trace, close_code: closeCode,
      close_reason: closeReason, turns, ready_ms: readyAt && Math.round(readyAt - entered),
      partial_turn: current && { endpoint_seen: Boolean(current.end), output_bytes: current.output },
    };
  } finally {
    clearTimeout(watchdog);
    socket.close();
  }
}

function boundedReason(value) {
  return ['client output queue is full', 'client output writer is closed', 'connection closed']
    .find(reason => typeof value === 'string' && value.includes(reason)) ?? 'unclassified';
}

const results = await Promise.allSettled(Array.from({length: slots}, (_, i) => session(i + 1)));
for (const [index, result] of results.entries()) {
  if (result.status === 'fulfilled' && result.value.outcome === 'ok') {
    console.log(JSON.stringify({
      outcome: 'ok',
      first_audible_after_input_ms: result.value.turns[0].first_pcm_ms,
      ...result.value,
    }));
  } else {
    process.exitCode = 1;
    console.log(JSON.stringify(result.status === 'fulfilled' ? result.value : {
      trial: index + 1, outcome: 'failed', error: result.reason.message,
    }));
  }
}
