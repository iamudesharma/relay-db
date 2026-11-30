import {randomUUID} from "node:crypto";
import {RelayClient} from "../sdks/javascript/index.js";

const client = new RelayClient(process.env.RELAYDB_ENDPOINT, process.env.RELAYDB_API_KEY);
const timeout = AbortSignal.timeout(10000);
const session = await client.command({
  op: "voice_open", session_id: randomUUID(), conversation_id: "demo", ttl_seconds: 60,
}, timeout);
const {data: owner} = await client.command({
  op: "voice_manage", request: {action: "acquire", fence: session.fence, ttl_seconds: 30},
}, timeout);
const listener = await client.connect({signal: timeout});
try {
  listener.send({op: "voice_frames", fence: owner.fence}, "frames");
  if ((await listener.recv()).type !== "response") throw new Error("media subscription rejected");
  listener.send({op: "voice_watch", fence: owner.fence}, "interrupt");
  if ((await listener.recv()).type !== "response") throw new Error("cancellation watch rejected");

  // Replace this small scripted source with an ASR or TTS adapter. Await
  // admission for each frame to keep the provider's outbound work bounded.
  const source = [{kind: "transcript", text: "hello"}, {kind: "token", text: "hi"}];
  for (const [sequence, data] of source.entries()) {
    await client.command({op: "voice_frame_publish", lease: owner.token,
      frame: {fence: owner.fence, sequence, data}}, timeout);
    const received = await listener.recv();
    if (received.type !== "voice_frame" || received.frame.sequence !== sequence) {
      throw new Error("unexpected voice frame");
    }
    console.log(`Received ${received.frame.data.kind} frame ${sequence}`);
  }

  await client.command({op: "voice_interrupt", request_id: "barge-in", fence: owner.fence}, timeout);
  while ((await listener.recv()).type !== "voice_cancelled") {}
  console.log("Verified provider cancellation boundary");
} finally {
  listener.close();
}
