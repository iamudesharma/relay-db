// Accept the single-use ticket from stdin and keep it out of diagnostics.
import { readFileSync } from 'node:fs';

const ticket = JSON.parse(readFileSync(0, 'utf8'));
const url = new URL(ticket.websocket_url, ticket.origin);
if (!['ws:', 'http:'].includes(url.protocol) || url.hostname !== '127.0.0.1' ||
    url.port !== new URL(ticket.origin).port) throw Error('unexpected beta WebSocket origin');
const socket = new WebSocket(url);
let ready = false;
let timer;
try {
  await new Promise((resolve, reject) => {
    timer = setTimeout(() => reject(Error('beta session readiness timed out')), 20_000);
    socket.onopen = () => socket.send(JSON.stringify({ type: 'session.start', protocol_version: 2 }));
    socket.onerror = () => reject(Error('beta session transport failed'));
    socket.onclose = ({ code }) => {
      if (ready && code === 1000) resolve();
      else reject(Error('beta session closed before successful termination'));
    };
    socket.onmessage = ({ data }) => {
      if (typeof data !== 'string') return;
      const event = JSON.parse(data);
      if (event.type === 'error') reject(Error('beta session failed'));
      if (event.type === 'session.ready') {
        if (event.session_id !== ticket.session_id) {
          reject(Error('beta session identity did not match'));
          return;
        }
        ready = true;
        socket.send(JSON.stringify({ type: 'session.end' }));
      }
    };
  });
  console.log(JSON.stringify({ session_ready: true, session_closed: true }));
} finally {
  clearTimeout(timer);
  socket.close();
}
