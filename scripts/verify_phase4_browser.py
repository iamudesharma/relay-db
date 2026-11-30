"""Run the browser SDK against loopback WebSocket and browser-native WebRTC."""

import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
from queue import Queue
import select
import signal
import subprocess
from tempfile import TemporaryDirectory
from threading import Thread

ROOT = Path(__file__).resolve().parent.parent

HTML = b"""<!doctype html><meta charset="utf-8"><script type="module" src="/probe.js"></script>"""
PROBE = """
import {RelayClient} from "/sdk.js";
try {
  const {endpoint, credential} = await (await fetch("/dart-config")).json();
  const client = new RelayClient(endpoint, credential);
  const ws = await client.connect();
  ws.send({op: "event_head"});
  if ((await ws.recv()).type !== "response") throw new Error("websocket");
  ws.close();
  const rtc = await client.connectWebRtc();
  rtc.send({op: "event_head"});
  if ((await rtc.recv()).type !== "response") throw new Error("reliable");
  const ephemeral = await client.connectWebRtc({ephemeral: true});
  ephemeral.send({op: "ephemeral_set", key: "browser-peer", value: "online", ttl_ms: 2000});
  if ((await ephemeral.recv()).result?.value !== "online") throw new Error("ephemeral");
  rtc.close();
  ephemeral.close();
  await fetch("/report", {method:"POST", body:"javascript-ok"});
} catch (error) {
  await fetch("/report", {method:"POST", body:`javascript-error: ${error.message}`});
}
"""


def verify(binary, chrome, dart_js):
    with TemporaryDirectory(prefix="relaydb-browser-") as directory:
        cli = [str(binary), "--data-dir", directory]
        subprocess.run([*cli, "init"], check=True, capture_output=True)
        credential = json.loads(subprocess.check_output([*cli, "tenant-create", "browser"]))["api_key"]
        completed = Queue()

        class Site(BaseHTTPRequestHandler):
            def do_GET(self):
                routes = {
                    "/": ("text/html", HTML),
                    "/probe.js": ("text/javascript", PROBE.encode()),
                    "/sdk.js": ("text/javascript", (ROOT / "sdks/javascript/index.js").read_bytes()),
                    "/dart-config": ("application/json", config),
                }
                if dart_js:
                    routes["/dart"] = ("text/html", b'<!doctype html><script defer src="/dart.js"></script>')
                    routes["/dart.js"] = ("text/javascript", dart_js.read_bytes())
                if self.path not in routes:
                    self.send_error(404)
                    return
                mime, data = routes[self.path]
                self.send_response(200)
                self.send_header("Content-Type", mime)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def do_POST(self):
                if self.path != "/report":
                    self.send_error(404)
                    return
                data = self.rfile.read(min(int(self.headers["Content-Length"]), 1024))
                self.send_response(204)
                self.end_headers()
                completed.put(data.decode())

            def log_message(self, *_):
                pass

        site = ThreadingHTTPServer(("127.0.0.1", 0), Site)
        origin = f"http://127.0.0.1:{site.server_port}"
        runner = Thread(target=site.serve_forever, daemon=True)
        with subprocess.Popen(
            [*cli, "serve", "--listen", "127.0.0.1:0", "--browser-origin", origin, "--webrtc", "--rtc-lan"],
            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True,
        ) as server:
            try:
                assert select.select([server.stderr], [], [], 15)[0], "RelayDB did not start"
                address = server.stderr.readline().split()[-1]
                config = json.dumps({"endpoint": f"http://{address}", "credential": credential}).encode()
                runner.start()
                for path, result in [("/", "javascript-ok"), *(([("/dart", "dart-ok")]) if dart_js else [])]:
                    with subprocess.Popen(
                        [str(chrome), "--headless=new", "--disable-gpu", "--no-first-run",
                         "--disable-background-networking", "--disable-features=WebRtcHideLocalIpsWithMdns",
                         f"--user-data-dir={directory}/chrome", f"{origin}{path}"],
                        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                    ) as browser:
                        try:
                            report = completed.get(timeout=25)
                            assert report == result, report
                            print(f"{result}: browser interoperability verified")
                        finally:
                            browser.terminate()
                            browser.wait(timeout=8)
            finally:
                if runner.is_alive():
                    site.shutdown()
                    runner.join(timeout=4)
                site.server_close()
                server.send_signal(signal.SIGINT)
                assert server.wait(timeout=12) == 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--relaydb", required=True, type=Path)
    parser.add_argument("--chrome", required=True, type=Path)
    parser.add_argument("--dart-js", type=Path)
    arguments = parser.parse_args()
    verify(arguments.relaydb.resolve(), arguments.chrome.resolve(), arguments.dart_js)
