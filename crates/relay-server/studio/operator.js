"use strict";

const get = (id) => document.getElementById(id);
let session;
let operation;
let scope;
let nextAfter;
let revocation;
let poll;

function status(message, failed = false) {
  get("status").textContent = message;
  get("status").toggleAttribute("data-error", failed);
}

async function request(current, path, signal, args) {
  const headers = {authorization: "Bearer " + current.key};
  if (args !== undefined) headers["content-type"] = "application/json";
  const response = await fetch("/v1/operator/" + path, {
    method: args === undefined ? "GET" : "POST",
    headers,
    body: args === undefined ? undefined : JSON.stringify(args),
    cache: "no-store",
    credentials: "omit",
    redirect: "error",
    signal,
  });
  const result = await response.json();
  if (!response.ok) {
    if (response.status === 401 && session === current) {
      disconnect();
      status("Operator key was rejected.", true);
    }
    throw new Error(result.error?.code || "HTTP_ERROR");
  }
  if (signal.aborted || session !== current) throw new DOMException("Disconnected", "AbortError");
  return result;
}

async function run(callback) {
  if (!session || operation) return;
  const active = new AbortController();
  const current = session;
  operation = active;
  status("Request in progress…");
  try {
    const signal = AbortSignal.any([active.signal, AbortSignal.timeout(12_000)]);
    await callback((path, args) => request(current, path, signal, args));
    if (operation === active) status("");
  } catch (error) {
    if (!active.signal.aborted && (operation === active || !session)) status(error.message, true);
  } finally {
    if (operation === active) operation = undefined;
  }
}

function row(values) {
  const result = document.createElement("tr");
  for (const value of values) {
    const cell = document.createElement("td");
    if (value instanceof HTMLElement) cell.append(value);
    else cell.textContent = value;
    result.append(cell);
  }
  return result;
}

function metrics(data) {
  get("uptime").textContent = data.uptime_seconds + " s";
  get("samples").textContent = data.event_delivery.samples;
  const p95 = data.event_delivery.p95_us;
  get("delivery").textContent = p95 === null ? "No samples" : p95 + " µs";
  const queues = new Map(data.write_queues);
  const rows = data.shards.map(([id, state, leases]) => {
    const queue = queues.get(id);
    const depth = queue ? queue.realtime_depth + queue.bulk_depth + queue.voice_depth : "–";
    return row([id, state, leases, depth, queue?.rejected ?? "–"]);
  });
  get("shards").replaceChildren(...rows);
}

function enteredScope() {
  return {tenant: get("tenant-name").value.trim(), partition: get("partition-name").value.trim()};
}

function date(value) {
  return value === null ? "No expiry" : new Date(value * 1000).toLocaleString();
}

function credentialState(item) {
  if (item.revoked_at !== null) return "Revoked";
  return item.expires_at !== null && item.expires_at * 1000 <= Date.now() ? "Expired" : "Active";
}

async function listCredentials(api, target, after = null) {
  const page = await api("credentials/list", {...target, after, limit: 20});
  scope = target;
  nextAfter = page.next_after;
  get("credential-scope").textContent = page.credentials.length
    ? target.tenant + " / " + target.partition
    : "No credentials for this partition.";
  get("credentials").replaceChildren(...page.credentials.map((item) => {
    const state = credentialState(item);
    const action = document.createElement("button");
    action.textContent = "Revoke";
    action.type = "button";
    action.setAttribute("aria-label", "Revoke " + item.id);
    action.onclick = () => {
      revocation = item.id;
      get("revoke-target").textContent = "Revoke credential " + item.id + " from " + target.tenant + " / " + target.partition;
      get("confirm-id").value = "";
      get("revoke").hidden = false;
      get("confirm-id").focus();
    };
    return row([item.id, item.role.replaceAll("_", " "), item.collection ?? "All collections",
      date(item.expires_at), state, state === "Revoked" ? "–" : action]);
  }));
  get("next-credentials").hidden = nextAfter === null;
  get("credential-results").hidden = !page.credentials.length;
}

function clearIssuedKey() {
  get("issued").hidden = true;
  get("issued-key").value = "";
  get("issued-key").type = "password";
  get("issued-summary").textContent = "";
  get("reveal-key").setAttribute("aria-pressed", "false");
  get("reveal-key").textContent = "Show key";
}

function cancelRevoke() {
  get("revoke").hidden = true;
  revocation = undefined;
  get("confirm-id").value = "";
  get("revoke-target").textContent = "";
}

function disconnect() {
  operation?.abort();
  clearTimeout(poll);
  operation = session = scope = nextAfter = undefined;
  get("connect-panel").hidden = false;
  get("operator").hidden = true;
  get("disconnect").hidden = true;
  get("next-credentials").hidden = true;
  get("credential-results").hidden = true;
  get("operator-key").value = "";
  get("credentials").replaceChildren();
  get("shards").replaceChildren();
  get("archives").replaceChildren();
  get("credential-search").reset();
  get("issue").reset();
  get("issue-panel").open = false;
  get("backup").reset();
  get("backup-status").textContent = "";
  get("backup-inventory-note").hidden = true;
  get("backup-inventory-note").textContent = "";
  get("credential-scope").textContent = "";
  cancelRevoke();
  clearIssuedKey();
  status("");
}

function schedulePoll() {
  clearTimeout(poll);
  poll = setTimeout(() => operation ? schedulePoll() : run(refreshBackups), 1500);
}

async function refreshBackups(api) {
  const data = await api("backups");
  const running = data.latest?.state === "creating";
  get("backup").hidden = !data.enabled;
  get("backup").querySelector("button").disabled = running;
  get("backup-results").hidden = !data.archives.length;
  get("archives").replaceChildren(...data.archives.map((archive) => row([archive.id, archive.state])));
  const inventoryNote = get("backup-inventory-note");
  inventoryNote.hidden = !data.truncated;
  inventoryNote.textContent = data.scan_truncated
    ? "This is a partial inventory. Some archives may be outside the directory scan."
    : data.truncated ? "Showing the " + data.archives.length + " most recent archives." : "";
  if (data.latest) {
    const detail = data.latest.error ? " · " + data.latest.error : "";
    get("backup-status").textContent = data.latest.id + " · " + data.latest.state + detail;
  } else {
    get("backup-status").textContent = data.enabled ? "" : "Backup creation is disabled for this listener.";
  }
  if (running) schedulePoll();
  else clearTimeout(poll);
}

get("connect").onsubmit = (event) => {
  event.preventDefault();
  const key = get("operator-key").value.trim();
  get("operator-key").value = "";
  session = {key};
  run(async (api) => {
    metrics(await api("metrics"));
    get("connect-panel").hidden = true;
    get("operator").hidden = false;
    get("disconnect").hidden = false;
    await refreshBackups(api);
  });
};
get("disconnect").onclick = () => {
  disconnect();
  get("operator-key").focus();
};
window.addEventListener("pagehide", disconnect);

get("refresh-metrics").onclick = () => run(async (api) => metrics(await api("metrics")));
get("refresh-backups").onclick = () => run(refreshBackups);
get("credential-search").onsubmit = (event) => {
  event.preventDefault();
  cancelRevoke();
  run((api) => listCredentials(api, enteredScope()));
};
get("next-credentials").onclick = () => {
  cancelRevoke();
  run((api) => listCredentials(api, scope, nextAfter));
};

get("issue").onsubmit = (event) => {
  event.preventDefault();
  const confirm = get("confirm-issue").checked;
  get("confirm-issue").checked = false;
  if (!get("credential-search").reportValidity() || !confirm) return;
  clearIssuedKey();
  const target = enteredScope();
  const payload = {
    ...target,
    role: get("role").value,
    collection: get("collection").value.trim() || null,
    ttl_seconds: Number(get("ttl").value) * 3600,
    confirm,
  };
  run(async (api) => {
    const created = await api("credentials/issue", payload);
    get("issued-key").value = created.api_key;
    get("issued-summary").textContent = created.id + " · Expires " + date(created.expires_at);
    get("issued").hidden = false;
    await listCredentials(api, target);
  });
};
get("clear-key").onclick = clearIssuedKey;
get("reveal-key").onclick = () => {
  const show = get("issued-key").type === "password";
  get("issued-key").type = show ? "text" : "password";
  get("reveal-key").setAttribute("aria-pressed", String(show));
  get("reveal-key").textContent = show ? "Hide key" : "Show key";
};
get("cancel-revoke").onclick = cancelRevoke;
get("revoke").onsubmit = (event) => {
  event.preventDefault();
  const id = revocation;
  const confirm = get("confirm-id").value.trim();
  run(async (api) => {
    await api("credentials/revoke", {id, confirm});
    if (get("issued-summary").textContent.startsWith(id + " ·")) clearIssuedKey();
    cancelRevoke();
    await listCredentials(api, scope);
  });
};

get("backup").onsubmit = (event) => {
  event.preventDefault();
  const confirm = get("confirm-backup").checked;
  get("confirm-backup").checked = false;
  run(async (api) => {
    const started = await api("backups", {confirm});
    get("backup").querySelector("button").disabled = true;
    get("backup-status").textContent = started.id + " · " + started.state;
    schedulePoll();
  });
};
