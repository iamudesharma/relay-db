"use strict";

const el = (id) => document.getElementById(id);
const format = (value) => JSON.stringify(value, null, 2);
const writeLabel = el("write-confirm");
let credential;
let capability;
let selected;
let nextCursor;
let controller;

function status(message, isError = false) {
  el("status").textContent = message;
  el("status").toggleAttribute("data-error", isError);
}

async function api(path, args, signal) {
  const headers = {authorization: "Bearer " + credential};
  if (args !== undefined) headers["content-type"] = "application/json";
  const response = await fetch("/v1/agent/" + path, {
    method: args === undefined ? "GET" : "POST",
    headers,
    body: args === undefined ? undefined : JSON.stringify(args),
    credentials: "omit",
    cache: "no-store",
    redirect: "error",
    signal,
  });
  const payload = await response.json();
  if (!response.ok) throw new Error(payload.error?.code || "HTTP_ERROR");
  return payload;
}

async function action(operation) {
  controller?.abort();
  const own = new AbortController();
  controller = own;
  status("Request in progress…");
  try {
    await operation(AbortSignal.any([own.signal, AbortSignal.timeout(12_000)]));
    if (controller === own) status("");
  } catch (error) {
    if (controller === own) status(error.message, true);
  }
}

function select(tool) {
  selected = tool;
  nextCursor = undefined;
  el("next").hidden = true;
  for (const button of el("tools").querySelectorAll("button")) {
    button.setAttribute("aria-pressed", String(button.dataset.tool === tool.name));
  }
  el("tool-title").textContent = tool.name.replace("relaydb_v1_", "").replaceAll("_", " ");
  el("description").textContent = tool.description;
  el("schema").textContent = format(tool.inputSchema);
  writeLabel.hidden = tool.readOnly !== false;
  el("allow-write").checked = false;
  el("args").value = format(Object.fromEntries((tool.inputSchema.required || []).map((key) => [key, null])));
  el("tool-form").hidden = false;
}

async function discover(signal) {
  capability = await api("capabilities", undefined, signal);
  selected = nextCursor = undefined;
  el("tool-title").textContent = "Discover capabilities";
  el("description").textContent = "";
  el("schema").textContent = "";
  el("tenant").textContent = capability.tenant;
  el("project").textContent = capability.project;
  el("identity").textContent = `${capability.backend} · ${capability.agent_id}`;
  el("tools").replaceChildren();
  el("relationships").hidden = true;
  el("result").textContent = format(capability);
  el("tool-form").hidden = true;
  el("connect-panel").hidden = true;
  el("disconnect").hidden = false;
  el("workspace").hidden = false;
  for (const tool of capability.tools) {
    const button = document.createElement("button");
    button.type = "button";
    button.dataset.tool = tool.name;
    button.textContent = tool.name.replace("relaydb_v1_", "").replaceAll("_", " ");
    button.setAttribute("aria-pressed", "false");
    button.onclick = () => select(tool);
    el("tools").append(button);
  }
}

function graphRelationships(payload) {
  const list = el("relationships");
  list.replaceChildren();
  const result = payload.result;
  // Extract bounded graph paths and edges from the structured response.
  const pending = [result];
  let visited = 0;
  while (pending.length && visited++ < 500 && list.children.length < 32) {
    const value = pending.pop();
    if (!value || typeof value !== "object") continue;
    if (typeof value.from === "string" && typeof value.to === "string" && typeof value.relationship === "string") {
      const edge = document.createElement("li");
      for (const [label, css] of [[value.from, "node"], [value.relationship, "edge"], [value.to, "node"]]) {
        const part = document.createElement("span");
        part.className = css;
        part.textContent = label;
        edge.append(part);
      }
      list.append(edge);
    } else {
      for (const child of Object.values(value)) pending.push(child);
    }
  }
  list.hidden = list.children.length === 0;
}

function runTool(args, tool) {
  return action(async (signal) => {
    const payload = await api("tools/" + tool.name, args, signal);
    if (selected !== tool) return;
    el("result").textContent = format(payload);
    if (tool.name.startsWith("relaydb_v1_graph_") || tool.name === "relaydb_v1_context") {
      graphRelationships(payload);
    } else {
      el("relationships").hidden = true;
    }
    const properties = tool.inputSchema.properties || {};
    const cursorKey = ["after", "after_id", "before_recorded_at"].find((key) => key in properties);
    nextCursor = payload.next_cursor != null && cursorKey ? {...args, [cursorKey]: payload.next_cursor} : undefined;
    el("next").hidden = !nextCursor;
  });
}

el("connect").addEventListener("submit", (event) => {
  event.preventDefault();
  credential = el("credential").value.trim();
  el("credential").value = "";
  action(discover);
});

el("refresh").onclick = () => action(discover);
el("disconnect").onclick = () => {
  controller?.abort();
  controller = credential = capability = selected = nextCursor = undefined;
  for (const id of ["result", "tenant", "project", "identity", "tool-title", "description", "schema"]) {
    el(id).textContent = "";
  }
  el("args").value = "";
  el("tools").replaceChildren();
  el("relationships").replaceChildren();
  el("workspace").hidden = true;
  el("disconnect").hidden = true;
  el("connect-panel").hidden = false;
  status("");
  el("credential").focus();
};

el("tool-form").addEventListener("submit", (event) => {
  event.preventDefault();
  if (!writeLabel.hidden && !el("allow-write").checked) {
    status("Confirm the write before running this tool.", true);
    return;
  }
  el("allow-write").checked = false;
  let args;
  try {
    args = JSON.parse(el("args").value);
    if (!args || typeof args !== "object" || Array.isArray(args)) throw new Error();
  } catch {
    status("Enter a JSON object.", true);
    return;
  }
  runTool(args, selected);
});

el("next").onclick = () => {
  el("args").value = format(nextCursor);
  runTool(nextCursor, selected);
};
