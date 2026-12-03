import {RelayClient, type EventPage, type Cursor, type GraphRagEvidence} from "../index.js";

const client = new RelayClient("http://127.0.0.1:7400", "example");
const head: Promise<Cursor> = client.command({op: "event_head"});
const resume: Promise<Cursor> = client.subscribe({filter: {collection: "notes"}}, (page: EventPage) => {
  const eventIds: string[] = page.events.map((event) => event.event_id);
  void eventIds;
});
void [head, resume];

const result = client.graphQuery<{work: {examined_edges: number}}>("catalog", {
  valid_at: 0, operation: {op: "get_node", id: "item"},
});
const graphReceipt: Promise<{committed: boolean}> = client.graphTransact("catalog",
  [{op: "delete_edge", value: "obsolete"}], {idempotencyKey: "cleanup", priority: "bulk"});
void [result, graphReceipt];

async function agentTypes(client: RelayClient) {
  const capabilities = await client.capabilities();
  const tools: string[] = capabilities.tools.map(tool => tool.name);
  const result = await client.callTool<{id: string}>("relaydb_v1_record_get", {collection: "notes", id: "one"});
  return {tools, id: result.result.id, evidence: result.evidence};
}
void agentTypes;

async function searchTypes(client: RelayClient) {
  const vector = await client.search("catalog", {op: "get_vector", id: "sku-42"});
  const components: number[] = vector.record.embedding.values;
  const version: number = vector.record.version;
  const properties: Record<string, unknown> = vector.record.properties;
  const index = await client.search("catalog", {op: "rebuild", timeout_ms: 60_000});
  const page = await client.search("catalog", {op: "query", query: {
    valid_at: 0, text: {text: "SKU-84.A", mode: "identifier"},
    filter: {equal: {available: true}, ranges: [{field: "price", max: 50}]},
    expected_watermark: index.state.source_watermark,
  }});
  const ids: string[] = page.hits.map(hit => hit.id);
  return {ids, next: page.next_offset, incomplete: page.incomplete, components, version, properties};
}
void searchTypes;

async function knowledgeTypes(client: RelayClient) {
  const caps = await client.capabilities();
  const conversation: boolean | undefined = caps.graphrag?.conversation;
  const result = await client.graphRag("catalog", {op: "context", query: {
    valid_at: 0, retrieval: {mode: "structured", filter: {properties: {available: true}}},
  }});
  const evidence: GraphRagEvidence[] = result.evidence;
  const typedField: unknown = evidence[0]?.record?.available;
  const source = await client.graphRag("catalog", {op: "status", source_id: "manual"});
  const embedder = source.kind === "source" ? source.state.published?.embedding_model?.version : undefined;
  return {conversation, typedField, embedder, complete: result.complete};
}
void knowledgeTypes;

async function persistentMemoryTypes(client: RelayClient) {
  const available = await client.capabilities();
  const scope = available.persistent_memory?.scopes[0] ?? "private";
  const context = await client.persistentMemory("decisions", {op: "recall", query: {
    subject: "release", properties: {approved: true}, known_at_ms: 2000,
    identities: [{id: "policy", version: 2}],
  }}, {scope});
  const policy: "none" | "bm25" | "token_overlap" = context.lexical_plan;
  const record = context.records[0];
  return {policy, source: record?.source_verification, model: record?.embedding_model?.model};
}
void persistentMemoryTypes;

async function graphMemoryTypes(client: RelayClient) {
  const composed = await client.graphMemoryContext({
    graph_collection: "catalog", memory_collection: "decisions",
    valid_at_ms: 1500, start: {by: "id", id: "team"}, path_limit: 8,
    step: {direction: "outgoing", relationship: "REMEMBERS"},
    recall: {text: "release policy", limit: 4},
  });
  const retainedVersion: number | undefined = composed.links[0]?.retained_as?.version;
  return {records: composed.context.records, retainedVersion, complete: composed.complete};
}
void graphMemoryTypes;

async function intelligentContextTypes(client: RelayClient) {
  const result = await client.intelligentContext({
    memory_collection: "decisions", sources: {lexical: "release policy", structured: true},
    recall: {subject: "mobile", valid_at_ms: 1500}, candidate_budget: 8,
    execution: "adaptive", max_context_tokens: 1024,
  });
  return {eligible: result.sources.map(source => source.eligible_candidates), graph: result.graph,
    hydration: result.execution?.index_hydration_keys, tokens: result.token_budget?.estimated_tokens};
}
void intelligentContextTypes;
