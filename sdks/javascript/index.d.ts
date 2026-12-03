export interface Cursor { shard_id: number; generation: string; stream_id: string; sequence: number }
export interface EventFilter { collection?: string; record_id?: string; conversation_id?: string; topic?: string }
export interface ChangeEvent {
  sequence: number; event_id: string; transaction_id: string; collection: string; record_id: string;
  tenant_id: string; partition_id: string; shard_id: number; operation: string; occurred_at_ms: number;
  schema_version: number; conversation_id?: string | null; topic?: string | null;
}
export interface EventPage { events: ChangeEvent[]; cursor: Cursor; has_more: boolean }
export type Command = {op: string; [field: string]: unknown}
export interface Wire {
  send(command: Command, requestId?: string): void;
  recv(): Promise<{type: string; request_id?: string; page?: EventPage; [field: string]: unknown}>;
  close(): void;
}
export class ProtocolError extends Error { readonly code: string; readonly reason?: string; constructor(code: string, reason?: string) }
export interface AgentTool { name: string; description: string; scope: string; readOnly: boolean; inputSchema: Record<string, unknown> }
export interface AgentCapabilities {
  version: number; tools: AgentTool[]; scopes: string[]; tenant: string; project: string; agent_id: string;
  credential_id?: string; agent_memory_retention?: boolean;
  graph_memory_context_http?: boolean;
  intelligent_context_http?: boolean;
  adaptive_intelligent_context?: boolean;
  retrieval?: {read: boolean; maintain: boolean; index_types: VectorStorage[]; modes: string[]; dimensions: number[]};
  graphrag?: {read: boolean; write: boolean; conversation?: boolean; modes: string[]};
  persistent_memory?: {read: boolean; write: boolean; reindex?: boolean; conversation: boolean; knowledge_evidence: boolean; scopes: PersistentMemoryScope[]};
}
export interface AgentResult<T = unknown> { version: number; result: T; evidence: unknown[]; consistency: Record<string, unknown>; next_cursor: unknown }
export type SearchScalar = string | number | boolean | null;
export interface DocumentQuery {
  after_id?: string; through_id?: string; scan_limit: number;
  filters?: Array<{field: string; value: SearchScalar}>;
  ranges?: Array<{field: string; min?: number; max?: number}>;
  select: {kind: 'records' | 'indexed_records'; limit: number} |
    {kind: 'aggregate'; sum_field?: string} | {kind: 'full_aggregate'; field?: string};
}
export interface DocumentQueryPlan {
  access: 'empty' | 'keys' | 'documents' | 'field_index';
  index: string | null; estimated_candidates: number | null; actual_candidates: number;
  candidate_budget: number; index_candidates: number; index_candidate_budget: number;
  document_batches: number; decoded_bytes: number; residual_predicates: string[];
  fallback_reason: string | null;
  complete: boolean;
}
export type DocumentQueryResult = {scanned: number; complete: boolean; next_after: string | null; plan?: DocumentQueryPlan} &
  ({kind: 'records'; records: Array<{id: string; body: unknown; version: number}>} |
   {kind: 'aggregate'; count: number; sum: number | null; sum_values: number} |
   {kind: 'full_aggregate'; values: {count: number; numeric_count: number;
     sum: number | null; min: number | null; max: number | null; avg: number | null} | null});
export type SearchMetric = 'cosine' | 'dot' | 'euclidean';
export interface SearchFence { session_id: string; generation: string; turn_epoch: number }
export interface SearchFilter {
  ids?: string[]; labels?: string[]; equal?: Record<string, SearchScalar>; exclude?: Record<string, SearchScalar>;
  ranges?: Array<{field: string; min?: number; max?: number}>;
}
export type SearchEligibility =
  | {op: 'neighbors'; start: string; step: {direction: 'incoming' | 'outgoing'; relationship?: string;
     target?: {labels?: string[]; properties?: Record<string, unknown>}; edge_properties?: Record<string, unknown>}}
  | {op: 'products'; customer: string; candidates: {by: 'label'; label: string} | {by: 'ids'; ids: string[]}
     | {by: 'property'; name: string; value: SearchScalar}; constraints?: {max_price_minor?: number; currency?: string;
       require_available?: boolean; category?: string; required_features?: string[]; excluded_features?: string[];
       compatible_with?: string[]}};
export interface SearchQuery {
  valid_at: number; text?: {text: string; mode?: 'terms' | 'all' | 'phrase' | 'prefix' | 'identifier'};
  vector?: {model: string; model_version: string; embedding: number[]; distance?: SearchMetric};
  mode?: 'exact' | 'auto' | 'hnsw'; fusion?: 'rrf' | 'normalized'; vector_weight?: number; text_weight?: number;
  filter?: SearchFilter; eligibility?: SearchEligibility; voice_fence?: SearchFence; limit?: number; offset?: number;
  rank_window?: number; ef?: number; disk_probes?: number; max_scan?: number; timeout_ms?: number; max_result_bytes?: number;
  expected_watermark?: string; require_complete?: boolean; min_recall?: number;
}
export type VectorStorage = 'resident' | 'disk_int8' | 'disk_float16' | 'disk_ivf_int8';
export interface SearchPlanDetails {
  reason: string; candidates: string; fallback?: string; vector_candidates?: number;
  estimated_score_components?: number;
  disk?: {lists_scanned: number; lists_total: number; rows_scanned: number; rows_total: number; bytes_read: number;
    overlay?: {base_watermark: string; touched_records: number; journal_entries: number}};
}
export interface SearchDefinition {
  source: 'nodes' | 'documents' | 'vectors'; model: string; model_version: string; dimensions: 384 | 768 | 1536 | 3072;
  vector_storage?: VectorStorage; metric: SearchMetric; max_records: number; max_index_bytes: number; hnsw: {m: number; ef_construction: number};
}
export interface SearchHit {
  id: string; version: number; created_at_ms: number | null; modified_at_ms: number | null;
  valid_from: number | null; valid_until: number | null; evidence: string | null; embedding_id: string | null;
  vector_version: number | null; score: number; vector_rank: number | null; vector_score: number | null;
  text_rank: number | null; text_score: number | null;
}
export interface SearchMatches {
  kind: 'matches'; hits: SearchHit[]; watermark: string; plan: string; model: string; model_version: string;
  dimensions: number; metric: SearchMetric; approximate: boolean; incomplete: boolean; eligible: number;
  next_offset: number | null; graph?: Record<string, unknown>; plan_details?: SearchPlanDetails;
}
export interface SearchState {
  kind: 'index'; state: {definition: SearchDefinition; source_watermark: string; indexed_watermark: string | null;
    ready: boolean; records: number; vectors: number; retained_bytes: number; persistent_bytes?: number};
}
export type IndexTurnRequest = {op: 'index_turn'; fence: SearchFence; embedding_id?: string; valid_from: number; idempotency_key: string};
export type IndexRequest = {op: 'status' | 'verify' | 'release'} | {op: 'rebuild'; timeout_ms?: number};
export type GetVectorRequest = {op: 'get_vector'; id: string};
export type SearchRequest = {op: 'query'; query: SearchQuery} | IndexRequest | IndexTurnRequest | GetVectorRequest;
export type SearchIndexedTurn = {kind: 'indexed_turn'; id: string; receipt: {committed: boolean}};
export interface SearchVector {
  kind: 'vector'; tenant_id: string; partition_id: string; collection: string; watermark: string;
  model: string; model_version: string; dimensions: 384 | 768 | 1536 | 3072; metric: SearchMetric;
  record: {
    embedding: {id: string; values: number[]; metadata: Record<string, string>};
    properties: Record<string, unknown>; version: number; created_at_ms: number | null; modified_at_ms: number | null;
  };
}
export type SearchResult = SearchMatches | SearchState | SearchIndexedTurn | SearchVector;
export interface GraphRagModelRevision { model: string; version: string }
export interface GraphRagRelationship {
  from: string; to: string; relationship: string; valid_from: number; valid_until?: number | null;
  classification?: 'explicit' | 'inferred' | 'correction'; properties?: Record<string, unknown>; confidence?: number | null;
}
export interface GraphRagChunk {
  text: string; identifiers?: string[]; embedding?: number[] | null; entities?: string[];
  relationships?: GraphRagRelationship[]; summary?: string | null; properties?: Record<string, unknown>;
}
export interface GraphRagExpansion { entities: string[]; depth: number }
export type GraphRagMode =
  | {mode: 'identifier'; id: string}
  | {mode: 'structured'; filter?: {labels?: string[]; properties?: Record<string, SearchScalar>}}
  | {mode: 'lexical'; text: NonNullable<SearchQuery['text']>; filter?: SearchFilter}
  | {mode: 'vector'; vector: NonNullable<SearchQuery['vector']>; filter?: SearchFilter; mode_hint?: SearchQuery['mode']}
  | {mode: 'hybrid'; text: NonNullable<SearchQuery['text']>; vector: NonNullable<SearchQuery['vector']>;
     filter?: SearchFilter; mode_hint?: SearchQuery['mode']; fusion?: SearchQuery['fusion']}
  | ({mode: 'graph'} & GraphRagExpansion);
export interface GraphRagContextQuery {
  valid_at: number; retrieval: GraphRagMode; expansion?: GraphRagExpansion; eligibility?: SearchEligibility;
  limits?: {max_records?: number; max_bytes?: number; max_tokens?: number; timeout_ms?: number}; voice_fence?: SearchFence;
  conversation?: {budget_bytes: number; query_embedding?: number[]};
}
export type GraphRagRequest =
  | {op: 'configure'; definition: Partial<SearchDefinition> & Pick<SearchDefinition, 'model' | 'model_version' | 'dimensions'>}
  | {op: 'begin'; source_id: string; version: number; job_id: string; parts: number; title?: string;
     locator?: string; extractor?: GraphRagModelRevision; embedder?: GraphRagModelRevision; valid_from?: number; valid_until?: number | null}
  | {op: 'stage'; source_id: string; job_id: string; part: number; data: GraphRagChunk}
  | {op: 'publish' | 'cancel'; source_id: string; job_id: string}
  | {op: 'status'; source_id: string}
  | {op: 'delete'; source_id: string; version: number}
  | {op: 'context'; query: GraphRagContextQuery};
export interface GraphRagEvidence {
  source_id: string; version: number; title: string | null; locator: string | null; chunk_id: string;
  part: number; quote: string; record?: Record<string, unknown>; derived_summary: string | null;
  valid_from: number; valid_until: number | null;
  extractor: GraphRagModelRevision | null; embedding_model: GraphRagModelRevision | null; ranking: SearchHit | null;
}
export interface GraphRagContext {
  kind: 'context'; plan: string; plan_details?: SearchPlanDetails | null; eligible?: number | null; watermark: string; complete: boolean; approximate: boolean; estimated_tokens: number;
  evidence: GraphRagEvidence[]; paths: Record<string, unknown>[];
  conflicts: {from: string; to: string; relationship: string; evidence: string[]}[];
  constraints: SearchEligibility | null; limitations: string[]; reranker?: GraphRagModelRevision;
  conversation?: {version: number; fence: SearchFence; turns: Record<string, unknown>[]; memories: Record<string, unknown>[];
    included_text_bytes: number; truncated: boolean};
}
export interface GraphRagSource {
  kind: 'source';
  state: {source_id: string; last_version: number; published: {source_id: string; version: number; job_id: string;
    title: string | null; locator: string | null; valid_from: number; valid_until: number | null;
    extractor: GraphRagModelRevision | null; embedding_model: GraphRagModelRevision | null;
    chunk_ids: string[]} | null; job: {job_id: string; version: number; parts: number; received: number[]} | null;
    history: Array<{version: number; job_id: string; state: 'superseded' | 'deleted' | 'cancelled'}>};
}
export type GraphRagResult = GraphRagContext | GraphRagSource | {kind: 'configured'; source_watermark: string};

export type PersistentMemoryScope = 'private' | 'shared';
export type MemorySource = {kind: 'user' | 'application'; reference: string}
  | {kind: 'knowledge'; collection: string; source_id: string; source_version: number}
  | {kind: 'conversation'; fence: SearchFence};
export type MemoryEmbedding = {model: string; version: string; values: number[]};
export type MemoryClassification = 'inferred' | 'explicit' | 'correction';
export type MemoryPolarity = 'neutral' | 'positive' | 'negative';
export interface PersistentMemoryInput {
  category: string; key: string; text: string; source: MemorySource; embedding?: MemoryEmbedding;
  classification?: MemoryClassification; polarity?: MemoryPolarity;
  valid_from_ms?: number; valid_until_ms?: number; retention_until_ms?: number;
  subject?: string; related_entities?: string[]; properties?: Record<string, SearchScalar>;
}
export interface PersistentMemoryQuery {
  category?: string; key?: string; text?: string; embedding?: MemoryEmbedding; valid_at_ms?: number;
  known_at_ms?: number; subject?: string; properties?: Record<string, SearchScalar>;
  identities?: {id: string; version: number}[];
  limit?: number; max_bytes?: number; max_tokens?: number; timeout_ms?: number; voice_fence?: SearchFence;
  conversation?: {budget_bytes: number; query_embedding?: number[]};
}
export interface PersistentMemoryRecord {
  id: string; version: number; category: string; key: string; text: string; source: MemorySource;
  classification: MemoryClassification; polarity: MemoryPolarity;
  valid_from_ms: number; valid_until_ms: number | null; retention_until_ms: number | null;
  recorded_at_ms: number; superseded_at_ms: number | null;
  source_verification: 'supplied' | 'verified_knowledge_version' | 'verified_finalized_turn';
  revision_reason: 'remembered' | 'corrected' | 'superseded';
  subject?: string; related_entities?: string[]; properties?: Record<string, SearchScalar>;
  embedding_model?: {model: string; version: string; dimensions: number};
}
export interface PersistentMemoryContext {
  kind: 'context'; records: (PersistentMemoryRecord & {lexical_matches: number; bm25_score?: number; similarity: number | null})[];
  conflicts: {subject?: string; category: string; key: string; preferred_id: string; competing_ids: string[]}[];
  complete: boolean; valid_at_ms: number; known_at_ms: number; estimated_tokens: number; context_bytes: number;
  lexical_plan: 'none' | 'bm25' | 'token_overlap';
  conversation?: GraphRagContext['conversation'];
}
export interface GraphMemoryQuery {
  graph_collection: string; memory_collection: string; scope?: PersistentMemoryScope;
  start: {by: 'id'; id: string} | {by: 'alias'; namespace: string; identifier: string};
  step: {direction: 'outgoing' | 'incoming'; relationship?: string;
    target?: {labels?: string[]; properties?: Record<string, SearchScalar>};
    edge_properties?: Record<string, SearchScalar>};
  valid_at_ms: number; known_at_ms?: number; path_limit: number; limits?: Record<string, number>;
  recall?: Omit<PersistentMemoryQuery, 'identities' | 'valid_at_ms' | 'known_at_ms'>;
  max_result_bytes?: number;
}
export interface GraphMemoryWork {
  visited_nodes: number; examined_edges: number; intermediate_items: number; charged_bytes: number;
}
export interface GraphMemoryContext {
  complete: boolean; graph_complete: boolean; candidate_revisions: number;
  context: Omit<PersistentMemoryContext, 'kind'>;
  links: Array<{memory_id: string; memory_version: number; edge_id: string; edge_version: number;
    relationship: string; evidence: string; retained_as?: {id: string; version: number}}>;
  graph_work: GraphMemoryWork; confirmation_work: GraphMemoryWork;
}
export interface IntelligentContextQuery {
  memory_collection: string; scope?: PersistentMemoryScope;
  sources: {
    graph?: Pick<GraphMemoryQuery, 'start' | 'step' | 'path_limit' | 'limits'> & {collection: string};
    lexical?: string; semantic?: MemoryEmbedding; structured?: boolean;
  };
  recall?: Omit<PersistentMemoryQuery, 'identities' | 'text' | 'embedding'>;
  candidate_budget?: number; max_result_bytes?: number;
  execution?: 'fixed' | 'adaptive'; max_context_tokens?: number;
}
export interface IntelligentContext {
  complete: boolean;
  context: GraphMemoryContext['context']; links: GraphMemoryContext['links'];
  sources: Array<{source: 'graph' | 'semantic' | 'lexical' | 'structured'; plan: string;
    candidate_budget: number; eligible_candidates: number; discovery_complete: boolean; discovery_ms: number}>;
  graph?: {complete: boolean; projection: GraphMemoryWork; confirmation: GraphMemoryWork};
  execution?: {mode: 'fixed' | 'adaptive'; storage_reads: number; index_hydration_keys: number};
  token_budget?: {limit: number; estimated_tokens: number};
}
export type PersistentMemoryRequest =
  | {op: 'remember'; id: string; mutation_id: string; input: PersistentMemoryInput}
  | {op: 'correct' | 'supersede'; id: string; expected_version: number; mutation_id: string; input: PersistentMemoryInput}
  | {op: 'forget'; id: string; expected_version: number; mutation_id: string}
  | {op: 'inspect' | 'history'; id: string}
  | {op: 'list'; after?: string; limit?: number; category?: string}
  | {op: 'recall'; query: PersistentMemoryQuery}
  | {op: 'purge_expired'; after?: string; limit?: number}
  | {op: 'reindex'; after?: string};
export type PersistentMemoryResult = PersistentMemoryContext
  | {kind: 'applied'; id: string; version: number}
  | {kind: 'record'; record: PersistentMemoryRecord | null}
  | {kind: 'history'; versions: PersistentMemoryRecord[]}
  | {kind: 'page'; records: PersistentMemoryRecord[]; next_after: string | null; complete: boolean}
  | {kind: 'purged'; count: number; next_after: string | null; complete: boolean}
  | {kind: 'reindexed'; indexed: number; next_after: string | null; complete: boolean};
export class RelayClient {
  constructor(endpoint: string | URL, credential: string);
  capabilities(signal?: AbortSignal): Promise<AgentCapabilities>;
  callTool<T = unknown>(name: string, args: Record<string, unknown>, signal?: AbortSignal): Promise<AgentResult<T>>;
  search(collection: string, request: {op: 'query'; query: SearchQuery}, signal?: AbortSignal): Promise<SearchMatches>;
  search(collection: string, request: IndexRequest, signal?: AbortSignal): Promise<SearchState>;
  search(collection: string, request: IndexTurnRequest, signal?: AbortSignal): Promise<SearchIndexedTurn>;
  search(collection: string, request: GetVectorRequest, signal?: AbortSignal): Promise<SearchVector>;
  search<T = SearchResult>(collection: string, request: SearchRequest, signal?: AbortSignal): Promise<T>;
  graphRag(collection: string, request: {op: 'context'; query: GraphRagContextQuery}, signal?: AbortSignal): Promise<GraphRagContext>;
  graphRag(collection: string, request: GraphRagRequest, signal?: AbortSignal): Promise<GraphRagResult>;
  persistentMemory(collection: string, request: {op: 'recall'; query: PersistentMemoryQuery}, options?: {scope?: PersistentMemoryScope; signal?: AbortSignal}): Promise<PersistentMemoryContext>;
  persistentMemory(collection: string, request: PersistentMemoryRequest, options?: {scope?: PersistentMemoryScope; signal?: AbortSignal}): Promise<PersistentMemoryResult>;
  queryDocuments(collection: string, query: DocumentQuery, signal?: AbortSignal): Promise<DocumentQueryResult>;
  graphQuery<T = unknown>(collection: string, query: {valid_at: number; recorded_at?: number; limits?: Record<string, number>; operation: Command}, signal?: AbortSignal): Promise<T>;
  graphMemoryContext(query: GraphMemoryQuery, signal?: AbortSignal): Promise<GraphMemoryContext>;
  intelligentContext(query: IntelligentContextQuery, signal?: AbortSignal): Promise<IntelligentContext>;
  graphTransact(collection: string, mutations: Command[], options?: {idempotencyKey?: string; priority?: 'bulk' | 'realtime'; signal?: AbortSignal}): Promise<{committed: boolean}>;
  command<T = unknown>(command: Command, signal?: AbortSignal): Promise<T>;
  connect(options?: {signal?: AbortSignal}): Promise<Wire>;
  connectWebRtc(options?: {signal?: AbortSignal; iceServers?: RTCIceServer[]; ephemeral?: boolean}): Promise<Wire>;
  subscribe(options: {after?: Cursor; filter?: EventFilter; retries?: number; signal?: AbortSignal; transport?: () => Promise<Wire>},
    handler: (page: EventPage) => void | Promise<void>): Promise<Cursor>;
}
