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
export class ProtocolError extends Error { readonly code: string; constructor(code: string) }
export class RelayClient {
  constructor(endpoint: string | URL, credential: string);
  command<T = unknown>(command: Command, signal?: AbortSignal): Promise<T>;
  connect(options?: {signal?: AbortSignal}): Promise<Wire>;
  connectWebRtc(options?: {signal?: AbortSignal; iceServers?: RTCIceServer[]; ephemeral?: boolean}): Promise<Wire>;
  subscribe(options: {after?: Cursor; filter?: EventFilter; retries?: number; signal?: AbortSignal; transport?: () => Promise<Wire>},
    handler: (page: EventPage) => void | Promise<void>): Promise<Cursor>;
}
