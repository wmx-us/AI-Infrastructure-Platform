export type Role = 'viewer' | 'operator' | 'eval_exporter' | 'admin';

export type ForkSideEffectMode = 'new_operation' | 'continue_same_operation';

export interface AuthContext {
  tenantId: string;
  role: Role;
  subject: string;
  bearerToken?: string;
}

export interface Run {
  ID: string;
  TenantID: string;
  ThreadID: string;
  TraceID: string;
  TaskType: string;
  IdempotencyKey: string;
  Status: string;
  LeaseOwner: string;
  FencingToken: number;
  LastEventSeq: number;
  ParentRunID: string;
  ForkedFromCheckpointID: string;
  ForkSideEffectMode: ForkSideEffectMode;
  ForkSourceStepName?: string;
  ModelID: string;
  PromptVersion: string;
  PricingVersion: string;
  InputPayload?: Record<string, unknown> | null;
  OutputPayload?: Record<string, unknown> | null;
  ErrorMessage: string;
  CreatedAt: string;
  UpdatedAt: string;
  CompletedAt?: string;
}

export interface EventRecord {
  ID: number;
  RunID: string;
  Seq: number;
  EventType: string;
  StepName: string;
  WorkerID: string;
  FencingToken: number;
  IdempotencyKey: string;
  ToolCapability: string;
  Payload: Record<string, unknown>;
  CreatedAt: string;
}

export interface SpanRecord {
  ID: string;
  RunID: string;
  TraceID: string;
  SpanID: string;
  ParentSpanID: string;
  Name: string;
  SpanKind: 'run' | 'step' | 'llm' | 'tool' | 'checkpoint';
  StepName: string;
  Status: 'ok' | 'error';
  GenAISystem: string;
  ModelID: string;
  PromptVersion: string;
  PricingVersion: string;
  InputTokens: number;
  OutputTokens: number;
  CostMicros: number;
  ErrorMessage: string;
  StartedAt: string;
  EndedAt: string;
  DurationMs: number;
}

export interface CheckpointRecord {
  ID: string;
  RunID: string;
  ThreadID: string;
  StepName: string;
  CoveredEventSeq: number;
  StateSnapshot: Record<string, unknown>;
  PendingWrites: unknown[];
  ParentCheckpointID: string;
  CreatedAt: string;
}

export interface RunDetailResponse {
  run: Run;
  events: EventRecord[] | null;
  spans: SpanRecord[] | null;
  checkpoints: CheckpointRecord[] | null;
}

export interface SideEffectStepPreview {
  seq: number;
  step_name: string;
  tool_name: string;
  capability: string;
  idempotency_key: string;
  predicted?: boolean;
}

export interface ForkPreviewResult {
  parent_run_id: string;
  parent_status?: string;
  checkpoint_id: string;
  step_name: string;
  covered_event_seq: number;
  reexecuted_side_effect_steps: SideEffectStepPreview[];
}

export interface SpanTotals {
  duration_ms: number;
  input_tokens: number;
  output_tokens: number;
  cost_micros: number;
  span_count: number;
  unknown_pricing_spans?: number;
  pricing_status?: string;
}

export interface RunVersionMetadata {
  run_id: string;
  status: string;
  model_id: string;
  prompt_version: string;
  pricing_version: string;
  forked_from_checkpoint_id?: string;
}

export interface RunDiffResult {
  mode: 'fork_aligned' | 'full_run_paired';
  shared_checkpoint_id?: string;
  pricing_status?: string;
  base: RunVersionMetadata;
  compare: RunVersionMetadata;
  base_prefix: SpanTotals;
  base_post_fork: SpanTotals;
  compare_post_fork: SpanTotals;
  effective_total: SpanTotals;
  delta_post_fork: SpanTotals;
}

export interface EvalReportRecord {
  ID: string;
  TenantID: string;
  DatasetVersion: string;
  ComparisonMode: 'fork_aligned' | 'full_run_paired';
  BaseLabel: string;
  CompareLabel: string;
  BaseModelID: string;
  CompareModelID: string;
  BasePromptVer: string;
  ComparePromptVer: string;
  PricingVersion: string;
  CaseCount: number;
  BaseAccuracy: number;
  CompareAccuracy: number;
  SummaryPayload: {
    delta_accuracy?: number;
    delta_avg_duration_ms?: number;
    delta_total_tokens?: number;
    delta_total_cost_micros?: number;
    effective_total_cost_micros?: number;
    pricing_status?: string;
  };
  CreatedAt: string;
}
