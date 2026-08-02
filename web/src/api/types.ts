// Type definitions mirroring the Go REST surface. Field names match
// the JSON the server emits exactly so the SPA can use them without
// any translation layer.

export type TrialState = 'accepted' | 'running' | 'completed' | 'failed';

export type GateState = 'draft' | 'statistician_signed' | 'ops_signed' | 'approved' | '';

export interface TrialRecord {
  trial_id: string;
  state: TrialState;
  reason?: string;
  started_at: string;
  updated_at: string;
  finished_at?: string;
  plan_hash?: string;
  best_score?: number | null;
  target_scheduler: string;
  op: string;
  gate_state?: GateState;
  notification_artifacts?: string[];
}

export interface ListTrialsResponse {
  total: number;
  limit: number;
  offset: number;
  filters: Record<string, unknown>;
  trials: TrialRecord[];
}

export interface GetTrialResponse {
  trial: TrialRecord;
  patch_available: boolean;
}

export interface DryRunPayload {
  target_node?: string;
  key?: string;
  value?: unknown;
  candidate_id?: string;
  [key: string]: unknown;
}

export interface DryRunPatch {
  target_scheduler: string;
  op: string;
  payload: DryRunPayload;
  plan_hash: string;
  requires_signoff: string[];
}

export interface GateSignature {
  signer?: string;
  signed_at?: string;
  plan_hash?: string;
}

export interface GateRecord {
  trial_id: string;
  state: GateState;
  plan_hash: string;
  target_scheduler: string;
  op: string;
  signatures: {
    statistician?: GateSignature;
    ops?: GateSignature;
  };
  updated_at?: string;
}

export interface ExecutionPatch {
  mode: 'execute';
  trial_id: string;
  target_scheduler: string;
  op: string;
  payload: DryRunPayload;
  plan_hash: string;
  generated_at: string;
}

export interface PromoteResponse {
  trial: TrialRecord;
  gate: GateRecord;
  execution_patch: ExecutionPatch;
  notifications?: {
    artifacts: string[];
    wecom?: Record<string, unknown>;
  };
}

export interface DryRunAdapterResult {
  trial_id: string;
  adapter: string;
  result: Record<string, unknown>;
  error: string;
}

export interface ApiError {
  error: string;
  code?: string;
  status?: number;
}
