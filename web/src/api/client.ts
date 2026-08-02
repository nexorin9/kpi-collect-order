// Thin fetch wrapper around the REST surface.  All endpoints share the
// same base path; tests inject a global `fetch` mock so the SPA can
// run without a live server.

import type {
  ApiError,
  DryRunAdapterResult,
  DryRunPatch,
  GetTrialResponse,
  GateRecord,
  ListTrialsResponse,
  PromoteResponse,
} from './types';

const DEFAULT_BASE = '/v1';

export interface ListTrialsParams {
  state?: string;
  trigger?: string;
  gate?: string;
  min_score?: number;
  max_score?: number;
  sort?: 'started_at' | 'updated_at' | 'best_score' | 'trial_id';
  dir?: 'asc' | 'desc';
  limit?: number;
  offset?: number;
}

export interface PromoteRequest {
  api_key: string;
  plan_hash: string;
  statistician?: string;
  ops?: string;
}

export interface SignRequest {
  api_key: string;
  plan_hash: string;
  role: 'statistician' | 'ops';
  signer: string;
}

export class ApiClientError extends Error {
  readonly status: number;
  readonly code: string;
  readonly body: unknown;

  constructor(message: string, status: number, code: string, body: unknown) {
    super(message);
    this.status = status;
    this.code = code;
    this.body = body;
  }
}

export class ApiClient {
  private readonly base: string;
  private readonly apiKey: string;

  constructor(base: string = DEFAULT_BASE, apiKey: string = '') {
    this.base = base;
    this.apiKey = apiKey;
  }

  // ---------- list / detail ----------

  async listTrials(params: ListTrialsParams = {}): Promise<ListTrialsResponse> {
    const search = new URLSearchParams();
    if (params.state) search.set('state', params.state);
    if (params.trigger) search.set('trigger', params.trigger);
    if (params.gate) search.set('gate', params.gate);
    if (params.min_score !== undefined) search.set('min_score', String(params.min_score));
    if (params.max_score !== undefined) search.set('max_score', String(params.max_score));
    if (params.sort) search.set('sort', params.sort);
    if (params.dir) search.set('dir', params.dir);
    if (params.limit !== undefined) search.set('limit', String(params.limit));
    if (params.offset !== undefined) search.set('offset', String(params.offset));
    const qs = search.toString();
    const path = qs ? `${this.base}/trials/?${qs}` : `${this.base}/trials/`;
    return this.request<ListTrialsResponse>('GET', path);
  }

  async getTrial(id: string): Promise<GetTrialResponse> {
    return this.request<GetTrialResponse>('GET', `${this.base}/trials/${encodeURIComponent(id)}`);
  }

  async getPatch(id: string): Promise<DryRunPatch> {
    return this.request<DryRunPatch>('GET', `${this.base}/trials/${encodeURIComponent(id)}/patch`);
  }

  async getDryRun(id: string): Promise<DryRunAdapterResult> {
    return this.request<DryRunAdapterResult>(
      'GET',
      `${this.base}/trials/${encodeURIComponent(id)}/dryrun`,
    );
  }

  // ---------- gate ----------

  async sign(id: string, body: SignRequest): Promise<{ trial_id: string; gate: GateRecord }> {
    return this.request('POST', `${this.base}/trials/${encodeURIComponent(id)}/sign`, body);
  }

  async promote(id: string, body: PromoteRequest): Promise<PromoteResponse> {
    return this.request('POST', `${this.base}/trials/${encodeURIComponent(id)}/promote`, body);
  }

  // ---------- internals ----------

  private async request<T>(method: string, path: string, body?: unknown): Promise<T> {
    const headers: Record<string, string> = {};
    let payload: BodyInit | undefined;
    if (body !== undefined) {
      headers['Content-Type'] = 'application/json';
      payload = JSON.stringify(body);
    }
    if (this.apiKey) {
      headers['X-API-Key'] = this.apiKey;
    }
    const response = await fetch(path, {
      method,
      headers,
      body: payload,
    });
    const text = await response.text();
    let parsed: unknown = null;
    if (text) {
      try {
        parsed = JSON.parse(text);
      } catch {
        parsed = text;
      }
    }
    if (!response.ok) {
      const errBody = (parsed ?? {}) as ApiError;
      throw new ApiClientError(
        errBody.error ?? `HTTP ${response.status}`,
        response.status,
        errBody.code ?? 'http_error',
        parsed,
      );
    }
    return parsed as T;
  }
}

export const defaultClient = new ApiClient();
