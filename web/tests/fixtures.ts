// Shared test fixtures + a tiny fetch mock so component tests stay
// focused on rendering behaviour, not on writing axios stubs.

import { vi } from 'vitest';
import type {
  DryRunAdapterResult,
  DryRunPatch,
  GateRecord,
  GetTrialResponse,
  ListTrialsResponse,
  PromoteResponse,
} from '../src/api/types';

export const samplePlanHash = '96da984eb5b894c4bbf6830256f196945eff76b68d5441ace0020dd5046a8106';

export const sampleTrials: ListTrialsResponse = {
  total: 3,
  limit: 20,
  offset: 0,
  filters: { sort: 'started_at', dir: 'desc' },
  trials: [
    {
      trial_id: 'trial_2024_001_kco',
      state: 'completed',
      started_at: '2024-01-01T00:00:00Z',
      updated_at: '2024-01-01T00:01:00Z',
      finished_at: '2024-01-01T00:01:00Z',
      target_scheduler: 'airflow',
      op: 'patch_dag_node',
      gate_state: 'approved',
      best_score: 0.92,
      plan_hash: samplePlanHash,
    },
    {
      trial_id: 'trial_2024_002_kco',
      state: 'completed',
      started_at: '2024-01-02T00:00:00Z',
      updated_at: '2024-01-02T00:01:00Z',
      finished_at: '2024-01-02T00:01:00Z',
      target_scheduler: 'airflow',
      op: 'patch_retry_edge',
      gate_state: 'draft',
      best_score: 0.1,
      plan_hash: 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
    },
    {
      trial_id: 'trial_2024_003_kco',
      state: 'running',
      started_at: '2024-01-03T00:00:00Z',
      updated_at: '2024-01-03T00:00:30Z',
      target_scheduler: 'dolphinscheduler',
      op: 'patch_skip_until',
      gate_state: 'statistician_signed',
    },
  ],
};

export const sampleTrialDetail: GetTrialResponse = {
  trial: sampleTrials.trials[0],
  patch_available: true,
};

export const samplePatch: DryRunPatch = {
  target_scheduler: 'airflow',
  op: 'patch_dag_node',
  payload: {
    target_node: 'node_a',
    key: 'wait_seconds',
    value: 120,
    candidate_id: 'c1_node_a_wait_seconds',
  },
  plan_hash: samplePlanHash,
  requires_signoff: ['statistician', 'ops'],
};

export const sampleDryRun: DryRunAdapterResult = {
  trial_id: 'trial_2024_001_kco',
  adapter: 'airflow',
  result: { method: 'PATCH', url: '/api/v1/dags/dag_x/dagRuns/run_y', body: {} },
  error: '',
};

export const sampleGateRecord: GateRecord = {
  trial_id: 'trial_2024_001_kco',
  state: 'statistician_signed',
  plan_hash: samplePlanHash,
  target_scheduler: 'airflow',
  op: 'patch_dag_node',
  signatures: {
    statistician: { signer: '张三', signed_at: '2024-01-01T00:02:00Z', plan_hash: samplePlanHash },
  },
  updated_at: '2024-01-01T00:02:00Z',
};

export const samplePromoteResponse: PromoteResponse = {
  trial: sampleTrials.trials[0],
  gate: {
    trial_id: 'trial_2024_001_kco',
    state: 'approved',
    plan_hash: samplePlanHash,
    target_scheduler: 'airflow',
    op: 'patch_dag_node',
    signatures: {
      statistician: {
        signer: '张三',
        signed_at: '2024-01-01T00:02:00Z',
        plan_hash: samplePlanHash,
      },
      ops: { signer: '李四', signed_at: '2024-01-01T00:03:00Z', plan_hash: samplePlanHash },
    },
    updated_at: '2024-01-01T00:03:00Z',
  },
  execution_patch: {
    mode: 'execute',
    trial_id: 'trial_2024_001_kco',
    target_scheduler: 'airflow',
    op: 'patch_dag_node',
    payload: samplePatch.payload,
    plan_hash: samplePlanHash,
    generated_at: '2024-01-01T00:03:30Z',
  },
  notifications: { artifacts: ['runs/trial_2024_001_kco/wecom_card.json'] },
};

export interface FetchMockOptions {
  list?: ListTrialsResponse | (() => ListTrialsResponse);
  detail?: GetTrialResponse | (() => GetTrialResponse);
  patch?: DryRunPatch | (() => DryRunPatch);
  dryRun?: DryRunAdapterResult | (() => DryRunAdapterResult);
  sign?: { trial_id: string; gate: GateRecord } | (() => { trial_id: string; gate: GateRecord });
  promote?: PromoteResponse | (() => PromoteResponse);
  log?: unknown | (() => unknown);
  failures?: {
    detail?: number;
    patch?: number;
    sign?: number;
    promote?: number;
    log?: number;
  };
  customHandlers?: Array<(url: string, init?: RequestInit) => Response | null>;
}

export function installFetchMock(opts: FetchMockOptions = {}): {
  fetchMock: ReturnType<typeof vi.fn>;
  calls: Array<{ url: string; init?: RequestInit }>;
} {
  const calls: Array<{ url: string; init?: RequestInit }> = [];
  const fetchMock = vi.fn(
    async (url: string | URL | Request, init?: RequestInit): Promise<Response> => {
      const u = typeof url === 'string' ? url : url.toString();
      calls.push({ url: u, init });

      // Custom handlers first — they take priority.
      if (opts.customHandlers) {
        for (const handler of opts.customHandlers) {
          const custom = handler(u, init);
          if (custom) return custom;
        }
      }

      // /v1/trials/?... or /v1/trials/  -> list
      if (/^\/v1\/trials\/?(\?|$)/.test(u)) {
        return jsonResponse(200, resolve(opts.list, sampleTrials));
      }

      // /v1/trials/{id}/log
      const logMatch = u.match(/^\/v1\/trials\/([^/]+)\/log$/);
      if (logMatch) {
        if (opts.failures?.log) {
          return jsonResponse(opts.failures.log, { error: 'mock log failure' });
        }
        const defaultLog = {
          trial_id: logMatch[1],
          path: `runs/${logMatch[1]}/keep_discard.log`,
          count: 2,
          entries: [
            {
              trial_id: logMatch[1],
              round: 1,
              candidate_id: 'c1',
              target_node: 'node_a',
              key: 'wait_seconds',
              value: 120,
              punctuality: 0.92,
              scan_ratio: 0.1,
              unready_reads: 0,
              score: 0.46,
              decision: 'keep',
              reason: '',
              first_divergence_event: '',
              progress: 0.1,
              plan_hash: samplePlanHash,
            },
            {
              trial_id: logMatch[1],
              round: 2,
              candidate_id: 'c2',
              target_node: 'node_b',
              key: 'retry_edge',
              value: 3,
              punctuality: 0.4,
              scan_ratio: 0.3,
              unready_reads: 1,
              score: -1000000,
              decision: 'discard',
              reason: 'unready_read',
              first_divergence_event: 'node_b:missing',
              progress: 0.3,
              plan_hash: '',
            },
          ],
        };
        const body = resolve(opts.log, defaultLog);
        return jsonResponse(200, body);
      }

      // /v1/trials/{id}/patch
      const patchMatch = u.match(/^\/v1\/trials\/([^/]+)\/patch$/);
      if (patchMatch) {
        if (opts.failures?.patch)
          return jsonResponse(opts.failures.patch, { error: 'patch unavailable' });
        return jsonResponse(200, resolve(opts.patch, samplePatch));
      }

      // /v1/trials/{id}/dryrun
      const dryMatch = u.match(/^\/v1\/trials\/([^/]+)\/dryrun$/);
      if (dryMatch) {
        return jsonResponse(200, resolve(opts.dryRun, sampleDryRun));
      }

      // /v1/trials/{id}/sign
      const signMatch = u.match(/^\/v1\/trials\/([^/]+)\/sign$/);
      if (signMatch) {
        if (opts.failures?.sign)
          return jsonResponse(opts.failures.sign, { error: 'mock sign failure' });
        return jsonResponse(
          200,
          resolve(opts.sign, { trial_id: signMatch[1], gate: sampleGateRecord }),
        );
      }

      // /v1/trials/{id}/promote
      const promoteMatch = u.match(/^\/v1\/trials\/([^/]+)\/promote$/);
      if (promoteMatch) {
        if (opts.failures?.promote) {
          return jsonResponse(opts.failures.promote, {
            error: '双签未齐全，禁止 promote',
            code: 'signoff_required',
            status: opts.failures.promote,
          });
        }
        return jsonResponse(200, resolve(opts.promote, samplePromoteResponse));
      }

      // /v1/trials/{id}
      const detailMatch = u.match(/^\/v1\/trials\/([^/]+)$/);
      if (detailMatch) {
        if (opts.failures?.detail)
          return jsonResponse(opts.failures.detail, { error: 'trial not found' });
        return jsonResponse(200, resolve(opts.detail, sampleTrialDetail));
      }

      return jsonResponse(404, { error: 'no mock handler for ' + u });
    },
  );

  globalThis.fetch = fetchMock as unknown as typeof fetch;
  return { fetchMock, calls };
}

function resolve<T>(value: T | (() => T) | undefined, fallback: T): T {
  if (value === undefined) return fallback;
  return typeof value === 'function' ? (value as () => T)() : value;
}

function jsonResponse(status: number, body: unknown): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  });
}
