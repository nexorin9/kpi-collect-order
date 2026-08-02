// Tiny formatting helpers shared by TrialList, TrialDetail, Promote.

import type { GateState, TrialState } from '../api/types';

export function formatDateTime(value?: string): string {
  if (!value) return '—';
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return value;
  const pad = (n: number) => String(n).padStart(2, '0');
  // Render in UTC so the audit-friendly timestamp is identical across
  // viewer timezones — important when a Chinese hospital and a Beijing
  // reviewer both look at the same trial row.
  return `${date.getUTCFullYear()}-${pad(date.getUTCMonth() + 1)}-${pad(date.getUTCDate())} ${pad(
    date.getUTCHours(),
  )}:${pad(date.getUTCMinutes())}:${pad(date.getUTCSeconds())}`;
}

export function formatScore(value?: number | null): string {
  if (value === undefined || value === null || Number.isNaN(value)) return '—';
  return value.toFixed(3);
}

const TRIAL_STATE_LABEL: Record<TrialState, string> = {
  accepted: '已受理',
  running: '运行中',
  completed: '已完成',
  failed: '失败',
};

const TRIAL_STATE_TONE: Record<TrialState, string> = {
  accepted: '#1e40af',
  running: '#b45309',
  completed: '#15803d',
  failed: '#b91c1c',
};

export function trialStateLabel(state: TrialState): string {
  return TRIAL_STATE_LABEL[state] ?? state;
}

export function trialStateColor(state: TrialState): string {
  return TRIAL_STATE_TONE[state] ?? '#475569';
}

const GATE_STATE_LABEL: Record<Exclude<GateState, ''>, string> = {
  draft: '草稿',
  statistician_signed: '统计员已签',
  ops_signed: '运维已签',
  approved: '已签发',
};

const GATE_STATE_TONE: Record<Exclude<GateState, ''>, string> = {
  draft: '#475569',
  statistician_signed: '#1d4ed8',
  ops_signed: '#7c3aed',
  approved: '#15803d',
};

export function gateStateLabel(state?: GateState): string {
  if (!state) return '未登记';
  return GATE_STATE_LABEL[state] ?? state;
}

export function gateStateColor(state?: GateState): string {
  if (!state) return '#94a3b8';
  return GATE_STATE_TONE[state] ?? '#475569';
}

export function gateStateOrder(state?: GateState): number {
  switch (state) {
    case 'draft':
      return 0;
    case 'statistician_signed':
      return 1;
    case 'ops_signed':
      return 2;
    case 'approved':
      return 3;
    default:
      return -1;
  }
}

export function isFullySigned(state?: GateState): boolean {
  return state === 'approved';
}

export function shortHash(hash?: string): string {
  if (!hash) return '—';
  if (hash.length <= 12) return hash;
  return `${hash.slice(0, 8)}…${hash.slice(-4)}`;
}

export function formatValue(value: unknown): string {
  if (value === undefined || value === null) return '—';
  if (typeof value === 'object') {
    try {
      return JSON.stringify(value);
    } catch {
      return String(value);
    }
  }
  return String(value);
}
