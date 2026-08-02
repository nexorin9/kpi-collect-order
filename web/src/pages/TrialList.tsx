import React, { useCallback, useEffect, useMemo, useState } from 'react';
import { Link } from 'react-router-dom';

import { ApiClient, ApiClientError, type ListTrialsParams } from '../api/client';
import type { TrialRecord, TrialState } from '../api/types';
import { EmptyState, ErrorState, LoadingState } from '../components/StateViews';
import {
  formatDateTime,
  formatScore,
  gateStateColor,
  gateStateLabel,
  trialStateColor,
  trialStateLabel,
} from '../lib/format';

// TrialList powers the 试验列表 page.  It loads trials via
// /v1/trials/?... with the current filter / sort / pagination state,
// then renders the table with per-row links to TrialDetail.

interface TrialListProps {
  client?: ApiClient;
}

const STATE_OPTIONS: { value: '' | TrialState; label: string }[] = [
  { value: '', label: '全部状态' },
  { value: 'accepted', label: '已受理' },
  { value: 'running', label: '运行中' },
  { value: 'completed', label: '已完成' },
  { value: 'failed', label: '失败' },
];

const TRIGGER_OPTIONS: { value: string; label: string }[] = [
  { value: '', label: '全部触发源' },
  { value: 'airflow', label: 'Airflow' },
  { value: 'dolphinscheduler', label: 'DolphinScheduler' },
  { value: 'tds', label: 'TDS' },
];

const GATE_OPTIONS: { value: string; label: string }[] = [
  { value: '', label: '全部门禁' },
  { value: 'draft', label: '草稿' },
  { value: 'statistician_signed', label: '统计员已签' },
  { value: 'ops_signed', label: '运维已签' },
  { value: 'approved', label: '已签发' },
];

const SORT_OPTIONS: { value: NonNullable<ListTrialsParams['sort']>; label: string }[] = [
  { value: 'started_at', label: '开始时间' },
  { value: 'updated_at', label: '更新时间' },
  { value: 'best_score', label: '评分' },
  { value: 'trial_id', label: '试验 ID' },
];

// Quick chips for the score range — matches the "hard-constraint score
// bands" used in the worker.  Operators look at low scores to find
// trials that tripped unready_read / cycle / missing_node stamps and
// still need follow-up.
const SCORE_PRESETS: { label: string; min?: number; max?: number }[] = [
  { label: '全部评分', min: undefined, max: undefined },
  { label: '高分量 (≥0.5)', min: 0.5, max: undefined },
  { label: '中段 (0..0.5)', min: 0, max: 0.5 },
  { label: '已淘汰 (≤0)', min: undefined, max: 0 },
  { label: '自定义', min: undefined, max: undefined },
];

function parseScore(input: string): number | undefined {
  if (input === '' || input === null || input === undefined) return undefined;
  const n = Number(input);
  if (!Number.isFinite(n)) return undefined;
  return n;
}

export const TrialList: React.FC<TrialListProps> = ({ client }) => {
  const api = useMemo(() => client ?? new ApiClient(), [client]);

  const [stateFilter, setStateFilter] = useState<string>('');
  const [triggerFilter, setTriggerFilter] = useState<string>('');
  const [gateFilter, setGateFilter] = useState<string>('');
  const [sortKey, setSortKey] = useState<NonNullable<ListTrialsParams['sort']>>('started_at');
  const [sortDir, setSortDir] = useState<NonNullable<ListTrialsParams['dir']>>('desc');
  const [pageSize, setPageSize] = useState<number>(20);
  const [offset, setOffset] = useState<number>(0);
  // Score range — drives min_score / max_score query params.  Empty
  // inputs intentionally mean "no bound" so that operators can clamp
  // only one side at a time.
  const [minScore, setMinScore] = useState<string>('');
  const [maxScore, setMaxScore] = useState<string>('');
  const [scorePreset, setScorePreset] = useState<string>('all');

  const [trials, setTrials] = useState<TrialRecord[]>([]);
  const [total, setTotal] = useState<number>(0);
  const [loading, setLoading] = useState<boolean>(false);
  const [error, setError] = useState<Error | null>(null);

  const parsedMin = parseScore(minScore);
  const parsedMax = parseScore(maxScore);
  const scoreRangeInvalid =
    parsedMin !== undefined &&
    parsedMax !== undefined &&
    Number.isFinite(parsedMin) &&
    Number.isFinite(parsedMax) &&
    parsedMin > parsedMax;

  const load = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const params: ListTrialsParams = {
        limit: pageSize,
        offset,
        sort: sortKey,
        dir: sortDir,
      };
      if (stateFilter) params.state = stateFilter;
      if (triggerFilter) params.trigger = triggerFilter;
      if (gateFilter) params.gate = gateFilter;
      if (parsedMin !== undefined) params.min_score = parsedMin;
      if (parsedMax !== undefined) params.max_score = parsedMax;
      const result = await api.listTrials(params);
      setTrials(result.trials);
      setTotal(result.total);
    } catch (e) {
      setError(e instanceof Error ? e : new Error(String(e)));
    } finally {
      setLoading(false);
    }
  }, [api, pageSize, offset, sortKey, sortDir, stateFilter, triggerFilter, gateFilter, parsedMin, parsedMax]);

  useEffect(() => {
    load();
  }, [load]);

  // Reset paging whenever a filter changes — otherwise the operator
  // could land on an empty offset page from the previous filter.
  useEffect(() => {
    setOffset(0);
  }, [stateFilter, triggerFilter, gateFilter, sortKey, sortDir, pageSize, minScore, maxScore]);

  // Score preset chips: snap min/max inputs back to preset values, but
  // do not override a manual edit once the operator has tweaked the
  // inputs.  We always update preset state so the select stays in sync.
  const applyScorePreset = useCallback((label: string) => {
    setScorePreset(label);
    const preset = SCORE_PRESETS.find((p) => p.label === label);
    if (!preset) return;
    setMinScore(preset.min === undefined ? '' : String(preset.min));
    setMaxScore(preset.max === undefined ? '' : String(preset.max));
  }, []);

  const pageCount = Math.max(1, Math.ceil(total / pageSize));
  const currentPage = Math.floor(offset / pageSize) + 1;

  return (
    <section data-testid="trial-list" style={{ padding: 24 }}>
      <header style={{ marginBottom: 16 }}>
        <h1 style={{ margin: 0 }}>试验列表</h1>
        <p style={{ color: '#64748b', marginTop: 4 }}>
          按状态、触发源与门禁阶段筛选月度到数回放试验。
        </p>
      </header>

      <div
        data-testid="trial-list-filters"
        style={{
          display: 'flex',
          gap: 12,
          flexWrap: 'wrap',
          padding: 12,
          background: '#f1f5f9',
          borderRadius: 8,
          marginBottom: 12,
        }}
      >
        <label style={filterLabelStyle}>
          <span>状态</span>
          <select
            data-testid="filter-state"
            value={stateFilter}
            onChange={(e) => setStateFilter(e.target.value)}
          >
            {STATE_OPTIONS.map((opt) => (
              <option key={opt.value} value={opt.value}>
                {opt.label}
              </option>
            ))}
          </select>
        </label>
        <label style={filterLabelStyle}>
          <span>触发源</span>
          <select
            data-testid="filter-trigger"
            value={triggerFilter}
            onChange={(e) => setTriggerFilter(e.target.value)}
          >
            {TRIGGER_OPTIONS.map((opt) => (
              <option key={opt.value} value={opt.value}>
                {opt.label}
              </option>
            ))}
          </select>
        </label>
        <label style={filterLabelStyle}>
          <span>门禁</span>
          <select
            data-testid="filter-gate"
            value={gateFilter}
            onChange={(e) => setGateFilter(e.target.value)}
          >
            {GATE_OPTIONS.map((opt) => (
              <option key={opt.value} value={opt.value}>
                {opt.label}
              </option>
            ))}
          </select>
        </label>
        <label style={filterLabelStyle}>
          <span>排序</span>
          <select
            data-testid="filter-sort"
            value={sortKey}
            onChange={(e) => setSortKey(e.target.value as NonNullable<ListTrialsParams['sort']>)}
          >
            {SORT_OPTIONS.map((opt) => (
              <option key={opt.value} value={opt.value}>
                {opt.label}
              </option>
            ))}
          </select>
        </label>
        <label style={filterLabelStyle}>
          <span>方向</span>
          <select
            data-testid="filter-dir"
            value={sortDir}
            onChange={(e) => setSortDir(e.target.value as NonNullable<ListTrialsParams['dir']>)}
          >
            <option value="desc">降序</option>
            <option value="asc">升序</option>
          </select>
        </label>
        <label style={filterLabelStyle}>
          <span>每页</span>
          <select
            data-testid="filter-page-size"
            value={pageSize}
            onChange={(e) => setPageSize(Number(e.target.value))}
          >
            <option value={10}>10</option>
            <option value={20}>20</option>
            <option value={50}>50</option>
            <option value={100}>100</option>
          </select>
        </label>
        <label style={filterLabelStyle}>
          <span>评分区间</span>
          <select
            data-testid="filter-score-preset"
            value={scorePreset}
            onChange={(e) => applyScorePreset(e.target.value)}
          >
            {SCORE_PRESETS.map((preset) => (
              <option key={preset.label} value={preset.label}>
                {preset.label}
              </option>
            ))}
          </select>
        </label>
        <label style={filterLabelStyle}>
          <span>最低分</span>
          <input
            data-testid="filter-min-score"
            type="number"
            inputMode="decimal"
            step="0.1"
            placeholder="不限"
            value={minScore}
            onChange={(e) => {
              setMinScore(e.target.value);
              setScorePreset('自定义');
            }}
            style={inputStyle}
          />
        </label>
        <label style={filterLabelStyle}>
          <span>最高分</span>
          <input
            data-testid="filter-max-score"
            type="number"
            inputMode="decimal"
            step="0.1"
            placeholder="不限"
            value={maxScore}
            onChange={(e) => {
              setMaxScore(e.target.value);
              setScorePreset('自定义');
            }}
            style={inputStyle}
          />
        </label>
      </div>

      {scoreRangeInvalid && (
        <p
          data-testid="score-range-warning"
          style={{ color: '#b91c1c', fontSize: 12, margin: '4px 12px 12px' }}
        >
          提示：最低分高于最高分，请调整区间或选择「全部评分」清空。
        </p>
      )}

      {loading && <LoadingState message="正在加载试验列表…" />}
      {error && <ErrorState error={error} onRetry={load} />}
      {!loading && !error && trials.length === 0 && (
        <EmptyState
          title="暂无试验"
          hint="试着放宽筛选条件，或者在「运行 demo.sh」后重新进入此页。"
        />
      )}

      {!loading && !error && trials.length > 0 && (
        <>
          <div data-testid="trial-list-summary" style={{ marginBottom: 8, color: '#475569' }}>
            共 {total} 条 · 第 {currentPage}/{pageCount} 页
          </div>
          <table
            data-testid="trial-list-table"
            style={{ width: '100%', borderCollapse: 'collapse', background: '#fff' }}
          >
            <thead>
              <tr style={{ background: '#e2e8f0', textAlign: 'left' }}>
                <th style={th}>试验 ID</th>
                <th style={th}>状态</th>
                <th style={th}>触发源</th>
                <th style={th}>评分</th>
                <th style={th}>门禁</th>
                <th style={th}>开始时间</th>
                <th style={th}>操作</th>
              </tr>
            </thead>
            <tbody>
              {trials.map((tr) => (
                <tr
                  key={tr.trial_id}
                  data-testid={`trial-row-${tr.trial_id}`}
                  style={{ borderBottom: '1px solid #e2e8f0' }}
                >
                  <td style={tdMono}>{tr.trial_id}</td>
                  <td style={td}>
                    <span
                      style={{
                        color: trialStateColor(tr.state),
                        fontWeight: 600,
                      }}
                    >
                      {trialStateLabel(tr.state)}
                    </span>
                  </td>
                  <td style={td}>{tr.target_scheduler || '—'}</td>
                  <td style={tdNumeric}>{formatScore(tr.best_score)}</td>
                  <td style={td}>
                    <span style={{ color: gateStateColor(tr.gate_state) }}>
                      {gateStateLabel(tr.gate_state)}
                    </span>
                  </td>
                  <td style={td}>{formatDateTime(tr.started_at)}</td>
                  <td style={td}>
                    <Link to={`/trials/${encodeURIComponent(tr.trial_id)}`}>详情</Link>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>

          <div
            data-testid="trial-list-pagination"
            style={{ display: 'flex', gap: 8, marginTop: 12, alignItems: 'center' }}
          >
            <button
              type="button"
              data-testid="page-prev"
              disabled={offset === 0 || loading}
              onClick={() => setOffset(Math.max(0, offset - pageSize))}
            >
              上一页
            </button>
            <span>
              {currentPage} / {pageCount}
            </span>
            <button
              type="button"
              data-testid="page-next"
              disabled={offset + pageSize >= total || loading}
              onClick={() => setOffset(offset + pageSize)}
            >
              下一页
            </button>
          </div>
        </>
      )}

      {error instanceof ApiClientError && (
        <p style={{ color: '#b91c1c', marginTop: 8 }}>提示：HTTP {error.status}</p>
      )}
    </section>
  );
};

const filterLabelStyle: React.CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  fontSize: 12,
  color: '#475569',
  gap: 4,
};

const inputStyle: React.CSSProperties = {
  padding: '4px 8px',
  border: '1px solid #cbd5f5',
  borderRadius: 4,
  fontSize: 13,
  background: '#fff',
  minWidth: 80,
};

const th: React.CSSProperties = {
  padding: '8px 12px',
  fontWeight: 600,
  fontSize: 13,
};

const td: React.CSSProperties = {
  padding: '8px 12px',
  fontSize: 13,
};

const tdMono: React.CSSProperties = {
  ...td,
  fontFamily: 'ui-monospace, SFMono-Regular, Menlo, monospace',
  fontSize: 12,
};

const tdNumeric: React.CSSProperties = {
  ...td,
  fontVariantNumeric: 'tabular-nums',
  textAlign: 'right',
};
