import React, { useCallback, useEffect, useMemo, useState } from 'react';
import { Link, useParams } from 'react-router-dom';

import { ApiClient } from '../api/client';
import type { DryRunAdapterResult, DryRunPatch, GetTrialResponse } from '../api/types';
import { EmptyState, ErrorState, LoadingState } from '../components/StateViews';
import { VirtualLogList } from '../components/VirtualLogList';
import {
  formatDateTime,
  formatScore,
  formatValue,
  gateStateColor,
  gateStateLabel,
  shortHash,
  trialStateColor,
  trialStateLabel,
} from '../lib/format';

interface TrialDetailProps {
  client?: ApiClient;
}

export interface LogEntry {
  trial_id?: string;
  round?: number;
  candidate_id?: string;
  target_node?: string;
  key?: string;
  value?: unknown;
  punctuality?: number;
  scan_ratio?: number;
  unready_reads?: number;
  score?: number;
  decision?: string;
  reason?: string;
  first_divergence_event?: string;
  progress?: number;
  plan_hash?: string;
}

export interface LogResponse {
  trial_id: string;
  path: string;
  count: number;
  entries: LogEntry[];
}

export const TrialDetail: React.FC<TrialDetailProps> = ({ client }) => {
  const { trialId = '' } = useParams<{ trialId: string }>();
  const api = useMemo(() => client ?? new ApiClient(), [client]);

  const [trial, setTrial] = useState<GetTrialResponse | null>(null);
  const [patch, setPatch] = useState<DryRunPatch | null>(null);
  const [log, setLog] = useState<LogResponse | null>(null);
  const [dryRun, setDryRun] = useState<DryRunAdapterResult | null>(null);

  const [loading, setLoading] = useState<boolean>(true);
  const [error, setError] = useState<Error | null>(null);
  const [patchError, setPatchError] = useState<Error | null>(null);
  const [logError, setLogError] = useState<Error | null>(null);

  const load = useCallback(async () => {
    setLoading(true);
    setError(null);
    setPatch(null);
    setLog(null);
    setDryRun(null);
    setPatchError(null);
    setLogError(null);

    try {
      const trialResp = await api.getTrial(trialId);
      setTrial(trialResp);
      if (trialResp.patch_available) {
        try {
          const patchResp = await api.getPatch(trialId);
          setPatch(patchResp);
          try {
            const dr = await api.getDryRun(trialId);
            setDryRun(dr);
          } catch (drErr) {
            setDryRun({
              trial_id: trialId,
              adapter: 'unknown',
              result: {},
              error: drErr instanceof Error ? drErr.message : String(drErr),
            });
          }
        } catch (pe) {
          setPatchError(pe instanceof Error ? pe : new Error(String(pe)));
        }
      }
      try {
        const logResp = await fetchLog(api, trialId);
        setLog(logResp);
      } catch (le) {
        setLogError(le instanceof Error ? le : new Error(String(le)));
      }
    } catch (e) {
      setError(e instanceof Error ? e : new Error(String(e)));
    } finally {
      setLoading(false);
    }
  }, [api, trialId]);

  useEffect(() => {
    load();
  }, [load]);

  if (loading) {
    return <LoadingState message="正在加载试验详情…" />;
  }
  if (error || !trial) {
    return <ErrorState error={error ?? new Error('未找到试验')} onRetry={load} />;
  }

  const record = trial.trial;
  const hasPatch = Boolean(patch);
  const divergence = (log?.entries ?? []).find((e) => e.first_divergence_event);

  return (
    <section data-testid="trial-detail" style={{ padding: 24, maxWidth: 1100 }}>
      <div style={{ marginBottom: 12 }}>
        <Link to="/trials">← 返回试验列表</Link>
      </div>
      <header style={{ marginBottom: 16 }}>
        <h1 style={{ margin: 0 }}>试验详情</h1>
        <p
          style={{
            color: '#475569',
            fontFamily: 'ui-monospace, SFMono-Regular, Menlo, monospace',
            fontSize: 13,
            marginTop: 4,
          }}
        >
          {record.trial_id}
        </p>
      </header>

      <TrialSummaryCards record={record} />

      {record.reason && (
        <div
          style={{
            padding: 12,
            background: '#fef9c3',
            border: '1px solid #fde68a',
            borderRadius: 8,
            marginBottom: 16,
          }}
        >
          <strong>原因：</strong>
          {record.reason}
        </div>
      )}

      <FirstDivergenceCard divergence={divergence} />

      <section style={sectionStyle}>
        <h2 style={sectionTitle}>补丁</h2>
        {!trial.patch_available && (
          <EmptyState title="尚未生成补丁" hint="需要 trial.state=completed 且 worker 找到候选。" />
        )}
        {patchError && <ErrorState error={patchError} onRetry={load} />}
        {hasPatch && patch && (
          <div data-testid="patch-summary">
            <PatchDiffCard patch={patch} />
            <ImpactNodesList payload={patch.payload} />
            {dryRun && <DryRunAdapterBlock dryRun={dryRun} />}
            <div style={{ marginTop: 16 }}>
              <Link
                to={`/trials/${encodeURIComponent(record.trial_id)}/promote`}
                data-testid="goto-promote"
                style={{
                  display: 'inline-block',
                  padding: '8px 16px',
                  background: '#1d4ed8',
                  color: '#fff',
                  borderRadius: 6,
                  textDecoration: 'none',
                }}
              >
                进入双签页面 →
              </Link>
            </div>
          </div>
        )}
      </section>

      <section style={sectionStyle}>
        <h2 style={sectionTitle}>Keep / Discard 日志</h2>
        {logError && <ErrorState error={logError} onRetry={load} />}
        {!logError && log && log.count === 0 && (
          <EmptyState title="暂无日志" hint="worker 还未写出 keep_discard.log。" />
        )}
        {log && log.entries.length > 0 && (
          <KeepDiscardLogTable entries={log.entries} />
        )}
      </section>
    </section>
  );
};

// ===== Sub-components =====

export const TrialSummaryCards: React.FC<{ record: GetTrialResponse['trial'] }> = ({
  record,
}) => (
  <div
    data-testid="trial-detail-summary"
    style={{
      display: 'grid',
      gridTemplateColumns: 'repeat(auto-fit, minmax(180px, 1fr))',
      gap: 12,
      marginBottom: 16,
    }}
  >
    <SummaryCard label="状态">
      <span style={{ color: trialStateColor(record.state), fontWeight: 600 }}>
        {trialStateLabel(record.state)}
      </span>
    </SummaryCard>
    <SummaryCard label="触发源">{record.target_scheduler || '—'}</SummaryCard>
    <SummaryCard label="操作">{record.op || '—'}</SummaryCard>
    <SummaryCard label="评分">{formatScore(record.best_score)}</SummaryCard>
    <SummaryCard label="门禁">
      <span style={{ color: gateStateColor(record.gate_state) }}>
        {gateStateLabel(record.gate_state)}
      </span>
    </SummaryCard>
    <SummaryCard label="开始时间">{formatDateTime(record.started_at)}</SummaryCard>
    <SummaryCard label="更新时间">{formatDateTime(record.updated_at)}</SummaryCard>
    <SummaryCard label="完成时间">{formatDateTime(record.finished_at)}</SummaryCard>
    <SummaryCard label="计划哈希">
      <code title={record.plan_hash ?? ''} style={{ fontSize: 12 }}>
        {shortHash(record.plan_hash)}
      </code>
    </SummaryCard>
  </div>
);

export const FirstDivergenceCard: React.FC<{ divergence: LogEntry | undefined }> = ({
  divergence,
}) => (
  <section style={sectionStyle}>
    <h2 style={sectionTitle}>候选评分与首个分叉</h2>
    {divergence ? (
      <div data-testid="first-divergence">
        <div>
          <strong>首个分叉事件：</strong>
          <code style={{ marginLeft: 8 }}>{divergence.first_divergence_event}</code>
        </div>
        <div style={{ marginTop: 4 }}>
          <strong>候选：</strong>
          {divergence.candidate_id}（节点 {divergence.target_node} · {divergence.key} ={' '}
          {formatValue(divergence.value)}）
        </div>
        <div style={{ marginTop: 4 }}>
          <strong>评分分量：</strong>
          准时率 {divergence.punctuality?.toFixed(3) ?? '—'} · 扫描量{' '}
          {divergence.scan_ratio?.toFixed(3) ?? '—'} · 未齐读取{' '}
          {divergence.unready_reads ?? '—'}
        </div>
      </div>
    ) : (
      <p style={{ color: '#64748b' }}>本试验没有触发首个分叉事件。</p>
    )}
  </section>
);

export const PatchDiffCard: React.FC<{ patch: DryRunPatch }> = ({ patch }) => (
  <div data-testid="patch-diff-card">
    <DiffView title="目标调度器" before="—" after={patch.target_scheduler} />
    <DiffView title="操作" before="—" after={patch.op} />
    <DiffView
      title="计划哈希"
      before="—"
      after={<code>{shortHash(patch.plan_hash)}</code>}
    />
    <DiffView title="需要双签" before="—" after={patch.requires_signoff.join(', ')} />
  </div>
);

export const ImpactNodesList: React.FC<{ payload: DryRunPatch['payload'] }> = ({
  payload,
}) => (
  <div>
    <h3 style={{ marginTop: 12 }}>影响节点</h3>
    <ul data-testid="impact-nodes" style={{ paddingLeft: 18 }}>
      <li>
        target_node = <code>{formatValue(payload.target_node)}</code>
      </li>
      <li>
        key = <code>{formatValue(payload.key)}</code>
      </li>
      <li>
        value = <code>{formatValue(payload.value)}</code>
      </li>
      <li>
        candidate_id = <code>{formatValue(payload.candidate_id)}</code>
      </li>
    </ul>
  </div>
);

export const DryRunAdapterBlock: React.FC<{ dryRun: DryRunAdapterResult }> = ({
  dryRun,
}) => (
  <div style={{ marginTop: 12 }}>
    <h3>适配器 dry-run</h3>
    <div style={{ color: '#475569', fontSize: 13, marginBottom: 4 }}>
      adapter={dryRun.adapter}
      {dryRun.error && <span style={{ color: '#b91c1c' }}> · {dryRun.error}</span>}
    </div>
    <pre data-testid="dryrun-result" style={preStyle}>
      {JSON.stringify(dryRun.result, null, 2)}
    </pre>
  </div>
);

/**
 * Keep / Discard log table using virtual scrolling.
 *
 * The log may have hundreds to thousands of rows on month-end runs; the
 * `VirtualLogList` mounts only the rows in the visible viewport plus an
 * overscan buffer. Rows are clickable: clicking expands a "评分分解 JSON"
 * panel that surfaces the full row payload for the operator to copy into
 * WeCom / OA attachments.
 */
const VIRTUAL_ROW_HEIGHT = 36;
const VIRTUAL_VIEWPORT_HEIGHT = 360;

export const KeepDiscardLogTable: React.FC<{ entries: readonly LogEntry[] }> = ({
  entries,
}) => {
  const [expandedIndex, setExpandedIndex] = useState<number | null>(null);

  const handleRowClick = useCallback((index: number) => {
    setExpandedIndex((prev) => (prev === index ? null : index));
  }, []);

  return (
    <div>
      <div
        style={{
          display: 'grid',
          gridTemplateColumns:
            '60px 140px 100px 180px 70px 70px 70px 1fr',
          gap: 0,
          padding: '6px 8px',
          background: '#e2e8f0',
          fontSize: 12,
          fontWeight: 600,
        }}
      >
        <span>轮次</span>
        <span>候选</span>
        <span>节点</span>
        <span>键/值</span>
        <span>决策</span>
        <span>评分</span>
        <span>未齐读取</span>
        <span>首个分叉</span>
      </div>
      <VirtualLogList
        rows={entries}
        rowHeight={VIRTUAL_ROW_HEIGHT}
        height={VIRTUAL_VIEWPORT_HEIGHT}
        testId="keep-discard-log"
        getKey={(row, index) => `${row.candidate_id ?? 'row'}-${index}`}
        renderRow={(row, index) => (
          <LogRow
            entry={row}
            index={index}
            expanded={expandedIndex === index}
            onToggle={handleRowClick}
          />
        )}
      />
      {expandedIndex !== null && entries[expandedIndex] && (
        <ExpandedLogPanel entry={entries[expandedIndex]} index={expandedIndex} />
      )}
    </div>
  );
};

const LogRow: React.FC<{
  entry: LogEntry;
  index: number;
  expanded: boolean;
  onToggle: (index: number) => void;
}> = ({ entry, index, expanded, onToggle }) => {
  const cellStyle: React.CSSProperties = {
    padding: '6px 8px',
    fontSize: 12,
    borderBottom: '1px solid #f1f5f9',
    display: 'flex',
    alignItems: 'center',
    overflow: 'hidden',
    textOverflow: 'ellipsis',
    whiteSpace: 'nowrap',
    background: expanded ? '#fef9c3' : 'transparent',
  };
  return (
    <div
      role="button"
      tabIndex={0}
      aria-expanded={expanded}
      data-testid={`log-row-${index}`}
      onClick={() => onToggle(index)}
      onKeyDown={(e) => {
        if (e.key === 'Enter' || e.key === ' ') {
          e.preventDefault();
          onToggle(index);
        }
      }}
      style={{
        display: 'grid',
        gridTemplateColumns:
          '60px 140px 100px 180px 70px 70px 70px 1fr',
        gap: 0,
        height: '100%',
        cursor: 'pointer',
      }}
    >
      <span style={cellStyle}>{entry.round ?? '—'}</span>
      <span style={{ ...cellStyle, fontFamily: 'ui-monospace, SFMono-Regular, Menlo, monospace' }}>
        {entry.candidate_id ?? '—'}
      </span>
      <span style={cellStyle}>{entry.target_node ?? '—'}</span>
      <span style={cellStyle}>
        <code>{entry.key ?? '—'}</code> = {formatValue(entry.value)}
      </span>
      <span
        style={{
          ...cellStyle,
          color: entry.decision === 'keep' ? '#15803d' : '#b91c1c',
          fontWeight: 600,
        }}
      >
        {entry.decision ?? '—'}
      </span>
      <span style={{ ...cellStyle, textAlign: 'right', fontVariantNumeric: 'tabular-nums' }}>
        {formatScore(entry.score)}
      </span>
      <span style={{ ...cellStyle, textAlign: 'right' }}>{entry.unready_reads ?? '—'}</span>
      <span
        style={{
          ...cellStyle,
          fontFamily: 'ui-monospace, SFMono-Regular, Menlo, monospace',
        }}
      >
        {entry.first_divergence_event || '—'}
      </span>
    </div>
  );
};

const ExpandedLogPanel: React.FC<{ entry: LogEntry; index: number }> = ({ entry, index }) => (
  <div
    data-testid={`log-row-${index}-detail`}
    style={{
      marginTop: 8,
      padding: 12,
      background: '#0f172a',
      color: '#f8fafc',
      borderRadius: 6,
      fontSize: 12,
    }}
  >
    <div style={{ fontWeight: 600, marginBottom: 6 }}>评分分解 JSON</div>
    <pre style={preStyleDark}>{JSON.stringify(entry, null, 2)}</pre>
  </div>
);

// ===== Inline helpers =====

export const SummaryCard: React.FC<{ label: string; children: React.ReactNode }> = ({
  label,
  children,
}) => (
  <div
    style={{
      background: '#f8fafc',
      border: '1px solid #e2e8f0',
      borderRadius: 8,
      padding: 12,
    }}
  >
    <div style={{ fontSize: 12, color: '#64748b', marginBottom: 4 }}>{label}</div>
    <div style={{ fontSize: 14 }}>{children}</div>
  </div>
);

export const DiffView: React.FC<{
  title: string;
  before: React.ReactNode;
  after: React.ReactNode;
}> = ({ title, before, after }) => (
  <div
    style={{
      display: 'grid',
      gridTemplateColumns: '120px 1fr 1fr',
      gap: 8,
      padding: '6px 0',
      borderBottom: '1px solid #f1f5f9',
    }}
  >
    <div style={{ color: '#64748b' }}>{title}</div>
    <div style={{ color: '#94a3b8' }}>{before}</div>
    <div style={{ fontWeight: 600 }}>{after}</div>
  </div>
);

const sectionStyle: React.CSSProperties = {
  background: '#fff',
  border: '1px solid #e2e8f0',
  borderRadius: 8,
  padding: 16,
  marginBottom: 16,
};

const sectionTitle: React.CSSProperties = { margin: '0 0 12px 0', fontSize: 16 };

const preStyle: React.CSSProperties = {
  background: '#0f172a',
  color: '#f8fafc',
  padding: 12,
  borderRadius: 6,
  fontSize: 12,
  overflowX: 'auto',
};

const preStyleDark: React.CSSProperties = {
  background: 'transparent',
  color: '#f8fafc',
  padding: 0,
  fontSize: 12,
  overflowX: 'auto',
  margin: 0,
};

// fetchLog lives next to the page because it is only used here.  The
// endpoint is intentionally not on the API client so the client stays
// minimal — TrialDetail is the only consumer.
async function fetchLog(api: ApiClient, trialId: string): Promise<LogResponse> {
  void api;
  const resp = await fetch(`/v1/trials/${encodeURIComponent(trialId)}/log`);
  if (!resp.ok) {
    const text = await resp.text();
    throw new Error(`log: HTTP ${resp.status} ${text}`);
  }
  return (await resp.json()) as LogResponse;
}