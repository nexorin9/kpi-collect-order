import React, { useCallback, useEffect, useMemo, useState } from 'react';
import { Link, useParams } from 'react-router-dom';

import { ApiClient, ApiClientError } from '../api/client';
import type {
  DryRunPatch,
  GateRecord,
  GateState,
  GetTrialResponse,
  PromoteResponse,
} from '../api/types';
import { EmptyState, ErrorState, LoadingState } from '../components/StateViews';
import {
  formatDateTime,
  formatValue,
  gateStateColor,
  gateStateLabel,
  gateStateOrder,
  shortHash,
  trialStateColor,
  trialStateLabel,
} from '../lib/format';

interface PromoteProps {
  client?: ApiClient;
}

interface SignState {
  apiKey: string;
  statisticianSigner: string;
  opsSigner: string;
}

interface PromoteResultState {
  type: 'success' | 'error';
  message: string;
  details?: string;
}

export const Promote: React.FC<PromoteProps> = ({ client }) => {
  const { trialId = '' } = useParams<{ trialId: string }>();
  const api = useMemo(() => client ?? new ApiClient(), [client]);

  const [trial, setTrial] = useState<GetTrialResponse | null>(null);
  const [patch, setPatch] = useState<DryRunPatch | null>(null);
  const [gate, setGate] = useState<GateRecord | null>(null);
  const [loading, setLoading] = useState<boolean>(true);
  const [loadError, setLoadError] = useState<Error | null>(null);

  const [sign, setSign] = useState<SignState>({
    apiKey: 'mock-api-key',
    statisticianSigner: '',
    opsSigner: '',
  });
  const [signBusy, setSignBusy] = useState<boolean>(false);
  const [signError, setSignError] = useState<string | null>(null);

  const [promoteBusy, setPromoteBusy] = useState<boolean>(false);
  const [promoteResult, setPromoteResult] = useState<PromoteResultState | null>(null);
  const [executionPatch, setExecutionPatch] = useState<PromoteResponse['execution_patch'] | null>(
    null,
  );
  const [notificationArtifacts, setNotificationArtifacts] = useState<string[]>([]);

  const load = useCallback(async () => {
    setLoading(true);
    setLoadError(null);
    try {
      const trialResp = await api.getTrial(trialId);
      setTrial(trialResp);
      if (trialResp.patch_available) {
        try {
          const patchResp = await api.getPatch(trialId);
          setPatch(patchResp);
        } catch (e) {
          // patch endpoint may 409 if state != completed; capture and
          // show inline rather than blocking the page.
          setLoadError(e instanceof Error ? e : new Error(String(e)));
        }
      }
      // Hydrate the gate from the trial record's signatures. The Go
      // server only returns gate state on the trial record, so we
      // synthesise a GateRecord view from that.
      if (trialResp.trial.gate_state) {
        setGate({
          trial_id: trialResp.trial.trial_id,
          state: trialResp.trial.gate_state,
          plan_hash: trialResp.trial.plan_hash ?? '',
          target_scheduler: trialResp.trial.target_scheduler,
          op: trialResp.trial.op,
          signatures: {},
        });
      }
    } catch (e) {
      setLoadError(e instanceof Error ? e : new Error(String(e)));
    } finally {
      setLoading(false);
    }
  }, [api, trialId]);

  useEffect(() => {
    load();
  }, [load]);

  const record = trial?.trial;
  const hasPatch = Boolean(patch);

  const handleSign = useCallback(
    async (role: 'statistician' | 'ops') => {
      if (!record) return;
      const signer = role === 'statistician' ? sign.statisticianSigner : sign.opsSigner;
      if (!signer.trim()) {
        setSignError(`请先填写 ${role === 'statistician' ? '统计员' : '运维'} 签名人`);
        return;
      }
      if (!sign.apiKey.trim()) {
        setSignError('请先填写 API Key');
        return;
      }
      if (!record.plan_hash) {
        setSignError('试验缺少 plan_hash，无法签名');
        return;
      }
      setSignBusy(true);
      setSignError(null);
      try {
        const resp = await api.sign(record.trial_id, {
          api_key: sign.apiKey,
          plan_hash: record.plan_hash,
          role,
          signer: signer.trim(),
        });
        setGate(resp.gate);
      } catch (e) {
        const message =
          e instanceof ApiClientError ? e.message : e instanceof Error ? e.message : String(e);
        setSignError(`${role} 签名失败：${message}`);
      } finally {
        setSignBusy(false);
      }
    },
    [api, record, sign],
  );

  const handlePromote = useCallback(async () => {
    if (!record) return;
    if (!sign.apiKey.trim()) {
      setPromoteResult({ type: 'error', message: '请先填写 API Key' });
      return;
    }
    if (!sign.statisticianSigner.trim() || !sign.opsSigner.trim()) {
      setPromoteResult({
        type: 'error',
        message: '统计员与运维双方签名人都必须填写后才能 promote。',
      });
      return;
    }
    if (!record.plan_hash) {
      setPromoteResult({ type: 'error', message: '试验缺少 plan_hash，无法 promote。' });
      return;
    }
    setPromoteBusy(true);
    setPromoteResult(null);
    try {
      const resp = await api.promote(record.trial_id, {
        api_key: sign.apiKey,
        plan_hash: record.plan_hash,
        statistician: sign.statisticianSigner.trim(),
        ops: sign.opsSigner.trim(),
      });
      setGate(resp.gate);
      setExecutionPatch(resp.execution_patch);
      setNotificationArtifacts(resp.notifications?.artifacts ?? []);
      setPromoteResult({
        type: 'success',
        message: `已生成执行补丁（mode=${resp.execution_patch.mode}）。`,
      });
    } catch (e) {
      if (e instanceof ApiClientError) {
        const requiresManualConfirmation = e.status === 403;
        setPromoteResult({
          type: 'error',
          message: requiresManualConfirmation
            ? '双签门禁拒绝执行：请完成统计员与运维人工确认后重试。'
            : `promote 失败：${e.message}`,
          details: requiresManualConfirmation
            ? `HTTP 403 · code=${e.code ?? 'http_error'} · ${e.message}`
            : `HTTP ${e.status} · code=${e.code ?? 'http_error'}`,
        });
      } else {
        setPromoteResult({
          type: 'error',
          message: `promote 失败：${e instanceof Error ? e.message : String(e)}`,
        });
      }
    } finally {
      setPromoteBusy(false);
    }
  }, [api, record, sign]);

  if (loading) {
    return <LoadingState message="正在加载 promote 页…" />;
  }
  if (loadError && !record) {
    return <ErrorState error={loadError} onRetry={load} />;
  }
  if (!record) {
    return <ErrorState error="未找到试验" />;
  }
  if (!hasPatch) {
    return (
      <section data-testid="promote-no-patch" style={{ padding: 24 }}>
        <Link to={`/trials/${encodeURIComponent(record.trial_id)}`}>← 返回详情</Link>
        <EmptyState
          title="本试验尚无可 promote 的补丁"
          hint="需要 trial.state=completed 且 worker 已经生成 plan_hash。"
        />
      </section>
    );
  }

  const currentState: GateState = (gate?.state ?? record.gate_state ?? '') as GateState;
  const isApproved = currentState === 'approved';

  return (
    <section data-testid="promote-page" style={{ padding: 24, maxWidth: 900 }}>
      <div style={{ marginBottom: 12 }}>
        <Link to={`/trials/${encodeURIComponent(record.trial_id)}`}>← 返回详情</Link>
      </div>
      <header style={{ marginBottom: 16 }}>
        <h1 style={{ margin: 0 }}>双签门禁</h1>
        <p style={{ color: '#475569', fontSize: 13, marginTop: 4 }}>
          {record.trial_id} · 计划哈希{' '}
          <code data-testid="promote-plan-hash">{shortHash(record.plan_hash)}</code>
        </p>
      </header>

      <div
        data-testid="gate-state-card"
        style={{
          padding: 16,
          background: '#f8fafc',
          border: '1px solid #e2e8f0',
          borderRadius: 8,
          marginBottom: 16,
        }}
      >
        <div style={{ marginBottom: 12 }}>
          <strong>试验状态：</strong>
          <span style={{ color: trialStateColor(record.state), fontWeight: 600, marginLeft: 8 }}>
            {trialStateLabel(record.state)}
          </span>
        </div>
        <div style={{ marginBottom: 12 }}>
          <strong>门禁状态：</strong>
          <span
            data-testid="gate-state"
            style={{ color: gateStateColor(currentState), fontWeight: 600, marginLeft: 8 }}
          >
            {gateStateLabel(currentState)}
          </span>
          <span style={{ marginLeft: 8, color: '#64748b', fontSize: 12 }}>
            阶段 {gateStateOrder(currentState) + 1}/4
          </span>
        </div>
        <Stepper current={currentState} />
      </div>

      <section style={sectionStyle}>
        <h2 style={sectionTitle}>签名信息</h2>
        <div style={{ display: 'grid', gap: 12 }}>
          <label style={labelStyle}>
            <span>API Key</span>
            <input
              data-testid="api-key"
              type="password"
              value={sign.apiKey}
              onChange={(e) => setSign({ ...sign, apiKey: e.target.value })}
              style={inputStyle}
            />
          </label>
          <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 12 }}>
            <label style={labelStyle}>
              <span>统计员签名人</span>
              <input
                data-testid="statistician-signer"
                value={sign.statisticianSigner}
                onChange={(e) => setSign({ ...sign, statisticianSigner: e.target.value })}
                style={inputStyle}
                placeholder="例如：张三"
              />
            </label>
            <label style={labelStyle}>
              <span>运维签名人</span>
              <input
                data-testid="ops-signer"
                value={sign.opsSigner}
                onChange={(e) => setSign({ ...sign, opsSigner: e.target.value })}
                style={inputStyle}
                placeholder="例如：李四"
              />
            </label>
          </div>
          <div style={{ display: 'flex', gap: 8 }}>
            <button
              type="button"
              data-testid="sign-statistician"
              onClick={() => handleSign('statistician')}
              disabled={signBusy || !sign.statisticianSigner.trim() || !sign.apiKey.trim()}
            >
              统计员签名
            </button>
            <button
              type="button"
              data-testid="sign-ops"
              onClick={() => handleSign('ops')}
              disabled={
                signBusy ||
                !sign.opsSigner.trim() ||
                !sign.apiKey.trim() ||
                currentState !== 'statistician_signed' // ops cannot sign before statistician
              }
              title={
                currentState !== 'statistician_signed' && currentState !== 'ops_signed'
                  ? '请先完成统计员签名'
                  : ''
              }
            >
              运维签名
            </button>
          </div>
          {signError && (
            <div role="alert" data-testid="sign-error" style={alertErrorStyle}>
              {signError}
            </div>
          )}
          <div data-testid="signature-summary" style={signatureSummaryStyle}>
            <strong>当前签名：</strong>
            <span>
              统计员：{gate?.signatures.statistician?.signer ?? '待签'}；运维：
              {gate?.signatures.ops?.signer ?? '待签'}
            </span>
          </div>
        </div>
      </section>

      <section style={sectionStyle}>
        <h2 style={sectionTitle}>Promote</h2>
        <p style={{ color: '#475569', fontSize: 13, marginTop: 0 }}>
          两签齐全后将仅生成执行补丁，不会直接调用调度器。需要人工复核后再走 OA 流转。
        </p>
        <button
          type="button"
          data-testid="promote-button"
          onClick={handlePromote}
          disabled={promoteBusy || !isApproved}
          style={{
            padding: '8px 16px',
            background: isApproved ? '#15803d' : '#94a3b8',
            color: '#fff',
            border: 'none',
            borderRadius: 6,
            cursor: isApproved ? 'pointer' : 'not-allowed',
          }}
        >
          {promoteBusy ? '提交中…' : '执行 Promote'}
        </button>
        {promoteResult && (
          <div
            role="alert"
            data-testid="promote-result"
            style={promoteResult.type === 'success' ? alertSuccessStyle : alertErrorStyle}
          >
            <strong>{promoteResult.type === 'success' ? '成功' : '失败'}：</strong>
            {promoteResult.message}
            {promoteResult.details && (
              <div style={{ marginTop: 4, fontSize: 12, color: '#7f1d1d' }}>
                {promoteResult.details}
              </div>
            )}
            {promoteResult.type === 'error' && (
              <div style={{ marginTop: 8, fontSize: 13 }}>
                请人工核对 API Key、签名顺序与计划哈希是否被篡改。
              </div>
            )}
          </div>
        )}

        {executionPatch && (
          <div data-testid="execution-patch" style={{ marginTop: 12 }}>
            <h3 style={{ margin: '0 0 8px 0' }}>执行补丁</h3>
            <div style={{ fontSize: 12, color: '#475569', marginBottom: 4 }}>
              {formatDateTime(executionPatch.generated_at)} · target_scheduler=
              {executionPatch.target_scheduler} · op={executionPatch.op}
            </div>
            <pre style={preStyle}>{JSON.stringify(executionPatch, null, 2)}</pre>
            {notificationArtifacts.length > 0 && (
              <div style={{ marginTop: 8, fontSize: 12 }}>
                <strong>通知产物：</strong>
                <ul style={{ paddingLeft: 18 }}>
                  {notificationArtifacts.map((p) => (
                    <li key={p}>
                      <code>{p}</code>
                    </li>
                  ))}
                </ul>
              </div>
            )}
          </div>
        )}
      </section>

      <section style={sectionStyle}>
        <h2 style={sectionTitle}>补丁 payload 摘要</h2>
        {patch && (
          <table style={{ width: '100%', fontSize: 13 }}>
            <tbody>
              <Row label="target_node" value={formatValue(patch.payload.target_node)} />
              <Row label="key" value={formatValue(patch.payload.key)} />
              <Row label="value" value={formatValue(patch.payload.value)} />
              <Row label="candidate_id" value={formatValue(patch.payload.candidate_id)} />
            </tbody>
          </table>
        )}
      </section>
    </section>
  );
};

const Stepper: React.FC<{ current: GateState }> = ({ current }) => {
  const stages: { key: GateState; label: string }[] = [
    { key: 'draft', label: '草稿' },
    { key: 'statistician_signed', label: '统计员已签' },
    { key: 'ops_signed', label: '运维已签' },
    { key: 'approved', label: '已签发' },
  ];
  const currentIdx = gateStateOrder(current);
  return (
    <ol
      data-testid="gate-stepper"
      style={{
        display: 'flex',
        gap: 0,
        listStyle: 'none',
        padding: 0,
        margin: 0,
      }}
    >
      {stages.map((stage, idx) => {
        const active = idx <= currentIdx;
        return (
          <li
            key={stage.key}
            data-testid={`gate-step-${stage.key}`}
            style={{
              flex: 1,
              padding: '8px 12px',
              textAlign: 'center',
              background: active ? '#1d4ed8' : '#e2e8f0',
              color: active ? '#fff' : '#64748b',
              fontSize: 12,
              fontWeight: active ? 600 : 400,
              borderRight: idx === stages.length - 1 ? 'none' : '1px solid #fff',
            }}
          >
            {idx + 1}. {stage.label}
          </li>
        );
      })}
    </ol>
  );
};

const Row: React.FC<{ label: string; value: React.ReactNode }> = ({ label, value }) => (
  <tr>
    <td style={{ color: '#64748b', padding: '4px 8px', width: 140 }}>{label}</td>
    <td style={{ padding: '4px 8px' }}>
      <code>{value}</code>
    </td>
  </tr>
);

const sectionStyle: React.CSSProperties = {
  background: '#fff',
  border: '1px solid #e2e8f0',
  borderRadius: 8,
  padding: 16,
  marginBottom: 16,
};

const sectionTitle: React.CSSProperties = { margin: '0 0 12px 0', fontSize: 16 };

const labelStyle: React.CSSProperties = {
  display: 'flex',
  flexDirection: 'column',
  gap: 4,
  fontSize: 13,
  color: '#475569',
};

const inputStyle: React.CSSProperties = {
  padding: '8px 10px',
  border: '1px solid #cbd5e1',
  borderRadius: 6,
  fontSize: 14,
};

const signatureSummaryStyle: React.CSSProperties = {
  display: 'flex',
  gap: 8,
  padding: '8px 10px',
  background: '#f8fafc',
  borderRadius: 6,
  color: '#475569',
  fontSize: 13,
};

const alertErrorStyle: React.CSSProperties = {
  padding: 12,
  background: '#fef2f2',
  border: '1px solid #fecaca',
  borderRadius: 6,
  color: '#991b1b',
  marginTop: 12,
};

const alertSuccessStyle: React.CSSProperties = {
  padding: 12,
  background: '#f0fdf4',
  border: '1px solid #bbf7d0',
  borderRadius: 6,
  color: '#166534',
  marginTop: 12,
};

const preStyle: React.CSSProperties = {
  background: '#0f172a',
  color: '#f8fafc',
  padding: 12,
  borderRadius: 6,
  fontSize: 12,
  overflowX: 'auto',
};
