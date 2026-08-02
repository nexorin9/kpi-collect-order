import { describe, expect, it } from 'vitest';
import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import { MemoryRouter, Route, Routes } from 'react-router-dom';
import React from 'react';

import { TrialDetail } from '../src/pages/TrialDetail';
import { installFetchMock, samplePlanHash } from './fixtures';
import { VirtualLogList } from '../src/components/VirtualLogList';

function renderDetail(trialId = 'trial_2024_001_kco') {
  return render(
    <MemoryRouter initialEntries={[`/trials/${trialId}`]}>
      <Routes>
        <Route path="/trials/:trialId" element={<TrialDetail />} />
      </Routes>
    </MemoryRouter>,
  );
}

describe('TrialDetail', () => {
  it('渲染试验摘要、补丁与 keep/discard 日志', async () => {
    installFetchMock();
    renderDetail();
    await waitFor(() => expect(screen.getByTestId('trial-detail-summary')).toBeInTheDocument());
    expect(screen.getByTestId('patch-summary')).toBeInTheDocument();
    expect(screen.getByTestId('keep-discard-log')).toBeInTheDocument();
    expect(screen.getByTestId('dryrun-result')).toBeInTheDocument();
    expect(screen.getByTestId('goto-promote')).toBeInTheDocument();
  });

  it('首个分叉事件下钻展示', async () => {
    installFetchMock();
    renderDetail();
    await waitFor(() => expect(screen.getByTestId('first-divergence')).toBeInTheDocument());
    // The mock returns a node_b:missing divergence on row 2.
    const divergence = screen.getByTestId('first-divergence');
    expect(divergence.textContent).toMatch(/node_b:missing/);
  });

  it('无 patch 时展示空态', async () => {
    installFetchMock({
      detail: {
        trial: {
          trial_id: 'trial_nopatch_kco',
          state: 'failed',
          started_at: '2024-01-04T00:00:00Z',
          updated_at: '2024-01-04T00:00:30Z',
          target_scheduler: 'airflow',
          op: 'patch_dag_node',
        },
        patch_available: false,
      },
    });
    renderDetail('trial_nopatch_kco');
    await waitFor(() => expect(screen.getByText(/尚未生成补丁/)).toBeInTheDocument());
  });

  it('试验不存在时显示错误', async () => {
    installFetchMock({ failures: { detail: 404 } });
    renderDetail('trial_missing_kco');
    await waitFor(() => expect(screen.getByTestId('error-state')).toBeInTheDocument());
  });

  it('渲染补丁 diff 卡片全字段：target_scheduler / op / plan_hash / requires_signoff', async () => {
    installFetchMock();
    renderDetail();
    await waitFor(() => expect(screen.getByTestId('patch-diff-card')).toBeInTheDocument());
    const card = screen.getByTestId('patch-diff-card');
    expect(card.textContent).toContain('目标调度器');
    expect(card.textContent).toContain('airflow');
    expect(card.textContent).toContain('patch_dag_node');
    expect(card.textContent).toContain('计划哈希');
    expect(card.textContent).toContain('96da984e');
    expect(card.textContent).toContain('statistician');
    expect(card.textContent).toContain('ops');
  });

  it('影响节点列表展示 target_node / key / value / candidate_id', async () => {
    installFetchMock();
    renderDetail();
    await waitFor(() => expect(screen.getByTestId('impact-nodes')).toBeInTheDocument());
    const list = screen.getByTestId('impact-nodes');
    expect(list.textContent).toContain('node_a');
    expect(list.textContent).toContain('wait_seconds');
    expect(list.textContent).toContain('120');
    expect(list.textContent).toContain('c1_node_a_wait_seconds');
  });

  it('点击 keep/discard 行展开评分分解 JSON', async () => {
    installFetchMock();
    renderDetail();
    await waitFor(() => expect(screen.getByTestId('log-row-0')).toBeInTheDocument());

    // Initially no detail panel rendered.
    expect(screen.queryByTestId('log-row-0-detail')).not.toBeInTheDocument();

    fireEvent.click(screen.getByTestId('log-row-0'));

    await waitFor(() =>
      expect(screen.getByTestId('log-row-0-detail')).toBeInTheDocument(),
    );
    const detail = screen.getByTestId('log-row-0-detail');
    // The expanded panel surfaces the full row payload (candidate_id +
    // score breakdown + plan_hash) so the operator can copy it into WeCom.
    expect(detail.textContent).toContain('c1');
    expect(detail.textContent).toContain('punctuality');
    expect(detail.textContent).toContain('scan_ratio');
    expect(detail.textContent).toContain('unready_reads');
    expect(detail.textContent).toContain(samplePlanHash);

    // Clicking the same row again collapses.
    fireEvent.click(screen.getByTestId('log-row-0'));
    await waitFor(() =>
      expect(screen.queryByTestId('log-row-0-detail')).not.toBeInTheDocument(),
    );
  });

  it('虚拟滚动只渲染可视窗口内的行（大日志性能）', async () => {
    // Build a 1,200-row log to simulate month-end volume. The
    // VirtualLogList viewport is 360px and each row is 36px, so only
    // ~10–20 rows should be mounted at any time.
    const totalRows = 1200;
    const entries = Array.from({ length: totalRows }, (_, i) => ({
      trial_id: 'trial_big_kco',
      round: i + 1,
      candidate_id: `c${i + 1}`,
      target_node: `node_${i % 12}`,
      key: 'wait_seconds',
      value: 5 + (i % 50),
      punctuality: 0.9,
      scan_ratio: 0.05,
      unready_reads: 0,
      score: 0.43,
      decision: i % 7 === 0 ? 'discard' : 'keep',
      reason: '',
      first_divergence_event: '',
      progress: i / totalRows,
      plan_hash: '',
    }));
    installFetchMock({
      detail: {
        trial: {
          trial_id: 'trial_big_kco',
          state: 'completed',
          started_at: '2024-01-05T00:00:00Z',
          updated_at: '2024-01-05T00:01:00Z',
          finished_at: '2024-01-05T00:01:00Z',
          target_scheduler: 'airflow',
          op: 'patch_dag_node',
          best_score: 0.43,
          plan_hash: '',
        },
        patch_available: true,
      },
      log: {
        trial_id: 'trial_big_kco',
        path: 'runs/trial_big_kco/keep_discard.log',
        count: totalRows,
        entries,
      },
    });

    renderDetail('trial_big_kco');
    await waitFor(() => expect(screen.getByTestId('keep-discard-log')).toBeInTheDocument());

    const mountedRows = document.querySelectorAll('[data-testid^="log-row-"]:not([data-testid$="-detail"])');
    const renderedRowCount = Array.from(mountedRows).filter((el) =>
      /^log-row-\d+$/.test(el.getAttribute('data-testid') ?? ''),
    ).length;

    // Virtualisation invariant: a viewport of ~10–20 rows out of 1,200
    // total — well under any naive "render all rows" baseline.
    expect(renderedRowCount).toBeGreaterThan(0);
    expect(renderedRowCount).toBeLessThan(60);
    expect(renderedRowCount).toBeLessThan(totalRows);

    // The spacer reserves the full virtual height so the scrollbar
    // reflects the real row count even though only a slice is mounted.
    const spacer = screen.getByTestId('keep-discard-log-spacer');
    expect(spacer.getAttribute('style') ?? '').toMatch(/height:\s*\d+px/);
  });

  it('VirtualLogList 直接组件空态与单测', () => {
    render(<VirtualLogList rows={[]} rowHeight={32} height={120} testId="v" renderRow={() => null} getKey={(_r, i) => i} />);
    expect(screen.getByTestId('v-empty')).toBeInTheDocument();
  });

  it('VirtualLogList 渲染输入行数对应的可视行数', () => {
    const rows = Array.from({ length: 50 }, (_, i) => i);
    render(
      <VirtualLogList
        rows={rows}
        rowHeight={32}
        height={128}
        testId="v"
        renderRow={(row, index) => <span data-testid={`v-cell-${index}`}>{row}</span>}
        getKey={(_r, i) => i}
      />,
    );
    const list = screen.getByTestId('v');
    expect(list).toBeInTheDocument();
    // 128px viewport, 32px row height ⇒ ~4 visible rows + overscan
    const cells = document.querySelectorAll('[data-testid^="v-cell-"]');
    expect(cells.length).toBeGreaterThan(0);
    expect(cells.length).toBeLessThanOrEqual(20);
  });
});