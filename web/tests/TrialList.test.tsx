import { describe, expect, it } from 'vitest';
import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import { MemoryRouter } from 'react-router-dom';
import React from 'react';

import { TrialList } from '../src/pages/TrialList';
import { installFetchMock } from './fixtures';

function renderList() {
  return render(
    <MemoryRouter initialEntries={['/trials']}>
      <TrialList />
    </MemoryRouter>,
  );
}

describe('TrialList', () => {
  it('渲染加载态、随后展示试验表格', async () => {
    installFetchMock();
    renderList();
    expect(screen.getByTestId('loading-state')).toBeInTheDocument();
    await waitFor(() => expect(screen.getByTestId('trial-list-table')).toBeInTheDocument());
    expect(screen.getByTestId('trial-row-trial_2024_001_kco')).toBeInTheDocument();
    expect(screen.getByTestId('trial-row-trial_2024_002_kco')).toBeInTheDocument();
  });

  it('调用 /v1/trials/ 时附带 filter/sort 参数', async () => {
    const { calls } = installFetchMock();
    renderList();
    await waitFor(() => expect(screen.getByTestId('trial-list-table')).toBeInTheDocument());
    const listCall = calls.find((c) => c.url.startsWith('/v1/trials/'));
    expect(listCall).toBeDefined();
    expect(listCall!.url).toMatch(/limit=20/);
    expect(listCall!.url).toMatch(/sort=started_at/);
  });

  it('filter 与 sort 改变后请求参数更新', async () => {
    const { calls } = installFetchMock();
    renderList();
    await waitFor(() => expect(screen.getByTestId('trial-list-table')).toBeInTheDocument());

    // Change the state filter.
    const stateSelect = screen.getByTestId('filter-state') as HTMLSelectElement;
    stateSelect.value = 'completed';
    stateSelect.dispatchEvent(new Event('change', { bubbles: true }));

    await waitFor(() => {
      const listCalls = calls.filter((c) => c.url.startsWith('/v1/trials/'));
      const latest = listCalls[listCalls.length - 1];
      expect(latest?.url).toMatch(/state=completed/);
    });

    // Change the sort key.
    const sortSelect = screen.getByTestId('filter-sort') as HTMLSelectElement;
    sortSelect.value = 'best_score';
    sortSelect.dispatchEvent(new Event('change', { bubbles: true }));

    await waitFor(() => {
      const listCalls = calls.filter((c) => c.url.startsWith('/v1/trials/'));
      const latest = listCalls[listCalls.length - 1];
      expect(latest?.url).toMatch(/sort=best_score/);
    });
  });

  it('后端错误时展示错误视图与重试按钮', async () => {
    installFetchMock({ failures: { detail: 500 } });
    // Force the list endpoint to fail too via a custom handler.
    installFetchMock({
      customHandlers: [
        (url) => {
          if (/^\/v1\/trials\/?(\?|$)/.test(url)) {
            return new Response(JSON.stringify({ error: 'boom' }), { status: 500 });
          }
          return null;
        },
      ],
    });
    renderList();
    await waitFor(() => expect(screen.getByTestId('error-state')).toBeInTheDocument());
    expect(screen.getByTestId('error-state-retry')).toBeInTheDocument();
  });

  it('空结果时展示空态视图', async () => {
    installFetchMock({
      list: { total: 0, limit: 20, offset: 0, filters: {}, trials: [] },
    });
    renderList();
    await waitFor(() => expect(screen.getByTestId('empty-state')).toBeInTheDocument());
  });

  it('分页按钮根据 total 启停', async () => {
    installFetchMock({
      list: {
        total: 30,
        limit: 10,
        offset: 0,
        filters: {},
        trials: Array.from({ length: 10 }, (_, i) => ({
          trial_id: `trial_${i}_kco`,
          state: 'completed' as const,
          started_at: '2024-01-01T00:00:00Z',
          updated_at: '2024-01-01T00:00:00Z',
          target_scheduler: 'airflow',
          op: 'patch_dag_node',
        })),
      },
    });
    renderList();
    await waitFor(() => expect(screen.getByTestId('trial-list-table')).toBeInTheDocument());
    expect(screen.getByTestId('page-next')).not.toBeDisabled();
    expect(screen.getByTestId('page-prev')).toBeDisabled();
  });

  it('评分预设可一键切换 min_score/max_score', async () => {
    const { calls } = installFetchMock();
    renderList();
    await waitFor(() => expect(screen.getByTestId('trial-list-table')).toBeInTheDocument());

    const presetSelect = screen.getByTestId('filter-score-preset') as HTMLSelectElement;
    presetSelect.value = '已淘汰 (≤0)';
    presetSelect.dispatchEvent(new Event('change', { bubbles: true }));

    await waitFor(() => {
      const listCalls = calls.filter((c) => c.url.startsWith('/v1/trials/'));
      const latest = listCalls[listCalls.length - 1];
      expect(latest?.url).toMatch(/max_score=0/);
      // min_score should NOT be in the URL when only the upper bound is set.
      expect(latest?.url).not.toMatch(/min_score=/);
    });
  });

  it('手动输入 min_score 会取消预设并附带查询参数', async () => {
    const { calls } = installFetchMock();
    renderList();
    await waitFor(() => expect(screen.getByTestId('trial-list-table')).toBeInTheDocument());

    const minInput = screen.getByTestId('filter-min-score') as HTMLInputElement;
    fireEvent.change(minInput, { target: { value: '0.4' } });

    await waitFor(() => {
      const listCalls = calls.filter((c) => c.url.startsWith('/v1/trials/'));
      const latest = listCalls[listCalls.length - 1];
      expect(latest?.url).toMatch(/min_score=0\.4/);
    });
  });

  it('最低分高于最高分时显示区间警告', async () => {
    installFetchMock();
    renderList();
    await waitFor(() => expect(screen.getByTestId('trial-list-table')).toBeInTheDocument());

    const minInput = screen.getByTestId('filter-min-score') as HTMLInputElement;
    fireEvent.change(minInput, { target: { value: '0.9' } });
    const maxInput = screen.getByTestId('filter-max-score') as HTMLInputElement;
    fireEvent.change(maxInput, { target: { value: '0.1' } });

    await waitFor(() =>
      expect(screen.getByTestId('score-range-warning')).toBeInTheDocument(),
    );
  });
});
