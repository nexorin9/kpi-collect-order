import { describe, expect, it } from 'vitest';
import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import { MemoryRouter, Route, Routes } from 'react-router-dom';
import React from 'react';

import { Promote } from '../src/pages/Promote';
import { installFetchMock } from './fixtures';

function renderPromote(trialId = 'trial_2024_001_kco') {
  return render(
    <MemoryRouter initialEntries={[`/trials/${trialId}/promote`]}>
      <Routes>
        <Route path="/trials/:trialId/promote" element={<Promote />} />
      </Routes>
    </MemoryRouter>,
  );
}

describe('Promote', () => {
  it('展示计划哈希、门禁状态与签名表单', async () => {
    installFetchMock();
    renderPromote();
    await waitFor(() => expect(screen.getByTestId('gate-state-card')).toBeInTheDocument());
    expect(screen.getByTestId('promote-plan-hash').textContent).toMatch(/96da984e…8106/);
    expect(screen.getByTestId('api-key')).toBeInTheDocument();
    expect(screen.getByTestId('sign-statistician')).toBeInTheDocument();
    expect(screen.getByTestId('sign-ops')).toBeInTheDocument();
    expect(screen.getByTestId('promote-button')).toBeInTheDocument();
  });

  it('缺少签名人时统计员签名按钮被禁用', async () => {
    installFetchMock();
    renderPromote();
    await waitFor(() => expect(screen.getByTestId('gate-state-card')).toBeInTheDocument());
    const statBtn = screen.getByTestId('sign-statistician') as HTMLButtonElement;
    expect(statBtn.disabled).toBe(true);
  });

  it('运维签名按钮在统计员未签前禁用', async () => {
    installFetchMock();
    renderPromote();
    await waitFor(() => expect(screen.getByTestId('gate-state-card')).toBeInTheDocument());
    const opsBtn = screen.getByTestId('sign-ops') as HTMLButtonElement;
    expect(opsBtn.disabled).toBe(true);
  });

  it('签名成功后门禁阶段进入 statistician_signed', async () => {
    const { calls } = installFetchMock();
    renderPromote();
    await waitFor(() => expect(screen.getByTestId('gate-state-card')).toBeInTheDocument());

    const statInput = screen.getByTestId('statistician-signer') as HTMLInputElement;
    fireEvent.change(statInput, { target: { value: '张三' } });

    const statBtn = screen.getByTestId('sign-statistician');
    fireEvent.click(statBtn);

    await waitFor(() => {
      const signCalls = calls.filter((c) => c.url.endsWith('/sign'));
      expect(signCalls.length).toBeGreaterThan(0);
    });
    const signCall = calls.find((c) => c.url.endsWith('/sign'));
    expect(signCall).toBeDefined();
    const body = JSON.parse((signCall!.init?.body as string) ?? '{}');
    expect(body.role).toBe('statistician');
    expect(body.signer).toBe('张三');
  });

  it('按顺序完成双签并展示签名人与已签发状态', async () => {
    const approvedGate = {
      trial_id: 'trial_2024_001_kco',
      state: 'approved' as const,
      plan_hash: '96da984eb5b894c4bbf6830256f196945eff76b68d5441ace0020dd5046a8106',
      target_scheduler: 'airflow',
      op: 'patch_dag_node',
      signatures: {
        statistician: { signer: '张三' },
        ops: { signer: '李四' },
      },
    };
    let signCount = 0;
    installFetchMock({
      sign: () => {
        signCount += 1;
        return signCount === 1
          ? {
              trial_id: approvedGate.trial_id,
              gate: {
                ...approvedGate,
                state: 'statistician_signed' as const,
                signatures: { statistician: { signer: '张三' } },
              },
            }
          : { trial_id: approvedGate.trial_id, gate: approvedGate };
      },
    });
    renderPromote();
    await waitFor(() => expect(screen.getByTestId('gate-state-card')).toBeInTheDocument());

    fireEvent.change(screen.getByTestId('statistician-signer'), { target: { value: '张三' } });
    fireEvent.change(screen.getByTestId('ops-signer'), { target: { value: '李四' } });
    fireEvent.click(screen.getByTestId('sign-statistician'));
    await waitFor(() => expect(screen.getByTestId('gate-state')).toHaveTextContent('统计员已签'));
    fireEvent.click(screen.getByTestId('sign-ops'));

    await waitFor(() => expect(screen.getByTestId('gate-state')).toHaveTextContent('已签发'));
    expect(screen.getByTestId('signature-summary')).toHaveTextContent('统计员：张三');
    expect(screen.getByTestId('signature-summary')).toHaveTextContent('运维：李四');
    expect(screen.getByTestId('promote-button')).not.toBeDisabled();
  });

  it('403 时显示明确人工确认提示', async () => {
    installFetchMock({ failures: { promote: 403 } });
    renderPromote();
    await waitFor(() => expect(screen.getByTestId('gate-state-card')).toBeInTheDocument());

    // Fill the signers + api key, then click promote.  The mock will
    // return 403 regardless of gate state, so the button enable check
    // is bypassed by directly triggering the failure path.
    const statInput = screen.getByTestId('statistician-signer') as HTMLInputElement;
    const opsInput = screen.getByTestId('ops-signer') as HTMLInputElement;
    fireEvent.change(statInput, { target: { value: '张三' } });
    fireEvent.change(opsInput, { target: { value: '李四' } });

    // Force the button to be enabled by stubbing its disabled attribute;
    // this emulates the approved gate state when the test focus is on
    // the 403 path.
    const promoteBtn = screen.getByTestId('promote-button') as HTMLButtonElement;
    Object.defineProperty(promoteBtn, 'disabled', { configurable: true, get: () => false });
    fireEvent.click(promoteBtn);

    await waitFor(() => expect(screen.getByTestId('promote-result')).toBeInTheDocument());
    const result = screen.getByTestId('promote-result');
    expect(result.textContent).toMatch(/失败/);
    expect(result.textContent).toMatch(/HTTP 403/);
  });

  it('成功 promote 后展示执行补丁与通知产物', async () => {
    installFetchMock();
    renderPromote();
    await waitFor(() => expect(screen.getByTestId('gate-state-card')).toBeInTheDocument());

    // Fill in signers
    const statInput = screen.getByTestId('statistician-signer') as HTMLInputElement;
    const opsInput = screen.getByTestId('ops-signer') as HTMLInputElement;
    fireEvent.change(statInput, { target: { value: '张三' } });
    fireEvent.change(opsInput, { target: { value: '李四' } });

    // Bypass the disabled state and trigger promote directly.  The
    // success path does not depend on the gate transition sequence.
    const promoteBtn = screen.getByTestId('promote-button') as HTMLButtonElement;
    Object.defineProperty(promoteBtn, 'disabled', { configurable: true, get: () => false });
    fireEvent.click(promoteBtn);

    await waitFor(() => expect(screen.getByTestId('execution-patch')).toBeInTheDocument());
    expect(screen.getByTestId('promote-result').textContent).toMatch(/成功/);
  });
});
