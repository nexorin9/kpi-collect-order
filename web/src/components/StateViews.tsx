import React from 'react';

// LoadingState renders a small spinner block with optional message.
// Tests pin the data-testid so they can wait for the page to settle.
export const LoadingState: React.FC<{ message?: string }> = ({ message = '加载中…' }) => (
  <div role="status" data-testid="loading-state" style={{ padding: 24, color: '#666' }}>
    <span aria-hidden="true" style={{ marginRight: 8 }}>
      ⏳
    </span>
    {message}
  </div>
);

// EmptyState renders when a list endpoint returns zero rows. The
// optional `hint` tells the operator what to try next (e.g. relax
// the filter).
export const EmptyState: React.FC<{ title: string; hint?: string }> = ({ title, hint }) => (
  <div
    data-testid="empty-state"
    style={{
      padding: 24,
      border: '1px dashed #cbd5e1',
      borderRadius: 8,
      background: '#f8fafc',
    }}
  >
    <div style={{ fontWeight: 600, marginBottom: 4 }}>{title}</div>
    {hint && <div style={{ color: '#64748b' }}>{hint}</div>}
  </div>
);

// ErrorState renders an error envelope. The body preserves the
// underlying client error message so the operator can act on it.
export const ErrorState: React.FC<{ error: Error | string; onRetry?: () => void }> = ({
  error,
  onRetry,
}) => {
  const message = typeof error === 'string' ? error : error.message;
  return (
    <div
      role="alert"
      data-testid="error-state"
      style={{
        padding: 16,
        background: '#fef2f2',
        border: '1px solid #fecaca',
        color: '#991b1b',
        borderRadius: 8,
      }}
    >
      <div style={{ fontWeight: 600 }}>出错了</div>
      <div style={{ marginTop: 4 }}>{message}</div>
      {onRetry && (
        <button
          type="button"
          onClick={onRetry}
          style={{ marginTop: 8 }}
          data-testid="error-state-retry"
        >
          重试
        </button>
      )}
    </div>
  );
};

// ErrorBoundary is a last-resort net for unexpected render errors.
// It renders a minimal fallback so the rest of the SPA stays usable.
interface ErrorBoundaryProps {
  children: React.ReactNode;
}

interface ErrorBoundaryState {
  hasError: boolean;
  message: string;
}

export class ErrorBoundary extends React.Component<ErrorBoundaryProps, ErrorBoundaryState> {
  state: ErrorBoundaryState = { hasError: false, message: '' };

  static getDerivedStateFromError(error: Error): ErrorBoundaryState {
    return { hasError: true, message: error.message };
  }

  componentDidCatch(error: Error): void {
    // Surface to the browser console for in-the-wild debugging.
    // Keep this minimal; the structured logger is wired in T16.
    console.error('[ErrorBoundary]', error);
  }

  render(): React.ReactNode {
    if (this.state.hasError) {
      return <ErrorState error={this.state.message} />;
    }
    return this.props.children;
  }
}
