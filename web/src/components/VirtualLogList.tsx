import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';

/**
 * A small, dependency-free virtual scrolling list.
 *
 * Why not pull in `react-virtual` / `react-window`? — The audit-friendly
 * keep/discard log can be very large (≥ 1000 rows on month-end); we want
 * to keep the SPA bundle slim (no extra runtime dep) and the visualisation
 * simple enough that operators can copy-paste a row into a WeCom
 * conversation. This component computes a sliding window of visible rows
 * based on `scrollTop` and re-uses a fixed `rowHeight` to render only
 * the in-view rows plus a small `overscan` buffer above/below.
 *
 * Trade-offs:
 *  - All rows are assumed to have the same height (we use the explicit
 *    `rowHeight` prop). Mixed-height rows would need an explicit
 *    measurement pass, which we don't need for the table shape we render.
 *  - The list is rendered as a flex column inside an outer scroll
 *    container. The outer container reserves the full virtual height
 *    (`rows.length * rowHeight`) so the scrollbar stays accurate even
 *    though only a subset of rows are actually mounted.
 */
export interface VirtualLogListProps<T> {
  rows: readonly T[];
  rowHeight: number;
  height: number;
  overscan?: number;
  testId?: string;
  emptyMessage?: string;
  renderRow: (row: T, index: number) => React.ReactNode;
  getKey: (row: T, index: number) => React.Key;
}

export function VirtualLogList<T>({
  rows,
  rowHeight,
  height,
  overscan = 6,
  testId,
  emptyMessage = '暂无记录',
  renderRow,
  getKey,
}: VirtualLogListProps<T>): React.ReactElement {
  const viewportRef = useRef<HTMLDivElement | null>(null);
  const [scrollTop, setScrollTop] = useState<number>(0);

  // Reset scroll position whenever the row set changes (e.g. new trial).
  useEffect(() => {
    if (viewportRef.current) {
      viewportRef.current.scrollTop = 0;
    }
    setScrollTop(0);
  }, [rows, rowHeight]);

  const handleScroll = useCallback((event: React.UIEvent<HTMLDivElement>) => {
    setScrollTop(event.currentTarget.scrollTop);
  }, []);

  const { totalHeight, visibleRows } = useMemo(() => {
    const totalHeight = rows.length * rowHeight;
    if (rows.length === 0) {
      return {
        startIndex: 0,
        endIndex: 0,
        totalHeight: 0,
        visibleRows: [] as Array<{ row: T; index: number; top: number }>,
      };
    }
    const visibleCount = Math.max(1, Math.ceil(height / rowHeight));
    const firstVisible = Math.floor(scrollTop / rowHeight);
    const startIndex = Math.max(0, firstVisible - overscan);
    const endIndex = Math.min(rows.length, firstVisible + visibleCount + overscan);
    const visibleRows: Array<{ row: T; index: number; top: number }> = [];
    for (let i = startIndex; i < endIndex; i++) {
      visibleRows.push({ row: rows[i]!, index: i, top: i * rowHeight });
    }
    return { totalHeight, visibleRows };
  }, [rows, rowHeight, height, overscan, scrollTop]);

  if (rows.length === 0) {
    return (
      <div
        data-testid={testId ? `${testId}-empty` : undefined}
        style={{
          height,
          display: 'flex',
          alignItems: 'center',
          justifyContent: 'center',
          color: '#94a3b8',
          fontSize: 13,
        }}
      >
        {emptyMessage}
      </div>
    );
  }

  return (
    <div
      ref={viewportRef}
      data-testid={testId}
      onScroll={handleScroll}
      style={{
        height,
        overflowY: 'auto',
        border: '1px solid #e2e8f0',
        borderRadius: 6,
        background: '#fff',
      }}
    >
      <div
        aria-hidden="true"
        data-testid={testId ? `${testId}-spacer` : undefined}
        style={{ height: totalHeight, position: 'relative' }}
      >
        {visibleRows.map(({ row, index, top }) => (
          <div
            key={getKey(row, index)}
            data-testid={testId ? `${testId}-row-${index}` : undefined}
            data-virtual-index={index}
            style={{
              position: 'absolute',
              top,
              left: 0,
              right: 0,
              height: rowHeight,
              boxSizing: 'border-box',
            }}
          >
            {renderRow(row, index)}
          </div>
        ))}
      </div>
    </div>
  );
}