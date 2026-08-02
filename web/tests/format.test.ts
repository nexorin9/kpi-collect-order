import { describe, expect, it } from 'vitest';

import {
  formatDateTime,
  formatScore,
  formatValue,
  gateStateLabel,
  gateStateOrder,
  isFullySigned,
  shortHash,
  trialStateLabel,
} from '../src/lib/format';

describe('format helpers', () => {
  it('formatDateTime handles missing and invalid input', () => {
    expect(formatDateTime(undefined)).toBe('—');
    expect(formatDateTime('not-a-date')).toBe('not-a-date');
    const out = formatDateTime('2024-05-01T08:09:10Z');
    expect(out).toMatch(/2024/);
    expect(out).toMatch(/08:09:10/);
  });

  it('formatScore prints fixed 3 decimals', () => {
    expect(formatScore(undefined)).toBe('—');
    expect(formatScore(null)).toBe('—');
    expect(formatScore(0.5)).toBe('0.500');
    expect(formatScore(Number.NaN)).toBe('—');
  });

  it('formatValue stringifies objects safely', () => {
    expect(formatValue(undefined)).toBe('—');
    expect(formatValue(null)).toBe('—');
    expect(formatValue(42)).toBe('42');
    expect(formatValue({ a: 1 })).toBe('{"a":1}');
  });

  it('state labels are stable Chinese strings', () => {
    expect(trialStateLabel('completed')).toBe('已完成');
    expect(gateStateLabel('approved')).toBe('已签发');
    expect(gateStateLabel(undefined)).toBe('未登记');
  });

  it('gateStateOrder progresses from draft to approved', () => {
    expect(gateStateOrder('draft')).toBe(0);
    expect(gateStateOrder('approved')).toBe(3);
    expect(isFullySigned('approved')).toBe(true);
    expect(isFullySigned('draft')).toBe(false);
  });

  it('shortHash truncates 64-char hashes', () => {
    expect(shortHash(undefined)).toBe('—');
    const out = shortHash('96da984eb5b894c4bbf6830256f196945eff76b68d5441ace0020dd5046a8106');
    expect(out).toBe('96da984e…8106');
  });
});
