import { render, screen } from '@testing-library/react';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { FitText } from './FitText';

/** jsdom lays nothing out: a character is half as wide as the font size, in a box of 100 px. */
beforeEach(() => {
  vi.spyOn(Element.prototype, 'clientWidth', 'get').mockReturnValue(100);
  vi.spyOn(Element.prototype, 'scrollWidth', 'get').mockImplementation(function (this: Element) {
    const width = parseFloat((this as HTMLElement).style.fontSize) * 0.5 * (this.textContent ?? '').length;
    return Math.max(100, Math.round(width));
  });
});
afterEach(() => vi.restoreAllMocks());

const show = (text: string) => <FitText text={text} max={15} min={10} className="" />;
const sizeOf = (text: string) => screen.getByTitle(text).style.fontSize;

it('keeps the largest size while the text fits', () => {
  render(show('a'.repeat(13)));
  expect(sizeOf('a'.repeat(13))).toBe('15px');
});

it('takes the size at which a longer text fits', () => {
  render(show('a'.repeat(16)));
  expect(sizeOf('a'.repeat(16))).toBe('12.3px');
});

it('stops at the smallest size', () => {
  render(show('a'.repeat(40)));
  expect(sizeOf('a'.repeat(40))).toBe('10px');
});

it('measures again when the text changes', () => {
  const { rerender } = render(show('a'.repeat(40)));
  rerender(show('short'));
  expect(sizeOf('short')).toBe('15px');
});
