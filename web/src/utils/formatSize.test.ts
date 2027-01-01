import { expect, it } from 'vitest';
import { formatSize } from './formatSize';

it.each([
  [0, '0 B'],
  [1000, '1000 B'],
  [2048, '2 KB'],
  [3200, '3.1 KB'],
  [217_088, '212 KB'],
  [5_452_595, '5.2 MB'],
  [52_428_800, '50 MB'],
])('%i bytes are %s', (bytes, text) => {
  expect(formatSize(bytes)).toBe(text);
});
