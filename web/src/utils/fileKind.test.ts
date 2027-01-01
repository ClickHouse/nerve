import { describe, expect, it } from 'vitest';
import { fileKind } from './fileKind';

describe('fileKind', () => {
  it.each([
    ['report.html', 'page'],
    ['chart one.PNG', 'image'],
    ['logo.svg', 'image'],
    ['cost.csv', 'table'],
    ['budget.xlsx', 'table'],
    ['notes.md', 'text'],
    ['README', 'text'],
    ['load_logs.py', 'code'],
    ['Chart.test.tsx', 'code'],
    ['Dockerfile', 'code'],
    ['settings.yaml', 'data'],
    ['.env', 'data'],
    ['paper.pdf', 'pdf'],
    ['logs.tar.gz', 'archive'],
    ['report.pdf.zip', 'archive'],
    ['backup.bin', 'file'],
    ['no-extension', 'file'],
    ['zip', 'file'],
    ['ends-with-a-dot.', 'file'],
    ['x.constructor', 'file'],
    ['', 'file'],
  ])('%s is %s', (name, kind) => {
    expect(fileKind(name)).toBe(kind);
  });
});
