import { describe, expect, it } from 'vitest';

/**
 * `src/experimental/` is a separate version of some pages. The rest of the
 * web UI does not know it: only the route table in `App.tsx` imports it, and
 * with a dynamic import, so its code is not in the main bundle and does not
 * load while the switch is off.
 */
const sources = import.meta.glob<string>(
  ['../**/*.{ts,tsx}', '!./**'], { query: '?raw', import: 'default', eager: true },
);

/** The module paths that a source file imports, static and dynamic. */
function imports(source: string): { specifier: string; dynamic: boolean }[] {
  const found = source.matchAll(/(?:\bfrom|\bimport(\s*\()?|\brequire\s*\()\s*(?:\/\*[^]*?\*\/\s*)?['"`]([^'"`]+)['"`]/g);
  return [...found].map((match) => ({ specifier: match[2], dynamic: !!match[1] }));
}

/** Whether the import of a file (relative to this folder) points into this folder. */
function pointsHere(file: string, specifier: string): boolean {
  const base = new URL(file, 'file:///src/experimental/');
  const target = specifier.startsWith('.') ? new URL(specifier, base).pathname : `/${specifier.replace(/^\/+/, '')}`;
  return /\/src\/experimental(\/|$)/.test(target);
}

const importers = Object.entries(sources).flatMap(([file, source]) => (
  imports(source).filter(({ specifier }) => pointsHere(file, specifier)).map(({ dynamic }) => ({ file, dynamic }))
));

describe('the import rule of src/experimental', () => {
  it('reads the source files of the web UI', () => {
    expect(Object.keys(sources).length).toBeGreaterThan(400);
  });

  it('finds static, dynamic and side effect imports', () => {
    const found = (source: string) => imports(source).filter(({ specifier }) => pointsHere('../pages/X.tsx', specifier));
    expect(found("import { A } from '../experimental/A';")).toHaveLength(1);
    expect(found("export * from '../experimental/A';")).toHaveLength(1);
    expect(found("import '../experimental/A';")).toHaveLength(1);
    expect(found("const A = lazy(() => import('../experimental/A'));")).toEqual([{ specifier: '../experimental/A', dynamic: true }]);
    expect(found("import { A } from '../components/A';")).toHaveLength(0);
  });

  it('has one importer, the route table, and there every import is dynamic', () => {
    expect(new Set(importers.map(({ file }) => file))).toEqual(new Set(['../App.tsx']));
    expect(importers.every(({ dynamic }) => dynamic)).toBe(true);
  });
});
