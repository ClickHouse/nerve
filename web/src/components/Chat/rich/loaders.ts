import type { RichKind } from './kinds';
import type { Mount } from './types';

/**
 * The renderers of the app. Each renderer, with its library, loads the
 * first time the app draws a block of its kind; a chat without diagrams
 * pays for none of them. The chat page of the artifact kit does not import
 * this module: its build has no diagram or chart library.
 */
export const RICH_LOADERS: Readonly<Record<RichKind, () => Promise<Mount>>> = {
  mermaid: () => import('./mermaid').then(m => m.mountMermaid),
  'vega-lite': () => import('./vega').then(m => m.mountVega('vega-lite')),
  vega: () => import('./vega').then(m => m.mountVega('vega')),
  svg: () => import('./svg').then(m => m.mountSvg),
};

/** The renderer of `kind`, loaded. */
export function loadRichRenderer(kind: RichKind): Promise<Mount> {
  return RICH_LOADERS[kind]();
}
