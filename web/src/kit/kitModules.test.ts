import { describe, expect, it } from 'vitest';
import { moduleProblem } from '../../scripts/kit-modules.mjs';

/** The kit build checks the module IDs of each kit script (absolute paths) with this. */
const WEB = '/build/web';
const local = (file: string) => `${WEB}/src/${file}`;
const library = (file: string) => `${WEB}/node_modules/${file}`;

const RENDERER = 'a module of a diagram or chart renderer';
const APP = "a module of the app's stores, API client or router";

describe('the modules that a kit script must not hold', () => {
  it.each([
    ['the loaders of the app', local('components/Chat/rich/loaders.ts')],
    ['the mermaid renderer', local('components/Chat/rich/mermaid.ts')],
    ['the Vega renderer', local('components/Chat/rich/vega.ts')],
    ['the SVG renderer', local('components/Chat/rich/svg.ts')],
    ['mermaid', library('mermaid/dist/mermaid.core.mjs')],
    ['a mermaid package', library('@mermaid-js/parser/dist/index.mjs')],
    ['Vega', library('vega/build/vega.module.js')],
    ['Vega-Lite', library('vega-lite/build/index.js')],
    ['Vega-Embed', library('vega-embed/build/embed.js')],
  ])('refuses %s as a diagram or chart renderer', (_what, id) => {
    expect(moduleProblem(id)).toBe(RENDERER);
  });

  it.each([
    ['a store', local('stores/themeStore.ts')],
    ['the API client', local('api/client.ts')],
    ['the hosted API', local('api/hosted.ts')],
    ['the router', library('react-router/dist/development/index.mjs')],
    ['the router of the DOM', library('react-router-dom/dist/index.mjs')],
  ])('refuses %s as a module of the app', (_what, id) => {
    expect(moduleProblem(id)).toBe(APP);
  });

  it.each([
    local('components/Chat/rich/RichCodeBlock.tsx'),
    local('components/Chat/rich/kinds.ts'),
    local('components/Chat/rich/types.ts'),
    local('components/Chat/rich/vegaTheme.ts'),
    local('components/Chat/rich/svgRenderer.ts'),
    local('components/Chat/view/messageViewEnv.ts'),
    local('kit/chat.tsx'),
    library('react-markdown/lib/index.js'),
    library('rehype-highlight/lib/index.js'),
    'C:\\build\\web\\src\\kit\\chatData.ts',
  ])('takes %s', (id) => {
    expect(moduleProblem(id)).toBeNull();
  });

  it('knows the separators of Windows', () => {
    expect(moduleProblem('C:\\build\\web\\src\\components\\Chat\\rich\\svg.ts')).toBe(RENDERER);
    expect(moduleProblem('C:\\build\\web\\src\\stores\\chatStore.ts')).toBe(APP);
  });
});
