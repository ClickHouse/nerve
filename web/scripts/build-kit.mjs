// The second build of the web UI: the files of the Nerve kit, with fixed
// names, in dist/nerve-kit/ (see src/kit/files.json and
// nerve/artifacts/bundle.py). Each script is one file that runs as a
// classic script and imports nothing; each stylesheet of `styles` is copied
// as it is. A stylesheet of `tailwind` is the stylesheet of the app
// (src/index.css) and then its own file, compiled with Tailwind over the
// source files of the kit scripts only, with the values of the Click UI
// tokens that it uses. The build fails when a kit file names an address of
// the network, when a stylesheet loads another file, and when a script holds
// a module of the diagram and chart libraries or of the app's stores, API
// client or router.
import { copyFile, mkdir, readFile, readdir, writeFile } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import tailwindcss from '@tailwindcss/vite';
import react from '@vitejs/plugin-react';
import { build } from 'vite';

const web = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const src = path.join(web, 'src');
const out = path.join(web, 'dist', 'nerve-kit');
const files = JSON.parse(await readFile(path.join(web, 'src', 'kit', 'files.json'), 'utf8'));
const tailwindSheets = files.tailwind ?? {};

// Address strings that a kit script may hold because they load nothing:
// XML namespace names (React creates SVG and MathML elements with them), and
// pages that a library names in the text of an error or a warning.
const ALLOWED_ADDRESSES = [
  'http://www.w3.org/1999/xhtml',
  'http://www.w3.org/2000/svg',
  'http://www.w3.org/1998/Math/MathML',
  'http://www.w3.org/1999/xlink',
  'http://www.w3.org/XML/1998/namespace',
  'http://www.w3.org/2000/xmlns/',
  'https://react.dev/errors/',
  'https://github.com/syntax-tree/hast-util-to-jsx-runtime',
  'https://github.com/highlightjs/highlight.js/issues/',
  'https://github.com/highlightjs/highlight.js/wiki/',
];
// The one address that a compiled stylesheet may hold: the license line of
// Tailwind at its top. Only in a stylesheet, and only this exact address.
const STYLESHEET_ADDRESSES = new Set(['https://tailwindcss.com']);
// Calls that load from the network. No kit script makes one.
const NETWORK_CALLS = /\b(?:fetch|sendBeacon|importScripts)\s*\(|\bnew\s+(?:XMLHttpRequest|WebSocket|EventSource|Worker|SharedWorker)\b|\bimport\s*\(/;
// The diagram and chart libraries of the chat. The app loads them on demand
// (src/components/Chat/rich/loaders.ts); the chat page of the kit shows
// pictures of the bundle instead.
const DRAWING_LIBRARIES = /[\\/]node_modules[\\/](?:mermaid|@mermaid-js|vega|vega-[^\\/]+)[\\/]/;
// The modules of the app that a kit page cannot run: the stores and the API
// client read storage or open a socket when they load, and a frame without an
// origin has neither; the router reads the address of the app.
const APP_MODULES = /[\\/]src[\\/](?:stores|api)[\\/]|[\\/]node_modules[\\/]react-router(?:-dom)?[\\/]/;

// The stylesheet of the app, its import of Tailwind (which scans every file
// of the web UI), and the Click UI tokens of the app's palette.
const APP_STYLESHEET = path.join(src, 'index.css');
const TAILWIND_IMPORT = '@import "tailwindcss";';
const TOKENS = path.join(web, 'node_modules', '@clickhouse', 'click-ui', 'dist', 'esm', 'theme', 'styles');
const TOKEN_FILES = { light: path.join(TOKENS, 'tokens-light.css'), dark: path.join(TOKENS, 'tokens-dark.css') };

const problems = [];
// The source files of the kit scripts: the classes that a Tailwind stylesheet needs.
const scriptSources = new Set();

await mkdir(out, { recursive: true });

for (const [name, entry] of Object.entries(files.scripts)) {
  const result = await build({
    configFile: false,
    root: web,
    logLevel: 'warn',
    plugins: [react()],
    define: { 'process.env.NODE_ENV': JSON.stringify('production') },
    build: {
      outDir: out,
      emptyOutDir: false,
      copyPublicDir: false,
      sourcemap: false,
      lib: {
        entry: path.join(web, entry),
        formats: ['iife'],
        name: 'NerveKit',
        fileName: () => name,
      },
    },
  });
  for (const item of [result].flat().flatMap(output => output.output)) {
    if (item.type !== 'chunk') continue;
    for (const id of item.moduleIds) {
      if (DRAWING_LIBRARIES.test(id)) problems.push(`${name} holds ${path.relative(web, id)}, a module of a diagram or chart library`);
      if (APP_MODULES.test(id)) problems.push(`${name} holds ${path.relative(web, id)}, a module of the app's stores, API client or router`);
      if (id.startsWith(src + path.sep) && /\.[jt]sx?$/.test(id)) scriptSources.add(id);
    }
  }
}
for (const [name, source] of Object.entries(files.styles)) {
  await copyFile(path.join(web, source), path.join(out, name));
}

/** The custom properties of a token file of Click UI: one flat list per file. */
async function tokenValues(file) {
  const text = await readFile(file, 'utf8');
  return new Map([...text.matchAll(/(--[\w-]+)\s*:\s*([^;{}]+);/g)].map(m => [m[1], m[2].trim()]));
}

/** `css` with the light and the dark values of each Click UI token that it uses and does not set. */
async function withTokens(css) {
  const light = await tokenValues(TOKEN_FILES.light);
  const dark = await tokenValues(TOKEN_FILES.dark);
  const declared = new Set([...css.matchAll(/(--[\w-]+)\s*:/g)].map(m => m[1]));
  const names = [...new Set([...css.matchAll(/var\(\s*(--[\w-]+)/g)].map(m => m[1]))]
    .filter(n => !declared.has(n) && (light.has(n) || dark.has(n)))
    .sort();
  const block = (selector, values) =>
    `${selector}{${names.filter(n => values.has(n)).map(n => `${n}:${values.get(n)}`).join(';')}}`;
  return `${block(':root,[data-cui-theme="light"]', light)}${block('[data-cui-theme="dark"]', dark)}\n${css}`;
}

/** The text of a Tailwind stylesheet: the app stylesheet, then `sheet`, then the sources. */
async function stylesheetText(sheet) {
  const app = await readFile(APP_STYLESHEET, 'utf8');
  if (app.split(TAILWIND_IMPORT).length !== 2) {
    throw new Error(`${path.relative(web, APP_STYLESHEET)} must have the line ${TAILWIND_IMPORT} once`);
  }
  return [
    app.replace(TAILWIND_IMPORT, '@import "tailwindcss" source(none);'),
    await readFile(sheet, 'utf8'),
    ...[...scriptSources].sort().map(file => `@source ${JSON.stringify(file)};`),
    '',
  ].join('\n');
}

async function compileStylesheet(name, sheet) {
  // The stylesheet has a name in src/, so that its relative imports resolve as in the app.
  const id = path.join(src, `.nerve-kit-${name}`);
  const entry = '\0nerve-kit-stylesheet.js';
  const text = await stylesheetText(sheet);
  const result = await build({
    configFile: false,
    root: web,
    logLevel: 'warn',
    plugins: [
      {
        name: 'nerve-kit-stylesheet',
        enforce: 'pre',
        resolveId: source => (source === entry || source === id ? source : null),
        load: loaded => (loaded === entry ? `import ${JSON.stringify(id)};` : loaded === id ? text : null),
      },
      tailwindcss(),
    ],
    build: {
      write: false,
      copyPublicDir: false,
      sourcemap: false,
      cssMinify: true,
      rollupOptions: { input: entry },
    },
  });
  const assets = [result].flat().flatMap(output => output.output)
    .filter(item => item.type === 'asset' && item.fileName.endsWith('.css'));
  if (assets.length !== 1) throw new Error(`${name}: the build wrote ${assets.length} stylesheets, not one`);
  const { source } = assets[0];
  return withTokens(typeof source === 'string' ? source : Buffer.from(source).toString('utf8'));
}

for (const [name, sheet] of Object.entries(tailwindSheets)) {
  await writeFile(path.join(out, name), await compileStylesheet(name, path.join(web, sheet)));
}

const expected = new Set([...Object.keys(files.scripts), ...Object.keys(files.styles), ...Object.keys(tailwindSheets)]);
const written = new Set(await readdir(out));
for (const name of expected) {
  if (!written.has(name)) problems.push(`${name} was not written`);
}
for (const name of written) {
  if (!expected.has(name)) problems.push(`${name} is not a kit file`);
}
for (const name of expected) {
  if (!written.has(name)) continue;
  const text = await readFile(path.join(out, name), 'utf8');
  for (const match of text.matchAll(/(?:https?:)?\/\/[a-z0-9.-]+\.[a-z]{2,}[^\s"'`)]*/gi)) {
    if (name.endsWith('.css') && STYLESHEET_ADDRESSES.has(match[0])) continue;
    if (!ALLOWED_ADDRESSES.some(allowed => match[0].startsWith(allowed))) {
      problems.push(`${name} names the address ${match[0]}`);
    }
  }
  if (name.endsWith('.css') && /@import|url\((?!\s*["']?data:)/i.test(text)) {
    problems.push(`${name} loads another file`);
  }
  if (name.endsWith('.js') && NETWORK_CALLS.test(text)) {
    problems.push(`${name} has a call that loads from the network: ${text.match(NETWORK_CALLS)[0]}`);
  }
}
if (problems.length > 0) {
  console.error(`The kit build failed:\n${problems.map(p => `- ${p}`).join('\n')}`);
  process.exit(1);
}
console.log(`kit: ${[...expected].sort().join(', ')} in dist/nerve-kit/`);
