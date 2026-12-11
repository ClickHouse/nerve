// The modules that a kit script must not hold (scripts/build-kit.mjs). The
// build checks the IDs of the modules of each kit script, so an import that
// tree shaking removes from the output is caught too.

// The diagram and chart libraries of the chat, and the renderers of the app
// that load them or that draw a model's SVG live (with DOMPurify). The app
// loads them on demand (src/components/Chat/rich/loaders.ts); the chat page
// of the kit shows pictures of the bundle instead.
export const DRAWING_MODULES = new RegExp([
  String.raw`[\\/]node_modules[\\/](?:mermaid|@mermaid-js|vega|vega-[^\\/]+)[\\/]`,
  String.raw`[\\/]src[\\/]components[\\/]Chat[\\/]rich[\\/](?:loaders|mermaid|vega|svg)\.tsx?$`,
].join('|'));

// The modules of the app that a kit page cannot run: the stores and the API
// client read storage or open a socket when they load, and a frame without
// an origin has neither; the router reads the address of the app.
export const APP_MODULES = /[\\/]src[\\/](?:stores|api)[\\/]|[\\/]node_modules[\\/]react-router(?:-dom)?[\\/]/;

/** Why a kit script must not hold the module `id`, or null when it may. */
export function moduleProblem(id) {
  if (DRAWING_MODULES.test(id)) return 'a module of a diagram or chart renderer';
  if (APP_MODULES.test(id)) return "a module of the app's stores, API client or router";
  return null;
}
