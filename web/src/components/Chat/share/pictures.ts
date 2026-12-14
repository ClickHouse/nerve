import { standaloneSvg, svgMarkupOf } from '../rich/export';
import { MAX_RICH_SOURCE_CHARS, type RichKind } from '../rich/kinds';
import { loadRichRenderer } from '../rich/loaders';
import { readThemeTokens } from '../rich/tokens';
import type { Mount, Mounted, MountContext } from '../rich/types';
import type {
  ChatSharePicture, ChatSharePictureSource, ChatSharePreparation,
} from '../../../types/chatShares';

/** The width in CSS pixels that a share draws its pictures at. */
export const PICTURE_WIDTH = 720;

/** A share draws its pictures in the light theme, at the width of the column. */
const CONTEXT: MountContext = { theme: 'light', width: PICTURE_WIDTH };

const RICH_KINDS: ReadonlySet<string> = new Set<RichKind>(['mermaid', 'vega-lite', 'vega', 'svg']);

/**
 * Kinds drawn in the colours of the app. Their file gets the background of
 * the figure, as the SVG download of the chat does, so that the text stays
 * readable on a dark page. An SVG of the model stays as it was drawn.
 */
const THEMED_KINDS: ReadonlySet<string> = new Set<RichKind>(['mermaid', 'vega-lite', 'vega']);

export interface DrawOptions {
  /** The renderer of a kind. Default: the renderers of the app. */
  load?: (kind: RichKind) => Promise<Mount>;
  /** Called before each picture: its number (from 1) and the number of pictures. */
  onProgress?: (current: number, total: number) => void;
  /**
   * The person stops the pictures. The pictures drawn until then come back
   * at once; the load or the draw in progress ends on its own, and its
   * picture is not used.
   */
  signal?: AbortSignal;
}

export interface DrawnPictures {
  pictures: ChatSharePicture[];
  /**
   * Pictures that are not in the share: their renderer did not load, they
   * did not draw, they were too large, or the person stopped the pictures
   * before them.
   */
  skipped: number;
}

const encoder = new TextEncoder();

function utf8Bytes(text: string): number {
  return encoder.encode(text).length;
}

/** A limit of the server; a value that is not a number allows nothing. */
function limit(value: unknown): number {
  return typeof value === 'number' && value >= 0 ? value : 0;
}

const STOPPED = Symbol('stopped');

/** Resolves when `signal` aborts; never without a signal. */
function stopped(signal: AbortSignal | undefined): Promise<typeof STOPPED> {
  return new Promise(resolve => {
    if (!signal) return;
    if (signal.aborted) resolve(STOPPED);
    else signal.addEventListener('abort', () => resolve(STOPPED), { once: true });
  });
}

/** A box out of sight, at the width of the pictures, for the renderers to draw in. */
function offscreenHost(background: string): HTMLElement {
  const host = document.createElement('div');
  host.setAttribute('aria-hidden', 'true');
  host.style.cssText = `position: fixed; left: -10000px; top: 0; width: ${PICTURE_WIDTH}px; `
    + `visibility: hidden; pointer-events: none; background-color: ${background};`;
  document.body.appendChild(host);
  return host;
}

/** One picture as an SVG file, or null when it does not draw. The stage is empty after it. */
async function drawOne(mount: Mount, kind: string, source: string, stage: HTMLElement, background: string): Promise<string | null> {
  let mounted: Mounted;
  try {
    mounted = await mount(stage, source, CONTEXT);
  } catch {
    return null;
  }
  try {
    let markup: string | null = null;
    try {
      markup = (await mounted.toSvg?.()) ?? null;
    } catch {
      // The svg on the stage will do.
    }
    markup ??= svgMarkupOf(stage);
    return markup
      ? standaloneSvg(markup, {
        size: mounted.naturalSize ?? null,
        background: THEMED_KINDS.has(kind) ? background : null,
      })
      : null;
  } catch {
    return null;
  } finally {
    mounted.cleanup();
  }
}

/**
 * The SVG pictures of the diagrams and charts of a share, drawn with the
 * renderers of the chat, out of sight, in the light theme, at
 * `PICTURE_WIDTH`. First each renderer that the pictures need loads once; a
 * renderer that does not load skips the pictures of its kind. Then the
 * pictures draw one at a time, each until it ends. A picture that does not
 * draw, or that is larger than `max_picture_bytes`, is not in the share: its
 * fence shows as code. The pictures stop before their part of the request
 * passes `max_picture_total_bytes`; that part counts the kind, the source
 * and the SVG of each picture as JSON, so the SVGs alone stay below the
 * limit too. Nothing here stops a picture by its time: the person decides
 * (`signal`).
 */
export async function drawSharePictures(
  wanted: readonly ChatSharePictureSource[],
  limits: Partial<ChatSharePreparation['limits']> | null | undefined,
  { load = loadRichRenderer, onProgress, signal }: DrawOptions = {},
): Promise<DrawnPictures> {
  const list = wanted.slice(0, limit(limits?.max_pictures));
  const maxBytes = limit(limits?.max_picture_bytes);
  const maxTotal = limit(limits?.max_picture_total_bytes);
  const pictures: ChatSharePicture[] = [];
  let skipped = wanted.length - list.length;
  const drawable = (picture: ChatSharePictureSource) => RICH_KINDS.has(picture.kind)
    && typeof picture.source === 'string' && picture.source.length <= MAX_RICH_SOURCE_CHARS;
  const kinds = [...new Set(list.filter(drawable).map(picture => picture.kind as RichKind))];
  if (kinds.length === 0 || signal?.aborted) return { pictures, skipped: wanted.length };
  const stop = stopped(signal);

  // Each renderer loads once, before the first picture.
  const loading = Promise.all(kinds.map(kind => load(kind).then(
    (mount): [string, Mount | null] => [kind, mount],
    (): [string, Mount | null] => [kind, null],
  )));
  const loaded = await Promise.race([loading, stop]);
  if (loaded === STOPPED) return { pictures, skipped: wanted.length };
  const renderers = new Map(loaded);

  const background = readThemeTokens('light').surface;
  const host = offscreenHost(background);
  let total = 0;
  try {
    for (let i = 0; i < list.length; i++) {
      if (signal?.aborted) {
        skipped += list.length - i;
        break;
      }
      onProgress?.(i + 1, list.length);
      const { kind, source } = list[i];
      const mount = drawable(list[i]) ? renderers.get(kind) : null;
      if (!mount) {
        skipped += 1;
        continue;
      }
      const stage = document.createElement('div');
      host.appendChild(stage);
      const drawing = drawOne(mount, kind, source, stage, background);
      const svg = await Promise.race([drawing, stop]);
      if (svg === STOPPED) {
        // The draw ends on its own. Its picture is not used, and its stage
        // goes when it ends (the box leaves the page now).
        void drawing.then(() => stage.remove(), () => stage.remove());
        skipped += list.length - i;
        break;
      }
      stage.remove();
      if (!svg || utf8Bytes(svg) > maxBytes) {
        skipped += 1;
        continue;
      }
      const cost = utf8Bytes(JSON.stringify({ kind, source, svg })) + 1;
      if (total + cost > maxTotal) {
        skipped += list.length - i;
        break;
      }
      total += cost;
      pictures.push({ kind, source, svg });
    }
  } finally {
    host.remove();
  }
  return { pictures, skipped };
}
