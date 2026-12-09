import { standaloneSvg, svgMarkupOf } from '../rich/export';
import { MAX_RICH_SOURCE_CHARS, type RichKind } from '../rich/kinds';
import { loadRichRenderer } from '../rich/loaders';
import { readThemeTokens } from '../rich/tokens';
import type { Mount, MountContext } from '../rich/types';
import type {
  ChatSharePicture, ChatSharePictureSource, ChatSharePreparation,
} from '../../../types/chatShares';

/** The width in CSS pixels that a share draws its pictures at. */
export const PICTURE_WIDTH = 720;

/** How long one picture can take to draw. A picture that takes longer is not in the share. */
export const PICTURE_TIMEOUT_MS = 20_000;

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
  /** When it aborts, no other picture starts. */
  signal?: AbortSignal;
  timeoutMs?: number;
}

export interface DrawnPictures {
  pictures: ChatSharePicture[];
  /** Pictures that are not in the share: they did not draw, or they were too large. */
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

/** A settled `work`, or a rejection after `ms`. `expire` runs at the rejection. */
function within<T>(work: Promise<T>, ms: number, expire: () => void): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const late = new Promise<never>((_, reject) => {
    timer = setTimeout(() => {
      expire();
      reject(new Error('the picture took too long to draw'));
    }, ms);
  });
  return Promise.race([work, late]).finally(() => clearTimeout(timer));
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

/** One picture as an SVG file, or null when it does not draw in time. */
async function drawOne(
  load: (kind: RichKind) => Promise<Mount>, kind: RichKind, source: string,
  host: HTMLElement, background: string, timeoutMs: number,
): Promise<string | null> {
  const stage = document.createElement('div');
  host.appendChild(stage);
  let expired = false;
  const work = (async () => {
    const mount = await load(kind);
    const mounted = await mount(stage, source, CONTEXT);
    try {
      if (expired) return null;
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
    } finally {
      mounted.cleanup();
    }
  })();
  try {
    return await within(work, timeoutMs, () => { expired = true; });
  } catch {
    return null;
  } finally {
    stage.remove();
  }
}

/**
 * The SVG pictures of the diagrams and charts of a share, drawn with the
 * renderers of the chat, one at a time, out of sight, in the light theme, at
 * `PICTURE_WIDTH`. A picture that does not draw, or that is larger than
 * `max_picture_bytes`, is not in the share: its fence shows as code. The
 * pictures stop before their part of the request passes
 * `max_picture_total_bytes`; that part counts the kind, the source and the
 * SVG of each picture as JSON, so the SVGs alone stay below the limit too.
 */
export async function drawSharePictures(
  wanted: readonly ChatSharePictureSource[],
  limits: Partial<ChatSharePreparation['limits']> | null | undefined,
  { load = loadRichRenderer, onProgress, signal, timeoutMs = PICTURE_TIMEOUT_MS }: DrawOptions = {},
): Promise<DrawnPictures> {
  const list = wanted.slice(0, limit(limits?.max_pictures));
  const maxBytes = limit(limits?.max_picture_bytes);
  const maxTotal = limit(limits?.max_picture_total_bytes);
  const pictures: ChatSharePicture[] = [];
  let skipped = wanted.length - list.length;
  if (list.length === 0) return { pictures, skipped };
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
      const svg = RICH_KINDS.has(kind) && typeof source === 'string' && source.length <= MAX_RICH_SOURCE_CHARS
        ? await drawOne(load, kind as RichKind, source, host, background, timeoutMs)
        : null;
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
