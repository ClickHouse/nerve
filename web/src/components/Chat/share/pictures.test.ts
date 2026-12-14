import { describe, expect, it, vi } from 'vitest';
import type { RichKind } from '../rich/kinds';
import type { Mount, MountContext } from '../rich/types';
import { PICTURE_WIDTH, drawSharePictures } from './pictures';

const LIMITS = { max_pictures: 200, max_picture_bytes: 2 * 1024 * 1024, max_picture_total_bytes: 32 * 1024 * 1024 };

interface Call {
  kind: RichKind;
  source: string;
  context: MountContext;
  /** The stage was in the document, out of sight, at the width of the pictures. */
  attached: boolean;
  hidden: boolean;
  stage: HTMLElement;
}

/** A renderer that draws `<svg>` with the source as its text, and records each call. */
function fakeRenderers(draw: (source: string) => Promise<void> | void = () => {}) {
  const calls: Call[] = [];
  const log: string[] = [];
  let cleanups = 0;
  let active = 0;
  let mostActive = 0;
  const load = vi.fn(async (kind: RichKind): Promise<Mount> => {
    log.push(`load ${kind}`);
    return async (stage, source, context) => {
      log.push(`draw ${source}`);
      active += 1;
      mostActive = Math.max(mostActive, active);
      const host = stage.parentElement;
      calls.push({
        kind, source, context,
        attached: stage.isConnected,
        hidden: host?.style.visibility === 'hidden' && host.style.width === `${PICTURE_WIDTH}px`,
        stage,
      });
      try {
        await draw(source);
      } finally {
        active -= 1;
      }
      stage.innerHTML = `<svg width="100" height="50"><text>${source}</text></svg>`;
      return {
        cleanup: () => {
          cleanups += 1;
          stage.innerHTML = '';
        },
        naturalSize: { width: 100, height: 50 },
      };
    };
  });
  return { load, calls, log, cleanups: () => cleanups, mostActive: () => mostActive };
}

describe('the pictures of a share', () => {
  it('draws each picture out of sight, one at a time, in the light theme at the width of the column', async () => {
    const renderers = fakeRenderers(() => new Promise(resolve => setTimeout(resolve, 5)));
    const progress: string[] = [];
    const drawn = await drawSharePictures(
      [{ kind: 'mermaid', source: 'graph TD; A-->B' }, { kind: 'vega-lite', source: '{"mark":"bar"}' }, { kind: 'svg', source: '<svg/>' }],
      LIMITS,
      { load: renderers.load, onProgress: (current, total) => progress.push(`${current} of ${total}`) },
    );
    expect(progress).toEqual(['1 of 3', '2 of 3', '3 of 3']);
    expect(renderers.calls.map(c => c.kind)).toEqual(['mermaid', 'vega-lite', 'svg']);
    for (const call of renderers.calls) {
      expect(call.context).toEqual({ theme: 'light', width: PICTURE_WIDTH });
      expect(call.attached).toBe(true);
      expect(call.hidden).toBe(true);
    }
    expect(renderers.mostActive()).toBe(1);
    expect(renderers.cleanups()).toBe(3);
    expect(drawn.skipped).toBe(0);
    expect(drawn.pictures.map(p => [p.kind, p.source])).toEqual([
      ['mermaid', 'graph TD; A-->B'], ['vega-lite', '{"mark":"bar"}'], ['svg', '<svg/>'],
    ]);
    // Nothing of the drawing stays in the page.
    expect(document.body.children).toHaveLength(0);
  });

  it('makes a standalone SVG file, with the background of the figure for a diagram or chart only', async () => {
    const renderers = fakeRenderers();
    const { pictures } = await drawSharePictures(
      [{ kind: 'mermaid', source: 'graph TD; A-->B' }, { kind: 'svg', source: 'own' }],
      LIMITS,
      { load: renderers.load },
    );
    const [diagram, own] = pictures.map(p => new DOMParser().parseFromString(p.svg, 'image/svg+xml').documentElement);
    for (const svg of [diagram, own]) {
      expect(svg.tagName).toBe('svg');
      expect(svg.getAttribute('xmlns')).toBe('http://www.w3.org/2000/svg');
      expect(svg.getAttribute('width')).toBe('100');
      expect(svg.getAttribute('height')).toBe('50');
      expect(svg.getAttribute('viewBox')).toBe('0 0 100 50');
    }
    expect(pictures[0].svg.startsWith('<svg')).toBe(true);
    expect(diagram.querySelector('rect')?.getAttribute('style')).toMatch(/^fill: #[0-9a-f]{6}; stroke: none$/i);
    expect(own.querySelector('rect')).toBeNull();
  });

  it('takes the file that the renderer makes when it has one', async () => {
    const load = async (): Promise<Mount> => async (stage) => {
      stage.innerHTML = '<svg width="10" height="10"><circle r="1"/></svg>';
      return {
        cleanup: () => { stage.innerHTML = ''; },
        toSvg: async () => '<svg xmlns="http://www.w3.org/2000/svg" width="30" height="20"><rect width="1" height="1"/></svg>',
      };
    };
    const { pictures } = await drawSharePictures([{ kind: 'vega', source: '{}' }], LIMITS, { load });
    expect(pictures[0].svg).toContain('width="30"');
    expect(pictures[0].svg).not.toContain('circle');
  });

  it('skips a picture that fails, that draws nothing, or of a kind or size that the chat does not draw', async () => {
    const renderers = fakeRenderers((source) => {
      if (source === 'broken') throw new Error('Parse error on line 1');
    });
    const empty = async (): Promise<Mount> => async (stage) => ({ cleanup: () => { stage.innerHTML = ''; } });
    const load = (kind: RichKind) => (kind === 'vega' ? empty() : renderers.load(kind));
    const { pictures, skipped } = await drawSharePictures(
      [
        { kind: 'mermaid', source: 'broken' },
        { kind: 'vega', source: '{}' },
        { kind: 'widget', source: '<b>x</b>' },
        { kind: 'mermaid', source: 'x'.repeat(200_001) },
        { kind: 'mermaid', source: 'fine' },
      ],
      LIMITS,
      { load },
    );
    expect(pictures.map(p => p.source)).toEqual(['fine']);
    expect(skipped).toBe(4);
    // The widget and the long source never reach a renderer.
    expect(renderers.calls.map(c => c.source)).toEqual(['broken', 'fine']);
  });

  it('skips a picture above max_picture_bytes and goes on with the next', async () => {
    const renderers = fakeRenderers();
    const { pictures, skipped } = await drawSharePictures(
      [{ kind: 'svg', source: 'y'.repeat(400) }, { kind: 'svg', source: 'small' }],
      { ...LIMITS, max_picture_bytes: 300 },
      { load: renderers.load },
    );
    expect(pictures.map(p => p.source)).toEqual(['small']);
    expect(skipped).toBe(1);
  });

  it('stops before the pictures pass max_picture_total_bytes', async () => {
    const renderers = fakeRenderers();
    const wanted = ['one', 'two', 'three', 'four'].map(source => ({ kind: 'svg', source }));
    const all = await drawSharePictures(wanted, LIMITS, { load: renderers.load });
    const sizes = all.pictures.map(p => new TextEncoder().encode(JSON.stringify(p)).length + 1);
    const room = sizes[0] + sizes[1] + 5;

    const drawn = await drawSharePictures(wanted, { ...LIMITS, max_picture_total_bytes: room }, { load: renderers.load });
    expect(drawn.pictures.map(p => p.source)).toEqual(['one', 'two']);
    expect(drawn.skipped).toBe(2);
    const svgBytes = drawn.pictures.reduce((sum, p) => sum + new TextEncoder().encode(p.svg).length, 0);
    expect(svgBytes).toBeLessThanOrEqual(room);
    // The fourth is not drawn: the pictures stopped at the third.
    expect(renderers.calls.slice(4).map(c => c.source)).toEqual(['one', 'two', 'three']);
  });

  it('draws at most max_pictures, and none without limits', async () => {
    const renderers = fakeRenderers();
    const wanted = ['a', 'b', 'c'].map(source => ({ kind: 'svg', source }));
    const some = await drawSharePictures(wanted, { ...LIMITS, max_pictures: 2 }, { load: renderers.load });
    expect(some.pictures).toHaveLength(2);
    expect(some.skipped).toBe(1);
    const none = await drawSharePictures(wanted, undefined, { load: renderers.load });
    expect(none).toEqual({ pictures: [], skipped: 3 });
    expect(renderers.calls).toHaveLength(2);
  });

  it('loads each renderer once, before the first picture', async () => {
    const renderers = fakeRenderers();
    const drawn = await drawSharePictures(
      [
        { kind: 'mermaid', source: 'one' },
        { kind: 'vega-lite', source: '{"mark":"bar"}' },
        { kind: 'mermaid', source: 'two' },
        { kind: 'mermaid', source: 'three' },
        { kind: 'vega-lite', source: '{"mark":"line"}' },
      ],
      LIMITS,
      { load: renderers.load },
    );
    expect(drawn.pictures).toHaveLength(5);
    expect(renderers.load.mock.calls.map(([kind]) => kind)).toEqual(['mermaid', 'vega-lite']);
    expect(renderers.log.slice(0, 2)).toEqual(['load mermaid', 'load vega-lite']);
    expect(renderers.log.slice(2)).toEqual([
      'draw one', 'draw {"mark":"bar"}', 'draw two', 'draw three', 'draw {"mark":"line"}',
    ]);
  });

  it('skips the pictures of a kind whose renderer does not load, and draws the others', async () => {
    const renderers = fakeRenderers();
    const load = (kind: RichKind) => (kind === 'mermaid'
      ? Promise.reject(new Error('the chunk did not load'))
      : renderers.load(kind));
    const progress: string[] = [];
    const drawn = await drawSharePictures(
      [
        { kind: 'mermaid', source: 'one' },
        { kind: 'vega-lite', source: '{"mark":"bar"}' },
        { kind: 'mermaid', source: 'two' },
        { kind: 'svg', source: 'own' },
      ],
      LIMITS,
      { load, onProgress: (current, total) => progress.push(`${current} of ${total}`) },
    );
    expect(drawn.pictures.map(p => p.source)).toEqual(['{"mark":"bar"}', 'own']);
    expect(drawn.skipped).toBe(2);
    expect(progress).toEqual(['1 of 4', '2 of 4', '3 of 4', '4 of 4']);
    expect(document.body.children).toHaveLength(0);
  });

  it('draws the next picture of a kind after one of it fails', async () => {
    const renderers = fakeRenderers((source) => {
      if (source === 'broken') throw new Error('Parse error on line 1');
    });
    const drawn = await drawSharePictures(
      [{ kind: 'mermaid', source: 'broken' }, { kind: 'mermaid', source: 'fine' }],
      LIMITS,
      { load: renderers.load },
    );
    expect(drawn.pictures.map(p => p.source)).toEqual(['fine']);
    expect(drawn.skipped).toBe(1);
  });

  it('gives the pictures drawn so far at once when the person stops them during a draw', async () => {
    let finish: () => void = () => {};
    const renderers = fakeRenderers((source) => (source === 'slow'
      ? new Promise<void>(resolve => { finish = resolve; })
      : undefined));
    const abort = new AbortController();
    const result = drawSharePictures(
      [{ kind: 'svg', source: 'first' }, { kind: 'mermaid', source: 'slow' }, { kind: 'svg', source: 'later' }],
      LIMITS,
      { load: renderers.load, signal: abort.signal },
    );
    await vi.waitFor(() => expect(renderers.calls.map(c => c.source)).toEqual(['first', 'slow']));
    abort.abort();
    const drawn = await result;
    expect(drawn.pictures.map(p => p.source)).toEqual(['first']);
    expect(drawn.skipped).toBe(2);
    // The draw in progress goes on; the box of the pictures is out of the page.
    const late = renderers.calls[1].stage;
    expect(late.isConnected).toBe(false);
    expect(document.body.children).toHaveLength(0);
    expect(renderers.cleanups()).toBe(1);

    // It ends: its picture is not used, and its stage is empty and gone.
    finish();
    await vi.waitFor(() => expect(renderers.cleanups()).toBe(2));
    expect(late.childNodes).toHaveLength(0);
    expect(late.isConnected).toBe(false);
    expect(late.parentNode).toBeNull();
    expect(drawn.pictures.map(p => p.source)).toEqual(['first']);
    // The third picture never started.
    expect(renderers.calls.map(c => c.source)).toEqual(['first', 'slow']);
  });

  it('gives no pictures when the person stops them while the renderers load', async () => {
    const abort = new AbortController();
    const load = vi.fn(() => new Promise<Mount>(() => {}));
    const result = drawSharePictures([{ kind: 'mermaid', source: 'one' }, { kind: 'svg', source: 'own' }], LIMITS, {
      load, signal: abort.signal,
    });
    await vi.waitFor(() => expect(load).toHaveBeenCalledTimes(2));
    abort.abort();
    expect(await result).toEqual({ pictures: [], skipped: 2 });
    expect(document.body.children).toHaveLength(0);
  });
});
