import { useLayoutEffect, useState, type RefObject } from 'react';
import { clip, type Rect, type Size } from './placement';

interface TourLayout {
  /** The visible part of each target that is on the page, by its id. */
  rects: Partial<Record<string, Rect>>;
  card: Size;
  view: Size;
}

/** The first visible element with this `data-tour` value. A page can hold two
 *  copies of a control, one for each screen width. */
function findTarget(id: string): Element | undefined {
  return Array.from(document.querySelectorAll(`[data-tour="${id}"]`)).find((el) => {
    const { width, height } = el.getBoundingClientRect();
    return width > 0 && height > 0;
  });
}

/**
 * Measures the targets and the card before the first paint of a stop, and then
 * in each animation frame: the pages load their data after they open, and
 * their lists scroll and resize. A target outside the window is scrolled into
 * view once. `null` before the first measurement.
 */
export function useTourLayout(
  targets: string[], cardRef: RefObject<HTMLElement | null>,
): TourLayout | null {
  const [layout, setLayout] = useState<TourLayout | null>(null);
  const key = targets.join(' ');

  useLayoutEffect(() => {
    const found = new Set<string>();
    let last = '';
    let frame = 0;
    const measure = () => {
      const view = { width: window.innerWidth, height: window.innerHeight };
      const card = cardRef.current;
      const next: TourLayout = {
        rects: {}, view, card: { width: card?.offsetWidth ?? 0, height: card?.offsetHeight ?? 0 },
      };
      for (const id of key.split(' ')) {
        const element = findTarget(id);
        if (!element) continue;
        if (!found.has(id)) {
          found.add(id);
          element.scrollIntoView({ block: 'nearest', inline: 'nearest' });
        }
        const { left, top, width, height } = element.getBoundingClientRect();
        next.rects[id] = clip({ left, top, width, height }, view) ?? undefined;
      }
      const measured = JSON.stringify(next);
      if (measured !== last) {
        last = measured;
        setLayout(next);
      }
      frame = requestAnimationFrame(measure);
    };
    measure();
    return () => cancelAnimationFrame(frame);
  }, [key, cardRef]);

  return layout;
}
