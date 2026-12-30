/** Where the highlights and the card of the tour go, in viewport pixels. */

export interface Rect { left: number; top: number; width: number; height: number }
export interface Size { width: number; height: number }

export interface CardPlace {
  left: number;
  top: number;
  /** The tip of the arrow, from the top of the card; `null` for no arrow. */
  arrow: number | null;
}

/** The space between the card and what it stands beside. */
const GAP = 12;
/** The least space between the card and the edge of the window. */
const EDGE = 16;
/** How far the anchor's middle is below the top of the card, with room. */
const ANCHOR_DROP = 40;
/** The arrow keeps clear of the card's rounded corners. */
const ARROW_INSET = 18;

const right = (r: Rect) => r.left + r.width;
const bottom = (r: Rect) => r.top + r.height;

/** The part of `rect` in the window, or `null` when there is none. */
export function clip(rect: Rect, view: Size): Rect | null {
  const left = Math.max(rect.left, 0);
  const top = Math.max(rect.top, 0);
  const width = Math.min(right(rect), view.width) - left;
  const height = Math.min(bottom(rect), view.height) - top;
  return width > 0 && height > 0 ? { left, top, width, height } : null;
}

function overlaps(a: Rect, b: Rect): boolean {
  return a.left < right(b) && right(a) > b.left && a.top < bottom(b) && bottom(a) > b.top;
}

function centered(card: Size, view: Size): CardPlace {
  return {
    left: Math.max(EDGE, (view.width - card.width) / 2),
    top: Math.max(EDGE, (view.height - card.height) / 2),
    arrow: null,
  };
}

/**
 * To the right of `anchor`, with an arrow to its middle. When the card would
 * cover one of the `highlights`, it goes below or above it where it fits.
 */
export function besideAnchor(
  anchor: Rect | undefined, highlights: Rect[], card: Size, view: Size,
): CardPlace {
  if (!anchor) return centered(card, view);
  const lowest = view.height - card.height - EDGE;
  const middle = anchor.top + anchor.height / 2;
  const left = Math.max(EDGE, Math.min(right(anchor) + GAP, view.width - card.width - EDGE));
  let top = Math.max(EDGE, Math.min(middle - ANCHOR_DROP, lowest));

  const covered = highlights.find((h) => overlaps(h, { left, top, ...card }));
  if (covered) {
    const below = bottom(covered) + GAP;
    const above = covered.top - GAP - card.height;
    if (below <= lowest) top = below;
    else if (above >= EDGE) top = above;
  }

  const arrow = middle - top;
  const pointsAtAnchor = arrow >= ARROW_INSET && arrow <= card.height - ARROW_INSET;
  return { left, top, arrow: pointsAtAnchor ? arrow : null };
}

/** Above `anchor`, in line with its middle. */
export function aboveAnchor(anchor: Rect | undefined, card: Size, view: Size): CardPlace {
  if (!anchor) return centered(card, view);
  const left = anchor.left + (anchor.width - card.width) / 2;
  return {
    left: Math.max(EDGE, Math.min(left, view.width - card.width - EDGE)),
    top: Math.max(EDGE, anchor.top - GAP - card.height),
    arrow: null,
  };
}
