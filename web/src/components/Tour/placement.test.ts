import { describe, expect, it } from 'vitest';
import { aboveAnchor, besideAnchor, clip } from './placement';

const view = { width: 1440, height: 900 };
const card = { width: 290, height: 220 };
const nav = (top: number) => ({ left: 8, top, width: 40, height: 40 });

describe('the card beside the nav entry', () => {
  it('stands right of it, with the arrow at its middle', () => {
    expect(besideAnchor(nav(200), [], card, view)).toEqual({ left: 60, top: 180, arrow: 40 });
  });

  it('stays in the window at the top and at the bottom, and the arrow follows', () => {
    expect(besideAnchor(nav(10), [], card, view)).toEqual({ left: 60, top: 16, arrow: null });
    expect(besideAnchor(nav(850), [], card, view)).toEqual({ left: 60, top: 664, arrow: null });
    expect(besideAnchor(nav(800), [], card, view)).toEqual({ left: 60, top: 664, arrow: 156 });
  });

  it('goes below a highlight that it would cover, or above one with no room below', () => {
    const high = { left: 100, top: 100, width: 900, height: 200 };
    expect(besideAnchor(nav(100), [high], card, view).top).toBe(312);
    const low = { left: 100, top: 500, width: 900, height: 380 };
    expect(besideAnchor(nav(550), [low], card, view).top).toBe(268);
  });

  it('covers a highlight that fills the page', () => {
    const page = { left: 60, top: 60, width: 1300, height: 800 };
    expect(besideAnchor(nav(200), [page], card, view)).toEqual({ left: 60, top: 180, arrow: 40 });
  });

  it('is in the middle of the window without an anchor', () => {
    expect(besideAnchor(undefined, [], card, view)).toEqual({ left: 575, top: 340, arrow: null });
  });
});

describe('the card above the message box', () => {
  it('is in line with it', () => {
    const composer = { left: 300, top: 780, width: 1140, height: 120 };
    expect(aboveAnchor(composer, { width: 600, height: 300 }, view)).toEqual({ left: 570, top: 468, arrow: null });
  });
});

it('keeps the visible part of an element', () => {
  expect(clip({ left: -10, top: 800, width: 100, height: 300 }, view)).toEqual({ left: 0, top: 800, width: 90, height: 100 });
  expect(clip({ left: 0, top: 950, width: 100, height: 50 }, view)).toBeNull();
});
