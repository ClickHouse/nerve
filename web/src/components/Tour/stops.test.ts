import { expect, it } from 'vitest';
import { NAV_ITEMS } from '../Layout/navItems';
import { TOUR_END, TOUR_STOPS } from './stops';

const sources = import.meta.glob<string>(
  ['../../**/*.tsx', '!../../**/*.test.tsx', '!./*'], { query: '?raw', import: 'default', eager: true },
);

/** The tour shows no highlight for an element that is not on the page, so an
 *  element that lost its attribute would go unnoticed. */
it('points only at elements that a page marks', () => {
  const code = Object.values(sources).join('\n');
  const marked = new Set(
    [...code.matchAll(/data-tour=(?:"([\w-]+)"|\{[^}]*'([\w-]+)' : undefined\})/g)].map((m) => m[1] ?? m[2]),
  );
  const wanted = [...TOUR_STOPS.flatMap((stop) => stop.targets.map((t) => t.id)), TOUR_END.target];
  expect([...marked].sort()).toEqual([...new Set(wanted)].sort());
});

it('follows the order and the labels of the nav rail', () => {
  const paths = TOUR_STOPS.map((stop) => stop.path);
  const entries = NAV_ITEMS.filter((item) => paths.includes(item.path));
  expect(TOUR_STOPS.map(({ path, label }) => ({ path, label })))
    .toEqual(entries.map(({ path, label }) => ({ path, label })));
});
