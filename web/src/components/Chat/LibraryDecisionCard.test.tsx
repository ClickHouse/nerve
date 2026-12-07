// @vitest-environment jsdom
import { render, screen, within } from '@testing-library/react';
import { describe, expect, it } from 'vitest';
import { LibraryDecisionCard } from './LibraryDecisionCard';
import { BlockRenderer } from './BlockRenderer';
import { hydrateMessage } from '../../utils/hydrateMessage';

const COMMENT = '# Not a heading\n<b>not bold</b> and [a link](https://example.com)';

describe('LibraryDecisionCard', () => {
  it('shows the state, the item, the version and the comment as plain text', () => {
    render(
      <LibraryDecisionCard block={{
        type: 'library_decision', proposal: 'p1', item: '@org/handover-notes',
        state: 'approved', version: 3, comment: COMMENT,
      }} />,
    );
    const card = screen.getByRole('region', { name: 'Skills library decision on @org/handover-notes' });
    expect(within(card).getByText('Approved')).toBeTruthy();
    expect(within(card).getByText(', version 3')).toBeTruthy();
    expect(within(card).getByText('Proposal p1')).toBeTruthy();
    const quote = card.querySelector('blockquote');
    expect(quote?.textContent).toBe(COMMENT);
    // No Markdown or HTML of the reviewer becomes an element.
    expect(card.querySelector('b, a, h1')).toBeNull();
  });

  it('shows the version text of a decision of a library of schema version 1', () => {
    render(
      <LibraryDecisionCard block={{
        type: 'library_decision', proposal: 'p4', item: '@org/handover-notes',
        state: 'approved', version: '1.2.0', comment: '',
      }} />,
    );
    expect(screen.getByText(', version 1.2.0')).toBeTruthy();
  });

  it('has no comment part when the reviewer wrote none', () => {
    render(
      <LibraryDecisionCard block={{
        type: 'library_decision', proposal: 'p2', item: '@org/x', state: 'drafted', comment: '',
      }} />,
    );
    expect(screen.getByText('Taken into the draft')).toBeTruthy();
    expect(screen.queryByText('Comment of the reviewer')).toBeNull();
  });

  it('is what a stored decision row renders', () => {
    const message = hydrateMessage({
      id: 7, role: 'assistant', channel: 'library', content: 'Skills library: a decision.',
      blocks: [{
        type: 'library_decision', proposal: 'p3', item: '@org/y', state: 'rejected',
        version: null, comment: 'Out of scope.',
      }],
    });
    render(<BlockRenderer blocks={message.blocks} />);
    const card = screen.getByRole('region', { name: 'Skills library decision on @org/y' });
    expect(within(card).getByText('Rejected')).toBeTruthy();
    expect(within(card).getByText('Out of scope.')).toBeTruthy();
  });

  it('shows the version number of a stored approval', () => {
    const message = hydrateMessage({
      id: 8, role: 'assistant', channel: 'library', content: 'Skills library: a decision.',
      blocks: [{
        type: 'library_decision', proposal: 'p5', item: '@org/z', state: 'approved',
        version: 3, comment: '',
      }],
    });
    render(<BlockRenderer blocks={message.blocks} />);
    const card = screen.getByRole('region', { name: 'Skills library decision on @org/z' });
    expect(within(card).getByText('Approved')).toBeTruthy();
    expect(within(card).getByText(', version 3')).toBeTruthy();
  });
});
