import { act, render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import { LangfuseControls } from './LangfuseControls';
import type { LangfuseLinkStatus } from '../../utils/langfuseLinks';

/**
 * The chat header's Langfuse controls: the link to the session's traces, and
 * with `langfuse.sessions: opt_in` the session's tracing switch.
 */

const OPT_IN: LangfuseLinkStatus = {
  enabled: true, host: 'https://lf.example', project_id: 'proj-1', mode: 'opt_in',
};
const ALL: LangfuseLinkStatus = { ...OPT_IN, mode: 'all' };
const LINK = 'https://lf.example/project/proj-1/sessions/s1';

function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((r) => { resolve = r; });
  return { promise, resolve };
}

describe('LangfuseControls', () => {
  it('shows nothing while Langfuse is off', () => {
    const { container } = render(
      <LangfuseControls
        status={{ ...OPT_IN, enabled: false }} sessionId="s1" traced={false} onToggle={vi.fn()}
      />,
    );
    expect(container).toBeEmptyDOMElement();
  });

  it('shows nothing before the status arrives', () => {
    const { container } = render(
      <LangfuseControls status={null} sessionId="s1" traced={false} onToggle={vi.fn()} />,
    );
    expect(container).toBeEmptyDOMElement();
  });

  it('shows only the link, without a switch, when every session is traced', () => {
    render(<LangfuseControls status={ALL} sessionId="s1" traced={false} onToggle={vi.fn()} />);
    expect(screen.queryByRole('switch')).toBeNull();
    expect(screen.getByRole('link')).toHaveAttribute('href', LINK);
  });

  it('keeps the link of a server without the mode', () => {
    const legacy: LangfuseLinkStatus = { ...ALL };
    delete legacy.mode;
    render(<LangfuseControls status={legacy} sessionId="s1" traced={undefined} onToggle={vi.fn()} />);
    expect(screen.getByRole('link')).toHaveAttribute('href', LINK);
  });

  it('shows no switch for a session that has none (a Codex chat)', () => {
    const { container } = render(
      <LangfuseControls status={OPT_IN} sessionId="s1" traced={undefined} onToggle={vi.fn()} />,
    );
    expect(container).toBeEmptyDOMElement();
  });

  it('shows the switch off and no link for a session that is not traced', () => {
    render(<LangfuseControls status={OPT_IN} sessionId="s1" traced={false} onToggle={vi.fn()} />);
    expect(screen.getByRole('switch', { name: 'Langfuse' })).toHaveAttribute('aria-checked', 'false');
    expect(screen.queryByRole('link')).toBeNull();
  });

  it('shows the link while tracing is on', () => {
    render(<LangfuseControls status={OPT_IN} sessionId="s1" traced onToggle={vi.fn()} />);
    expect(screen.getByRole('switch', { name: 'Langfuse' })).toHaveAttribute('aria-checked', 'true');
    expect(screen.getByRole('link')).toHaveAttribute('href', LINK);
  });

  it('turns on at once, before the server answers', async () => {
    const answer = deferred<boolean>();
    const onToggle = vi.fn(() => answer.promise);
    render(<LangfuseControls status={OPT_IN} sessionId="s1" traced={false} onToggle={onToggle} />);

    await userEvent.click(screen.getByRole('switch', { name: 'Langfuse' }));

    expect(onToggle).toHaveBeenCalledWith('s1', true);
    expect(screen.getByRole('switch', { name: 'Langfuse' })).toHaveAttribute('aria-checked', 'true');
    expect(screen.getByRole('link')).toHaveAttribute('href', LINK);
    await act(async () => { answer.resolve(true); await answer.promise; });
    expect(screen.getByRole('switch', { name: 'Langfuse' })).toHaveAttribute('aria-checked', 'true');
  });

  it('goes back when the server refuses the change', async () => {
    const answer = deferred<boolean>();
    render(
      <LangfuseControls status={OPT_IN} sessionId="s1" traced={false} onToggle={() => answer.promise} />,
    );

    await userEvent.click(screen.getByRole('switch', { name: 'Langfuse' }));
    expect(screen.getByRole('switch', { name: 'Langfuse' })).toHaveAttribute('aria-checked', 'true');

    await act(async () => { answer.resolve(false); await answer.promise; });
    expect(screen.getByRole('switch', { name: 'Langfuse' })).toHaveAttribute('aria-checked', 'false');
    expect(screen.queryByRole('link')).toBeNull();
  });

  it('turns off at once and goes back on when that fails', async () => {
    const answer = deferred<boolean>();
    const onToggle = vi.fn(() => answer.promise);
    render(<LangfuseControls status={OPT_IN} sessionId="s1" traced onToggle={onToggle} />);

    await userEvent.click(screen.getByRole('switch', { name: 'Langfuse' }));
    expect(onToggle).toHaveBeenCalledWith('s1', false);
    expect(screen.getByRole('switch', { name: 'Langfuse' })).toHaveAttribute('aria-checked', 'false');

    await act(async () => { answer.resolve(false); await answer.promise; });
    expect(screen.getByRole('switch', { name: 'Langfuse' })).toHaveAttribute('aria-checked', 'true');
  });

  it("leaves the next chat's switch alone when the previous chat's change fails late", async () => {
    const answer = deferred<boolean>();
    const { rerender } = render(
      <LangfuseControls status={OPT_IN} sessionId="s1" traced={false} onToggle={() => answer.promise} />,
    );
    await userEvent.click(screen.getByRole('switch', { name: 'Langfuse' }));

    rerender(<LangfuseControls status={OPT_IN} sessionId="s2" traced onToggle={vi.fn()} />);
    await act(async () => { answer.resolve(false); await answer.promise; });

    expect(screen.getByRole('switch', { name: 'Langfuse' })).toHaveAttribute('aria-checked', 'true');
  });

  it('follows the row after a stored change, also back to the old value', async () => {
    const answer = deferred<boolean>();
    const { rerender } = render(
      <LangfuseControls status={OPT_IN} sessionId="s1" traced={false} onToggle={() => answer.promise} />,
    );
    await userEvent.click(screen.getByRole('switch', { name: 'Langfuse' }));
    await act(async () => { answer.resolve(true); await answer.promise; });

    // The store patches the row with the server's answer, then another tab
    // turns tracing off again.
    rerender(<LangfuseControls status={OPT_IN} sessionId="s1" traced onToggle={vi.fn()} />);
    rerender(<LangfuseControls status={OPT_IN} sessionId="s1" traced={false} onToggle={vi.fn()} />);

    expect(screen.getByRole('switch', { name: 'Langfuse' })).toHaveAttribute('aria-checked', 'false');
    expect(screen.queryByRole('link')).toBeNull();
  });

  it('follows a change of the row, from another tab or a command', () => {
    const { rerender } = render(
      <LangfuseControls status={OPT_IN} sessionId="s1" traced={false} onToggle={vi.fn()} />,
    );
    rerender(<LangfuseControls status={OPT_IN} sessionId="s1" traced onToggle={vi.fn()} />);
    expect(screen.getByRole('switch', { name: 'Langfuse' })).toHaveAttribute('aria-checked', 'true');
  });
});
