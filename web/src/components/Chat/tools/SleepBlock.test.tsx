import { render, screen } from '@testing-library/react';
import { describe, expect, it } from 'vitest';
import type { ToolCallBlockData } from '../../../types/chat';
import { burstSummary } from '../toolBursts';
import { ToolCallBlock } from '../ToolCallBlock';

const UNTIL = '2030-01-02T03:04:05+00:00';
const clock = new Date(UNTIL).toLocaleTimeString(undefined, { hour: '2-digit', minute: '2-digit' });

function sleep(over: Partial<ToolCallBlockData> = {}): ToolCallBlockData {
  return {
    type: 'tool_call', toolUseId: 'call-1', tool: 'Sleep', status: 'running',
    input: { duration_ms: 1_800_000, until: UNTIL }, ...over,
  };
}

/** The rest of a Codex chat: the model waits inside its turn with its sleep tool. */
describe('the rest card', () => {
  it('says when a running rest ends, and what ends it sooner', () => {
    render(<ToolCallBlock block={sleep()} />);
    expect(screen.getByText(`Resting until ${clock}`)).toBeInTheDocument();
    expect(screen.getByText('— a new message ends the rest')).toBeInTheDocument();
  });

  it('says how long a finished rest was', () => {
    render(<ToolCallBlock block={sleep({ status: 'complete', result: 'Woke after 10m of 30m' })} />);
    expect(screen.getByText('Woke after 10m of 30m')).toBeInTheDocument();
    expect(screen.queryByText(/^Resting/)).not.toBeInTheDocument();
  });

  it('draws a rest that names no end time', () => {
    render(<ToolCallBlock block={sleep({ input: {} })} />);
    expect(screen.getByText('Resting')).toBeInTheDocument();
  });

  it('is named in the line of a folded burst', () => {
    const done = sleep({ status: 'complete', result: 'Rested 30m' });
    expect(burstSummary([done, { ...done, toolUseId: 'call-2' }])).toBe('Rested 2 times');
  });
});
