import { fireEvent, render, screen } from '@testing-library/react';
import { describe, expect, it } from 'vitest';
import type { ToolCallBlockData } from '../../../types/chat';
import { ToolCallBlock } from '../ToolCallBlock';

/** The result of a Nerve MCP tool as the chat gets it from each backend. */
const claude = (text: string) => JSON.stringify([{ type: 'text', text }]);
const codex = (text: string) => JSON.stringify({ content: [{ type: 'text', text }] });

function call(tool: string, result: string, delaySeconds = 1500): ToolCallBlockData {
  return {
    type: 'tool_call', toolUseId: 'tu-1', tool, status: 'complete', result,
    input: { delaySeconds, prompt: 'check the build', reason: 'the build takes 25 minutes' },
  };
}

const FIRE_AT = '2030-01-02T03:04:05.123456+00:00';
// The sentence of the tool's handler (nerve/agent/tools/handlers/wakeups.py).
const scheduledIn = (seconds: number) =>
  `Wakeup #7 scheduled in ${seconds}s (~${FIRE_AT} UTC). This session will be re-invoked with your prompt then.`;
const SCHEDULED = scheduledIn(1500);
const NOTE = /Nerve runs this session again at that time/;
const clock = new Date(FIRE_AT).toLocaleTimeString(undefined, { hour: '2-digit', minute: '2-digit' });

describe('the wakeup card', () => {
  it.each([['Claude', claude], ['Codex', codex]])("draws Nerve's schedule_wakeup with its time (%s)", (_, result) => {
    render(<ToolCallBlock block={call('mcp__nerve__schedule_wakeup', result(SCHEDULED))} />);
    expect(screen.getByText('Schedule wakeup')).toBeInTheDocument();
    expect(screen.getByText(`in 25m · ${clock}`)).toBeInTheDocument();
    expect(screen.getByText('— the build takes 25 minutes')).toBeInTheDocument();
  });

  it('shows the delay that applies when the tool cut the one asked for', () => {
    render(<ToolCallBlock block={call('mcp__nerve__schedule_wakeup', claude(scheduledIn(3600)), 7200)} />);
    expect(screen.getByText(`in 1h · ${clock} (clamped)`)).toBeInTheDocument();
    fireEvent.click(screen.getByRole('button'));
    expect(screen.getByText(NOTE)).toBeInTheDocument();
  });

  it('reads the sentence of a conversation before the tool named its delay', () => {
    const old = `Wakeup #7 scheduled (~${FIRE_AT} UTC). This session will be re-invoked with your prompt then.`;
    render(<ToolCallBlock block={call('mcp__nerve__schedule_wakeup', codex(old))} />);
    expect(screen.getByText(`in 25m · ${clock}`)).toBeInTheDocument();
  });

  it("draws the Claude CLI's ScheduleWakeup of an older conversation", () => {
    render(<ToolCallBlock block={call('ScheduleWakeup', 'Next wakeup scheduled for 03:29:05 (in 1500s).')} />);
    expect(screen.getByText('in 25m · 03:29')).toBeInTheDocument();
  });

  it.each([
    ['a refusal in words', call('ScheduleWakeup', 'Scheduled tasks are turned off in this session, so no wakeup was scheduled.')],
    ['an error', { ...call('mcp__nerve__schedule_wakeup', claude('No wakeup scheduled: a non-empty `prompt` is required.')), isError: true }],
  ])('says that %s scheduled nothing, and shows the answer', (_, block) => {
    render(<ToolCallBlock block={block} />);
    expect(screen.getByText('not scheduled')).toBeInTheDocument();
    expect(screen.queryByText(/^in 25m/)).not.toBeInTheDocument();
    fireEvent.click(screen.getByRole('button'));
    expect(screen.queryByText(NOTE)).not.toBeInTheDocument();
    expect(screen.getByText(/[Nn]o wakeup (was )?scheduled/)).toBeInTheDocument();
  });
});
