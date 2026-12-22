import { render, screen } from '@testing-library/react';
import { describe, expect, it } from 'vitest';
import type { ToolCallBlockData } from '../../../types/chat';
import { ToolCallBlock } from '../ToolCallBlock';

/** The result of a Nerve MCP tool as the chat gets it from each backend. */
const claude = (text: string) => JSON.stringify([{ type: 'text', text }]);
const codex = (text: string) => JSON.stringify({ content: [{ type: 'text', text }] });

function call(tool: string, result: string): ToolCallBlockData {
  return {
    type: 'tool_call', toolUseId: 'tu-1', tool, status: 'complete', result,
    input: { delaySeconds: 1500, prompt: 'check the build', reason: 'the build takes 25 minutes' },
  };
}

const FIRE_AT = '2030-01-02T03:04:05.123456+00:00';
const SCHEDULED = `Wakeup #7 scheduled (~${FIRE_AT} UTC). This session will be re-invoked with your prompt then.`;
const clock = new Date(FIRE_AT).toLocaleTimeString(undefined, { hour: '2-digit', minute: '2-digit' });

describe('the wakeup card', () => {
  it.each([['Claude', claude], ['Codex', codex]])("draws Nerve's schedule_wakeup with its time (%s)", (_, result) => {
    render(<ToolCallBlock block={call('mcp__nerve__schedule_wakeup', result(SCHEDULED))} />);
    expect(screen.getByText('Schedule wakeup')).toBeInTheDocument();
    expect(screen.getByText(`in 25m · ${clock}`)).toBeInTheDocument();
    expect(screen.getByText('— the build takes 25 minutes')).toBeInTheDocument();
  });

  it("draws the Claude CLI's ScheduleWakeup of an older conversation", () => {
    render(<ToolCallBlock block={call('ScheduleWakeup', 'Next wakeup scheduled for 03:29:05 (in 1500s).')} />);
    expect(screen.getByText('in 25m · 03:29')).toBeInTheDocument();
  });
});
