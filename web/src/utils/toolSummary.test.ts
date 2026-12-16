import { describe, expect, it } from 'vitest';
import { getToolSummary } from './toolSummary';

describe('the session tools', () => {
  it('names backend, model and title of a new session', () => {
    expect(getToolSummary('mcp__nerve__session_create', {
      prompt: 'Plan the work', backend: 'codex', model: 'gpt-x', title: 'Plan B',
    })).toBe('codex · gpt-x · Plan B');
    expect(getToolSummary('session_create', { prompt: 'Plan the work' })).toBe('Plan the work');
  });

  it('names the sessions of a send, a wait, a stop', () => {
    expect(getToolSummary('mcp__nerve__session_send', { session_id: 'a1', message: 'Go on' })).toBe('a1: Go on');
    expect(getToolSummary('mcp__nerve__session_wait', {
      session_ids: ['a1', 'b2'], wait_seconds: 240,
    })).toBe('a1, b2 (240 s)');
    expect(getToolSummary('mcp__nerve__session_stop', { session_id: 'a1', reason: 'x' })).toBe('a1');
    expect(getToolSummary('mcp__nerve__session_list', {})).toBe('');
  });

  it('leaves other tools that end in a similar name alone', () => {
    expect(getToolSummary('mcp__nerve__session_search', { query: 'deploy' })).toBe('deploy');
  });
});
