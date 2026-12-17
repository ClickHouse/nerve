import { describe, expect, it } from 'vitest';
import {
  Bot, Clock, GitBranch, Hammer, Mail, MessageSquare, Plug, Send, Slack, Users, Workflow,
} from '../components/ui/icons';
import type { SessionTrigger } from '../types/chat';
import {
  FORK_ICON, ORIGIN_ICONS, SPAWNED_ICON, originIcon, originLink, originPhrase, showsOrigin,
} from './sessionOrigin';

describe('origin icons', () => {
  it('has one icon for each trigger', () => {
    const expected: Record<SessionTrigger, unknown> = {
      chat: MessageSquare, api: Plug, slack: Slack, telegram: Send, email: Mail,
      cron: Clock, plan: Hammer, workflow: Workflow, external: Plug, system: Bot,
      unknown: MessageSquare,
    };
    for (const [trigger, icon] of Object.entries(expected)) {
      expect(ORIGIN_ICONS[trigger as SessionTrigger].icon, trigger).toBe(icon);
    }
  });

  it('shows a branch for a fork, whatever the trigger', () => {
    expect(originIcon({ trigger: 'chat', origin_detail: { fork_of: 'p1' } })).toBe(FORK_ICON);
    expect(FORK_ICON.icon).toBe(GitBranch);
  });

  it('falls back to the chat icon without a known trigger', () => {
    expect(originIcon({}).icon).toBe(MessageSquare);
    expect(originIcon({ trigger: 'later' as SessionTrigger }).icon).toBe(MessageSquare);
  });
});

describe('showsOrigin', () => {
  it('tells every origin except a plain web chat', () => {
    expect(showsOrigin({ trigger: 'slack', origin_label: 'Started from Slack' })).toBe(true);
    expect(showsOrigin({ trigger: 'chat', origin_label: 'Started in the web chat' })).toBe(false);
    expect(showsOrigin({
      trigger: 'chat', origin_label: 'Forked from another chat', origin_detail: { fork_of: 'p1' },
    })).toBe(true);
  });

  it('needs a label and a trigger', () => {
    expect(showsOrigin({ trigger: 'slack' })).toBe(false);
    expect(showsOrigin({ origin_label: 'Started from Slack' })).toBe(false);
  });
});

describe('originPhrase', () => {
  it('names the origin with its details', () => {
    expect(originPhrase({ trigger: 'slack', origin_detail: { channel: 'C1', channel_name: 'general' } }))
      .toBe('From Slack #general');
    expect(originPhrase({ trigger: 'slack', origin_detail: { channel: 'D1' } }))
      .toBe('From a Slack direct message');
    expect(originPhrase({ trigger: 'cron', origin_detail: { cron_job: 'daily-digest' } }))
      .toBe('From cron job daily-digest');
    expect(originPhrase({ trigger: 'cron', origin_detail: { run_later: '1h' } })).toBe('From Run later');
    expect(originPhrase({ trigger: 'api', origin_detail: { hook: 'deploy' } })).toBe('From webhook deploy');
    expect(originPhrase({ trigger: 'external', origin_detail: { client: 'codex' } })).toBe('From codex');
  });

  it('has a phrase for each trigger without details', () => {
    expect(originPhrase({ trigger: 'api' })).toBe('From the API');
    expect(originPhrase({ trigger: 'plan', origin_detail: { plan_id: 'plan-1' } })).toBe('From a plan');
    expect(originPhrase({ trigger: 'telegram' })).toBe('From Telegram');
    expect(originPhrase({ trigger: 'system' })).toBe('From Nerve');
    expect(originPhrase({})).toBe('From an unknown origin');
  });
});

describe('originLink', () => {
  it('links a plan, a cron job and a workflow run', () => {
    expect(originLink({ origin_detail: { plan_id: 'plan-1', task_id: 't' } }))
      .toEqual({ to: '/plans/plan-1', label: 'Open plan' });
    expect(originLink({ origin_detail: { cron_job: 'daily' } }))
      .toEqual({ to: '/cron', label: 'Open cron jobs' });
    expect(originLink({ origin_detail: { workflow_run: 'wfr-1' } }))
      .toEqual({ to: '/workflow-runs', label: 'Open workflow runs' });
  });

  it('has no link for a channel', () => {
    expect(originLink({ origin_detail: { channel: 'C1', channel_name: 'general' } })).toBeNull();
    expect(originLink({})).toBeNull();
  });
});

describe('a session that another session started', () => {
  const spawned = {
    trigger: 'cron' as SessionTrigger,
    origin_label: 'Started by another session',
    origin_detail: { tool: 'session_create', spawned_by: 'abc123', cron_job: 'daily' },
  };

  it('shows its own icon, whatever the trigger', () => {
    expect(originIcon(spawned)).toBe(SPAWNED_ICON);
    expect(SPAWNED_ICON.icon).toBe(Users);
    expect(originIcon({ ...spawned, trigger: 'chat' })).toBe(SPAWNED_ICON);
  });

  it('tells its origin also for the chat trigger', () => {
    expect(showsOrigin({ ...spawned, trigger: 'chat' })).toBe(true);
  });

  it('names and links the session that started it, not the details it took over', () => {
    expect(originPhrase(spawned)).toBe('From another session');
    expect(originLink(spawned)).toEqual({ to: '/chat/abc123', label: 'Open the session that started it' });
  });
});
