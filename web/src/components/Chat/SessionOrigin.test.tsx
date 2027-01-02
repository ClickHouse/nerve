// @vitest-environment jsdom
import { ClickUIProvider } from '@clickhouse/click-ui';
import { render, screen } from '@testing-library/react';
import type { ReactNode } from 'react';
import { MemoryRouter } from 'react-router-dom';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import type { ActorRef } from '../../api/client';
import type { Session } from '../../types/chat';

vi.mock('../../api/client', () => ({
  api: {
    listActors: vi.fn(async () => ({ actors: [] })),
    listSessions: vi.fn(async () => ({
      sessions: [], archived_count: 0, system_count: 0, has_more: false, next_offset: 0,
    })),
  },
  getToken: vi.fn(() => 'tok'), setUnauthorizedHandler: vi.fn(),
}));
vi.mock('../../api/websocket', () => ({
  ws: {
    switchSession: vi.fn(), send: vi.fn(), connect: vi.fn(),
    disconnect: vi.fn(), onMessage: vi.fn(() => () => {}),
  },
}));

const { useActorStore } = await import('../../stores/actorStore');
const { useAuthStore } = await import('../../stores/authStore');
const { useChatStore } = await import('../../stores/chatStore');
const { SessionOriginLine } = await import('./SessionOrigin');

const ALICE = 'actor-alice';
const BOB = 'actor-bob';

function actor(id: string, display_name: string, kind = 'human'): ActorRef {
  return { id, kind, display_name, username: null } as ActorRef;
}

function session(overrides: Partial<Session>): Session {
  return {
    id: 's1', title: 'A session', source: 'web', updated_at: new Date().toISOString(),
    ...overrides,
  };
}

const slack = session({
  id: 'slack-1', source: 'slack', trigger: 'slack', created_by_actor_id: BOB,
  origin_label: 'Started from Slack #general',
  origin_detail: { channel: 'C1', channel_name: 'general' },
});

function wrap(children: ReactNode) {
  return render(
    <ClickUIProvider theme="dark" persistTheme={false}>
      <MemoryRouter>{children}</MemoryRouter>
    </ClickUIProvider>,
  );
}

function openSession(row: Session) {
  useChatStore.setState({
    activeSession: row.id, sessions: [row], archivedSessions: null, systemSessions: null,
  });
}

beforeEach(() => {
  useAuthStore.setState({
    viewer: actor(ALICE, 'Alice'), account: { id: 'account-alice', username: null },
  } as never);
  useActorStore.setState({
    actors: { [ALICE]: actor(ALICE, 'Alice'), [BOB]: actor(BOB, 'Bob') },
  });
});

describe('SessionOriginLine', () => {
  it('says where the open session comes from and names no person', () => {
    openSession(slack);
    wrap(<SessionOriginLine />);
    expect(screen.getByTestId('session-origin').textContent).toBe('From Slack #general');
    expect(screen.queryByRole('link')).toBeNull();
  });

  it('links a plan', () => {
    openSession(session({
      id: 'impl-1', trigger: 'plan', created_by_actor_id: BOB,
      origin_label: 'Started by a plan', origin_detail: { plan_id: 'plan-1', task_id: 't' },
    }));
    wrap(<SessionOriginLine />);
    expect(screen.getByTestId('session-origin').textContent).toBe('From a plan·Open plan');
    expect(screen.getByRole('link', { name: 'Open plan' }).getAttribute('href')).toBe('/plans/plan-1');
  });

  it('shows nothing for a plain web chat or a fork', () => {
    openSession(session({ trigger: 'chat', origin_label: 'Started in the web chat' }));
    const { unmount } = wrap(<SessionOriginLine />);
    expect(screen.queryByTestId('session-origin')).toBeNull();
    unmount();

    openSession(session({
      trigger: 'chat', origin_label: 'Forked from another chat', origin_detail: { fork_of: 'p1' },
    }));
    wrap(<SessionOriginLine />);
    expect(screen.queryByTestId('session-origin')).toBeNull();
  });
});
