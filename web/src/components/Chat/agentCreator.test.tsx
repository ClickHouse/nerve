// @vitest-environment jsdom
import { render, screen } from '@testing-library/react';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import type { ActorRef } from '../../api/client';

vi.mock('../../api/client', () => ({
  api: { listActors: vi.fn(async () => ({ actors: [] })) },
  setToken: vi.fn(), clearToken: vi.fn(), getToken: vi.fn(),
  setUnauthorizedHandler: vi.fn(),
}));

const { useActorStore } = await import('../../stores/actorStore');
const { AgentCreatorMark, SessionCreatorMarker } = await import('./ActorLabel');

const HELPER = 'actor-helper';
const ALICE = 'actor-alice';
const SYSTEM = 'actor-system';

function actorRef(id: string, overrides: Partial<ActorRef> = {}): ActorRef {
  return { id, kind: 'human', display_name: null, username: null, ...overrides };
}

beforeEach(() => {
  useActorStore.getState().reset();
  useActorStore.setState({
    actors: {
      [HELPER]: actorRef(HELPER, { kind: 'agent', display_name: 'Helper' }),
      [ALICE]: actorRef(ALICE, { display_name: 'Alice' }),
      [SYSTEM]: actorRef(SYSTEM, { kind: 'system' }),
    },
  });
});

describe('a creator that is another agent', () => {
  it('marks a session row with the name of the agent', () => {
    render(<SessionCreatorMarker actorId={HELPER} />);

    const mark = screen.getByText('From Helper (agent)');
    expect(mark).toHaveAttribute('data-attribution', 'session-row');
    expect(mark).toHaveAttribute('title', 'From Helper (agent)');
  });

  it('keeps the mark of a person in a session row', () => {
    render(<SessionCreatorMarker actorId={ALICE} />);

    expect(screen.getByText('Alice')).toHaveAttribute('title', 'Started by Alice');
    expect(screen.queryByText(/\(agent\)/)).toBeNull();
  });

  it('marks a task that another agent created', () => {
    render(<AgentCreatorMark actorId={HELPER} />);

    expect(screen.getByText('From Helper (agent)'))
      .toHaveAttribute('data-attribution', 'agent-creator');
  });

  it('adds no mark to a task of a person, of Nerve, or of no known creator', () => {
    const { container } = render(
      <>
        <AgentCreatorMark actorId={ALICE} />
        <AgentCreatorMark actorId={SYSTEM} />
        <AgentCreatorMark actorId={null} />
      </>,
    );

    expect(container).toBeEmptyDOMElement();
  });
});
