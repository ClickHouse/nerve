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
const { useAuthStore } = await import('../../stores/authStore');
const {
  ActorAttribution, ActorLabel, AgentCreatorMark, SessionCreator, SessionCreatorMarker,
} = await import('./ActorLabel');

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

describe('every label of another agent says that it is an agent', () => {
  it('marks the header of an open session without the person icon', () => {
    useAuthStore.setState({ viewer: actorRef(ALICE, { display_name: 'Alice' }) });
    const person = render(<SessionCreator actorId="actor-bob" />);
    const personIcon = person.container.querySelector('svg')?.innerHTML;
    person.unmount();

    const { container } = render(<SessionCreator actorId={HELPER} />);

    const badge = container.querySelector('[data-attribution="session-header"]')!;
    expect(badge).toHaveAttribute('title', 'From Helper (agent)');
    expect(badge.textContent).toBe('From Helper (agent)');
    expect(badge.textContent).not.toContain('Started by');
    expect(badge.querySelector('svg')?.innerHTML).not.toBe(personIcon);
  });

  it('names the agent as the author of a message', () => {
    render(<ActorLabel actorId={HELPER} />);

    expect(screen.getByText('Helper (agent)').parentElement)
      .toHaveAttribute('title', 'Sent by Helper (agent)');
  });

  it('names the agent in a change of history, a comment or an answer', () => {
    render(<ActorAttribution actorId={HELPER} causeId={HELPER} verb="Changed by" />);

    const label = screen.getByText('Helper (agent)').parentElement!;
    expect(label).toHaveAttribute('title', 'Changed by Helper (agent)');
  });

  it('names the agent as the cause of work that Nerve did', () => {
    render(<ActorAttribution actorId={SYSTEM} causeId={HELPER} />);

    expect(screen.getByText('Nerve for Helper (agent)')).toBeInTheDocument();
  });
});

