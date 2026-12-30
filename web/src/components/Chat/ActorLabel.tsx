import {
  type Attribution, useActorAndCause, useAttribution,
} from '../../hooks/useActorAttribution';
import { useAuthStore } from '../../stores/authStore';
import { Badge } from '../ui';
import { Bot, User } from '../ui/icons';

function tooltip(verb: string, actorId: string, attribution: Attribution): string {
  const { name, system, anonymous, ambiguous } = attribution;
  if (system) return `${verb} ${name} itself — scheduled or autonomous work`;
  if (anonymous) return `${verb} actor ${actorId}`;
  if (ambiguous) return `${verb} ${name} — actor ${actorId}`;
  return `${verb} ${name}`;
}

/**
 * Who made a change, and for whom: the actor's name, followed by
 * "for <person>" when the change was made on behalf of another person. That
 * is the system actor (Nerve) doing work that a person started. A cause that
 * is the actor itself, or the system actor, adds nothing. Without an actor id
 * nothing renders, so a caller can show its own fallback for older rows.
 */
export function ActorAttribution({ actorId, causeId, verb = 'By' }: {
  actorId: string | null | undefined;
  causeId: string | null | undefined;
  /** Leads the tooltip, for example "Changed by". */
  verb?: string;
}) {
  const { actor, forPerson, label } = useActorAndCause(actorId, causeId);
  if (!actorId) return null;
  const title = forPerson
    ? `${verb} ${actor.name} on behalf of ${forPerson}`
    : tooltip(verb, actorId, actor);
  return (
    <span
      data-attribution="actor"
      title={title}
      className="inline-flex items-center gap-1 min-w-0 align-bottom"
    >
      {actor.system && <Bot size={11} className="shrink-0" aria-hidden="true" />}
      <span className="truncate">{label}</span>
    </span>
  );
}

export function ActorLabel({ actorId }: { actorId: string | null | undefined }) {
  const attribution = useAttribution(actorId);
  if (!actorId) return null;
  return (
    <div
      data-attribution="message"
      title={tooltip('Sent by', actorId, attribution)}
      className="flex items-center gap-1 text-2xs text-text-faint leading-none mb-1.5"
    >
      {attribution.system && <Bot size={11} className="shrink-0" aria-hidden="true" />}
      <span className="truncate">{attribution.name}</span>
    </div>
  );
}

export function SessionCreator({ actorId }: { actorId: string | null | undefined }) {
  const viewerActorId = useAuthStore((s) => s.viewer?.id ?? null);
  const visibleActorId = actorId === viewerActorId ? null : actorId;
  const attribution = useAttribution(visibleActorId);
  if (!visibleActorId) return null;
  const label = attribution.agent
    ? agentCreatorLabel(attribution)
    : tooltip('Started by', visibleActorId, attribution);
  return (
    <Badge
      data-attribution="session-header"
      tone="neutral"
      size="xs"
      title={label}
      className="shrink-0 max-w-[12rem] overflow-hidden"
    >
      {attribution.system || attribution.agent
        ? <Bot size={11} className="shrink-0" aria-hidden="true" />
        : <User size={11} className="shrink-0" aria-hidden="true" />}
      <span className="truncate max-w-[5rem] md:max-w-none">
        <span className="sr-only md:not-sr-only">{attribution.agent ? 'From ' : 'Started by '}</span>
        {attribution.name}
      </span>
    </Badge>
  );
}

/** `From <name> (agent)`: the mark of a session or a task that another
 *  agent created over the MCP endpoint. */
export function agentCreatorLabel(attribution: Attribution): string {
  // The name of another agent ends in " (agent)" already.
  return `From ${attribution.name}`;
}

/** The mark of a task that another agent created. Nothing for a person or
 *  for Nerve, whose tasks need no mark. */
export function AgentCreatorMark({ actorId }: { actorId: string | null | undefined }) {
  const attribution = useAttribution(actorId);
  if (!actorId || !attribution.agent) return null;
  const label = agentCreatorLabel(attribution);
  return (
    <span
      data-attribution="agent-creator"
      title={label}
      className="min-w-0 truncate text-text-faint"
    >
      {label}
    </span>
  );
}

export function SessionCreatorMarker({ actorId }: { actorId: string | null | undefined }) {
  const attribution = useAttribution(actorId);
  if (!actorId) return null;
  const label = tooltip('Started by', actorId, attribution);
  if (attribution.agent) {
    const mark = agentCreatorLabel(attribution);
    return (
      <span
        data-attribution="session-row"
        title={mark}
        className="shrink-0 truncate max-w-[9rem] text-2xs text-text-dim"
      >
        {mark}
      </span>
    );
  }
  if (attribution.system) {
    return (
      <span
        data-attribution="session-row"
        role="img"
        aria-label={label}
        title={label}
        className="shrink-0 flex items-center text-text-dim"
      >
        <Bot size={11} />
      </span>
    );
  }
  return (
    <span
      data-attribution="session-row"
      title={label}
      className={`shrink-0 truncate text-2xs text-text-dim ${
        attribution.ambiguous ? 'max-w-[7.5rem]' : 'max-w-[4.5rem]'
      }`}
    >
      {attribution.name}
    </span>
  );
}
