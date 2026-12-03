import type { ReactNode } from 'react';
import { AGENT_ICON_SRC, markAgentIconMissing, useAgentIconStore } from '../stores/agentIconStore';

/**
 * The agent's icon: the same `/favicon.ico` as the browser tab, else
 * `fallback`.
 *
 * A hosting gateway that answers `/favicon.ico` itself gives the agent's icon
 * there. Nerve answers with the favicon that the workspace config tracks, or
 * with 404 when it tracks none; then the image fails to load and `fallback`
 * shows, here and in every other `AgentIcon` of the page (agentIconStore).
 */
export function AgentIcon({ className, fallback, size = 28 }: {
  /** Classes of the image: its size and shape. */
  className: string;
  fallback: ReactNode;
  /** The width and height attributes, in CSS pixels. */
  size?: number;
}) {
  const missing = useAgentIconStore((s) => s.missing);
  if (missing) return <>{fallback}</>;
  return (
    <img
      src={AGENT_ICON_SRC}
      alt=""
      width={size}
      height={size}
      className={className}
      onError={markAgentIconMissing}
    />
  );
}
