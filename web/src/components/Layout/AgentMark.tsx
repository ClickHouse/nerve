import { useState } from 'react';

/** The address of the icon that the browser tab shows (`index.html`). */
export const AGENT_ICON_SRC = '/favicon.ico';

/**
 * The mark at the top of the nav rail: the agent's icon, else the letter N.
 *
 * It shows the same `/favicon.ico` as the browser tab. Behind the Nerve Cloud
 * gateway that is the agent's icon, which the gateway reads from the control
 * plane. A local install answers with the favicon that the workspace config
 * tracks, or with 404 when it tracks none; then the image fails to load and
 * the letter shows.
 */
export function AgentMark() {
  const [failed, setFailed] = useState(false);
  if (failed) {
    return <div className="text-accent font-bold text-xs mb-4 tracking-wider">N</div>;
  }
  return (
    // rounded-md: the corner radius of the agent icon tile at this size.
    <img
      src={AGENT_ICON_SRC}
      alt=""
      width={28}
      height={28}
      className="w-7 h-7 rounded-md mb-4 shrink-0"
      onError={() => setFailed(true)}
    />
  );
}
