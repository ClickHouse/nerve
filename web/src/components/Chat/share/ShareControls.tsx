import type { ChatShare } from '../../../types/chatShares';
import { Button } from '../../ui';
import { Share } from '../../ui/icons';
import { httpLink } from '../../../utils/httpLink';

/**
 * The share button of the chat header: **Share chat**, or **Update share**
 * when the chat has a share. Below `lg` only the icon shows.
 */
export function ShareChatButton({ shared, onClick }: { shared: boolean; onClick: () => void }) {
  const label = shared ? 'Update share' : 'Share chat';
  return (
    <Button
      variant="subtle"
      size="xs"
      onClick={onClick}
      aria-label={label}
      title={shared
        ? 'Update share: a new version of the shared chat, at the same link'
        : 'Share chat: an artifact for the members of this agent'}
    >
      <Share size={14} aria-hidden="true" />
      <span className="hidden lg:inline">{label}</span>
    </Button>
  );
}

/** "Shared · v3": the last version of a share, a link to it in the viewer (a new tab). */
export function SharedMarker({ share }: { share: ChatShare }) {
  const link = httpLink(share.viewer_url);
  const text = `Shared · v${share.version}`;
  const className = 'inline-flex items-center gap-1 shrink-0 px-2 py-0.5 rounded-full border border-hue-blue/25 '
    + 'bg-hue-blue/10 text-2xs text-hue-blue no-underline';
  if (!link) return <span className={className}>{text}</span>;
  return (
    <a
      href={link}
      target="_blank"
      rel="noopener noreferrer"
      title={`Open ${share.title} in the viewer`}
      className={`${className} hover:bg-hue-blue/20 transition-colors`}
    >
      <Share size={10} className="shrink-0" aria-hidden="true" />
      {text}
    </a>
  );
}
