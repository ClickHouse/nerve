import type { ReactNode } from 'react';
import { Link, useInRouterContext } from 'react-router-dom';
import { authUrl } from '../../../api/hosted';
import { useMcpAppsStore } from '../../../stores/mcpAppsStore';
import { useThemeStore } from '../../../stores/themeStore';
import { imageLinkProps } from '../../../utils/imageLinks';
import { ActorLabel } from '../ActorLabel';
import { AssistantAvatar } from '../AssistantAvatar';
import { AutoTurnDivider } from '../agents/AutoTurnDivider';
import { PullRequestCards } from '../PullRequestCards';
import { loadRichRenderer } from '../rich/loaders';
import { ToolCallBlock } from '../ToolCallBlock';
import { WidgetBlock } from '../widgets/WidgetBlock';
import { MessageViewEnvContext, type MessageViewEnv, type TextImage } from './messageViewEnv';

/**
 * A page of this app, such as `/plans/plan-1`. `//host` is another site, and
 * `/api/...` is a server URL (a download, an upload), not a page.
 */
function isAppPath(href: string | undefined): href is string {
  return !!href && href.startsWith('/') && !href.startsWith('//') && !href.startsWith('/api/');
}

/**
 * Links to a path in the app use the router, so they open in place. Other
 * links open in a new tab. react-markdown already removes unsafe URLs, such
 * as `javascript:`, and renders no raw HTML.
 */
function MarkdownLink({ href, children }: { href?: string; children?: ReactNode }) {
  const inRouter = useInRouterContext();
  if (inRouter && isAppPath(href)) return <Link to={href}>{children}</Link>;
  return <a href={href} target="_blank" rel="noopener noreferrer">{children}</a>;
}

/**
 * True when `src` names a file on this app's own origin. A relative address
 * resolves against the page, so `/api/files/...` is one; `//host/x.png` and
 * the same host on another scheme or port are not.
 */
function isOwnOrigin(src: string | undefined): src is string {
  if (!src) return false;
  try {
    return new URL(src, window.location.href).origin === window.location.origin;
  } catch {
    return false;
  }
}

/**
 * The image of rendered markdown. The text comes from the agent, from a tool
 * result that the agent read, or from a message of a source. The browser
 * loads an image as soon as it is drawn, with no click, and the address can
 * carry data in its query. So only an image on this app's own origin loads.
 * Any other image shows its alt text and its address as text: the person can
 * read and copy the address, and the browser never asks for it.
 *
 * The browser sends no request headers for an image, so an image of this
 * origin gets the local session token in its address (`authUrl`), as the
 * other images of the chat do. Only this origin gets the token.
 */
function textImage(src: string | undefined): TextImage {
  if (isOwnOrigin(src)) return { src: authUrl(src) };
  return { note: 'Not loaded: the image is on another site' };
}

function useAppTheme() {
  return useThemeStore(s => s.resolved);
}

function useAppMcpApps() {
  return useMcpAppsStore(s => s.enabled);
}

const APP_ENV: MessageViewEnv = {
  useTheme: useAppTheme,
  useMcpApps: useAppMcpApps,
  imageSrc: authUrl,
  imageLink: imageLinkProps,
  fileLink: file => ({ href: authUrl(file.url) }),
  textImage,
  rich: { load: loadRichRenderer, shows: () => true },
  copy: true,
  live: true,
  storage: true,
  ToolCall: ToolCallBlock,
  Link: MarkdownLink,
  ActorLabel,
  AssistantAvatar,
  AutoTurn: AutoTurnDivider,
  PullRequests: PullRequestCards,
  Widget: WidgetBlock,
};

/**
 * The environment of the message view in the app: its stores, its API
 * addresses, its router and its renderers. App mounts it once, around every
 * page; a spec that renders a message component directly mounts it too.
 */
export function AppMessageView({ children }: { children?: ReactNode }) {
  return <MessageViewEnvContext.Provider value={APP_ENV}>{children}</MessageViewEnvContext.Provider>;
}
