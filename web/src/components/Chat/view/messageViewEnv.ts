import { createContext, useContext, type ComponentType, type ReactNode } from 'react';
import type { ResolvedTheme } from '../../../stores/themeStore';
import type { AutoTurnBlockData, FileBlockData, MessageBlock, ToolCallBlockData } from '../../../types/chat';
import type { RichKind } from '../rich/kinds';
import type { Mount } from '../rich/types';

/**
 * What the message view of the chat gets from the page that shows it.
 *
 * The message components (`UserMessage`, `AssistantMessage`,
 * `BlockRenderer`, `MarkdownContent` and the blocks under them) import no
 * store, no API client, no router and no WebSocket. Each value that they
 * read from one of those comes from this context. The app gives its values
 * in one provider (`AppMessageView`). The chat page of the artifact kit
 * (`kit/chat.tsx`) gives its own, so that it draws a shared chat with the
 * same components in a frame without an origin.
 *
 * A component of the view that renders outside a provider throws.
 */

/** The link around an image that opens it in the image viewer (`ImageViewerHost`). */
export interface ImageLinkProps {
  href: string;
  target?: string;
  rel?: string;
  'data-lightbox': string;
  'data-lightbox-title': string;
  'data-lightbox-download': string;
}

/** An image of a message text: the address to load, or the note that it shows instead. */
export type TextImage = { src: string } | { note: string };

/** A file block: its download address, or the note that it shows instead of a link. */
export type FileLink = { href: string } | { note: string };

export interface MessageViewEnv {
  /**
   * The theme that diagrams and charts are drawn for. A hook: only the
   * blocks that draw subscribe to it.
   */
  useTheme: () => ResolvedTheme;
  /**
   * True when a tool call with an interactive view (MCP Apps) shows that
   * view, so the call stays out of the tool roll-up. A hook.
   */
  useMcpApps: () => boolean;
  /** The address that the image of an image block loads from. */
  imageSrc: (url: string) => string;
  /** The link around the image of an image block, or null for no link. */
  imageLink: (url: string, title: string) => ImageLinkProps | null;
  /** What a file block links to, or the note that it shows when the file is not available. */
  fileLink: (file: FileBlockData) => FileLink;
  /** What an image of a message text (`![alt](src)`) shows. */
  textImage: (src: string | undefined) => TextImage;
  /**
   * How a block of a diagram, a chart or an SVG picture draws: `live`, by
   * the renderer of its kind (the app), or `picture`, as the image file of
   * a picture drawn before (a shared chat), which is in the page from the
   * first render.
   */
  rich:
    | { mode: 'live'; load: (kind: RichKind) => Promise<Mount> }
    | {
      mode: 'picture';
      /** The address of the picture of the block, or null: the block shows as code. */
      picture: (kind: RichKind, source: string) => string | null;
    };
  /** The copy buttons of code blocks and of the source of a picture. */
  copy: boolean;
  /**
   * True when a tool call stored as `running` still runs, so the view shows
   * it as running. False in a view where nothing is live (a shared chat):
   * such a call did not finish, and nothing shows a spinner for it.
   */
  live: boolean;
  /**
   * True when the view may keep values in the storage of the browser (the
   * heights of drawn pictures, in sessionStorage). False: the view reads and
   * writes no storage.
   */
  storage: boolean;
  /** A tool call outside a roll-up line, and each row of an opened roll-up. */
  ToolCall: ComponentType<{ block: ToolCallBlockData; repeatRunCard?: boolean }>;
  /** A link of a message text. The text renderer removes unsafe addresses before. */
  Link: ComponentType<{ href?: string; children?: ReactNode }>;
  /** The name of the person who sent a user message. */
  ActorLabel: ComponentType<{ actorId: string }>;
  /** The avatar beside an assistant message. */
  AssistantAvatar: ComponentType<{ className?: string }>;
  /** The marker of a turn that the agent started itself, or null for none. */
  AutoTurn: ComponentType<{ block: AutoTurnBlockData }> | null;
  /** The pull request cards under an assistant message, or null for none. */
  PullRequests: ComponentType<{ blocks: MessageBlock[] }> | null;
  /** A ```widget block. */
  Widget: ComponentType<{ source: string }>;
}

export const MessageViewEnvContext = createContext<MessageViewEnv | null>(null);

/** The environment of the message view. Throws outside a provider. */
export function useMessageViewEnv(): MessageViewEnv {
  const env = useContext(MessageViewEnvContext);
  if (!env) throw new Error('A message component renders only inside a MessageViewEnvContext provider.');
  return env;
}
