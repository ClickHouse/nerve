import {
  createContext, useCallback, useContext, useEffect, useLayoutEffect, useMemo, useRef, useState, useSyncExternalStore,
} from 'react';
import { flushSync } from 'react-dom';
import { AssistantLetter } from '../components/Chat/AssistantLetter';
import { AssistantMessage } from '../components/Chat/AssistantMessage';
import { CodeBlock } from '../components/Chat/CodeBlock';
import { MAX_RICH_SOURCE_CHARS, type RichKind } from '../components/Chat/rich/kinds';
import type { Mount, Mounted } from '../components/Chat/rich/types';
import { PublishedArtifactCard } from '../components/Chat/tools/PublishedArtifactCard';
import {
  artifactIdOf, isPublishArtifactTool, readPublished, readPublishedTitle,
} from '../components/Chat/tools/publishedArtifact';
import { UserMessage } from '../components/Chat/UserMessage';
import { MessageViewEnvContext, type MessageViewEnv } from '../components/Chat/view/messageViewEnv';
import { ImageViewerHost } from '../components/ImageViewer/ImageViewerHost';
import { Button } from '../components/ui/Button';
import { Terminal } from '../components/ui/icons';
import type { ResolvedTheme } from '../stores/themeStore';
import type { FileNote, ToolCallBlockData } from '../types/chat';
import { connectPage, postToHost } from './channel';
import type { ChatData, ChatView } from './chatData';
import { PlainLink } from './markdown';

/**
 * The chat page of the kit: a shared chat (or one answer of a chat), drawn
 * by the message components of the chat from the data of the page
 * (`chatData.ts`). The environment of the view (`MessageViewEnv`) makes the
 * differences to the app:
 *
 * - Nothing is live: no spinner, and a call stored as running did not
 *   finish. The page reads and writes no storage.
 * - A tool call is one line with its name and its state. A published
 *   artifact of Nerve is the artifact card of the chat, with an Open button
 *   that asks the host for a tab with that artifact (the `open` message).
 * - A diagram, a chart or an SVG block shows its picture of the bundle
 *   (`pictures/<n>.svg`, drawn when the chat was shared), with the source
 *   toggle of the chat. A block without a picture, and a widget, shows as
 *   code.
 * - An image block shows its file of the bundle (`images/<n>.<ext>`) and
 *   opens in the image viewer of the chat. A file block shows its name and
 *   why the share has no copy of it.
 * - A link of a text is plain text with its address, as on the Markdown
 *   page. An image of a text shows its alt text.
 * - No copy button, no message actions, no pull request cards.
 *
 * The page draws the first messages at once and the next ones as the
 * person scrolls (or with a button). On `print` from the host, and before
 * the browser prints, it draws all messages first. Light and dark follow
 * the system setting.
 */

/** The messages that the page draws at first, and the messages that each step adds. */
export const MESSAGE_STEP = 100;
/** How long a print waits for the images and pictures of the messages that it adds. */
export const PRINT_WAIT_MS = 5000;
/** How often a print checks whether they have loaded. */
const PRINT_POLL_MS = 50;

const DARK = '(prefers-color-scheme: dark)';

/** The sentence of a file line, by the note of the exporter. */
const FILE_NOTES: Record<FileNote, string> = {
  not_included: 'File not included in the share.',
  missing: 'The file was not there when the chat was shared.',
  outside: 'The file could not be included.',
};

function subscribeToTheme(callback: () => void): () => void {
  const query = window.matchMedia(DARK);
  query.addEventListener('change', callback);
  return () => query.removeEventListener('change', callback);
}

function systemTheme(): ResolvedTheme {
  return window.matchMedia(DARK).matches ? 'dark' : 'light';
}

/** The theme of the system setting. The frame of the viewer follows it too. */
function useSystemTheme(): ResolvedTheme {
  return useSyncExternalStore(subscribeToTheme, systemTheme);
}

const ShareContext = createContext<{ chat: ChatView; win: Window } | null>(null);

function useShare() {
  const share = useContext(ShareContext);
  if (!share) throw new Error('A part of the chat page renders only inside the page.');
  return share;
}

/**
 * The line of a tool call: its name and its state. Never its input or
 * output. Nothing in a shared chat is live: a call stored as running did
 * not finish.
 */
function ToolCallLine({ block }: { block: ToolCallBlockData }) {
  const failed = block.isError === true;
  const state = block.status === 'running' ? 'did not finish' : failed ? 'failed' : 'done';
  return (
    <div className="my-0.5 flex min-w-0 items-center gap-2 py-0.5 text-sm" data-tool-call="">
      <Terminal size={14} aria-hidden="true" className={`shrink-0 ${failed ? 'text-hue-red' : 'text-text-faint'}`} />
      <span className="min-w-0 truncate font-mono text-text-secondary">{block.tool}</span>
      <span className={failed ? 'text-error' : 'text-text-faint'}>{state}</span>
    </div>
  );
}

/**
 * A tool call of a shared chat. The exporter keeps a result only for a
 * published artifact of Nerve, as two lines: the title and version, and the
 * viewer address.
 */
function SharedToolCall({ block }: { block: ToolCallBlockData }) {
  const { win } = useShare();
  const text = isPublishArtifactTool(block.tool) && block.status === 'complete' && !block.isError ? block.result : undefined;
  const published = text ? readPublished(text) : null;
  if (!text || !published) return <ToolCallLine block={block} />;
  const artifact = artifactIdOf(published);
  return (
    <PublishedArtifactCard
      title={readPublishedTitle(text) ?? 'artifact'}
      published={published}
      link={null}
      action={artifact && (
        <Button
          variant="secondary"
          size="xs"
          className="shrink-0"
          title="Open the artifact in a new tab"
          onClick={() => postToHost({ type: 'open', artifact }, win)}
        >
          Open
        </Button>
      )}
    />
  );
}

function SharedActorLabel({ actorId }: { actorId: string }) {
  const name = useShare().chat.actors.get(actorId);
  if (!name) return null;
  return (
    <div data-attribution="message" className="flex items-center gap-1 text-2xs text-text-faint leading-none mb-1.5">
      <span className="truncate">{name}</span>
    </div>
  );
}

function SharedAvatar({ className }: { className?: string }) {
  const letter = Array.from(useShare().chat.agent)[0]?.toUpperCase();
  return <AssistantLetter className={className} letter={letter || undefined} />;
}

function WidgetAsCode({ source }: { source: string }) {
  return (
    <div className="my-2">
      <CodeBlock className="language-widget">{source}</CodeBlock>
      <p className="-mt-1 text-xs text-text-muted">A widget is not shown in a shared chat.</p>
    </div>
  );
}

/** Draws the picture of the bundle at `src` into the stage of a figure. */
function drawPicture(stage: HTMLElement, src: string): Promise<Mounted> {
  return new Promise((resolve, reject) => {
    const img = document.createElement('img');
    img.alt = '';
    img.decoding = 'async';
    img.onload = () => resolve({ cleanup: () => img.remove() });
    img.onerror = () => {
      img.remove();
      reject(new Error('the picture file did not load'));
    };
    img.src = src;
    stage.appendChild(img);
  });
}

/** The environment of the message view for the shared chat `chat`. */
function chatEnv(chat: ChatView): MessageViewEnv {
  const pictureOf = (kind: RichKind, source: string) =>
    (source.length > MAX_RICH_SOURCE_CHARS ? undefined : chat.pictures.get(kind)?.get(source));
  const load = (kind: RichKind): Promise<Mount> => Promise.resolve((stage, source) => {
    const src = pictureOf(kind, source);
    return src ? drawPicture(stage, src) : Promise.reject(new Error('there is no picture of this block'));
  });
  return {
    useTheme: useSystemTheme,
    useMcpApps: () => false,
    imageSrc: url => url,
    imageLink: (url, title) => ({
      href: url,
      'data-lightbox': url,
      'data-lightbox-title': title,
      'data-lightbox-download': url,
    }),
    fileLink: file => ({ note: FILE_NOTES[file.note ?? 'not_included'] }),
    textImage: () => ({ note: 'Not loaded: a shared chat does not show the images of a text' }),
    rich: { load, shows: (kind, source) => pictureOf(kind, source) !== undefined },
    copy: false,
    live: false,
    storage: false,
    ToolCall: SharedToolCall,
    Link: PlainLink,
    ActorLabel: SharedActorLabel,
    AssistantAvatar: SharedAvatar,
    AutoTurn: null,
    PullRequests: null,
    Widget: WidgetAsCode,
  };
}

const plural = (n: number, noun: string) => `${n.toLocaleString()} ${noun}${n === 1 ? '' : 's'}`;

function sharedLine(chat: ChatView): string {
  const at = new Date(chat.sharedAt);
  const date = Number.isNaN(at.getTime()) ? '' : at.toLocaleDateString(undefined, { dateStyle: 'long' });
  const by = chat.sharedBy ? ` by ${chat.sharedBy}` : '';
  return `Shared${by}${date ? ` on ${date}` : ''}`;
}

function leftOutLine(chat: ChatView): string | null {
  const { files, images, widgets } = chat.leftOut;
  const parts = [
    files > 0 && plural(files, 'file'),
    images > 0 && plural(images, 'image'),
    widgets > 0 && plural(widgets, 'widget'),
  ].filter((part): part is string => !!part);
  return parts.length > 0 ? `Not in this share: ${parts.join(', ')}.` : null;
}

/** True while an image of `root` loads, or a figure waits for its picture. */
function loading(root: HTMLElement): boolean {
  return Array.from(root.querySelectorAll('img')).some(img => !img.complete)
    || root.querySelector('[aria-busy="true"]') !== null;
}

/** Resolves when nothing in `root` loads any more, or after `PRINT_WAIT_MS`. */
function settled(root: HTMLElement): Promise<void> {
  const end = Date.now() + PRINT_WAIT_MS;
  return new Promise(resolve => {
    const check = () => {
      if (!loading(root) || Date.now() >= end) resolve();
      else setTimeout(check, PRINT_POLL_MS);
    };
    // The figures start to draw after the commit.
    setTimeout(check, PRINT_POLL_MS);
  });
}

function SharedChat({ chat, win }: { chat: ChatView; win: Window }) {
  const total = chat.messages.length;
  const [shown, setShown] = useState(Math.min(total, MESSAGE_STEP));
  const rootRef = useRef<HTMLDivElement>(null);
  const sentinelRef = useRef<HTMLDivElement>(null);
  const env = useMemo(() => chatEnv(chat), [chat]);
  const share = useMemo(() => ({ chat, win }), [chat, win]);
  const theme = useSystemTheme();

  // The stylesheet of the chat keys its light rules on this attribute.
  useLayoutEffect(() => {
    document.documentElement.setAttribute('data-cui-theme', theme);
  }, [theme]);

  const more = useCallback(() => setShown(n => Math.min(total, n + MESSAGE_STEP)), [total]);
  const drawAll = useCallback(() => flushSync(() => setShown(total)), [total]);

  // Each new sentinel position is observed again, so a short page keeps adding.
  useEffect(() => {
    const sentinel = sentinelRef.current;
    if (!sentinel || shown >= total || typeof IntersectionObserver === 'undefined') return;
    const observer = new IntersectionObserver((entries) => {
      if (entries.some(entry => entry.isIntersecting)) more();
    }, { rootMargin: '800px 0px' });
    observer.observe(sentinel);
    return () => observer.disconnect();
  }, [shown, total, more]);

  useEffect(() => {
    const print = () => {
      drawAll();
      const root = rootRef.current;
      void (root ? settled(root) : Promise.resolve()).then(() => win.print());
    };
    const connection = connectPage(() => ({ type: 'ready', kind: 'chat', canPrint: true }), undefined, win, print);
    // A print of the browser itself (its menu, a key) gets every message too.
    win.addEventListener('beforeprint', drawAll);
    return () => {
      connection.close();
      win.removeEventListener('beforeprint', drawAll);
    };
  }, [drawAll, win]);

  const left = leftOutLine(chat);
  return (
    <ShareContext.Provider value={share}>
      <MessageViewEnvContext.Provider value={env}>
        <div ref={rootRef} className="nk-chat" data-lightbox-group="">
          <header className="px-5 pt-6 pb-4 border-b border-border-subtle">
            <div className="max-w-[var(--chat-width)] mx-auto flex items-start gap-4">
              <div className="min-w-0 flex-1">
                <h1 className="text-xl font-semibold text-text break-words">{chat.title || 'Shared chat'}</h1>
                {chat.agent && <p className="mt-1 text-sm text-text-muted break-words">{chat.agent}</p>}
                <p className="mt-1 text-xs text-text-dim">{sharedLine(chat)}</p>
                <p className="text-xs text-text-dim">
                  {chat.scope === 'answer' ? 'One answer of a chat · ' : ''}
                  {plural(total, 'message')}
                </p>
              </div>
              <Button
                variant="secondary"
                size="sm"
                className="nk-chat-download shrink-0"
                title="Download the chat as a Markdown file"
                onClick={() => postToHost({ type: 'download' }, win)}
              >
                Download
              </Button>
            </div>
          </header>
          {chat.messages.slice(0, shown).map((message, i) => (
            <div key={i} className="nk-chat-row">
              {message.role === 'user'
                ? <UserMessage message={message} showActor={!!message.actor_id} />
                : <AssistantMessage message={message} />}
            </div>
          ))}
          {shown < total && (
            <div ref={sentinelRef} className="nk-chat-more flex justify-center py-4">
              <Button variant="secondary" size="sm" onClick={more}>
                {`Show more messages (${(total - shown).toLocaleString()} more)`}
              </Button>
            </div>
          )}
          {left && (
            <footer className="px-5 py-4">
              <p className="max-w-[var(--chat-width)] mx-auto text-xs text-text-dim">{left}</p>
            </footer>
          )}
        </div>
        <ImageViewerHost fileActions={false} />
      </MessageViewEnvContext.Provider>
    </ShareContext.Provider>
  );
}

/** The chat page: the shared chat of `data`, or the sentence that says why there is none. */
export function SharedChatPage({ data, win = window }: { data: ChatData; win?: Window }) {
  useEffect(() => {
    if (!('problem' in data)) return;
    const connection = connectPage(() => ({ type: 'ready', kind: 'chat', canPrint: false }), undefined, win);
    return () => connection.close();
  }, [data, win]);
  if ('problem' in data) return <p className="nk-chat-empty">{data.problem}</p>;
  return <SharedChat chat={data.chat} win={win} />;
}
