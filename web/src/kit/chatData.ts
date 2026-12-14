import { MAX_RICH_SOURCE_CHARS, type RichKind } from '../components/Chat/rich/kinds';
import { isPublishArtifactTool } from '../components/Chat/tools/publishedArtifact';
import type { ChatMessage, FileNote, MessageBlock } from '../types/chat';
import { utf8Length } from './source';

/**
 * The data of the chat page of the kit: a chat or one answer of a chat, as
 * the runtime exports it for a share. The runtime puts it into the
 * generated page as JSON in `<script type="application/json"
 * id="nerve-kit-chat">`. It is data: the page builds each block from the
 * fields below and drops everything else. No value becomes markup of the
 * page, and the page loads only files of the bundle by their fixed names
 * (`images/<n>.<ext>`, `pictures/<n>.svg`).
 */

export const CHAT_BLOCK_ID = 'nerve-kit-chat';
/**
 * The largest data block, in UTF-8 bytes: the limit of the runtime. The
 * page checks it itself, before it parses: any page of an agent can name a
 * kit script and carry its own data block.
 */
export const MAX_CHAT_DATA_BYTES = 20 * 1024 * 1024;
/** The most images that a shared chat shows. Other image blocks show as a file line. */
export const MAX_SHARE_IMAGES = 500;
/** The most pictures of diagrams and charts that a shared chat shows. Other blocks show as code. */
export const MAX_SHARE_PICTURES = 200;

/** The format of the data, as the exporter writes it. */
export interface SharedChat {
  format: 1;
  title: string;
  agent: string;
  sharedBy: string;
  /** RFC 3339, UTC. */
  sharedAt: string;
  scope: 'chat' | 'answer';
  /** Pseudonymous key ('p1', 'p2', ...) to display name. */
  actors: Record<string, string>;
  messages: SharedMessage[];
  pictures: SharedPicture[];
  leftOut: { files: number; images: number; widgets: number };
}

export interface SharedMessage {
  role: 'user' | 'assistant';
  created_at?: string;
  /** A key of `actors`; user messages only. */
  actor?: string;
  blocks: SharedBlock[];
}

export type SharedBlock =
  | { type: 'text'; content: string }
  | {
    type: 'tool_call'; toolUseId: string; tool: string; input: Record<string, never>;
    status: 'running' | 'complete'; isError?: boolean; result?: string;
  }
  | { type: 'image'; url: string; filename: string; media_type: string }
  | { type: 'file'; url: ''; filename: string; note: FileNote }
  | { type: 'wakeup' };

export interface SharedPicture {
  kind: RichKind;
  /** The exact source of the fence: the key of the lookup, with `kind`. */
  source: string;
  /** `pictures/<n>.svg` */
  src: string;
}

/** What the page draws: the checked values of the data. */
export interface ChatView {
  title: string;
  agent: string;
  sharedBy: string;
  sharedAt: string;
  scope: 'chat' | 'answer';
  /** Actor key to display name. */
  actors: ReadonlyMap<string, string>;
  /** The messages as the chat components take them; `actor_id` is the actor key. */
  messages: ChatMessage[];
  /** `kind`, then the source of a fence, to the address of its picture. */
  pictures: ReadonlyMap<RichKind, ReadonlyMap<string, string>>;
  leftOut: { files: number; images: number; widgets: number };
}

export type ChatData = { chat: ChatView } | { problem: string };

const NO_CHAT = 'This page has no shared chat.';
const RICH_KINDS: ReadonlySet<string> = new Set<RichKind>(['mermaid', 'vega-lite', 'vega', 'svg']);
const FILE_NOTES: ReadonlySet<string> = new Set<FileNote>(['not_included', 'missing', 'outside']);
const IMAGE_ADDRESS = /^images\/[1-9][0-9]{0,5}\.(?:png|jpe?g|gif|webp|avif|svg)$/i;
const PICTURE_ADDRESS = /^pictures\/[1-9][0-9]{0,5}\.svg$/;

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

const text = (value: unknown): string => (typeof value === 'string' ? value : '');
const count = (value: unknown): number =>
  (typeof value === 'number' && Number.isSafeInteger(value) && value > 0 ? value : 0);

/** One block of a message from the allowlist of the format, or null to drop it. */
function readBlock(value: unknown, images: { shown: number }): MessageBlock | null {
  if (!isRecord(value)) return null;
  switch (value.type) {
    case 'text':
      return typeof value.content === 'string' ? { type: 'text', content: value.content } : null;
    case 'tool_call': {
      const { toolUseId, tool, status } = value;
      if (typeof toolUseId !== 'string' || typeof tool !== 'string' || !tool) return null;
      if (status !== 'running' && status !== 'complete') return null;
      return {
        type: 'tool_call',
        toolUseId,
        tool,
        input: {},
        status,
        ...(value.isError === true ? { isError: true } : {}),
        // Only a published artifact of Nerve has a result: its title and its address.
        ...(typeof value.result === 'string' && isPublishArtifactTool(tool) ? { result: value.result } : {}),
      };
    }
    case 'image': {
      const { url, filename } = value;
      if (typeof url !== 'string' || !IMAGE_ADDRESS.test(url) || typeof filename !== 'string') return null;
      if (images.shown >= MAX_SHARE_IMAGES) return { type: 'file', url: '', filename, note: 'not_included' };
      images.shown += 1;
      return { type: 'image', url, filename, media_type: text(value.media_type) };
    }
    case 'file': {
      if (typeof value.filename !== 'string') return null;
      const note = typeof value.note === 'string' && FILE_NOTES.has(value.note) ? value.note as FileNote : 'not_included';
      return { type: 'file', url: '', filename: value.filename, note };
    }
    case 'wakeup':
      return { type: 'wakeup' };
    default:
      return null;
  }
}

function readMessage(value: unknown, images: { shown: number }): ChatMessage | null {
  if (!isRecord(value) || (value.role !== 'user' && value.role !== 'assistant')) return null;
  const blocks = Array.isArray(value.blocks) ? value.blocks : [];
  const message: ChatMessage = {
    role: value.role,
    blocks: blocks.map(block => readBlock(block, images)).filter((block): block is MessageBlock => block !== null),
  };
  if (typeof value.created_at === 'string') message.created_at = value.created_at;
  if (value.role === 'user' && typeof value.actor === 'string' && value.actor) message.actor_id = value.actor;
  return message;
}

function readPictures(value: unknown): Map<RichKind, Map<string, string>> {
  const pictures = new Map<RichKind, Map<string, string>>();
  if (!Array.isArray(value)) return pictures;
  for (const item of value.slice(0, MAX_SHARE_PICTURES)) {
    if (!isRecord(item)) continue;
    const { kind, source, src } = item;
    if (typeof kind !== 'string' || !RICH_KINDS.has(kind)) continue;
    if (typeof source !== 'string' || source.length > MAX_RICH_SOURCE_CHARS) continue;
    if (typeof src !== 'string' || !PICTURE_ADDRESS.test(src)) continue;
    const ofKind = pictures.get(kind as RichKind) ?? new Map<string, string>();
    if (!ofKind.has(source)) ofKind.set(source, src);
    pictures.set(kind as RichKind, ofKind);
  }
  return pictures;
}

function readActors(value: unknown): Map<string, string> {
  const actors = new Map<string, string>();
  if (!isRecord(value)) return actors;
  for (const [key, name] of Object.entries(value)) {
    if (typeof name === 'string' && name.trim()) actors.set(key, name.trim());
  }
  return actors;
}

/** The checked values of the JSON text of a data block. */
export function readChatText(json: string): ChatData {
  // Checked before the parse: the page does not rely on the runtime.
  if (utf8Length(json, MAX_CHAT_DATA_BYTES) > MAX_CHAT_DATA_BYTES) {
    return { problem: `The shared chat is larger than ${MAX_CHAT_DATA_BYTES / (1024 * 1024)} MiB. A page shows at most that.` };
  }
  let value: unknown;
  try {
    value = JSON.parse(json);
  } catch {
    return { problem: NO_CHAT };
  }
  if (!isRecord(value) || value.format !== 1 || !Array.isArray(value.messages)) return { problem: NO_CHAT };
  const images = { shown: 0 };
  const leftOut = isRecord(value.leftOut) ? value.leftOut : {};
  return {
    chat: {
      title: text(value.title).trim(),
      agent: text(value.agent).trim(),
      sharedBy: text(value.sharedBy).trim(),
      sharedAt: text(value.sharedAt),
      scope: value.scope === 'answer' ? 'answer' : 'chat',
      actors: readActors(value.actors),
      messages: value.messages
        .map(message => readMessage(message, images))
        .filter((message): message is ChatMessage => message !== null),
      pictures: readPictures(value.pictures),
      leftOut: { files: count(leftOut.files), images: count(leftOut.images), widgets: count(leftOut.widgets) },
    },
  };
}

/** The shared chat of the page, or the sentence that says why there is none. */
export function readChatData(doc: Document = document): ChatData {
  const block = doc.getElementById(CHAT_BLOCK_ID);
  if (!block) return { problem: NO_CHAT };
  return readChatText(block.textContent ?? '');
}
