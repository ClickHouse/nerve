/**
 * Nerve's `library_offer_install` tool without React: the skills that the
 * agent offers from the organization's skills library, the person's answer,
 * and the result the server writes back. `LibraryInstallBlock` renders it.
 *
 * The call is `library_offer_install(items, reason)`: 1 to 5 library item
 * ids and one short line from the agent. The server looks the items up and
 * waits on a `library_install` interaction whose input holds the library's
 * data (name, description, version, tags) of the items it can offer. The web
 * answers `{install: [ids]}`: the ticked ids, or none for Not now. On success
 * the tool result is lines for the agent, a blank line, and one line of JSON
 * (see `LibraryInstallResult`). An error result has no JSON line.
 *
 * Where nobody can answer the card (a scheduled run, Slack), the server does
 * not wait. It sends each item as an approval notification and names them in
 * the result (`sent`); the answer is in the row of the notification.
 */

import { toolBaseName } from '../../../utils/toolNames';
import { resultText } from './formQuestions';

/** One skill of the library, as the card shows it. */
export interface LibraryOfferItem {
  id: string;
  /** The library's name; the id when the library gives none. */
  name: string;
  /** Plain text: library data, not Markdown ('' for none). */
  description: string;
  /** The library's version number of the item; null for none. */
  version: number | null;
  tags: string[];
}

export type LeftOutWhy = 'installed' | 'not_offered' | 'waiting' | 'offered_before';

export interface LibraryInstallResult {
  /**
   * - `installed`: the person clicked Install;
   * - `declined`: the person clicked Not now;
   * - `sent`: each item waits as a notification;
   * - `nothing_to_offer`: no card was shown, every item was left out.
   */
  outcome: 'installed' | 'declined' | 'sent' | 'nothing_to_offer';
  /** The items of the card, with the library's data. */
  items: LibraryOfferItem[];
  installed: string[];
  /** Installed, but Nerve could not turn the skill on: its switch is off. */
  notOn: Array<{ id: string; message: string }>;
  failed: Array<{ id: string; message: string }>;
  notChosen: string[];
  /** The notification of each item of a `sent` offer. */
  sent: Array<{ id: string; notificationId: string }>;
  /** Items the server took off the card before it was shown. */
  leftOut: Array<{ id: string; why: LeftOutWhy }>;
}

/** What became of one item of the card. */
export type ItemState =
  | { kind: 'installed' }
  | { kind: 'installed_off'; message: string }
  | { kind: 'failed'; message: string }
  | { kind: 'not_installed' };

const OUTCOMES: ReadonlySet<string> = new Set(['installed', 'declined', 'sent', 'nothing_to_offer']);
const LEFT_OUT_WHY: ReadonlySet<string> = new Set<LeftOutWhy>(['installed', 'not_offered', 'waiting', 'offered_before']);

/** The tool's name on a chat card: `mcp__nerve__library_offer_install` (bare too). */
export function isLibraryOfferTool(tool: string): boolean {
  return toolBaseName(tool) === 'library_offer_install';
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function str(value: unknown): string {
  return typeof value === 'string' ? value : '';
}

/** A version number of the library (1 to 2147483647), else null. */
function versionOf(value: unknown): number | null {
  return typeof value === 'number' && Number.isInteger(value) && value >= 1 && value <= 2147483647 ? value : null;
}

function strings(value: unknown): string[] {
  return Array.isArray(value) ? value.filter((v): v is string => typeof v === 'string') : [];
}

/** A list that a model now and then sends as a JSON string. */
function listOf(raw: unknown): unknown[] {
  if (typeof raw === 'string') {
    try {
      raw = JSON.parse(raw);
    } catch {
      return [];
    }
  }
  return Array.isArray(raw) ? raw : [];
}

/** The ids that the call offers, in its order, without repeats. */
export function offeredIds(input: Record<string, unknown> | null | undefined): string[] {
  const ids: string[] = [];
  for (const raw of listOf(input?.items)) {
    const id = str(raw).trim();
    if (id && !ids.includes(id)) ids.push(id);
  }
  return ids;
}

/** The agent's line about why it offers these skills; '' for none. */
export function offerReason(input: Record<string, unknown> | null | undefined): string {
  return str(input?.reason).trim();
}

function itemOf(raw: unknown): LibraryOfferItem | null {
  if (!isRecord(raw)) return null;
  const id = str(raw.id).trim();
  if (!id) return null;
  return {
    id,
    name: str(raw.name).trim() || id,
    description: str(raw.description).trim(),
    version: versionOf(raw.version),
    tags: strings(raw.tags).map(t => t.trim()).filter(Boolean),
  };
}

/** Library items (the interaction's input, or the result's `items`), without repeats. */
export function offerItems(raw: unknown): LibraryOfferItem[] {
  const items: LibraryOfferItem[] = [];
  for (const entry of listOf(raw)) {
    const item = itemOf(entry);
    if (item && !items.some(i => i.id === item.id)) items.push(item);
  }
  return items;
}

function resultFrom(raw: string): LibraryInstallResult | null {
  let value: unknown;
  try {
    value = JSON.parse(raw);
  } catch {
    return null;
  }
  if (!isRecord(value) || !OUTCOMES.has(str(value.outcome))) return null;
  const failed = messages(value.failed);
  const leftOut = Array.isArray(value.left_out)
    ? value.left_out.flatMap(l => (isRecord(l) && str(l.id)
      ? [{ id: str(l.id), why: (LEFT_OUT_WHY.has(str(l.why)) ? l.why : 'not_offered') as LeftOutWhy }]
      : []))
    : [];
  return {
    outcome: value.outcome as LibraryInstallResult['outcome'],
    items: offerItems(value.items),
    installed: strings(value.installed),
    notOn: messages(value.not_on),
    failed,
    notChosen: strings(value.not_chosen),
    sent: Array.isArray(value.sent)
      ? value.sent.flatMap(s => (isRecord(s) && str(s.id) && str(s.notification_id)
        ? [{ id: str(s.id), notificationId: str(s.notification_id) }]
        : []))
      : [],
    leftOut,
  };
}

/** `[{id, message}]` entries of a result, with an id each. */
function messages(value: unknown): Array<{ id: string; message: string }> {
  if (!Array.isArray(value)) return [];
  return value.flatMap(f => (isRecord(f) && str(f.id) ? [{ id: str(f.id), message: str(f.message).trim() }] : []));
}

/**
 * The outcome in a successful result: its last line of JSON. Null for an
 * error result, or a result that holds no such line.
 */
export function parseInstallResult(result: string | undefined, isError = false): LibraryInstallResult | null {
  if (!result || isError) return null;
  const lines = resultText(result).split('\n');
  // The server writes the JSON last, on one line.
  for (let i = lines.length - 1; i >= 0; i--) {
    if (!lines[i].trimStart().startsWith('{')) continue;
    const parsed = resultFrom(lines[i]);
    if (parsed) return parsed;
  }
  return null;
}

/** The state of an item of the card in a result; null when the result does not name it. */
export function stateOf(result: LibraryInstallResult, id: string): ItemState | null {
  if (result.installed.includes(id)) return { kind: 'installed' };
  const off = result.notOn.find(f => f.id === id);
  if (off) return { kind: 'installed_off', message: off.message };
  const failure = result.failed.find(f => f.id === id);
  if (failure) return { kind: 'failed', message: failure.message };
  if (result.notChosen.includes(id)) return { kind: 'not_installed' };
  return null;
}

/**
 * The items of a result's card, with their data: from the result, else from
 * what the card saw, else the id only. An id that the result names in a
 * state but not in `items` comes last.
 */
export function resultItems(result: LibraryInstallResult, seen: LibraryOfferItem[] | null): LibraryOfferItem[] {
  const items = [...result.items];
  const named = [
    ...result.installed, ...result.notOn.map(f => f.id), ...result.failed.map(f => f.id), ...result.notChosen,
  ];
  for (const id of named) {
    if (items.some(i => i.id === id)) continue;
    items.push(seen?.find(i => i.id === id) ?? { id, name: id, description: '', version: null, tags: [] });
  }
  return items;
}

/** Each waiting item is one that the call offers. */
export function offersAll(ids: string[], items: LibraryOfferItem[]): boolean {
  return items.length > 0 && items.every(item => ids.includes(item.id));
}

/** The page of the library browser that opens this item. */
export function libraryItemHref(id: string): string {
  return `/library?item=${encodeURIComponent(id)}`;
}
