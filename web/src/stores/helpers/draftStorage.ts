// Per-session composer draft persistence.
//
// Unsent composer text is kept per session in localStorage so a page reload,
// tab close, or browser restart never loses what you were typing — a draft
// lives until you send it, delete its session, or log out. The quote cards
// of the composer (selected text and what to do with it) are part of the
// draft: they are kept per session the same way, under a key of their own.
//
// One key per session (`nerve_draft_<id>`, `nerve_quotes_<id>`) rather than a
// single JSON blob so two tabs editing *different* sessions can't clobber
// each other's drafts, and per-session cleanup is a removeItem. Every write
// is quota-safe: if localStorage is full or disabled the draft simply stays
// in memory — typing is never blocked.

import { viewerStorageKey } from './viewerStorage';

const QUOTE_ACTIONS = ['add', 'remove', 'improve', 'question', 'note'] as const;

export type QuoteAction = typeof QUOTE_ACTIONS[number];

/** A quote card of the composer: selected text and what to do with it. */
export interface QuoteEntry {
  id: string;
  text: string;
  action: QuoteAction;
  instruction: string;
}

const PREFIX = 'nerve_draft_';
const QUOTES_PREFIX = 'nerve_quotes_';

const keyFor = (sessionId: string, prefix = PREFIX) => viewerStorageKey(`${prefix}${sessionId}`);

/** Collect the persisted keys of one kind, text or quote cards (safe if storage is off). */
function draftKeys(prefix = PREFIX): string[] {
  const keys: string[] = [];
  try {
    for (let i = 0; i < localStorage.length; i++) {
      const k = localStorage.key(i);
      if (k && k.startsWith(viewerStorageKey(prefix)) && k !== viewerStorageKey(ORPHAN_KEY)) keys.push(k);
    }
  } catch { /* storage unavailable */ }
  return keys;
}

/** Read every persisted draft into a { sessionId: text } map (store hydration). */
export function loadDrafts(): Record<string, string> {
  const out: Record<string, string> = {};
  for (const k of draftKeys()) {
    try {
      const text = localStorage.getItem(k);
      if (text) out[k.slice(viewerStorageKey(PREFIX).length)] = text;
    } catch { /* ignore a single unreadable key */ }
  }
  return out;
}

/** Write-through one session's draft. Empty/blank text removes the key. */
export function persistDraft(sessionId: string, text: string): void {
  if (!sessionId) return;
  try {
    if (text) localStorage.setItem(keyFor(sessionId), text);
    else localStorage.removeItem(keyFor(sessionId));
  } catch { /* quota exceeded / disabled — keep the in-memory draft only */ }
}

function isQuoteEntry(value: unknown): value is QuoteEntry {
  const q = value as Partial<QuoteEntry> | null;
  return !!q && typeof q.id === 'string' && typeof q.text === 'string'
    && typeof q.instruction === 'string' && QUOTE_ACTIONS.includes(q.action as QuoteAction);
}

/** Read every persisted set of quote cards into a { sessionId: cards } map (store hydration). */
export function loadQuoteDrafts(): Record<string, QuoteEntry[]> {
  const out: Record<string, QuoteEntry[]> = {};
  for (const k of draftKeys(QUOTES_PREFIX)) {
    try {
      const stored: unknown = JSON.parse(localStorage.getItem(k) ?? 'null');
      // A card that this build cannot draw (another build's action) is left out.
      const quotes = Array.isArray(stored) ? stored.filter(isQuoteEntry) : [];
      if (quotes.length) out[k.slice(viewerStorageKey(QUOTES_PREFIX).length)] = quotes;
    } catch { /* ignore a single unreadable key */ }
  }
  return out;
}

/** Write-through one session's quote cards. No cards removes the key. */
export function persistQuoteDraft(sessionId: string, quotes: QuoteEntry[]): void {
  if (!sessionId) return;
  try {
    if (quotes.length) localStorage.setItem(keyFor(sessionId, QUOTES_PREFIX), JSON.stringify(quotes));
    else localStorage.removeItem(keyFor(sessionId, QUOTES_PREFIX));
  } catch { /* quota exceeded / disabled — keep the in-memory cards only */ }
}

/**
 * Drop one session's persisted draft, its text and its quote cards (session
 * deleted or virtual chat discarded).
 */
export function removeDraft(sessionId: string): void {
  if (!sessionId) return;
  try {
    localStorage.removeItem(keyFor(sessionId));
    localStorage.removeItem(keyFor(sessionId, QUOTES_PREFIX));
  } catch { /* ignore */ }
}

// Orphan bookkeeping: { [sessionId]: firstSeenUnrecognizedMs }.
const ORPHAN_KEY = 'nerve_draft_orphans';
// How long an unrecognized draft is kept before it is reclaimed.
const ORPHAN_GRACE_MS = 7 * 24 * 60 * 60 * 1000;  // 7 days

function readOrphans(): Record<string, number> {
  try {
    const raw = localStorage.getItem(viewerStorageKey(ORPHAN_KEY));
    const parsed = raw ? JSON.parse(raw) : null;
    return parsed && typeof parsed === 'object' ? parsed as Record<string, number> : {};
  } catch { return {}; }
}

function writeOrphans(map: Record<string, number>): void {
  try {
    if (Object.keys(map).length) localStorage.setItem(viewerStorageKey(ORPHAN_KEY), JSON.stringify(map));
    else localStorage.removeItem(viewerStorageKey(ORPHAN_KEY));
  } catch { /* quota / disabled — bookkeeping is best-effort */ }
}

/**
 * Reclaim persisted drafts whose session no longer exists (deleted or archived
 * elsewhere — server-side, another tab, Telegram). Callers must include the
 * active session and any unsent virtual chat in `keep`.
 *
 * A draft is NEVER deleted the first time it looks unrecognized; it is only
 * marked, and reclaimed on a later pass once ORPHAN_GRACE_MS has passed. This
 * used to delete on sight, which turned a transient blind spot into permanent
 * data loss: a reload dropped the in-memory id of an unsent *new* chat, and
 * the very next `loadSessions()` swept that chat's draft — a long unsent
 * prompt — out of localStorage before anything could restore it.
 */
export function pruneDrafts(keep: Set<string>): void {
  const orphans = readOrphans();
  const now = Date.now();
  let changed = false;

  // A session's quote cards are reclaimed with its text, also when it has no text.
  const ids = new Set([PREFIX, QUOTES_PREFIX].flatMap(
    prefix => draftKeys(prefix).map(k => k.slice(viewerStorageKey(prefix).length)),
  ));
  for (const id of ids) {
    if (keep.has(id)) {
      // Recognized again — clear any pending reclaim.
      if (orphans[id] !== undefined) { delete orphans[id]; changed = true; }
      continue;
    }

    const firstSeen = orphans[id];
    if (firstSeen === undefined) {
      // First sighting: start the clock, keep the draft.
      orphans[id] = now;
      changed = true;
      continue;
    }
    // Clock skew (or a cleared system clock) must not trigger an early sweep.
    if (firstSeen > now) { orphans[id] = now; changed = true; continue; }
    if (now - firstSeen < ORPHAN_GRACE_MS) continue;

    removeDraft(id);
    delete orphans[id];
    changed = true;
  }

  if (changed) writeOrphans(orphans);
}

/** Persisted drafts for sessions the app no longer knows about. */
export function orphanedDrafts(keep: Set<string>): Array<{ id: string; text: string }> {
  const out: Array<{ id: string; text: string }> = [];
  for (const k of draftKeys()) {
    const id = k.slice(viewerStorageKey(PREFIX).length);
    if (keep.has(id)) continue;
    try {
      const text = localStorage.getItem(k);
      if (text && text.trim()) out.push({ id, text });
    } catch { /* ignore a single unreadable key */ }
  }
  return out;
}

// How many times every draft was wiped.
let wipes = 0;

/**
 * The number of wipes so far. The composer writes its text to the draft a
 * moment after the last keystroke: a write that was waiting at a wipe is the
 * text of the person who signed out, and the composer drops it.
 */
export function draftWipes(): number {
  return wipes;
}

/** Wipe every persisted draft — the shared-browser safety control, run on logout. */
export function clearAllDrafts(): void {
  for (const k of [...draftKeys(), ...draftKeys(QUOTES_PREFIX)]) {
    try { localStorage.removeItem(k); } catch { /* ignore */ }
  }
  writeOrphans({});
  wipes += 1;
}
