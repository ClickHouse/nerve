import { useEffect, useId, useMemo, useRef, useState, type KeyboardEvent, type ReactNode } from 'react';
import { BookOpen, Check, ExternalLink, Loader2, Minus, Tag, X } from '../../ui/icons';
import type { ToolCallBlockData } from '../../../types/chat';
import { useChatStore } from '../../../stores/chatStore';
import { dispatchError, useNotificationStore, type Notification } from '../../../stores/notificationStore';
import { Badge, Button, Checkbox } from '../../ui';
import { MarkdownContent } from '../MarkdownContent';
import { firstLine, resultText } from './formQuestions';
import {
  libraryItemHref, offerItems, offeredIds, offerReason, offersAll, parseInstallResult, resultItems, stateOf,
  type ItemState, type LeftOutWhy, type LibraryInstallResult, type LibraryOfferItem,
} from './libraryInstall';

/** The card's name. */
const TITLE = 'Skills from the library';

const LEFT_OUT_LABEL: Record<LeftOutWhy, string> = {
  installed: 'Already installed',
  not_offered: 'Not offered',
  waiting: 'Offered before, waits for an answer',
  offered_before: 'Offered before',
};

/**
 * Nerve's `library_offer_install` in the chat: skills of the organization's
 * library that the agent offers to install (see `libraryInstall.ts` for the
 * call, the answer and the result).
 *
 * - The card takes an answer only while this offer waits (a
 *   `library_install` interaction for items of this call). It locks when the
 *   wait ends, and after a reload it shows the outcome from the tool result.
 * - Each skill has a tick box, ticked at first. Install sends the ticked
 *   skills: the server installs them in the name of the person who clicks.
 *   Not now sends none. Escape never leaves the card: the app-wide Escape
 *   stops a running turn, and the turn is running: it waits for this card.
 * - An offer that the server sent as notifications (`sent`) shows Install and
 *   Don't install for each skill, for as long as its notification waits.
 * - The library's data (name, description, tags) is plain text. The call's
 *   reason shows above the card as chat text: it is the agent's words.
 */
export function LibraryInstallBlock({ block, fallback = null }: {
  block: ToolCallBlockData;
  /** Shown instead when the call holds nothing to show. */
  fallback?: ReactNode;
}) {
  const ids = useMemo(() => offeredIds(block.input), [block.input]);
  const pendingInput = useChatStore(s => (
    s.pendingInteraction?.interactionType === 'library_install' ? s.pendingInteraction.toolInput : null
  ));
  const live = useMemo(() => (pendingInput ? offerItems(pendingInput.items) : []), [pendingInput]);
  // The waiting offer is this card's when the call still runs and every
  // waiting item is one that the call offers, so a card left over from a
  // stopped turn cannot answer a newer offer.
  const running = block.status === 'running' && block.result === undefined;
  const mine = running && offersAll(ids, live);
  // Latch the waiting items once seen: when the wait ends (answered here or
  // in another tab) the card locks and keeps them. Set during render,
  // React's pattern for keeping something from an earlier render.
  const [seen, setSeen] = useState<LibraryOfferItem[] | null>(null);
  if (mine && seen === null) setSeen(live);
  const [unticked, setUnticked] = useState<ReadonlySet<string>>(() => new Set());
  /** The ids sent from this card ([] for Not now); null until a click. */
  const [sent, setSent] = useState<string[] | null>(null);
  // After a click the buttons go, and the status line takes the focus, so
  // that Escape stays in the card while the installs run.
  const statusRef = useRef<HTMLParagraphElement>(null);
  useEffect(() => {
    if (sent !== null) statusRef.current?.focus();
  }, [sent]);
  const result = useMemo(() => parseInstallResult(block.result, !!block.isError), [block.result, block.isError]);

  const reasonText = offerReason(block.input) || (mine ? offerReason(pendingInput) : '');
  const reason = reasonText ? (
    <div data-testid="library-offer-reason" className="text-text">
      <MarkdownContent content={reasonText} />
    </div>
  ) : null;

  if (result?.outcome === 'nothing_to_offer') return <NothingToOffer result={result} />;
  if (result?.outcome === 'sent') {
    return (
      <div className="my-2">
        {reason}
        <SentCard result={result} />
      </div>
    );
  }
  if (result) {
    const items = resultItems(result, seen);
    if (items.length === 0 && result.leftOut.length === 0) return <>{fallback}</>;
    return (
      <div className="my-2">
        {reason}
        <ResolvedCard items={items} stateFor={id => stateOf(result, id)} leftOut={result.leftOut} />
      </div>
    );
  }

  const items = mine ? live : seen;
  if (!items) return <>{fallback}</>;

  // A result with no outcome (an error: timed out, closed, the session
  // stopped), or a finished call with no result at all.
  if (block.result !== undefined || block.status !== 'running') {
    const why = block.isError && block.result ? firstLine(resultText(block.result)) : undefined;
    return (
      <div className="my-2">
        {reason}
        <ResolvedCard
          items={items}
          stateFor={() => null}
          footer={<span className="text-xs text-text-faint" title={why}>No answer</span>}
        />
      </div>
    );
  }

  // The wait ended in another tab: the outcome comes with the result.
  if (!mine && sent === null) {
    return (
      <div className="my-2">
        {reason}
        <ResolvedCard items={items} stateFor={() => null} />
      </div>
    );
  }

  const ticked = items.filter(item => !unticked.has(item.id)).map(item => item.id);
  const locked = !mine || sent !== null;

  const answer = (install: string[]) => {
    // Only while this offer waits. Without a wait it is answered already
    // (another tab), and the answer must not go anywhere else.
    if (locked || useChatStore.getState().pendingInteraction?.interactionType !== 'library_install') return;
    setSent(install);
    useChatStore.getState().answerInteraction({ install });
  };

  const toggle = (id: string) => setUnticked(prev => {
    const next = new Set(prev);
    if (next.has(id)) next.delete(id);
    else next.add(id);
    return next;
  });

  const onKeyDown = (e: KeyboardEvent<HTMLDivElement>) => {
    if (e.key === 'Escape') {
      // Kept in the card, whatever has the focus: the turn waits for the
      // answer, then for the installs that the answer starts.
      e.preventDefault();
      e.stopPropagation();
    }
  };

  return (
    <div className="question-block my-2">
      {reason}
      <div
        role="form"
        aria-label={TITLE}
        onKeyDown={onKeyDown}
        className="border border-accent/20 rounded-lg bg-bg-sunken overflow-hidden"
      >
        <CardHeader />
        <ul aria-label="Skills">
          {items.map(item => (
            <OfferRow
              key={item.id}
              item={item}
              checked={sent ? sent.includes(item.id) : !unticked.has(item.id)}
              disabled={locked}
              onToggle={() => toggle(item.id)}
            />
          ))}
        </ul>
        <div className="px-3 py-3 border-t border-border-subtle flex flex-wrap items-center gap-2">
          {sent === null ? (
            <>
              <Button variant="primary" size="md" disabled={locked || ticked.length === 0} onClick={() => answer(ticked)}>
                <Check size={13} aria-hidden="true" />
                {ticked.length > 1 ? `Install ${ticked.length} skills` : 'Install'}
              </Button>
              <Button variant="secondary" size="md" disabled={locked} onClick={() => answer([])}>
                Not now
              </Button>
            </>
          ) : (
            <p
              ref={statusRef}
              role="status"
              tabIndex={-1}
              className="px-1 py-2 flex items-center gap-2 text-sm text-text-muted focus:outline-none"
            >
              {sent.length > 0 && <Loader2 size={13} className="animate-spin text-accent" aria-hidden="true" />}
              {sent.length > 0 ? 'Installing…' : 'Not installed'}
            </p>
          )}
        </div>
      </div>
    </div>
  );
}

function CardHeader() {
  return (
    <div className="px-4 pt-3.5 pb-2 flex items-center gap-2">
      <BookOpen size={15} className="text-accent shrink-0" aria-hidden="true" />
      <span className="text-sm leading-tight font-medium text-text">{TITLE}</span>
    </div>
  );
}

/** The item's page in the library browser, in a new tab. */
function ViewLink({ item }: { item: LibraryOfferItem }) {
  return (
    <a
      href={libraryItemHref(item.id)}
      target="_blank"
      rel="noopener noreferrer"
      // The visible word first: speech input finds the link by it.
      aria-label={`View ${item.name} in the library (opens in a new tab)`}
      className="shrink-0 inline-flex items-center gap-1 text-xs text-accent hover:underline"
    >
      View
      <ExternalLink size={11} aria-hidden="true" />
    </a>
  );
}

/** The name line: the name, the version, the id. */
function ItemTitle({ item, nameId }: { item: LibraryOfferItem; nameId?: string }) {
  return (
    <>
      <span className="flex flex-wrap items-center gap-x-2 gap-y-1">
        <span id={nameId} className="text-sm font-medium text-text break-words">{item.name}</span>
        {item.version !== null && <Badge>v{item.version}</Badge>}
      </span>
      <span className="block mt-0.5 text-2xs text-text-dim font-mono break-all">{item.id}</span>
    </>
  );
}

/** One skill of a live (or just answered) offer, with its tick box. */
function OfferRow({ item, checked, disabled, onToggle }: {
  item: LibraryOfferItem;
  checked: boolean;
  disabled: boolean;
  onToggle: () => void;
}) {
  const idBase = useId();
  const inputId = `${idBase}-tick`;
  const nameId = `${idBase}-name`;
  const descriptionId = item.description ? `${idBase}-description` : undefined;
  return (
    <li className="border-t border-border-subtle px-4 py-3 flex items-start gap-3">
      <Checkbox
        id={inputId}
        checked={checked}
        disabled={disabled}
        onChange={onToggle}
        aria-labelledby={nameId}
        aria-describedby={descriptionId}
        className="mt-1 shrink-0"
      />
      <label htmlFor={inputId} className={`flex-1 min-w-0 ${disabled ? 'cursor-default' : 'cursor-pointer'}`}>
        <ItemTitle item={item} nameId={nameId} />
        {item.description && (
          // Library data: plain text, never Markdown.
          <span id={descriptionId} className="block mt-1.5 text-xs text-text-muted leading-relaxed whitespace-pre-line break-words">
            {item.description}
          </span>
        )}
        {item.tags.length > 0 && (
          <span className="mt-2 flex flex-wrap gap-1">
            {item.tags.map(tag => (
              <Badge key={tag}><Tag size={10} aria-hidden="true" />{tag}</Badge>
            ))}
          </span>
        )}
      </label>
      <ViewLink item={item} />
    </li>
  );
}

function StateBadge({ state }: { state: ItemState }) {
  switch (state.kind) {
    case 'installed':
      return <Badge tone="success"><Check size={10} aria-hidden="true" />Installed</Badge>;
    case 'installed_off':
      return <Badge tone="warning"><Check size={10} aria-hidden="true" />Installed, off</Badge>;
    case 'failed':
      return <Badge tone="danger"><X size={10} aria-hidden="true" />Failed</Badge>;
    default:
      return <Badge><Minus size={10} aria-hidden="true" />Not installed</Badge>;
  }
}

/** The state of an offered item in its notification; null while it waits. */
function stateOfOffer(notif: Notification): ItemState | null {
  if (notif.status === 'pending') return null;
  if (notif.status !== 'answered' || notif.answer !== 'approve') return { kind: 'not_installed' };
  const message = dispatchError(notif);
  return message ? { kind: 'failed', message } : { kind: 'installed' };
}

/** The card of an offer that waits as notifications: each skill with its own answer. */
function SentCard({ result }: { result: LibraryInstallResult }) {
  return (
    <div role="group" aria-label={TITLE} className="border border-border rounded-lg bg-surface overflow-hidden">
      <CardHeader />
      <ul aria-label="Skills">
        {result.items.map(item => (
          <SentRow
            key={item.id}
            item={item}
            notificationId={result.sent.find(s => s.id === item.id)?.notificationId ?? null}
            alone={result.items.length === 1}
          />
        ))}
      </ul>
      <LeftOutList leftOut={result.leftOut} />
    </div>
  );
}

/**
 * One skill of a sent offer. It reads the notification of the skill, so an
 * answer from any place (this card, the Notifications page, a chat channel)
 * shows here.
 */
function SentRow({ item, notificationId, alone }: {
  item: LibraryOfferItem;
  notificationId: string | null;
  /** The only skill of the card: its Install is the main button. */
  alone: boolean;
}) {
  const notif = useNotificationStore(s => (notificationId ? s.byId[notificationId] : null));
  const fetchNotification = useNotificationStore(s => s.fetchNotification);
  const answerNotification = useNotificationStore(s => s.answerNotification);
  useEffect(() => {
    if (notificationId) fetchNotification(notificationId);
  }, [notificationId, fetchNotification]);
  const [sending, setSending] = useState<'approve' | 'decline' | null>(null);
  const [failed, setFailed] = useState(false);
  const nameId = useId();

  const answer = async (value: 'approve' | 'decline') => {
    if (!notificationId) return;
    setSending(value);
    setFailed(false);
    const ok = await answerNotification(notificationId, value);
    setSending(null);
    setFailed(!ok);
  };

  const state = notif ? stateOfOffer(notif) : null;
  const waiting = notif?.status === 'pending';
  return (
    <li className="border-t border-border-subtle px-4 py-3">
      <ItemHead item={item} state={state} nameId={nameId} />
      {!state && item.description && (
        // Library data: plain text, never Markdown.
        <p className="mt-1.5 text-xs text-text-muted leading-relaxed whitespace-pre-line break-words">
          {item.description}
        </p>
      )}
      {notif === null && (
        <p className="mt-1.5 text-xs text-text-dim">
          Could not load this offer. You can answer it on the Notifications page.
        </p>
      )}
      {waiting && (
        <div className="mt-3 flex flex-wrap items-center gap-2">
          <Button
            variant={alone ? 'primary' : 'accentSoft'}
            size="md"
            disabled={sending !== null}
            aria-describedby={nameId}
            onClick={() => answer('approve')}
          >
            {sending === 'approve'
              ? <Loader2 size={13} className="animate-spin" aria-hidden="true" />
              : <Check size={13} aria-hidden="true" />}
            {sending === 'approve' ? 'Installing…' : 'Install'}
          </Button>
          <Button
            variant="secondary"
            size="md"
            disabled={sending !== null}
            aria-describedby={nameId}
            onClick={() => answer('decline')}
          >
            Don't install
          </Button>
          {failed && <span role="alert" className="text-xs text-error">Could not send the answer. Try again.</span>}
        </div>
      )}
    </li>
  );
}

/** The top of a skill that takes no tick: the name, its state, the link, and why an install failed. */
function ItemHead({ item, state, nameId }: {
  item: LibraryOfferItem;
  state: ItemState | null;
  nameId?: string;
}) {
  return (
    <>
      <div className="flex items-start gap-3">
        <div className="flex-1 min-w-0"><ItemTitle item={item} nameId={nameId} /></div>
        <span className="shrink-0 flex items-center gap-3">
          {state && <StateBadge state={state} />}
          <ViewLink item={item} />
        </span>
      </div>
      {state?.kind === 'failed' && state.message && (
        <p className="mt-1 text-xs text-error leading-relaxed break-words">{state.message}</p>
      )}
      {state?.kind === 'installed_off' && state.message && (
        <p className="mt-1 text-xs text-text-muted leading-relaxed break-words">{state.message}</p>
      )}
    </>
  );
}

function LeftOutList({ leftOut }: { leftOut: LibraryInstallResult['leftOut'] }) {
  if (leftOut.length === 0) return null;
  return (
    <ul aria-label="Left out" className="border-t border-border-subtle px-4 py-2 space-y-1">
      {leftOut.map(entry => (
        <li key={entry.id} className="flex flex-wrap items-baseline gap-x-2 text-xs text-text-faint">
          <span className="font-mono break-all">{entry.id}</span>
          <span>{LEFT_OUT_LABEL[entry.why]}</span>
        </li>
      ))}
    </ul>
  );
}

/**
 * A card that takes no answer: an outcome per item, or none (closed, or
 * answered elsewhere and the result not in yet).
 */
function ResolvedCard({ items, stateFor, leftOut = [], footer }: {
  items: LibraryOfferItem[];
  stateFor: (id: string) => ItemState | null;
  leftOut?: LibraryInstallResult['leftOut'];
  footer?: ReactNode;
}) {
  return (
    <div role="group" aria-label={TITLE} className="border border-border rounded-lg bg-surface overflow-hidden">
      <CardHeader />
      {items.length > 0 && (
        <ul aria-label="Skills">
          {items.map(item => (
            <li key={item.id} className="border-t border-border-subtle px-4 py-2.5">
              <ItemHead item={item} state={stateFor(item.id)} />
            </li>
          ))}
        </ul>
      )}
      <LeftOutList leftOut={leftOut} />
      {footer && <div className="px-4 py-1.5 border-t border-border-subtle">{footer}</div>}
    </div>
  );
}

/** No card was shown: every item was left out. One muted line. */
function NothingToOffer({ result }: { result: LibraryInstallResult }) {
  const left = result.leftOut.map(entry => `${entry.id} (${LEFT_OUT_LABEL[entry.why].toLowerCase()})`).join(', ');
  return (
    <p className="my-1.5 flex items-start gap-1.5 text-xs text-text-muted">
      <BookOpen size={12} className="mt-0.5 shrink-0" aria-hidden="true" />
      <span className="min-w-0 break-words">
        Nothing to offer from the library{left ? `: ${left}` : ''}.
      </span>
    </p>
  );
}
