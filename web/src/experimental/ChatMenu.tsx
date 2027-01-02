import { useEffect, useId, useRef, useState, type ReactNode } from 'react';
import { Button, IconButton, Switch } from '../components/ui';
import { Activity, ExternalLink, GitBranch, MoreHorizontal, Share } from '../components/ui/icons';
import { useAttribution } from '../hooks/useActorAttribution';
import type { ChatPageState } from '../hooks/useChatPage';
import { useLangfuseTrace } from '../hooks/useLangfuseTrace';
import { useAuthStore } from '../stores/authStore';
import { httpLink } from '../utils/httpLink';
import { formatCombo } from '../utils/keyboard';
import { modelLabel } from '../utils/modelNames';
import { backendName, codexLimit, reviewLoopFacts } from './chatFacts';

const FORK_COMBO = formatCombo({ mod: true, shift: true, key: 'f' });

const ROW = 'min-h-11 md:min-h-9 gap-2.5 px-3 text-xs';
const ITEM = `${ROW} justify-start rounded-none text-left`;
const LINK = `${ROW} flex items-center text-text-secondary transition-colors hover:bg-surface-hover hover:text-text`;

/**
 * The menu of the chat in its top bar: the actions that are not in the bar
 * (share, fork, traces) and the facts of the chat. Render it with
 * `key={activeSession}`, so another chat starts with a closed menu.
 */
export function ChatMenu({ page }: { page: ChatPageState }) {
  const [open, setOpen] = useState(false);
  const popupId = useId();
  const tracingId = useId();
  const wrapRef = useRef<HTMLDivElement>(null);
  const triggerRef = useRef<HTMLButtonElement>(null);
  const { shares, shareSession, canShareChat, setShareTarget, canForkSession, handleFork } = page;
  const traces = useLangfuseTrace({
    status: page.langfuse,
    sessionId: page.activeSession,
    traced: page.activeSessionRow?.langfuse_trace,
    onToggle: page.setSessionLangfuseTrace,
  });

  // Close on an outside press, and on Escape, which must not also reach the
  // global Escape that stops the turn.
  useEffect(() => {
    if (!open) return;
    const onDown = (e: MouseEvent) => {
      if (!wrapRef.current?.contains(e.target as Node)) setOpen(false);
    };
    const onKey = (e: KeyboardEvent) => {
      if (e.key !== 'Escape') return;
      e.preventDefault();
      e.stopPropagation();
      setOpen(false);
      if (wrapRef.current?.contains(document.activeElement)) triggerRef.current?.focus();
    };
    document.addEventListener('mousedown', onDown);
    document.addEventListener('keydown', onKey, true);
    return () => {
      document.removeEventListener('mousedown', onDown);
      document.removeEventListener('keydown', onKey, true);
    };
  }, [open]);

  // The button of an action goes away with the menu. The focus goes back to
  // the trigger first, so a dialog that the action opens can return it there.
  const act = (action: () => void) => () => {
    triggerRef.current?.focus();
    setOpen(false);
    action();
  };

  const share = canShareChat ? shares.chat : null;
  const sharedUrl = share && httpLink(share.viewer_url);
  const hasActions = canShareChat || canForkSession || !!traces.url || !!traces.control;

  return (
    <div ref={wrapRef} className="relative flex">
      <IconButton
        ref={triggerRef}
        label="Chat menu"
        aria-expanded={open}
        aria-controls={open ? popupId : undefined}
        onClick={() => setOpen((was) => !was)}
        // On a phone, the pseudo-element makes the tap target 44 px.
        className="relative before:absolute before:-inset-1.5 md:before:hidden"
      >
        <MoreHorizontal size={16} />
      </IconButton>
      {open && (
        <div
          id={popupId}
          className="absolute right-0 top-full z-50 mt-1 flex w-64 flex-col rounded-lg border border-border-subtle bg-surface-raised py-1 shadow-xl"
        >
          {canShareChat && (
            <Button
              variant="subtle"
              fullWidth
              className={ITEM}
              title={share ? 'A new version of the shared chat, at the same link' : 'An artifact for the members of this agent'}
              onClick={act(() => { if (shareSession) setShareTarget({ session: shareSession, messageId: null }); })}
            >
              <Share size={14} aria-hidden="true" />
              {share ? 'Update share' : 'Share this chat'}
            </Button>
          )}
          {sharedUrl && (
            <a href={sharedUrl} target="_blank" rel="noopener noreferrer" className={LINK} onClick={act(() => {})}>
              <ExternalLink size={14} aria-hidden="true" />
              Open the shared chat
            </a>
          )}
          {canForkSession && (
            <Button
              variant="subtle"
              fullWidth
              className={ITEM}
              title={`A new chat that shares this conversation (${FORK_COMBO})`}
              onClick={act(() => void handleFork())}
            >
              <GitBranch size={14} aria-hidden="true" />
              Fork this chat
            </Button>
          )}
          {traces.url && (
            <a href={traces.url} target="_blank" rel="noopener noreferrer" className={LINK} onClick={act(() => {})}>
              <ExternalLink size={14} aria-hidden="true" />
              Open the traces
            </a>
          )}
          {traces.control && (
            <div className={`${ROW} flex items-center text-text-secondary`}>
              <Activity size={14} className="shrink-0" aria-hidden="true" />
              <span id={tracingId} className="flex-1">Langfuse tracing</span>
              <Switch
                checked={traces.control.on}
                onChange={traces.control.toggle}
                aria-labelledby={tracingId}
                title={traces.control.title}
              />
            </div>
          )}
          <ChatFacts page={page} sharedVersion={share?.version} className={hasActions ? 'mt-1 border-t border-border-subtle pt-2' : 'pt-1'} />
        </div>
      )}
    </div>
  );
}

/** Who started the chat, and what answers in it. */
function ChatFacts({ page, sharedVersion, className }: {
  page: ChatPageState;
  sharedVersion: number | undefined;
  className: string;
}) {
  const { activeSessionRow, backend, model, effort, serving, shownModel, backendStatus } = page;
  // A chat that the viewer started names nobody.
  const viewerId = useAuthStore((s) => s.viewer?.id ?? null);
  const creatorId = activeSessionRow?.created_by_actor_id;
  const otherCreator = creatorId && creatorId !== viewerId ? creatorId : null;
  const creator = useAttribution(otherCreator);
  const loop = activeSessionRow?.review_loop && reviewLoopFacts(activeSessionRow.review_loop);
  const limit = codexLimit(backendStatus);
  return (
    <dl className={`grid grid-cols-[auto_minmax(0,1fr)] gap-x-3 gap-y-1 px-3 pb-1.5 text-xs ${className}`}>
      {otherCreator && <Fact name="Started by">{creator.name}</Fact>}
      {shownModel && (
        <Fact name="Model">
          {modelLabel(shownModel)}
          {serving && model && ` in place of ${modelLabel(model)}`}
        </Fact>
      )}
      {effort && <Fact name="Effort">{effort}</Fact>}
      <Fact name="Backend">{backendName(backend)}</Fact>
      {loop && <Fact name="Review loop">{loop.text}{loop.reason && ` (${loop.reason})`}</Fact>}
      {limit && <Fact name="Codex limit" title={JSON.stringify(backendStatus?.data)}>{limit}</Fact>}
      {sharedVersion !== undefined && <Fact name="Shared">version {sharedVersion}</Fact>}
    </dl>
  );
}

function Fact({ name, title, children }: { name: string; title?: string; children: ReactNode }) {
  return (
    <>
      <dt className="text-text-dim">{name}</dt>
      <dd title={title} className="min-w-0 break-words text-text-secondary">{children}</dd>
    </>
  );
}
