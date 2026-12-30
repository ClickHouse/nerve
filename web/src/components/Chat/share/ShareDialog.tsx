import { useEffect, useId, useRef, useState } from 'react';
import { api, apiErrorDetail } from '../../../api/client';
import type { ChatSharePreparation, ChatShareResult } from '../../../types/chatShares';
import { Button, Modal, TextField } from '../../ui';
import { Check, Copy, ExternalLink, Loader2 } from '../../ui/icons';
import { copyToClipboard } from '../../../utils/clipboard';
import { httpLink } from '../../../utils/httpLink';
import { AFTER_TEXT, BEFORE_TEXT, MAX_TITLE_CHARS } from '../../Preview/PublishButton';
import { drawSharePictures, type DrawnPictures } from './pictures';

/** Who sees a new version of a share. */
export const UPDATE_TEXT = 'Members see the new version at once. People in the tenant keep the shared version '
  + 'until someone shares the new one in the viewer.';

/** The share of an earlier share that the platform does not have any more. */
export const NEW_ARTIFACT_TEXT = 'The earlier share was unpublished or expired. This is a new link.';

/** How long the Copy link button says "Copied". */
const COPIED_MS = 1500;

type Phase =
  | { step: 'reading' }
  | { step: 'unreadable'; error: string }
  | { step: 'ready' }
  /** `current` 0: the renderers load. */
  | { step: 'drawing'; current: number; total: number }
  | { step: 'sending' }
  | { step: 'done'; result: ChatShareResult; skipped: number };

/** The sentence of a refusal: the message of the runtime, else `fallback`. */
function failureText(e: unknown, fallback: string): string {
  const message = apiErrorDetail(e)?.message;
  return typeof message === 'string' && message ? message : fallback;
}

function many(n: number, one: string, more: string): string {
  return `${n} ${n === 1 ? one : more}`;
}

/** `a`, `a and b`, `a, b and c`. */
function series(parts: string[]): string {
  return parts.length < 2 ? parts.join('') : `${parts.slice(0, -1).join(', ')} and ${parts[parts.length - 1]}`;
}

function count(value: unknown): number {
  return typeof value === 'number' && value > 0 ? value : 0;
}

/** What goes into the share. */
function inShare(counts: Partial<ChatSharePreparation['counts']> | undefined): string {
  const parts = [many(count(counts?.messages), 'message', 'messages')];
  const images = count(counts?.images);
  const pictures = count(counts?.pictures);
  const tools = count(counts?.tool_calls);
  if (images) parts.push(many(images, 'image', 'images'));
  if (pictures) parts.push(many(pictures, 'diagram or chart', 'diagrams and charts'));
  if (tools) parts.push(`${many(tools, 'tool call', 'tool calls')} (only the name and the state of each)`);
  return `In the share: ${series(parts)}.`;
}

/** What the share does not have. */
function leftOut(left: Partial<ChatSharePreparation['left_out']> | undefined): string {
  const parts = ['the input and output of tools', 'thinking', 'images inside the text'];
  const files = count(left?.files);
  const images = count(left?.images);
  const widgets = count(left?.widgets);
  if (files) parts.push(many(files, 'file (only its name shows)', 'files (only their names show)'));
  if (images) parts.push(many(images, 'image that is not available', 'images that are not available'));
  if (widgets) parts.push(many(widgets, 'widget', 'widgets'));
  return `Not in the share: ${series(parts)}.`;
}

/** The pictures that are not in the share. */
function skippedText(skipped: number): string {
  return skipped === 1
    ? '1 diagram or chart has no picture in the share. It shows as code.'
    : `${skipped} diagrams and charts have no picture in the share. They show as code.`;
}

/** Stop the pictures of `job`, and the share with them. */
function cancelDrawing(job: { abort: AbortController; cancelled: boolean } | null): void {
  if (!job) return;
  job.cancelled = true;
  job.abort.abort();
}

/**
 * The share dialog of a chat (`messageId` null) or of one answer. It asks
 * the runtime what the share holds (`POST .../shares/prepare`), and shows
 * the counts, what is left out, the names that people see, and the texts
 * that look like a credential. **Share** (or **Update share**, with an
 * earlier share) draws the diagrams and charts in this browser, then makes
 * the share (`POST .../shares`), which is a new version of the earlier
 * share when there is one. While the pictures draw, **Share without the
 * other pictures** makes the share at once with the pictures drawn so far.
 * The pattern of the Publish button of the Preview tab.
 */
export function ShareDialog({ sessionId, messageId, onClose, onShared }: {
  sessionId: string;
  messageId: number | null;
  onClose: () => void;
  /** A share of `sessionId` is complete. */
  onShared: (sessionId: string, result: ChatShareResult) => void;
}) {
  const [phase, setPhase] = useState<Phase>({ step: 'reading' });
  const [prepared, setPrepared] = useState<ChatSharePreparation | null>(null);
  const [title, setTitle] = useState('');
  const [error, setError] = useState<string | null>(null);
  const [copied, setCopied] = useState<boolean | null>(null);
  const copiedTimer = useRef<ReturnType<typeof setTimeout> | null>(null);
  /**
   * The pictures in progress. An abort stops them; `cancelled` says that
   * the person closed the dialog (no share), else the share goes on with the
   * pictures drawn so far.
   */
  const drawing = useRef<{ abort: AbortController; cancelled: boolean } | null>(null);
  const fieldId = useId();

  useEffect(() => {
    let live = true;
    api.prepareChatShare(sessionId, messageId).then(
      (answer) => {
        if (!live) return;
        setPrepared(answer);
        setTitle(answer.existing?.title ?? answer.title ?? '');
        setPhase({ step: 'ready' });
      },
      (e: unknown) => {
        if (live) setPhase({ step: 'unreadable', error: failureText(e, 'Could not read the chat. Try again.') });
      },
    );
    return () => { live = false; };
  }, [sessionId, messageId]);

  useEffect(() => () => {
    cancelDrawing(drawing.current);
    if (copiedTimer.current) clearTimeout(copiedTimer.current);
  }, []);

  const busy = phase.step === 'drawing' || phase.step === 'sending';
  const update = !!prepared?.existing;

  const close = () => {
    // The share cannot stop once the request is sent.
    if (phase.step === 'sending') return;
    cancelDrawing(drawing.current);
    onClose();
  };

  const share = async () => {
    const wanted = title.trim();
    if (!prepared || !wanted || busy) return;
    setError(null);
    const abort = new AbortController();
    const job = { abort, cancelled: false };
    drawing.current = job;
    let drawn: DrawnPictures = { pictures: [], skipped: 0 };
    const wantedPictures = Array.isArray(prepared.pictures) ? prepared.pictures : [];
    if (wantedPictures.length > 0) {
      setPhase({ step: 'drawing', current: 0, total: wantedPictures.length });
      try {
        drawn = await drawSharePictures(wantedPictures, prepared.limits, {
          signal: abort.signal,
          onProgress: (current, total) => {
            if (!abort.signal.aborted) setPhase({ step: 'drawing', current, total });
          },
        });
      } catch {
        // Without pictures, the fences show as code.
        drawn = { pictures: [], skipped: wantedPictures.length };
      }
      // Closed while the pictures were drawn: no share.
      if (job.cancelled) return;
    }
    drawing.current = null;
    setPhase({ step: 'sending' });
    try {
      const result = await api.shareChat(sessionId, { message_id: messageId, title: wanted, pictures: drawn.pictures });
      onShared(sessionId, result);
      setPhase({ step: 'done', result, skipped: drawn.skipped });
    } catch (e) {
      setError(failureText(e, 'The share did not end. Try again.'));
      setPhase({ step: 'ready' });
    }
  };

  const result = phase.step === 'done' ? phase.result : null;
  const link = result ? httpLink(result.viewer_url) : null;

  const copyLink = async () => {
    if (!link) return;
    const ok = await copyToClipboard(link);
    setCopied(ok);
    if (copiedTimer.current) clearTimeout(copiedTimer.current);
    if (ok) copiedTimer.current = setTimeout(() => setCopied(null), COPIED_MS);
  };

  const heading = result ? 'Shared' : messageId === null ? 'Share chat' : 'Share this answer';
  const names = Array.isArray(prepared?.names) ? prepared.names.filter(n => typeof n === 'string' && n) : [];
  const warnings = Array.isArray(prepared?.warnings) ? prepared.warnings.filter(w => count(w?.count) > 0) : [];

  let footer;
  if (result) {
    footer = (
      <>
        <Button variant="secondary" size="sm" onClick={close}>Close</Button>
        {link && (
          <Button variant="secondary" size="sm" onClick={() => void copyLink()}>
            {copied ? <Check size={12} aria-hidden="true" /> : <Copy size={12} aria-hidden="true" />}
            {copied ? 'Copied' : 'Copy link'}
          </Button>
        )}
        {link && (
          <a
            href={link}
            target="_blank"
            rel="noopener noreferrer"
            className="inline-flex items-center gap-1.5 px-3 py-1.5 rounded-md text-sm bg-accent text-on-accent hover:opacity-90"
          >
            <ExternalLink size={12} aria-hidden="true" /> Open
          </a>
        )}
      </>
    );
  } else if (phase.step === 'reading' || phase.step === 'unreadable') {
    footer = <Button variant="secondary" size="sm" onClick={close}>{phase.step === 'reading' ? 'Cancel' : 'Close'}</Button>;
  } else {
    footer = (
      <>
        <Button variant="secondary" size="sm" onClick={close} disabled={phase.step === 'sending'}>Cancel</Button>
        <Button variant="primary" size="sm" onClick={() => void share()} disabled={busy || !title.trim()}>
          {busy && <Loader2 size={12} className="motion-safe:animate-spin" aria-hidden="true" />}
          {busy ? 'Sharing...' : update ? 'Update share' : 'Share'}
        </Button>
      </>
    );
  }

  let body;
  if (result) {
    body = (
      <div className="p-5 space-y-2 text-sm">
        <p>{result.title} is shared as version {result.version}. {AFTER_TEXT}</p>
        {result.new_artifact && <p>{NEW_ARTIFACT_TEXT}</p>}
        {phase.step === 'done' && phase.skipped > 0 && <p>{skippedText(phase.skipped)}</p>}
        <p className="font-mono text-xs text-text-secondary break-all">{result.viewer_url}</p>
        {copied === false && (
          <p role="alert" className="text-error">Could not copy the link. Select it and copy it.</p>
        )}
      </div>
    );
  } else if (phase.step === 'reading') {
    body = (
      <p role="status" className="p-5 text-sm text-text-muted flex items-center gap-2">
        <Loader2 size={14} className="motion-safe:animate-spin" aria-hidden="true" />
        Reading the chat...
      </p>
    );
  } else if (phase.step === 'unreadable') {
    body = <p role="alert" className="p-5 text-sm text-error">{phase.error}</p>;
  } else {
    body = (
      <form
        className="p-5 space-y-3 text-sm"
        onSubmit={(event) => {
          event.preventDefault();
          void share();
        }}
      >
        <div className="space-y-1">
          <label htmlFor={fieldId} className="block text-text-muted">Title</label>
          <TextField
            id={fieldId}
            value={title}
            maxLength={MAX_TITLE_CHARS}
            onChange={(event) => setTitle(event.target.value)}
            disabled={busy}
          />
        </div>
        <p>{inShare(prepared?.counts)}</p>
        <p className="text-text-muted">{leftOut(prepared?.left_out)}</p>
        {names.length > 0 && <p>People who open the share see the names: {names.join(', ')}.</p>}
        {warnings.length > 0 && (
          <p className="text-warning">
            Some text looks like a credential ({warnings.map(w => `${w.label}: ${w.count}`).join(', ')}).
            {' '}People who open the share can read it.
          </p>
        )}
        <p className="text-text-muted">{update ? UPDATE_TEXT : BEFORE_TEXT}</p>
        {phase.step === 'drawing' && (
          <div className="flex flex-wrap items-center gap-x-3 gap-y-1">
            <p role="status" className="text-text-muted">
              {phase.current > 0 ? `Drawing diagrams ${phase.current} of ${phase.total}` : 'Loading the diagram renderer'}
            </p>
            <Button variant="secondary" size="xs" onClick={() => drawing.current?.abort.abort()}>
              Share without the other pictures
            </Button>
          </div>
        )}
        {error && <p role="alert" className="text-error">{error}</p>}
      </form>
    );
  }

  return (
    <Modal open onClose={close} title={heading} closeOnBackdrop={!busy} footer={footer}>
      {body}
    </Modal>
  );
}
