import { useCallback, useEffect, useRef, useState } from 'react';
import { flushSync } from 'react-dom';
import { api } from '../../api/client';
import { useHostedStore } from '../../api/hosted';
import { useChatStore } from '../../stores/chatStore';
import { usePreviewStore } from '../../stores/previewStore';
import type { PanelTab } from '../../types/chat';
import type { PreviewBundle } from '../../types/preview';
import { matchesCombo, type ShortcutCombo } from '../../utils/keyboard';
import { Button, IconButton } from '../ui';
import { ChevronLeft, ChevronRight, CodeXml, Loader2, Lock, Play, RefreshCw, X } from '../ui/icons';
import { buildPreviewDocument, type PreviewDocument } from './document';
import { PreviewHost } from './host';
import { PublishButton } from './PublishButton';
import { agoText, fileEventNamesBundle, POLL_MS } from './live';
import { downloadSource } from './download';
import type { ContentKind, ContentMessage, HostMessage } from './messages';
import { isStale, MAX_RESTARTS, problemText } from './problems';

/**
 * The Preview tab of the side panel: the bundle of one workspace path, drawn
 * in the sandbox frame (`host.ts`) from one document that the browser makes
 * of its files (`document.ts`).
 *
 * The tab reads the description of the bundle again when a file event of
 * the chat names a file of it, and each POLL_MS while the panel is visible:
 * a file that a shell command wrote sends no event. It builds the document
 * again only when the fingerprint of the bundle changed.
 */

/** What the content page said of itself (`messages.ts`). */
interface ContentState {
  kind: ContentKind;
  slides: number | null;
  slide: number | null;
}

function Updated({ at }: { at: number }) {
  const [now, setNow] = useState(() => Date.now());
  useEffect(() => {
    const timer = setInterval(() => setNow(Date.now()), 1000);
    return () => clearInterval(timer);
  }, []);
  return <span className="text-xs text-text-dim shrink-0 tabular-nums">Updated {agoText(now - at)}</span>;
}

const NO_FULL_SCREEN = 'Present needs full screen, and this browser did not allow it.';

const KEEPS_CHANGING = 'The files change while the preview is read. The tab tries again in a moment.';

const SELECT_ALL: ShortcutCombo = { mod: true, key: 'a' };

/** The source as text. It takes focus, so that Cmd/Ctrl+A selects the source and not the page. */
function SourceView({ source }: { source: string }) {
  const onKeyDown = (event: React.KeyboardEvent<HTMLPreElement>) => {
    if (!matchesCombo(event.nativeEvent, SELECT_ALL)) return;
    event.preventDefault();
    window.getSelection()?.selectAllChildren(event.currentTarget);
  };
  return (
    <pre
      aria-label="Source"
      tabIndex={0}
      onKeyDown={onKeyDown}
      className="absolute inset-0 overflow-auto p-4 text-xs font-mono text-text-muted whitespace-pre-wrap break-words outline-none focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-accent/60"
    >
      {source}
    </pre>
  );
}

/** The sandbox frame of the preview. A new key starts a new frame. */
function PreviewFrame({ html, id, onContent, onFail, onShown, onHandOver, hostRef }: {
  html: string;
  /** The identity of the built document: a new one is handed over, also with the same text. */
  id: number;
  onContent: (message: ContentMessage) => void;
  onFail: (reason: string) => void;
  /** Called with the document that the frame was just given. */
  onShown: (id: number) => void;
  /** A document went to the frame: what the page before said counts no more. */
  onHandOver: () => void;
  hostRef: React.MutableRefObject<PreviewHost | null>;
}) {
  const place = useRef<HTMLDivElement>(null);
  const handlers = useRef({ onContent, onFail, onHandOver });
  useEffect(() => {
    handlers.current = { onContent, onFail, onHandOver };
  }, [onContent, onFail, onHandOver]);

  useEffect(() => {
    const host = new PreviewHost({
      onContent: message => handlers.current.onContent(message),
      onFail: reason => handlers.current.onFail(reason),
      onHandOver: () => handlers.current.onHandOver(),
    });
    if (place.current) host.start(place.current);
    hostRef.current = host;
    return () => {
      host.dispose();
      if (hostRef.current === host) hostRef.current = null;
    };
  }, [hostRef]);

  useEffect(() => {
    hostRef.current?.show(html);
    onShown(id);
    // The identity decides a hand-over: a rebuild with the same text is a new
    // document for the page's `ready`, and the text belongs to the identity.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [id, hostRef, onShown]);

  // The keyboard guard makes this element `position: relative` for its veil,
  // so it fills the stage by its size, not by `inset`.
  return <div ref={place} className="h-full w-full" />;
}

export function PreviewTab({ tab }: { tab: PanelTab }) {
  const path = tab.previewPath ?? '';
  const maxBytes = usePreviewStore(s => s.maxBytes);
  const fileChange = usePreviewStore(s => s.fileChange);
  const panelVisible = useChatStore(s => s.panelVisible);
  const togglePanel = useChatStore(s => s.togglePanel);
  const hosted = useHostedStore(s => s.mode === 'external');

  const [bundle, setBundle] = useState<PreviewBundle | null>(null);
  const [doc, setDoc] = useState<(PreviewDocument & { id: number }) | null>(null);
  const [problem, setProblem] = useState<string | null>(null);
  /** A build runs, or the read of a Reload. A check that finds no change is not busy. */
  const [busy, setBusy] = useState(false);
  const [showSource, setShowSource] = useState(false);
  const [frameError, setFrameError] = useState<string | null>(null);
  const [frameKey, setFrameKey] = useState(0);
  const [content, setContent] = useState<ContentState | null>(null);
  const [presenting, setPresenting] = useState(false);
  const [presentError, setPresentError] = useState<string | null>(null);
  /** A download that failed: one line, and the page stays. */
  const [downloadError, setDownloadError] = useState<string | null>(null);
  /** Counts the downloads and the hand-overs: a failure shows only for the last download of the page in the frame. */
  const downloads = useRef(0);

  const hostRef = useRef<PreviewHost | null>(null);
  /** The document of the frame, the bundle it was built from, and whether it said `ready`. */
  const displayed = useRef<{ id: number; bundle: PreviewBundle; ready: boolean } | null>(null);
  /** The identity of the document that the frame was given last. */
  const shownId = useRef<number | null>(null);
  /** Counts the built documents: each one has its own identity. */
  const builds = useRef(0);
  const stageRef = useRef<HTMLDivElement>(null);
  /** The fingerprint of the document on screen. */
  const shown = useRef<string | null>(null);
  /** The fingerprint whose build failed (too large, too slow): not built again by the poll. */
  const failed = useRef<string | null>(null);
  const running = useRef(false);
  const again = useRef<'no' | 'read' | 'build'>('no');
  const alive = useRef(true);
  const lastSlide = useRef<number | null>(null);
  const presentingRef = useRef(false);
  useEffect(() => {
    presentingRef.current = presenting;
  }, [presenting]);

  useEffect(() => {
    alive.current = true;
    return () => { alive.current = false; };
  }, []);

  /** Read the description; build the document when the fingerprint changed (or `build`). */
  const refresh = useCallback(async (build: boolean) => {
    if (running.current) {
      if (build || again.current === 'no') again.current = build ? 'build' : 'read';
      return;
    }
    running.current = true;
    try {
      let force = build;
      let restarts = 0;
      for (;;) {
        again.current = 'no';
        let attempt: string | null = null;
        try {
          const next = await api.getPreviewBundle(path);
          if (!alive.current) return;
          setBundle(next);
          // A state whose build failed (too large, too slow) is built again
          // only when it changes, or on Reload: the poll does not repeat it.
          const failedBefore = !force && next.fingerprint === failed.current;
          if (!failedBefore && (force || next.fingerprint !== shown.current)) {
            attempt = next.fingerprint;
            setBusy(true);
            const built = await buildPreviewDocument(
              next, file => api.getPreviewFile(path, file, next.fingerprint), maxBytes,
            );
            if (!alive.current) return;
            shown.current = next.fingerprint;
            failed.current = null;
            // The frame shows this document of this bundle from now on: a
            // `ready` of an earlier document does not count for it.
            builds.current += 1;
            displayed.current = { id: builds.current, bundle: next, ready: false };
            setDoc({ ...built, id: builds.current });
            setContent(null);
          }
          if (!failedBefore) setProblem(null);
        } catch (e) {
          if (!alive.current) return;
          // A file changed after the description: start again from a new one,
          // a few times. A folder that changes all the time waits for the next poll.
          if (isStale(e) && restarts < MAX_RESTARTS) {
            restarts += 1;
            again.current = 'build';
          } else {
            shown.current = null;
            failed.current = isStale(e) ? null : attempt;
            displayed.current = null;
            setDoc(null);
            // No page is shown: no deck controls of the page that was.
            setContent(null);
            setProblem(isStale(e) ? KEEPS_CHANGING : problemText(e));
          }
        }
        if (again.current === 'no') break;
        force = again.current === 'build';
        // The build is over: a check that waited for it is not busy.
        if (!force) setBusy(false);
      }
    } finally {
      running.current = false;
      if (alive.current) setBusy(false);
    }
  }, [path, maxBytes]);

  // The first read. The tab is keyed by its path, so the path never changes here.
  useEffect(() => {
    void refresh(true);
  }, [refresh]);

  // Each POLL_MS while the panel and the page are visible.
  useEffect(() => {
    if (!panelVisible) return;
    const tick = () => {
      if (document.visibilityState === 'visible') void refresh(false);
    };
    const timer = setInterval(tick, POLL_MS);
    document.addEventListener('visibilitychange', tick);
    return () => {
      clearInterval(timer);
      document.removeEventListener('visibilitychange', tick);
    };
  }, [panelVisible, refresh]);

  // A file event of the chat that names a file of the bundle.
  const bundleRef = useRef(bundle);
  useEffect(() => {
    bundleRef.current = bundle;
  }, [bundle]);
  useEffect(() => {
    if (!fileChange || !bundleRef.current) return;
    if (fileEventNamesBundle(bundleRef.current, fileChange.path)) void refresh(false);
  }, [fileChange, refresh]);

  const send = useCallback((message: HostMessage) => hostRef.current?.send(message), []);

  const onShown = useCallback((id: number) => {
    shownId.current = id;
    // A frame that was just given the document has not said `ready` for it
    // (also a new frame after Reload with the same document).
    if (displayed.current?.id === id) displayed.current.ready = false;
  }, []);

  /**
   * `download` from a table or Markdown page (`downloadSource`). A page that
   * said no `ready` gets nothing.
   */
  const download = useCallback(async () => {
    // Only for the bundle of the document in the frame, after that document
    // was given to the frame and said `ready`; never for a newer description.
    const shown = displayed.current;
    if (!shown || !shown.ready || shownId.current !== shown.id) return;
    const attempt = ++downloads.current;
    setDownloadError(null);
    try {
      await downloadSource(path, shown.bundle);
    } catch (e) {
      // A newer download, or a new document in the frame, decides the line.
      if (alive.current && downloads.current === attempt) {
        setDownloadError(`The download failed: ${problemText(e, '')}`);
      }
    }
  }, [path]);

  const onContent = useCallback((message: ContentMessage) => {
    if (message.type === 'download') {
      void download();
    } else if (message.type === 'ready') {
      // Only the page of the document in the frame says what it is.
      const shown = displayed.current;
      if (!shown || shownId.current !== shown.id) return;
      shown.ready = true;
      setContent({ kind: message.kind, slides: message.slides ?? null, slide: message.slide ?? null });
      // A new document of the same deck: back to the slide the person was on.
      const wanted = lastSlide.current;
      if (message.slides && wanted && wanted !== message.slide && wanted <= message.slides) {
        send({ type: 'slide', to: wanted });
      }
      if (presentingRef.current) send({ type: 'present', on: true });
    } else if (message.type === 'slide') {
      lastSlide.current = message.slide;
      setContent(c => (c ? { ...c, slide: message.slide, slides: message.slides } : c));
    }
    // `open` asks for a tab with another artifact: the Preview shows no other artifact.
  }, [send, download]);

  const onFail = useCallback((reason: string) => setFrameError(reason), []);

  // No deck controls and no failed download of the page before: the new page says what it is.
  const onHandOver = useCallback(() => {
    setContent(null);
    downloads.current += 1;
    setDownloadError(null);
  }, []);

  const reload = () => {
    setFrameError(null);
    setDownloadError(null);
    setFrameKey(k => k + 1);
    // Here and not in `refresh`: a Reload during a check shows at once too.
    setBusy(true);
    void refresh(true);
  };

  // Present: the frame fills the screen.
  useEffect(() => {
    const onChange = () => {
      const on = document.fullscreenElement === stageRef.current && stageRef.current !== null;
      setPresenting(on);
      send({ type: 'present', on });
    };
    document.addEventListener('fullscreenchange', onChange);
    return () => document.removeEventListener('fullscreenchange', onChange);
  }, [send]);

  // The page gets `present: on` only from `fullscreenchange`, when the
  // stage really fills the screen. Without full screen it stays as it is.
  // The browser makes only a shown element fill the screen, so the stage is
  // shown before the request. The stage gets the keyboard, not the frame:
  // a key in the frame does not get to `onStageKey`.
  const present = () => {
    const stage = stageRef.current;
    if (!stage) return;
    flushSync(() => {
      setShowSource(false);
      setPresentError(null);
    });
    if (typeof stage.requestFullscreen !== 'function') {
      setPresentError(NO_FULL_SCREEN);
      return;
    }
    stage.requestFullscreen().catch(() => setPresentError(NO_FULL_SCREEN));
    stage.focus();
  };

  const isDeck = content?.kind === 'deck' && content.slides !== null;
  const onStageKey = (event: React.KeyboardEvent) => {
    if (!isDeck || event.altKey || event.ctrlKey || event.metaKey) return;
    const to = ({
      ArrowRight: 'next', ArrowDown: 'next', PageDown: 'next', ' ': 'next',
      ArrowLeft: 'prev', ArrowUp: 'prev', PageUp: 'prev', Home: 'first', End: 'last',
    } as Record<string, 'next' | 'prev' | 'first' | 'last'>)[event.key];
    if (!to) return;
    event.preventDefault();
    send({ type: 'slide', to });
  };

  const shownPath = bundle?.path || path;
  /** No page and no problem yet: the stage says that it loads. */
  const loading = !problem && !doc && !frameError;

  return (
    <div className="flex flex-col flex-1 min-h-0">
      {/* Two rows when the tab is narrow: the path and its time keep at
          least 12rem, and the controls go to a row of their own. */}
      <div
        role="group"
        aria-label="Preview header"
        className="flex flex-wrap items-center gap-x-2 gap-y-1 px-3 py-2 border-b border-border-subtle bg-bg shrink-0"
      >
        <div className="flex items-center gap-2 min-w-0 flex-1 basis-48">
          <span className="font-mono text-xs text-text-secondary truncate min-w-0" title={shownPath}>{shownPath}</span>
          {bundle && !problem && (
            <>
              <span aria-hidden="true" className="w-1.5 h-1.5 rounded-full bg-success shrink-0" />
              <Updated at={bundle.modified} />
            </>
          )}
          {busy && !loading && <Loader2 size={12} className="motion-safe:animate-spin text-text-faint shrink-0" aria-hidden="true" />}
        </div>
        <div className="ml-auto flex flex-wrap items-center justify-end gap-1 min-w-0">
          {isDeck && (
            <div className="flex items-center gap-0.5 mr-1" role="group" aria-label="Slides">
              <IconButton label="Previous slide" size="xs" onClick={() => send({ type: 'slide', to: 'prev' })}>
                <ChevronLeft size={14} />
              </IconButton>
              <span className="text-xs tabular-nums text-text-dim" aria-live="polite">
                {content?.slide ?? '-'} / {content?.slides}
              </span>
              <IconButton label="Next slide" size="xs" onClick={() => send({ type: 'slide', to: 'next' })}>
                <ChevronRight size={14} />
              </IconButton>
            </div>
          )}
          <IconButton label="Reload the preview" size="xs" onClick={reload}>
            <RefreshCw size={14} />
          </IconButton>
          <IconButton
            label={showSource ? 'Show the preview' : 'Show the source'}
            size="xs"
            active={showSource}
            aria-pressed={showSource}
            disabled={!doc || doc.source === null}
            onClick={() => setShowSource(s => !s)}
          >
            <CodeXml size={14} />
          </IconButton>
          <Button variant="secondary" size="sm" onClick={present} disabled={!doc}>
            <Play size={12} aria-hidden="true" />
            Present
          </Button>
          <PublishButton path={path} disabled={!bundle || !!problem} />
          <IconButton label="Close the panel" size="xs" onClick={togglePanel}>
            <X size={14} />
          </IconButton>
        </div>
      </div>

      {downloadError && (
        <p role="status" className="px-3 py-1 text-xs text-error border-b border-border-subtle bg-bg shrink-0">
          {downloadError}
        </p>
      )}
      {presentError && (
        <p role="status" className="px-3 py-1 text-xs text-error border-b border-border-subtle bg-bg shrink-0">
          {presentError}
        </p>
      )}
      <div className="relative flex-1 min-h-0 bg-bg-sunken">
        {problem && (
          <div role="alert" className="absolute inset-0 flex flex-col items-center justify-center gap-3 p-6 text-center">
            <p className="text-sm text-text-muted max-w-md">{problem}</p>
            <Button variant="secondary" size="sm" onClick={reload}>Try again</Button>
          </div>
        )}
        {!problem && frameError && (
          <div role="alert" className="absolute inset-0 flex flex-col items-center justify-center gap-3 p-6 text-center">
            <p className="text-sm text-text-muted max-w-md">{frameError}</p>
            <Button variant="secondary" size="sm" onClick={reload}>Reload</Button>
          </div>
        )}
        {loading && (
          <div className="absolute inset-0 flex items-center justify-center gap-2 text-sm text-text-dim">
            <Loader2 size={14} className="motion-safe:animate-spin" aria-hidden="true" /> Loading the preview...
          </div>
        )}
        {doc && !problem && !frameError && (
          <>
            {showSource && doc.source !== null && <SourceView source={doc.source} />}
            <div
              ref={stageRef}
              hidden={showSource}
              tabIndex={-1}
              onKeyDown={onStageKey}
              className="absolute inset-0 bg-bg-sunken outline-none"
            >
              <PreviewFrame
                key={frameKey} html={doc.html} id={doc.id} onContent={onContent} onFail={onFail}
                onShown={onShown} onHandOver={onHandOver} hostRef={hostRef}
              />
            </div>
          </>
        )}
      </div>

      <div className="flex items-center gap-2 px-3 py-1.5 border-t border-border-subtle bg-bg text-xs text-text-dim shrink-0">
        <Lock size={12} aria-hidden="true" />
        {hosted
          ? 'Preview from the agent. Only the members of this agent can see it.'
          : 'Preview from the agent. It runs in a sandbox with no network access.'}
      </div>
    </div>
  );
}
