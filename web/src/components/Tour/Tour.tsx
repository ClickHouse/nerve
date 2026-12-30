import { useEffect, useId, useMemo, useRef, type ReactNode } from 'react';
import { useLocation, useNavigate } from 'react-router-dom';
import { useIsMobile } from '../../hooks/useMediaQuery';
import { useModalSurface } from '../../hooks/useModalSurface';
import { useChatStore } from '../../stores/chatStore';
import { useTourStore } from '../../stores/tourStore';
import { Button, modalStack } from '../ui';
import { aboveAnchor, besideAnchor, type CardPlace, type Rect, type Size } from './placement';
import { navTarget, TOUR_END, TOUR_STOPS } from './stops';
import { useTourLayout } from './useTourLayout';

/** The space between an element and the edge of its highlight. */
const PAD = 3;

/**
 * The tour: six stops and an end card, each over the page that it is about.
 * The page is dimmed except for what the stop points at, and takes no input:
 * `AppShell` is inert while a tour runs. The desktop layout only.
 */
export function Tour() {
  const step = useTourStore((s) => s.step);
  const end = useTourStore((s) => s.end);
  const isMobile = useIsMobile();
  const running = step !== null;

  useEffect(() => {
    if (running && isMobile) end();
  }, [running, isMobile, end]);

  if (!running || isMobile) return null;
  return <RunningTour step={step} />;
}

function RunningTour({ step }: { step: number }) {
  const { goTo, skip, end } = useTourStore.getState();
  const { pathname } = useLocation();
  const navigate = useNavigate();
  const titleId = useId();
  const layerId = useId();
  const cardRef = useRef<HTMLDivElement>(null);

  const stop = step < TOUR_STOPS.length ? TOUR_STOPS[step] : null;
  const path = stop?.path ?? TOUR_END.path;
  const nav = stop && navTarget(stop.path);

  // The whole layer is the dialog, so a click beside the card leaves the
  // focus in it, and Escape never reaches the shortcut that stops the agent.
  const { dialogProps } = useModalSurface<HTMLDivElement>(true, stop ? skip : end);

  // The shortcuts of a page are off while a dialog is open.
  useEffect(() => {
    modalStack.push(layerId);
    return () => {
      const at = modalStack.indexOf(layerId);
      if (at !== -1) modalStack.splice(at, 1);
    };
  }, [layerId]);

  // Opens the page of the step. When the page changes after that, the person
  // left (the browser's Back button), and the tour ends.
  const arrivedAt = useRef<number | null>(null);
  useEffect(() => {
    if (pathname === path || pathname.startsWith(`${path}/`)) arrivedAt.current = step;
    else if (arrivedAt.current === step) end();
    else navigate(path);
  }, [step, path, pathname, navigate, end]);

  // The focus is lost with a button that the next card does not have.
  useEffect(() => {
    if (document.activeElement === document.body) cardRef.current?.focus();
  }, [step]);

  const targets = useMemo(
    () => (stop ? [navTarget(stop.path), ...stop.targets.map((t) => t.id)] : [TOUR_END.target]),
    [stop],
  );
  const layout = useTourLayout(targets, cardRef);
  const view = layout?.view ?? { width: 0, height: 0 };

  const highlights: Highlight[] = targets.flatMap((id) => {
    const rect = layout?.rects[id];
    const ring = id === nav || !!stop?.targets.find((t) => t.id === id)?.ring;
    return rect ? [{ id, ring, rect: pad(rect) }] : [];
  });

  let place: CardPlace | null = null;
  if (layout && layout.card.height > 0) {
    if (stop) {
      const beside = stop.beside && layout.rects[stop.beside] ? stop.beside : nav!;
      const others = highlights.filter((h) => h.id !== beside && h.id !== nav).map((h) => h.rect);
      place = besideAnchor(layout.rects[beside], others, layout.card, view);
    } else {
      place = aboveAnchor(layout.rects[TOUR_END.target], layout.card, view);
    }
  }

  const tryPrompt = async (prompt: string) => {
    end();
    await useChatStore.getState().createSession(prompt);
    const chat = useChatStore.getState().activeSession;
    if (chat) navigate(`/chat/${chat}`, { replace: true });
  };

  return (
    <div {...dialogProps} aria-labelledby={titleId} className="fixed inset-0 z-50 outline-none">
      <Veil highlights={highlights} view={view} />
      <div
        ref={cardRef}
        tabIndex={-1}
        className={`absolute outline-none max-w-[calc(100vw-2rem)] rounded-xl border border-text-faint/40 bg-surface-raised p-4 text-sm shadow-xl
          ${stop ? 'w-[290px]' : 'w-[600px]'} ${place ? '' : 'invisible'}`}
        style={{ left: place?.left ?? 0, top: place?.top ?? 0 }}
      >
        {place?.arrow != null && (
          <span
            aria-hidden="true"
            className="absolute -left-[7px] h-3 w-3 -translate-y-1/2 rotate-45 border-b border-l border-text-faint/40 bg-surface-raised"
            style={{ top: place.arrow }}
          />
        )}
        {stop ? (
          <>
            <div aria-live="polite">
              <p className="mb-1.5 text-xs text-text-dim">{stop.label} · {step + 1} of {TOUR_STOPS.length}</p>
              <CardTitle id={titleId}>{stop.title}</CardTitle>
              {stop.text.map((line, i) => <CardText key={i}>{line}</CardText>)}
            </div>
            <div aria-hidden="true" className="my-3 flex gap-1">
              {TOUR_STOPS.map(({ path: key }, i) => (
                <span key={key} className={`h-[3px] flex-1 rounded-full ${i <= step ? 'bg-accent' : 'bg-text-faint/40'}`} />
              ))}
            </div>
            <div className="flex items-center gap-2">
              <Button variant="ghost" onClick={skip} className="mr-auto px-0">Skip tutorial</Button>
              {step > 0 && <Button variant="secondary" size="md" onClick={() => goTo(step - 1)}>Back</Button>}
              <Button variant="primary" size="md" onClick={() => goTo(step + 1)}>Next</Button>
            </div>
          </>
        ) : (
          <>
            <CardTitle id={titleId}>{TOUR_END.title}</CardTitle>
            <CardText>{TOUR_END.text}</CardText>
            <ul className="my-3 flex flex-col gap-2">
              {TOUR_END.prompts.map((prompt) => (
                <li key={prompt}>
                  {/* A native button: a full-width row of wrapping text. */}
                  <button
                    type="button"
                    onClick={() => void tryPrompt(prompt)}
                    className="w-full cursor-pointer rounded-lg border border-border-subtle bg-bg px-3 py-2 text-left text-text transition-colors hover:border-accent"
                  >
                    {prompt}
                  </button>
                </li>
              ))}
            </ul>
            <div className="flex items-center justify-end gap-2">
              <Button variant="secondary" size="md" onClick={() => goTo(step - 1)}>Back</Button>
              <Button variant="primary" size="md" onClick={end}>Finish</Button>
            </div>
          </>
        )}
      </div>
    </div>
  );
}

function CardTitle({ id, children }: { id: string; children: ReactNode }) {
  return <h2 id={id} className="mb-1.5 text-base font-semibold text-text">{children}</h2>;
}

function CardText({ children }: { children: ReactNode }) {
  return <p className="mb-2 leading-normal text-text-secondary [&_b]:font-semibold [&_b]:text-text">{children}</p>;
}

interface Highlight { id: string; ring: boolean; rect: Rect }

function pad({ left, top, width, height }: Rect): Rect {
  return { left: left - PAD, top: top - PAD, width: width + 2 * PAD, height: height + 2 * PAD };
}

/** Dims the page, with a hole for each highlight. */
function Veil({ highlights, view }: { highlights: Highlight[]; view: Size }) {
  const maskId = useId();
  const box = ({ left, top, width, height }: Rect) => ({ x: left, y: top, width, height, rx: 8 });
  return (
    <svg aria-hidden="true" className="absolute inset-0 h-full w-full" width={view.width} height={view.height}>
      <mask id={maskId}>
        <rect width="100%" height="100%" fill="white" />
        {highlights.map((h) => <rect key={h.id} {...box(h.rect)} fill="black" />)}
      </mask>
      <rect width="100%" height="100%" fill="black" opacity={0.5} mask={`url(#${maskId})`} />
      {highlights.filter((h) => h.ring).map((h) => (
        <rect key={h.id} data-testid={`tour-ring-${h.id}`} {...box(h.rect)} fill="none" strokeWidth={2} className="stroke-accent" />
      ))}
    </svg>
  );
}
