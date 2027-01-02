import { useEffect, useId } from 'react';
import { Link, useLocation } from 'react-router-dom';
import { useIsMobile } from '../../hooks/useMediaQuery';
import { onboardingOf, setupReminderShows, useSetupStore } from '../../stores/setupStore';
import { useTourStore } from '../../stores/tourStore';
import { Button } from '../ui';

/** How long the message after a skip stays. */
const SKIP_NOTICE_MS = 8000;

/** The place of `SetupBanner`, which never shows at the same time. */
const BOX_CLASS = 'fixed bottom-4 left-[calc(var(--nav-rail-width)+1rem)] z-40 rounded-xl border border-text-faint/40 bg-surface-raised p-4 text-sm shadow-xl w-[216px]';

/**
 * Offers the tour to a person who has not seen it on this agent, when the
 * onboarding is done or skipped. The setup banner goes first. The offer stays
 * until the person starts or skips the tour. The desktop layout only.
 */
export function TourOffer() {
  const onboarding = useSetupStore((s) => onboardingOf(s.state).status);
  const setupComesFirst = useSetupStore((s) => s.reconnecting || setupReminderShows(s));
  const seen = useTourStore((s) => s.seen);
  const running = useTourStore((s) => s.step !== null);
  const skipNotice = useTourStore((s) => s.skipNotice);
  const load = useTourStore((s) => s.load);
  const isMobile = useIsMobile();
  const { pathname } = useLocation();

  const setUp = onboarding === 'done' || onboarding === 'skipped';
  const eligible = setUp && !isMobile;
  useEffect(() => {
    if (eligible && seen === null) void load();
  }, [eligible, seen, load]);

  if (skipNotice) return <SkipNotice />;
  if (!eligible || seen !== false || running || setupComesFirst || pathname.startsWith('/setup')) return null;
  return <Offer />;
}

function Offer() {
  const { start, skip } = useTourStore.getState();
  const titleId = useId();
  return (
    <section aria-labelledby={titleId} className={BOX_CLASS}>
      <h2 id={titleId} className="mb-1.5 text-base font-semibold text-text">Take a one-minute tour?</h2>
      <p className="mb-3 leading-normal text-text-secondary">
        A quick look at chat, notifications, tasks, plans, skills and scheduled tasks.
      </p>
      <div className="flex items-center gap-2">
        <Button variant="primary" size="md" onClick={start}>Start</Button>
        <Button variant="ghost" size="md" onClick={skip}>Skip tutorial</Button>
      </div>
    </section>
  );
}

function SkipNotice() {
  const dismiss = useTourStore((s) => s.dismissSkipNotice);
  useEffect(() => {
    const timer = setTimeout(dismiss, SKIP_NOTICE_MS);
    return () => clearTimeout(timer);
  }, [dismiss]);
  return (
    <p role="status" className={`${BOX_CLASS} leading-normal text-text-secondary`}>
      Tutorial skipped. You can take the tour later in{' '}
      <Link to="/settings" onClick={dismiss} className="text-accent underline underline-offset-2">Settings</Link>.
    </p>
  );
}
