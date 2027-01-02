import { Component, Suspense, type ReactNode } from 'react';
import { Link } from 'react-router-dom';
import { Button } from '../ui';

/**
 * What stands around a page of `src/experimental/`. The code of these pages
 * is not in the main bundle. While it loads (`ready` is false), the page area
 * stays empty, and a slow load says so. When it does not load, or the page
 * fails, the rest of the app stays: the person can load the page again, or
 * turn the pages off.
 */
export function ExperimentalFrame({ ready, children }: { ready: boolean; children: ReactNode }) {
  return (
    <FailureBoundary>
      {ready ? <Suspense fallback={<Loading />}>{children}</Suspense> : <Loading />}
    </FailureBoundary>
  );
}

/** Invisible for the first half second. */
function Loading() {
  return (
    <p role="status" className="p-4 text-sm text-text-dim lg:px-6 animate-[toolbar-fade_0.12s_ease-out_0.5s_both]">
      Loading…
    </p>
  );
}

class FailureBoundary extends Component<{ children: ReactNode }, { failed: boolean }> {
  state = { failed: false };

  static getDerivedStateFromError() {
    return { failed: true };
  }

  render() {
    if (!this.state.failed) return this.props.children;
    return (
      <div role="alert" className="flex h-full flex-col items-center justify-center gap-3 px-6 text-center">
        <p className="text-lg text-text">This page could not be shown</p>
        <p className="max-w-md text-sm text-text-muted">
          Load it again. If that does not help, turn off the new pages
          in <Link to="/settings/experimental" className="text-link hover:underline">Settings</Link>.
        </p>
        <Button variant="secondary" size="sm" onClick={() => window.location.reload()}>Load again</Button>
      </div>
    );
  }
}
