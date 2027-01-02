import { act, render, screen } from '@testing-library/react';
import { Suspense } from 'react';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { MemoryRouter } from 'react-router-dom';
import { ExperimentalFrame } from '../components/Layout/ExperimentalFrame';
import { createStaleChunkHandler } from '../staleChunkReload';
import { pageCode, usePageCode, type PageCode } from './usePageCode';

/** Page code whose imports end when the test says so, with the handler for chunks that do not load. */
function setup() {
  const imports: { arrive: () => Promise<void>; fail: () => Promise<void> }[] = [];
  const reload = vi.fn();
  const serverReachable = () => new Promise<boolean>(resolve => setTimeout(() => resolve(true), 0));
  const handle = createStaleChunkHandler({ reload, serverReachable });
  const importPage = vi.fn(() => new Promise<{ default: () => React.ReactNode }>((resolve, reject) => {
    imports.push({
      arrive: () => act(async () => resolve({ default: () => <p>the page</p> })),
      fail: () => act(async () => {
        const error = new TypeError('Failed to fetch dynamically imported module');
        // As Vite does: first the event, then the error of the import.
        const handled = handle(error);
        reject(error);
        await handled;
      }),
    });
  }));
  const code = pageCode(importPage);
  const at = (place: { wanted: boolean; open: boolean }) => <MemoryRouter><App code={code} {...place} /></MemoryRouter>;
  const { rerender } = render(at({ wanted: false, open: false }));
  return { imports, importPage, reload, go: (place: { wanted: boolean; open: boolean }) => rerender(at(place)) };
}

function App({ code, wanted, open }: { code: PageCode<object>; wanted: boolean; open: boolean }) {
  const ready = usePageCode(code, { wanted, open });
  const { Page } = code;
  if (!open) return <p>another page</p>;
  return <ExperimentalFrame ready={ready}><Suspense fallback={<p>the fallback</p>}><Page /></Suspense></ExperimentalFrame>;
}

beforeEach(() => {
  sessionStorage.clear();
  vi.spyOn(console, 'error').mockImplementation(() => {});
});

describe('the code of a page that is not in the main bundle', () => {
  it('loads only when it is wanted, once', async () => {
    const { go, importPage, imports } = setup();
    go({ wanted: false, open: true });
    expect(importPage).not.toHaveBeenCalled();

    go({ wanted: true, open: false });
    await imports[0].arrive();
    go({ wanted: true, open: true });
    expect(await screen.findByText('the page')).toBeInTheDocument();
    expect(importPage).toHaveBeenCalledOnce();
  });

  it('leaves another page alone when it does not load, and loads again when its page opens', async () => {
    const { go, importPage, imports, reload } = setup();
    go({ wanted: true, open: false });
    await imports[0].fail();
    expect(reload).not.toHaveBeenCalled();
    expect(importPage).toHaveBeenCalledOnce();

    go({ wanted: true, open: true });
    expect(importPage).toHaveBeenCalledTimes(2);
    await imports[1].arrive();
    expect(await screen.findByText('the page')).toBeInTheDocument();
    expect(reload).not.toHaveBeenCalled();
  });

  it('leaves the page alone to which the person went while it loaded', async () => {
    const { go, imports, reload } = setup();
    go({ wanted: true, open: true });
    go({ wanted: true, open: false });
    await imports[0].fail();
    expect(reload).not.toHaveBeenCalled();
    expect(screen.getByText('another page')).toBeInTheDocument();
  });

  it('reloads and says so when its page is open', async () => {
    const { go, imports, reload } = setup();
    go({ wanted: true, open: false });
    go({ wanted: true, open: true });
    expect(screen.getByRole('status')).toHaveTextContent('Loading…');
    await imports[0].fail();
    expect(reload).toHaveBeenCalledOnce();
    expect(await screen.findByRole('alert')).toHaveTextContent('This page could not be shown');
  });
});
