import { act, fireEvent, screen, waitFor } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import sample from './testdata/chat-sample.json';

/**
 * The chat page runs in a frame without an origin: storage throws there,
 * and the policy of the frame refuses every request. The specs load the
 * entry of the page, with each module that it imports, under the same
 * rules: a module of the app that reads storage when it loads (a store, the
 * API client) or opens a socket fails the load.
 */

const STORAGE = ['localStorage', 'sessionStorage'] as const;
const kept = STORAGE.map(name => [name, Object.getOwnPropertyDescriptor(window, name)] as const);

afterEach(() => {
  for (const [name, descriptor] of kept) {
    if (descriptor) Object.defineProperty(window, name, descriptor);
  }
  vi.unstubAllGlobals();
  vi.resetModules();
  document.body.innerHTML = '';
  document.title = '';
});

function refuse(): never {
  throw new DOMException('The document is sandboxed and lacks the allow-same-origin flag.', 'SecurityError');
}

/** The storage that the page asked for, in order. */
const asked: string[] = [];

describe('the entry of the chat page', () => {
  it('loads and draws in a frame without an origin: it asks for no storage, no request, no socket', async () => {
    asked.length = 0;
    for (const name of STORAGE) {
      const get = () => {
        asked.push(name);
        return refuse();
      };
      for (const target of new Set([window, globalThis])) Object.defineProperty(target, name, { configurable: true, get });
    }
    const fetch = vi.fn(refuse);
    const socket = vi.fn(refuse);
    vi.stubGlobal('fetch', fetch);
    vi.stubGlobal('WebSocket', socket);
    vi.stubGlobal('EventSource', socket);
    vi.stubGlobal('XMLHttpRequest', socket);
    document.body.innerHTML = '<script type="application/json" id="nerve-kit-chat"></script><main id="nerve-kit-page"></main>';
    document.getElementById('nerve-kit-chat')!.textContent = JSON.stringify(sample).replaceAll('</', '<\\/');

    vi.resetModules();
    await import('./entries/chat');

    expect(await screen.findByRole('heading', { level: 1 })).toHaveTextContent('Cost report for the platform team');
    const picture = await waitFor(() => {
      const img = document.querySelector('.rich-stage img');
      if (!img) throw new Error('no picture yet');
      return img;
    });
    act(() => { fireEvent.load(picture); });
    expect(await screen.findByRole('img', { name: 'Rendered mermaid' })).toBeInTheDocument();
    expect(document.title).toBe('Cost report for the platform team');
    expect(document.getElementById('nerve-kit-page')!.querySelectorAll('.nk-chat-row')).toHaveLength(4);
    expect(asked).toEqual([]);
    expect(fetch).not.toHaveBeenCalled();
    expect(socket).not.toHaveBeenCalled();
  });
});
