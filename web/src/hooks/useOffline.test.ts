import { act, renderHook } from '@testing-library/react';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';

const socket = vi.hoisted(() => {
  const handlers = new Set<() => void>();
  return {
    connected: false,
    onConnectionChange: (handler: () => void) => {
      handlers.add(handler);
      return () => { handlers.delete(handler); };
    },
    set(connected: boolean) {
      socket.connected = connected;
      handlers.forEach((handler) => handler());
    },
  };
});
vi.mock('../api/websocket', () => ({ ws: socket }));

const { useOffline } = await import('./useOffline');

beforeEach(() => {
  vi.useFakeTimers();
  socket.connected = true;
});
afterEach(() => vi.useRealTimers());

const wait = (ms: number) => act(() => vi.advanceTimersByTime(ms));

it('follows the socket without another render', () => {
  const { result } = renderHook(() => useOffline());
  act(() => socket.set(false));
  wait(2_000);
  expect(result.current).toBe(true);
  act(() => socket.set(true));
  expect(result.current).toBe(false);
});

it('stays quiet during a short reconnect', () => {
  const { result } = renderHook(() => useOffline());
  act(() => socket.set(false));
  wait(1_500);
  act(() => socket.set(true));
  act(() => socket.set(false));
  wait(1_500);
  expect(result.current).toBe(false);
});
