import { beforeEach, describe, expect, it, vi } from 'vitest';

vi.mock('../api/client', async () => {
  const actual = await vi.importActual<typeof import('../api/client')>('../api/client');
  return {
    ...actual,
    api: { getTour: vi.fn(), markTourSeen: vi.fn(async () => ({ seen: true })) },
    setUnauthorizedHandler: vi.fn(),
  };
});

const { api } = await import('../api/client');
const { useAuthStore } = await import('./authStore');
const { useTourStore } = await import('./tourStore');

const tour = () => useTourStore.getState();

beforeEach(() => {
  vi.clearAllMocks();
  tour().reset();
});

describe('tourStore', () => {
  it('records the tour once: a second tour sends nothing', () => {
    tour().start();
    tour().end();
    tour().start();
    tour().skip();
    expect(api.markTourSeen).toHaveBeenCalledTimes(1);
  });

  it('keeps the tour as seen when it started before the server answered', async () => {
    let answer!: (value: { seen: boolean }) => void;
    vi.mocked(api.getTour).mockReturnValue(new Promise((resolve) => { answer = resolve; }));
    const loading = tour().load();
    tour().start();
    answer({ seen: false });
    await loading;
    expect(tour().seen).toBe(true);
  });

  it('runs the tour when the record fails', async () => {
    vi.mocked(api.markTourSeen).mockRejectedValueOnce(new Error('offline'));
    tour().start();
    await Promise.resolve();
    expect(tour()).toMatchObject({ seen: true, step: 0 });
  });

  it('belongs to the person: a sign-out forgets it and drops a late answer', async () => {
    let answer!: (value: { seen: boolean }) => void;
    vi.mocked(api.getTour).mockReturnValue(new Promise((resolve) => { answer = resolve; }));
    const loading = tour().load();
    tour().goTo(2);
    useAuthStore.getState().logout();
    expect(tour()).toMatchObject({ seen: null, step: null });
    answer({ seen: false });
    await loading;
    expect(tour().seen).toBeNull();
  });
});
