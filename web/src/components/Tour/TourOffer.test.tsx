import { act, render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter } from 'react-router-dom';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { SetupModeDetail, SetupState } from '../../api/client';

vi.mock('../../api/client', async () => {
  const actual = await vi.importActual<typeof import('../../api/client')>('../../api/client');
  return {
    ...actual,
    api: { getTour: vi.fn(), markTourSeen: vi.fn(async () => ({ seen: true })) },
    setUnauthorizedHandler: vi.fn(),
  };
});

const { api } = await import('../../api/client');
const { ApiError } = await import('../../api/hosted');
const { MOBILE_QUERY } = await import('../../hooks/useMediaQuery');
const { useSetupStore } = await import('../../stores/setupStore');
const { useTourStore } = await import('../../stores/tourStore');
const { makeState, step } = await import('../../test/setupFixtures');
const { TourOffer } = await import('./TourOffer');

const getTour = vi.mocked(api.getTour);

function setup(onboarding: SetupModeDetail['onboarding'], overrides: Partial<SetupState> = {}) {
  useSetupStore.setState({
    state: makeState({
      finished: true, steps_left: 0,
      steps: [step('mode', { status: 'done' }, { mode: 'personal', onboarding, onboarding_session_id: 'onb-1' })],
      ...overrides,
    }),
  });
}

async function renderOffer(path = '/chat') {
  const view = render(<MemoryRouter initialEntries={[path]}><TourOffer /></MemoryRouter>);
  await act(async () => {});
  return view;
}

const offer = () => screen.queryByRole('region', { name: 'Take a one-minute tour?' });

beforeEach(() => {
  vi.clearAllMocks();
  getTour.mockResolvedValue({ seen: false });
  useSetupStore.getState().reset();
  useTourStore.getState().reset();
});
afterEach(() => {
  vi.useRealTimers();
  vi.restoreAllMocks();
});

describe('TourOffer', () => {
  it.each(['done', 'skipped'] as const)('shows when the onboarding is %s', async (status) => {
    setup(status);
    await renderOffer();
    expect(offer()).toBeInTheDocument();
  });

  it.each(['pending', 'running', 'not_applicable'] as const)('asks nothing while the onboarding is %s', async (status) => {
    setup(status);
    await renderOffer();
    expect(offer()).not.toBeInTheDocument();
    expect(getTour).not.toHaveBeenCalled();
  });

  it('shows when the onboarding ends under an open page', async () => {
    setup('running');
    await renderOffer('/chat/onb-1');
    await act(async () => setup('done'));
    expect(offer()).toBeInTheDocument();
  });

  it('is not for a person who has seen the tour, nor from a server without it', async () => {
    setup('done');
    getTour.mockResolvedValue({ seen: true });
    const view = await renderOffer();
    expect(offer()).not.toBeInTheDocument();
    view.unmount();

    useTourStore.getState().reset();
    getTour.mockRejectedValue(new ApiError(404, 'Not Found'));
    await renderOffer();
    expect(offer()).not.toBeInTheDocument();
  });

  it('waits for the setup banner, a restart and the setup page', async () => {
    setup('done', { finished: false, steps_left: 2 });
    const view = await renderOffer();
    expect(offer()).not.toBeInTheDocument();
    await act(async () => useSetupStore.setState({ bannerDismissed: true }));
    expect(offer()).toBeInTheDocument();
    await act(async () => useSetupStore.setState({ reconnecting: true }));
    expect(offer()).not.toBeInTheDocument();
    view.unmount();

    setup('done');
    useSetupStore.setState({ reconnecting: false });
    await renderOffer('/setup/review');
    expect(offer()).not.toBeInTheDocument();
  });

  it('is not in the phone layout', async () => {
    const stub = window.matchMedia;
    vi.spyOn(window, 'matchMedia').mockImplementation(
      (query: string) => ({ ...stub(query), matches: query === MOBILE_QUERY }),
    );
    setup('done');
    await renderOffer();
    expect(offer()).not.toBeInTheDocument();
  });

  it('starts the tour and records it', async () => {
    setup('done');
    await renderOffer();
    await userEvent.click(screen.getByRole('button', { name: 'Start' }));
    expect(useTourStore.getState().step).toBe(0);
    expect(api.markTourSeen).toHaveBeenCalledTimes(1);
    expect(offer()).not.toBeInTheDocument();
  });

  it('goes away with a skip, and says where the tour is for a while', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    setup('done');
    await renderOffer();
    await userEvent.setup({ advanceTimers: vi.advanceTimersByTime })
      .click(screen.getByRole('button', { name: 'Skip tutorial' }));
    expect(api.markTourSeen).toHaveBeenCalledTimes(1);
    expect(offer()).not.toBeInTheDocument();
    expect(screen.getByRole('status')).toHaveTextContent('Tutorial skipped. You can take the tour later in Settings.');
    expect(screen.getByRole('link', { name: 'Settings' })).toHaveAttribute('href', '/settings');
    await act(async () => { vi.advanceTimersByTime(8000); });
    expect(screen.queryByRole('status')).not.toBeInTheDocument();
  });
});
