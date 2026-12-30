import { act, fireEvent, render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter, useLocation, useNavigate } from 'react-router-dom';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

vi.mock('../../api/client', async () => {
  const actual = await vi.importActual<typeof import('../../api/client')>('../../api/client');
  return { ...actual, api: { markTourSeen: vi.fn(async () => ({ seen: true })) }, setUnauthorizedHandler: vi.fn() };
});
const createSession = vi.fn(async () => { chat.activeSession = 'new-chat'; });
const chat = { activeSession: 'chat-1', createSession };
vi.mock('../../stores/chatStore', () => ({ useChatStore: { getState: () => chat } }));

const { MOBILE_QUERY } = await import('../../hooks/useMediaQuery');
const { useTourStore } = await import('../../stores/tourStore');
const { isModalOpen } = await import('../ui');
const { TOUR_END, TOUR_STOPS, navTarget } = await import('./stops');
const { Tour } = await import('./Tour');

function Page() {
  const navigate = useNavigate();
  return (
    <>
      <output aria-label="Location">{useLocation().pathname}</output>
      <button type="button" onClick={() => navigate(-1)}>Browser back</button>
    </>
  );
}

function renderTour(path = '/chat/chat-1', step = 0) {
  useTourStore.setState({ seen: true, step });
  return render(<MemoryRouter initialEntries={[path]}><Page /><Tour /></MemoryRouter>);
}

const location = () => screen.getByRole('status', { name: 'Location' }).textContent;
const click = (name: string | RegExp) => userEvent.click(screen.getByRole('button', { name }));

beforeEach(() => {
  chat.activeSession = 'chat-1';
  createSession.mockClear();
  useTourStore.getState().reset();
  // jsdom has no layout: a card without a height stays hidden.
  vi.spyOn(HTMLElement.prototype, 'offsetHeight', 'get').mockReturnValue(200);
  vi.spyOn(HTMLElement.prototype, 'offsetWidth', 'get').mockReturnValue(290);
});
afterEach(() => vi.restoreAllMocks());

const shown = (title: string) => screen.findByRole('heading', { name: title });

describe('Tour', () => {
  it('goes through each page and back', async () => {
    renderTour();
    for (const [i, stop] of TOUR_STOPS.entries()) {
      expect(await shown(stop.title)).toBeVisible();
      expect(screen.getByText(`${stop.label} · ${i + 1} of ${TOUR_STOPS.length}`)).toBeInTheDocument();
      expect(location()).toBe(i === 0 ? '/chat/chat-1' : stop.path);
      expect(screen.queryByRole('button', { name: 'Back' }) === null).toBe(i === 0);
      await click('Next');
    }
    expect(await shown(TOUR_END.title)).toBeVisible();
    expect(location()).toBe('/chat');
    await click('Back');
    expect(location()).toBe('/cron');
    await click('Next');
    await click('Finish');
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
    expect(useTourStore.getState().skipNotice).toBe(false);
  });

  it.each(TOUR_STOPS.map((stop, i) => [stop.label, i] as const))('can be skipped at %s', async (_, step) => {
    renderTour(TOUR_STOPS[step].path, step);
    await shown(TOUR_STOPS[step].title);
    await click('Skip tutorial');
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
    expect(useTourStore.getState()).toMatchObject({ step: null, skipNotice: true });
  });

  it('keeps Escape from the shortcut that stops the agent, also after a click beside the card', async () => {
    const stopAgent = vi.fn();
    document.addEventListener('keydown', stopAgent);
    renderTour();
    await shown(TOUR_STOPS[0].title);
    await userEvent.click(screen.getByRole('dialog'));
    await userEvent.keyboard('{Escape}');
    document.removeEventListener('keydown', stopAgent);
    expect(stopAgent).not.toHaveBeenCalled();
    expect(useTourStore.getState()).toMatchObject({ step: null, skipNotice: true });
  });

  it('keeps the focus when the pressed button is not on the next card', async () => {
    renderTour('/notifications', 1);
    await shown(TOUR_STOPS[1].title);
    await click('Back');
    expect(screen.getByRole('dialog')).toContainElement(document.activeElement as HTMLElement);
    act(() => useTourStore.getState().goTo(TOUR_STOPS.length - 1));
    await click('Next');
    expect(screen.getByRole('dialog')).toContainElement(document.activeElement as HTMLElement);
  });

  it('counts as an open dialog, so the shortcuts of the page are off', () => {
    const view = renderTour();
    expect(isModalOpen()).toBe(true);
    view.unmount();
    expect(isModalOpen()).toBe(false);
  });

  it('ends when the person leaves the page with the browser', async () => {
    renderTour();
    await shown(TOUR_STOPS[0].title);
    await click('Next');
    expect(location()).toBe('/notifications');
    fireEvent.click(screen.getByText('Browser back'));
    expect(location()).toBe('/chat/chat-1');
    expect(useTourStore.getState()).toMatchObject({ step: null, skipNotice: false });
  });

  it('ends in the phone layout', () => {
    const stub = window.matchMedia;
    vi.spyOn(window, 'matchMedia').mockImplementation(
      (query: string) => ({ ...stub(query), matches: query === MOBILE_QUERY }),
    );
    renderTour();
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
    expect(useTourStore.getState().step).toBeNull();
  });

  it('highlights what is on the page, and shows the card without it', async () => {
    renderTour('/plans', 3);
    expect(await shown(TOUR_STOPS[3].title)).toBeVisible();
    expect(screen.queryByTestId('tour-ring-plan')).not.toBeInTheDocument();

    // The page loads its list after the stop opens.
    const plan = document.createElement('div');
    plan.dataset.tour = 'plan';
    plan.getBoundingClientRect = () => new DOMRect(300, 80, 600, 90);
    plan.scrollIntoView = vi.fn();
    document.body.append(plan);
    const ring = await screen.findByTestId('tour-ring-plan');
    expect(ring).toHaveAttribute('x', '297');
    expect(plan.scrollIntoView).toHaveBeenCalledTimes(1);
    plan.remove();
    await waitFor(() => expect(screen.queryByTestId('tour-ring-plan')).not.toBeInTheDocument());
  });

  it('stands beside its nav entry in the first paint of a stop', () => {
    vi.spyOn(window, 'requestAnimationFrame').mockReturnValue(0);
    const entry = document.createElement('a');
    entry.dataset.tour = navTarget('/notifications');
    entry.getBoundingClientRect = () => new DOMRect(8, 88, 40, 40);
    entry.scrollIntoView = vi.fn();
    document.body.append(entry);
    renderTour();
    act(() => useTourStore.getState().goTo(1));
    expect(screen.getByTestId(`tour-ring-${navTarget('/notifications')}`)).toHaveAttribute('y', '85');
    entry.remove();
  });

  it('puts an example in the message box of a new chat, and opens the chat', async () => {
    renderTour('/chat', TOUR_STOPS.length);
    await shown(TOUR_END.title);
    await click(TOUR_END.prompts[1]);
    expect(createSession).toHaveBeenCalledExactlyOnceWith(TOUR_END.prompts[1]);
    expect(location()).toBe('/chat/new-chat');
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
  });
});
