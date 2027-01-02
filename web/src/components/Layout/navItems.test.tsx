import { act, fireEvent, render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter, useLocation } from 'react-router-dom';
import { beforeEach, describe, expect, it, vi } from 'vitest';

vi.mock('../../api/client', () => ({
  api: {
    getUltracodeDashboardStatus: vi.fn(async () => ({ enabled: false })),
    listNotifications: vi.fn(async () => ({ notifications: [], pending_count: 0 })),
  },
  getToken: vi.fn(() => null),
  setToken: vi.fn(),
  clearToken: vi.fn(),
  setUnauthorizedHandler: vi.fn(),
}));
vi.mock('../../api/websocket', () => ({ RECONNECT_DELAY_MS: 3_000, ws: { connected: false, onConnectionChange: () => () => {} } }));

const { NavRail } = await import('./NavRail');
const { BottomNav } = await import('./BottomNav');
const { setAuthMode, useHostedStore } = await import('../../api/hosted');
const { useSetupStore } = await import('../../stores/setupStore');
const { applyViewerAgentName, resetTitle } = await import('../../stores/titleStore');
const { api } = await import('../../api/client');
const { makeState } = await import('../../test/setupFixtures');
const { NAV_ITEMS, visibleNavItems } = await import('./navItems');

/** Shows the current path, so a test can see where a click went. */
function LocationProbe() {
  return <output aria-label="Location">{useLocation().pathname}</output>;
}

/** Render a nav and let its feature flag and notification reads answer. */
async function renderNav(nav: 'rail' | 'bottom') {
  render(
    <MemoryRouter initialEntries={['/chat']}>
      {nav === 'rail' ? <NavRail /> : <BottomNav />}
      <LocationProbe />
    </MemoryRouter>,
  );
  await act(async () => {});
}

const location = () => screen.getByRole('status', { name: 'Location' });

/** Open the "More" drawer of the bottom bar, where Accounts lives. */
function openMore() {
  fireEvent.click(screen.getByRole('button', { name: 'More' }));
}

beforeEach(() => {
  useHostedStore.setState({ mode: 'local', problem: null, reentering: false });
  useSetupStore.getState().reset();
  resetTitle();
});

describe('the name at the top of the nav rail', () => {
  it('is the name of the agent', async () => {
    applyViewerAgentName('release-crew');
    await renderNav('rail');

    expect(screen.getByText('release-crew')).toBeInTheDocument();
    expect(screen.queryByText('Nerve')).not.toBeInTheDocument();
  });

  it('is Nerve when the platform names no agent', async () => {
    await renderNav('rail');

    expect(screen.getByText('Nerve')).toBeInTheDocument();
  });
});

describe('local account controls', () => {
  it('shows in the nav rail in local mode', async () => {
    await renderNav('rail');

    expect(screen.getByRole('button', { name: 'Accounts' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Logout' })).toBeInTheDocument();
  });

  it('is absent from the nav rail in hosted mode', async () => {
    setAuthMode('external');

    await renderNav('rail');

    expect(screen.queryByRole('button', { name: 'Accounts' })).not.toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Logout' })).not.toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Memory' })).toBeInTheDocument();
  });

  it('shows in the bottom bar menu in local mode', async () => {
    await renderNav('bottom');
    openMore();

    expect(screen.getByRole('button', { name: 'Accounts' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Log out' })).toBeInTheDocument();
  });

  it('is absent from the bottom bar menu in hosted mode', async () => {
    setAuthMode('external');

    await renderNav('bottom');
    openMore();

    expect(screen.queryByRole('button', { name: 'Accounts' })).not.toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Log out' })).not.toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Memory' })).toBeInTheDocument();
  });
});

describe('the Setup entry', () => {
  it('is hidden while the checklist is unknown and appears the moment it is read, with no other re-render', async () => {
    await renderNav('rail');
    expect(screen.queryByRole('button', { name: 'Setup' })).not.toBeInTheDocument();

    // Only the setup store changes; nothing else about the rail does. If the
    // filter read the store with getState() this would stay hidden.
    act(() => { useSetupStore.setState({ state: makeState() }); });

    expect(screen.getByRole('button', { name: 'Setup' })).toBeInTheDocument();
  });

  it('leaves the rail once setup is finished', async () => {
    useSetupStore.setState({ state: makeState({ finished: true, steps_left: 0 }) });
    await renderNav('rail');
    // Settings has "Run setup again" for a finished setup.
    expect(screen.queryByRole('button', { name: 'Setup' })).not.toBeInTheDocument();
  });

  it('stays in the phone menu once setup is finished', async () => {
    useSetupStore.setState({ state: makeState({ finished: true, steps_left: 0 }) });
    await renderNav('bottom');
    openMore();
    await userEvent.click(screen.getByRole('button', { name: 'Setup' }));
    expect(location()).toHaveTextContent('/setup');
  });

  it('shows in hosted mode too', async () => {
    setAuthMode('external');
    useSetupStore.setState({ state: makeState({ auth_mode: 'external' }) });
    await renderNav('rail');
    expect(screen.getByRole('button', { name: 'Setup' })).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Accounts' })).not.toBeInTheDocument();
  });

  it('lives behind More on the phone', async () => {
    useSetupStore.setState({ state: makeState() });
    await renderNav('bottom');
    // The drawer stays mounted while closed, parked and inert.
    expect(screen.getByRole('button', { name: 'Setup' }).closest('[inert]')).not.toBeNull();
    openMore();
    expect(screen.getByRole('button', { name: 'Setup' }).closest('[inert]')).toBeNull();
  });

  it('is decided by a pure filter', () => {
    const paths = (items: { path: string }[]) => items.map((i) => i.path);
    const base = { hosted: false, ultracodeEnabled: false, setupKnown: true, setupFinished: false, phone: false };
    expect(paths(visibleNavItems(NAV_ITEMS, { ...base, setupKnown: false })))
      .not.toContain('/setup');
    expect(paths(visibleNavItems(NAV_ITEMS, { ...base, hosted: true })))
      .toEqual(expect.arrayContaining(['/setup']));
    expect(paths(visibleNavItems(NAV_ITEMS, { ...base, hosted: true })))
      .not.toContain('/accounts');
    expect(paths(visibleNavItems(NAV_ITEMS, { ...base, setupFinished: true })))
      .not.toContain('/setup');
    expect(paths(visibleNavItems(NAV_ITEMS, base))).not.toContain('/inbox');
    expect(paths(visibleNavItems(NAV_ITEMS, { ...base, phone: true }))).toContain('/inbox');
  });
});

describe('the phone bottom bar', () => {
  it('holds Inbox, Chat, Tasks, Notifications and More, in this order', async () => {
    await renderNav('bottom');

    const bar = screen.getByRole('navigation', { name: 'Main' });
    expect(within(bar).getAllByRole('button').map(b => b.textContent))
      .toEqual(['Inbox', 'Chat', 'Tasks', 'Notifications', 'More']);
    await userEvent.click(within(bar).getByRole('button', { name: 'Inbox' }));
    expect(location()).toHaveTextContent('/inbox');
  });

  it('keeps Plans behind More', async () => {
    await renderNav('bottom');
    openMore();
    await userEvent.click(screen.getByRole('button', { name: 'Plans' }));
    expect(location()).toHaveTextContent('/plans');
  });

  it('keeps the pending count on Notifications', async () => {
    vi.mocked(api.listNotifications).mockResolvedValueOnce({ notifications: [], pending_count: 3 } as never);

    await renderNav('bottom');

    expect(within(screen.getByRole('navigation', { name: 'Main' })).getByRole('button', { name: /^Notifications/ }))
      .toHaveTextContent('Notifications3');
  });

  it('is not in the desktop nav rail', async () => {
    await renderNav('rail');
    expect(screen.queryByRole('button', { name: 'Inbox' })).not.toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Plans' })).toBeInTheDocument();
  });
});

describe('the Settings entry', () => {
  it('is the gear in the rail footer, whatever the setup state', async () => {
    await renderNav('rail');
    await userEvent.click(screen.getByRole('button', { name: 'Settings' }));
    expect(location()).toHaveTextContent('/settings');
  });

  it('is a row of the phone menu', async () => {
    await renderNav('bottom');
    openMore();
    await userEvent.click(screen.getByRole('button', { name: 'Settings' }));
    expect(location()).toHaveTextContent('/settings');
  });
});
