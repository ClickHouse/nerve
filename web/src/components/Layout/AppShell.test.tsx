import { act, render, screen } from '@testing-library/react';
import { MemoryRouter, Route, Routes } from 'react-router-dom';
import { expect, it, vi } from 'vitest';

vi.mock('./NavRail', () => ({ NavRail: () => <nav>rail</nav> }));
vi.mock('../../api/client', async () => {
  const actual = await vi.importActual<typeof import('../../api/client')>('../../api/client');
  return { ...actual, api: { markTourSeen: vi.fn(async () => ({ seen: true })) }, setUnauthorizedHandler: vi.fn() };
});

const { useTourStore } = await import('../../stores/tourStore');
const { AppShell } = await import('./AppShell');

it('takes no input while the tour runs', () => {
  render(
    <MemoryRouter>
      <Routes><Route element={<AppShell />}><Route path="/" element={<p>page</p>} /></Route></Routes>
    </MemoryRouter>,
  );
  const inert = () => screen.getByText('page').closest('[inert]');
  expect(inert()).toBeNull();
  act(() => useTourStore.getState().start());
  expect(inert()).toContainElement(screen.getByText('rail'));
  act(() => useTourStore.getState().end());
  expect(inert()).toBeNull();
});
