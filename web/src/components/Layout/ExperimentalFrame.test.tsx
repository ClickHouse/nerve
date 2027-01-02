import { act, render, screen } from '@testing-library/react';
import { lazy } from 'react';
import { MemoryRouter } from 'react-router-dom';
import { describe, expect, it, vi } from 'vitest';
import { ExperimentalFrame } from './ExperimentalFrame';

/** A page whose code comes when the test says so. */
function pageThatLoads() {
  let arrive!: (module: { default: () => React.ReactNode }) => void;
  let fail!: (error: Error) => void;
  const Page = lazy(() => new Promise<{ default: () => React.ReactNode }>((resolve, reject) => {
    arrive = resolve;
    fail = reject;
  }));
  render(<MemoryRouter><p>the navigation</p><ExperimentalFrame ready><Page /></ExperimentalFrame></MemoryRouter>);
  return {
    arrive: () => act(async () => arrive({ default: () => <p>the page</p> })),
    fail: () => act(async () => fail(new TypeError('Failed to fetch dynamically imported module'))),
  };
}

describe('ExperimentalFrame', () => {
  it('does not start the page before its code is ready', () => {
    const Page = vi.fn(() => <p>the page</p>);
    render(<MemoryRouter><ExperimentalFrame ready={false}><Page /></ExperimentalFrame></MemoryRouter>);
    expect(screen.getByRole('status')).toHaveTextContent('Loading…');
    expect(Page).not.toHaveBeenCalled();
  });

  it('says that the page loads, then shows it', async () => {
    const page = pageThatLoads();
    expect(screen.getByRole('status')).toHaveTextContent('Loading…');
    await page.arrive();
    expect(screen.getByText('the page')).toBeInTheDocument();
    expect(screen.queryByRole('status')).toBeNull();
  });

  it('keeps the rest of the app and offers to load again when the code does not load', async () => {
    vi.spyOn(console, 'error').mockImplementation(() => {});
    const page = pageThatLoads();
    await page.fail();
    expect(screen.getByText('the navigation')).toBeInTheDocument();
    expect(screen.getByRole('alert')).toHaveTextContent('This page could not be shown');
    expect(screen.getByRole('button', { name: 'Load again' })).toBeInTheDocument();
    expect(screen.getByRole('link', { name: 'Settings' })).toHaveAttribute('href', '/settings/experimental');
  });
});
