import { act, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter } from 'react-router-dom';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { LibraryBrowseAnswer, LibraryResult } from '../api/client';

vi.mock('../api/client', () => ({
  api: {
    listSkills: vi.fn(),
    browseLibrary: vi.fn(),
    getLibraryItem: vi.fn(),
    addLibraryItem: vi.fn(),
    removeLibraryItem: vi.fn(),
  },
  apiErrorDetail: (e: unknown) => {
    const raw = e instanceof Error ? e.message : '';
    try {
      return JSON.parse(raw.slice(raw.indexOf(':') + 1)).detail ?? null;
    } catch {
      return null;
    }
  },
}));

const { api } = await import('../api/client');
const { useSkillsStore } = await import('../stores/skillsStore');
const { LibraryBrowserPage, SEARCH_DEBOUNCE_MS } = await import('./LibraryBrowserPage');

const listSkills = vi.mocked(api.listSkills);
const browseLibrary = vi.mocked(api.browseLibrary);
const getLibraryItem = vi.mocked(api.getLibraryItem);
const addLibraryItem = vi.mocked(api.addLibraryItem);
const removeLibraryItem = vi.mocked(api.removeLibraryItem);

const LIBRARY = {
  offered: true,
  managed_by: { name: 'Example Corp', url: 'https://console.example.com/library' },
  changes_allowed: true,
};

function result(overrides: Partial<LibraryResult>): LibraryResult {
  return {
    id: '@nerve/test-plan',
    kind: 'skill',
    name: 'Test plan',
    description: 'Write a test plan for a change.',
    tags: ['testing'],
    availability: 'available',
    version: 3,
    digest: 'sha256:' + '1'.repeat(64),
    size: 1536,
    agents: 4,
    installed_by: null,
    ...overrides,
  };
}

function answer(items: LibraryResult[], overrides: Partial<LibraryBrowseAnswer> = {}): LibraryBrowseAnswer {
  return {
    items,
    tags: [{ tag: 'testing', count: 2 }, { tag: 'code', count: 1 }],
    total: items.length,
    page: 1,
    pages: 1,
    ...overrides,
  };
}

function renderPage(entry = '/library') {
  return render(<MemoryRouter initialEntries={[entry]}><LibraryBrowserPage /></MemoryRouter>);
}

beforeEach(() => {
  vi.clearAllMocks();
  useSkillsStore.setState({ skills: [], library: null, loading: true });
  listSkills.mockResolvedValue({ skills: [], library: LIBRARY });
});

afterEach(() => {
  vi.useRealTimers();
});

describe('LibraryBrowserPage', () => {
  it('lists the results with their tags, release, use and state, with Remove for each install', async () => {
    browseLibrary.mockResolvedValue(answer([
      result({}),
      result({ id: '@nerve/deck', name: 'Deck', installed_by: 'default', agents: 1, tags: [] }),
      result({ id: '@nerve/review', name: 'Review', installed_by: 'console' }),
      result({ id: '@nerve/notes', name: 'Notes', installed_by: 'agent' }),
    ]));
    renderPage();

    const list = await screen.findByRole('list', { name: 'Results' });
    const items = within(list).getAllByRole('listitem').filter(li => li.parentElement === list);
    expect(items).toHaveLength(4);
    const plan = items[0];
    expect(within(plan).getByRole('heading', { name: 'Test plan' })).toBeInTheDocument();
    expect(within(plan).getByText('v3')).toBeInTheDocument();
    expect(within(within(plan).getByRole('list', { name: 'Tags' })).getByText('testing')).toBeInTheDocument();
    expect(within(plan).getByText('Used by 4 agents')).toBeInTheDocument();
    expect(within(plan).getByRole('button', { name: 'Add Test plan' })).toBeEnabled();
    expect(within(items[1]).getByText('Used by 1 agent')).toBeInTheDocument();
    expect(within(items[1]).getByText('Installed by default')).toBeInTheDocument();
    expect(within(items[2]).getByText('Installed from the console')).toBeInTheDocument();
    expect(within(items[3]).getByText('Added')).toBeInTheDocument();
    for (const item of items.slice(1)) {
      expect(within(item).queryByRole('button', { name: /^Add / })).not.toBeInTheDocument();
    }
    expect(within(items[1]).queryByRole('button', { name: /^Remove / })).not.toBeInTheDocument();
    expect(within(items[2]).getByRole('button', { name: 'Remove Review' })).toBeEnabled();
    expect(within(items[3]).getByRole('button', { name: 'Remove Notes' })).toBeEnabled();
    expect(screen.getByRole('status')).toHaveTextContent('4 skills');
    expect(browseLibrary).toHaveBeenCalledWith({ q: '', tags: [], page: 1 }, expect.any(AbortSignal));
  });

  it('marks the items of the organization, in the list and in the detail', async () => {
    browseLibrary.mockResolvedValue(answer([
      result({}),
      result({ id: '@org/handover-notes', name: 'Handover notes' }),
    ]));
    getLibraryItem.mockResolvedValue({
      ...result({ id: '@org/handover-notes', name: 'Handover notes' }),
      files: [{ path: 'SKILL.md', content: '# Handover\n' }],
    });
    addLibraryItem.mockResolvedValue({ id: '@org/handover-notes', installed_by: 'agent', enabled: true });
    renderPage();

    const list = await screen.findByRole('list', { name: 'Results' });
    const [platform, own] = within(list).getAllByRole('listitem').filter(li => li.parentElement === list);
    expect(within(own).getByText('Your organization')).toBeInTheDocument();
    expect(within(own).getByText('@org/handover-notes')).toBeInTheDocument();
    expect(within(platform).queryByText('Your organization')).not.toBeInTheDocument();
    await userEvent.click(within(own).getByRole('button', { name: 'Add Handover notes' }));
    expect(addLibraryItem).toHaveBeenCalledWith('@org/handover-notes');
    await userEvent.click(within(own).getByRole('button', { name: 'Handover notes' }));
    const dialog = await screen.findByRole('dialog');
    expect(await within(dialog).findByText('Your organization')).toBeInTheDocument();
    expect(getLibraryItem).toHaveBeenCalledWith('@org/handover-notes');
  });

  it('searches after the last key press only', async () => {
    browseLibrary.mockResolvedValue(answer([result({})]));
    renderPage();
    await screen.findByRole('heading', { name: 'Test plan' });
    vi.useFakeTimers({ shouldAdvanceTime: true });
    const user = userEvent.setup({ advanceTimers: vi.advanceTimersByTime });
    await user.type(screen.getByRole('searchbox', { name: 'Search the library' }), 'plan');
    expect(browseLibrary).toHaveBeenCalledTimes(1);
    await act(async () => { vi.advanceTimersByTime(SEARCH_DEBOUNCE_MS); });
    await waitFor(() => expect(browseLibrary).toHaveBeenCalledTimes(2));
    expect(browseLibrary).toHaveBeenLastCalledWith({ q: 'plan', tags: [], page: 1 }, expect.any(AbortSignal));
  });

  it('filters by tag with the counts of all results', async () => {
    browseLibrary.mockResolvedValue(answer([result({})]));
    renderPage();
    const filter = await screen.findByRole('group', { name: 'Filter by tag' });
    const testing = within(filter).getByRole('button', { name: /testing\s*2/ });
    expect(testing).toHaveAttribute('aria-pressed', 'false');
    await userEvent.click(testing);
    await waitFor(() => expect(browseLibrary).toHaveBeenLastCalledWith(
      { q: '', tags: ['testing'], page: 1 }, expect.any(AbortSignal),
    ));
    expect(within(filter).getByRole('button', { name: /testing/ })).toHaveAttribute('aria-pressed', 'true');
  });

  it('pages', async () => {
    browseLibrary.mockImplementation(async ({ page }) => answer([result({})], { page: page ?? 1, pages: 2, total: 60 }));
    renderPage();
    const pages = await screen.findByRole('navigation', { name: 'Pages' });
    expect(within(pages).getByText('Page 1 of 2')).toBeInTheDocument();
    expect(within(pages).getByRole('button', { name: 'Previous' })).toBeDisabled();
    await userEvent.click(within(pages).getByRole('button', { name: 'Next' }));
    // The page shows the results of the current query only, so the pages
    // come again with the answer of page 2.
    expect(await screen.findByText('Page 2 of 2')).toBeInTheDocument();
    const next = screen.getByRole('navigation', { name: 'Pages' });
    expect(within(next).getByRole('button', { name: 'Next' })).toBeDisabled();
  });

  it('adds an item and shows it as added', async () => {
    browseLibrary.mockResolvedValueOnce(answer([result({})]));
    browseLibrary.mockResolvedValue(answer([result({ installed_by: 'agent' })]));
    addLibraryItem.mockResolvedValue({ id: '@nerve/test-plan', installed_by: 'agent', enabled: true });
    renderPage();
    await userEvent.click(await screen.findByRole('button', { name: 'Add Test plan' }));
    expect(addLibraryItem).toHaveBeenCalledWith('@nerve/test-plan');
    expect(await screen.findByText('Added')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Add Test plan' })).not.toBeInTheDocument();
  });

  it('shows a done add on its result also when the refresh of the results fails', async () => {
    browseLibrary.mockResolvedValueOnce(answer([result({})]));
    browseLibrary.mockRejectedValue(new Error(
      '429: {"detail": {"code": "rate_limited", "message": "Too many searches. Wait a moment and try again."}}',
    ));
    addLibraryItem.mockResolvedValue({ id: '@nerve/test-plan', installed_by: 'agent', enabled: true });
    renderPage();
    await userEvent.click(await screen.findByRole('button', { name: 'Add Test plan' }));
    expect(await screen.findByRole('status')).toHaveTextContent('Too many searches.');
    const list = screen.getByRole('list', { name: 'Results' });
    expect(within(list).getByText('Added')).toBeInTheDocument();
    expect(within(list).getByRole('button', { name: 'Remove Test plan' })).toBeInTheDocument();
    expect(within(list).queryByRole('button', { name: 'Add Test plan' })).not.toBeInTheDocument();
  });

  it('goes to the last page when the results shrink below the page', async () => {
    browseLibrary.mockImplementation(async ({ page }) => (page === 2
      ? answer([], { page: 2, pages: 1, total: 50 })
      : answer([result({})], { page: page ?? 1, pages: 2, total: 51 })));
    renderPage();
    const pages = await screen.findByRole('navigation', { name: 'Pages' });
    await userEvent.click(within(pages).getByRole('button', { name: 'Next' }));
    await waitFor(() => expect(browseLibrary).toHaveBeenLastCalledWith(
      { q: '', tags: [], page: 1 }, expect.any(AbortSignal),
    ));
    expect(await screen.findByRole('heading', { name: 'Test plan' })).toBeInTheDocument();
  });

  it('shows the message of a refused add', async () => {
    browseLibrary.mockResolvedValue(answer([result({})]));
    addLibraryItem.mockRejectedValue(new Error(
      '409: {"detail": {"code": "too_many_skills", "message": "This agent has the most library skills that it can have. Remove one first."}}',
    ));
    renderPage();
    await userEvent.click(await screen.findByRole('button', { name: 'Add Test plan' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('Remove one first.');
  });

  it('cannot add on a locked instance and says why', async () => {
    listSkills.mockResolvedValue({ skills: [], library: { ...LIBRARY, changes_allowed: false } });
    browseLibrary.mockResolvedValue(answer([result({})]));
    renderPage();
    const add = await screen.findByRole('button', { name: 'Add Test plan' });
    expect(add).toBeDisabled();
    expect(add).toHaveAccessibleDescription(/This instance is locked/);
  });

  it('shows the error of the library', async () => {
    browseLibrary.mockRejectedValue(new Error(
      '429: {"detail": {"code": "rate_limited", "message": "Too many searches. Wait a moment and try again."}}',
    ));
    renderPage();
    expect(await screen.findByRole('status')).toHaveTextContent('Too many searches.');
  });

  it('removes an install from the console', async () => {
    browseLibrary.mockResolvedValueOnce(answer([result({ installed_by: 'console' })]));
    browseLibrary.mockResolvedValue(answer([result({})]));
    removeLibraryItem.mockResolvedValue({ id: '@nerve/test-plan', installed_by: null, enabled: null });
    renderPage();
    expect(await screen.findByText('Installed from the console')).toBeInTheDocument();
    await userEvent.click(screen.getByRole('button', { name: 'Remove Test plan' }));
    expect(removeLibraryItem).toHaveBeenCalledWith('@nerve/test-plan');
    expect(await screen.findByRole('button', { name: 'Add Test plan' })).toBeEnabled();
  });

  it('shows no earlier results after a failed search', async () => {
    browseLibrary.mockResolvedValueOnce(answer([result({})]));
    browseLibrary.mockRejectedValue(new Error(
      '502: {"detail": {"code": "library_unavailable", "message": "The library is not available now."}}',
    ));
    renderPage();
    const filter = await screen.findByRole('group', { name: 'Filter by tag' });
    expect(screen.getByRole('list', { name: 'Results' })).toBeInTheDocument();
    await userEvent.click(within(filter).getByRole('button', { name: /code/ }));
    expect(await screen.findByRole('status')).toHaveTextContent('The library is not available now.');
    expect(screen.queryByRole('list', { name: 'Results' })).not.toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Add Test plan' })).not.toBeInTheDocument();
  });

  it('shows the use count of the result in the detail of an item of the set', async () => {
    browseLibrary.mockResolvedValue(answer([result({ installed_by: 'default', agents: 9 })]));
    getLibraryItem.mockResolvedValue({
      ...result({ installed_by: 'default' }), agents: null,
      files: [{ path: 'SKILL.md', content: '# Test plan\n' }],
    });
    renderPage();
    await userEvent.click(await screen.findByRole('button', { name: 'Test plan' }));
    const dialog = await screen.findByRole('dialog');
    expect(await within(dialog).findByText('Used by 9 agents')).toBeInTheDocument();
  });

  it('shows a done remove in the dialog also when the reload of the detail fails', async () => {
    browseLibrary.mockResolvedValue(answer([result({ installed_by: 'agent' })]));
    getLibraryItem.mockResolvedValueOnce({
      ...result({ installed_by: 'agent' }),
      files: [{ path: 'SKILL.md', content: '# Test plan\n' }],
    });
    getLibraryItem.mockRejectedValue(new Error(
      '429: {"detail": {"code": "rate_limited", "message": "Too many searches. Wait a moment and try again."}}',
    ));
    removeLibraryItem.mockResolvedValue({ id: '@nerve/test-plan', installed_by: null, enabled: null });
    renderPage();
    await userEvent.click(await screen.findByRole('button', { name: 'Test plan' }));
    const dialog = await screen.findByRole('dialog');
    await userEvent.click(await within(dialog).findByRole('button', { name: 'Remove Test plan' }));
    expect(await within(dialog).findByRole('alert')).toHaveTextContent('Too many searches.');
    expect(within(dialog).queryByRole('button', { name: 'Remove Test plan' })).not.toBeInTheDocument();
    expect(within(dialog).getByRole('button', { name: 'Add Test plan' })).toBeEnabled();
  });

  it('shows a done add in the dialog also when the reload of the detail fails', async () => {
    browseLibrary.mockResolvedValue(answer([result({})]));
    getLibraryItem.mockResolvedValueOnce({ ...result({}), files: [{ path: 'SKILL.md', content: 'x' }] });
    getLibraryItem.mockRejectedValue(new Error('502: {"detail": {"code": "library_unavailable", "message": "The library is not available now."}}'));
    addLibraryItem.mockResolvedValue({ id: '@nerve/test-plan', installed_by: 'agent', enabled: true });
    renderPage();
    await userEvent.click(await screen.findByRole('button', { name: 'Test plan' }));
    const dialog = await screen.findByRole('dialog');
    await userEvent.click(await within(dialog).findByRole('button', { name: 'Add Test plan' }));
    expect(await within(dialog).findByText('Added')).toBeInTheDocument();
    expect(within(dialog).queryByRole('button', { name: 'Add Test plan' })).not.toBeInTheDocument();
  });

  it('says so when the agent has no library', async () => {
    listSkills.mockResolvedValue({ skills: [], library: null });
    renderPage();
    expect(await screen.findByText('This agent has no skills library.')).toBeInTheDocument();
    expect(browseLibrary).not.toHaveBeenCalled();
  });

  it('opens the detail of the item that the address names, and keeps it closed once closed', async () => {
    browseLibrary.mockResolvedValue(answer([result({})]));
    getLibraryItem.mockResolvedValue({
      ...result({ id: '@org/pr-review', name: 'PR review', agents: 2 }),
      files: [{ path: 'SKILL.md', content: '# PR review\n' }],
    });
    renderPage('/library?item=%40org%2Fpr-review');

    const dialog = await screen.findByRole('dialog');
    expect(getLibraryItem).toHaveBeenCalledWith('@org/pr-review');
    expect(await within(dialog).findByRole('textbox', { name: 'Content of SKILL.md' })).toHaveValue('# PR review\n');
    expect(within(dialog).getByText('Used by 2 agents')).toBeInTheDocument();
    // The page under it is the usual one.
    expect(await screen.findByRole('heading', { name: 'Test plan', hidden: true })).toBeInTheDocument();

    await userEvent.click(within(dialog).getByRole('button', { name: 'Close' }));
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument();
    // Another item opens as before.
    await userEvent.click(screen.getByRole('button', { name: 'Test plan' }));
    await screen.findByRole('dialog');
    expect(getLibraryItem).toHaveBeenLastCalledWith('@nerve/test-plan');
  });

  it('opens the files of an item read only, and removes an added item there', async () => {
    browseLibrary.mockResolvedValue(answer([result({ installed_by: 'agent' })]));
    const detail = {
      ...result({ installed_by: 'agent' }),
      files: [
        { path: 'SKILL.md', content: '# Test plan\n' },
        { path: 'references/steps.md', content: '# Steps\n' },
      ],
    };
    getLibraryItem.mockResolvedValue(detail);
    removeLibraryItem.mockResolvedValue({ id: '@nerve/test-plan', installed_by: null, enabled: null });
    renderPage();
    await userEvent.click(await screen.findByRole('button', { name: 'Test plan' }));
    const dialog = await screen.findByRole('dialog');
    expect(getLibraryItem).toHaveBeenCalledWith('@nerve/test-plan');
    const viewer = await within(dialog).findByRole('textbox', { name: 'Content of SKILL.md' });
    expect(viewer).toHaveAttribute('readonly');
    expect(viewer).toHaveValue('# Test plan\n');
    const files = within(dialog).getByRole('group', { name: 'Files' });
    await userEvent.click(within(files).getByRole('button', { name: 'references/steps.md' }));
    expect(within(dialog).getByRole('textbox', { name: 'Content of references/steps.md' })).toHaveValue('# Steps\n');

    await userEvent.click(within(dialog).getByRole('button', { name: 'Remove Test plan' }));
    expect(removeLibraryItem).toHaveBeenCalledWith('@nerve/test-plan');
  });

  it('shows an image as a binary file with its size, and an SVG as its source text', async () => {
    browseLibrary.mockResolvedValue(answer([result({})]));
    getLibraryItem.mockResolvedValue({
      ...result({}),
      files: [
        { path: 'SKILL.md', content: '# Test plan\n' },
        { path: 'assets/dot.png', size: 70, binary: true },
        { path: 'assets/large.png', size: 2560, binary: true },
        { path: 'assets/logo.svg', content: '<svg><script>alert(1)</script></svg>\n' },
      ],
    });
    renderPage();
    await userEvent.click(await screen.findByRole('button', { name: 'Test plan' }));
    const dialog = await screen.findByRole('dialog');
    const files = await within(dialog).findByRole('group', { name: 'Files' });

    await userEvent.click(within(files).getByRole('button', { name: 'assets/dot.png' }));
    expect(within(files).getByRole('button', { name: 'assets/dot.png' })).toHaveAttribute('aria-pressed', 'true');
    expect(within(dialog).getByText('Binary file, 70 bytes. It cannot be shown here.')).toBeInTheDocument();
    expect(within(dialog).queryByRole('textbox')).not.toBeInTheDocument();
    expect(within(dialog).queryByRole('img')).not.toBeInTheDocument();

    await userEvent.click(within(files).getByRole('button', { name: 'assets/large.png' }));
    expect(within(dialog).getByText('Binary file, 2.5 KiB. It cannot be shown here.')).toBeInTheDocument();

    await userEvent.click(within(files).getByRole('button', { name: 'assets/logo.svg' }));
    expect(within(dialog).getByRole('textbox', { name: 'Content of assets/logo.svg' }))
      .toHaveValue('<svg><script>alert(1)</script></svg>\n');
    expect(dialog.querySelector('svg script')).toBeNull();
    expect(within(dialog).queryByText(/Binary file/)).not.toBeInTheDocument();
  });
});
