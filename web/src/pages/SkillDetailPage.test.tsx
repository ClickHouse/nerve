import { render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter, Route, Routes, useLocation } from 'react-router-dom';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import type { SkillDetail } from '../stores/skillsStore';

vi.mock('../api/client', () => ({
  api: {
    getSkill: vi.fn(),
    listSkills: vi.fn(),
    updateSkill: vi.fn(),
    deleteSkill: vi.fn(),
    toggleSkill: vi.fn(),
    pinLibraryItem: vi.fn(),
    followLibraryItem: vi.fn(),
    getLibraryOffer: vi.fn(),
    copyLibraryItem: vi.fn(),
  },
  apiErrorCode: (e: unknown) => detailOf(e)?.code ?? null,
  apiErrorDetail: (e: unknown) => detailOf(e),
  apiErrorSentence: (e: unknown) => {
    const detail: unknown = detailOf(e);
    return typeof detail === 'string' ? detail : detailOf(e)?.message ?? null;
  },
}));

/** The `detail` of an error of the form `HTTP <status>: <json body>`. */
function detailOf(e: unknown): Record<string, string> | null {
  const raw = e instanceof Error ? e.message : '';
  try {
    return JSON.parse(raw.slice(raw.indexOf(':') + 1)).detail ?? null;
  } catch {
    return null;
  }
}

// The diff renderer is not under test here: the patch of each file.
vi.mock('../components/Chat/DiffView', () => ({
  DiffView: ({ diff }: { diff: { path: string; patch: string } }) => <pre>{diff.patch}</pre>,
}));

const { api } = await import('../api/client');
const { useSkillsStore } = await import('../stores/skillsStore');
const { SkillDetailPage } = await import('./SkillDetailPage');

const getSkill = vi.mocked(api.getSkill);
const updateSkill = vi.mocked(api.updateSkill);
const toggleSkill = vi.mocked(api.toggleSkill);
const listSkills = vi.mocked(api.listSkills);
const pinLibraryItem = vi.mocked(api.pinLibraryItem);
const followLibraryItem = vi.mocked(api.followLibraryItem);
const getLibraryOffer = vi.mocked(api.getLibraryOffer);
const copyLibraryItem = vi.mocked(api.copyLibraryItem);

const OLD = 'sha256:' + 'a'.repeat(64);
const NEW = 'sha256:' + 'b'.repeat(64);
const DECK_PATH = `/skills/${encodeURIComponent('@nerve/deck')}`;
const CHANGE = { id: '@nerve/deck', installed_by: 'console' as const, enabled: true };
const LIBRARY_SKILL: Partial<SkillDetail> = {
  id: '@nerve/deck', name: 'Deck', source: 'library', version: 1, installed_by: 'console', locked: false,
  managed_by: { name: 'Example Corp', url: 'https://console.example.com/library' },
  digest: OLD, pin: null, latest: null, changes_allowed: true,
};
const PINNED = { version: 1, in_effect: true, reason: '' as const };
const LATEST = { version: 2, digest: NEW, name: 'Deck', description: 'New text.' };

const RAW = '---\nname: beta\ndescription: A test skill.\n---\n\nDo the thing.\n';

function detail(overrides: Partial<SkillDetail>): SkillDetail {
  return {
    id: 'beta',
    name: 'beta',
    description: 'A test skill.',
    version: '1.0.0',
    enabled: true,
    source: 'workspace',
    user_invocable: true,
    model_invocable: true,
    allowed_tools: null,
    total_invocations: 0,
    success_count: 0,
    avg_duration_ms: null,
    last_used: null,
    created_at: '2026-01-01T00:00:00+00:00',
    updated_at: '2026-01-01T00:00:00+00:00',
    content: 'Do the thing.',
    raw: RAW,
    has_references: false,
    has_scripts: false,
    has_assets: false,
    references: [],
    files: [],
    stats: { total_invocations: 0, success_count: 0, avg_duration_ms: null, last_used: null },
    recent_usage: [],
    ...overrides,
  };
}

function LocationProbe() {
  const location = useLocation();
  return <div data-testid="location">{location.pathname}</div>;
}

function renderPage(path = '/skills/beta') {
  return render(
    <MemoryRouter initialEntries={[path]}>
      <Routes>
        <Route path="/skills/:skillId" element={<><SkillDetailPage /><LocationProbe /></>} />
      </Routes>
    </MemoryRouter>,
  );
}

function conflict(code: string, message: string): Error {
  return new Error(`HTTP 409: ${JSON.stringify({ detail: { code, message } })}`);
}

beforeEach(() => {
  vi.clearAllMocks();
  useSkillsStore.setState({ selectedSkill: null, detailLoading: false, actionLoading: false });
});

describe('SkillDetailPage', () => {
  it('lists each file of the skill, not only the references', async () => {
    getSkill.mockResolvedValue(detail({
      references: ['guide.md'],
      files: ['assets/logo.svg', 'assets/dot.png', 'guide.md', 'references/guide.md'],
    }));
    renderPage();

    const files = await screen.findByRole('region', { name: 'Files' });
    expect(within(files).getAllByRole('listitem').map(item => item.textContent)).toEqual([
      'assets/logo.svg', 'assets/dot.png', 'guide.md', 'references/guide.md',
    ]);
    expect(screen.queryByRole('heading', { name: 'References' })).not.toBeInTheDocument();
  });

  it('shows no file list for a skill with SKILL.md only', async () => {
    getSkill.mockResolvedValue(detail({}));
    renderPage();

    expect(await screen.findByText('Metadata')).toBeInTheDocument();
    expect(screen.queryByRole('region', { name: 'Files' })).not.toBeInTheDocument();
  });

  it('shows a platform skill read only, without edit or delete controls', async () => {
    getSkill.mockResolvedValue(detail({ source: 'platform' }));
    toggleSkill.mockResolvedValue({ id: 'beta', enabled: false });
    renderPage();

    expect(await screen.findByText('Platform')).toBeInTheDocument();
    expect(screen.getByText('The platform provides this skill. You cannot change it here.'))
      .toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Delete skill' })).not.toBeInTheDocument();

    const editor = screen.getByRole('textbox');
    expect(editor).toHaveAttribute('readonly');
    await userEvent.type(editor, 'more');
    expect(editor).toHaveValue(RAW);
    expect(screen.queryByRole('button', { name: /Save/ })).not.toBeInTheDocument();

    // Enable and disable still work.
    await userEvent.click(screen.getByRole('button', { name: 'Enabled' }));
    expect(toggleSkill).toHaveBeenCalledWith('beta', false);
  });

  it('shows a skill of any source but the workspace read only', async () => {
    getSkill.mockResolvedValue(detail({ id: '@acme/gamma', name: 'gamma', source: 'acme' }));
    renderPage('/skills/%40acme%2Fgamma');

    expect(await screen.findByText('acme')).toBeInTheDocument();
    expect(getSkill).toHaveBeenCalledWith('@acme/gamma');
    expect(screen.getByText('The source "acme" provides this skill. You cannot change it here.'))
      .toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Delete skill' })).not.toBeInTheDocument();
    expect(screen.getByRole('textbox')).toHaveAttribute('readonly');
  });

  it('names the organization as the publisher of an @org library skill', async () => {
    getSkill.mockResolvedValue(detail({
      id: '@org/deck', name: 'Our deck', source: 'library', installed_by: 'console',
      managed_by: { name: 'Example Corp', url: 'https://console.example.com/library' },
    }));
    renderPage('/skills/%40org%2Fdeck');

    expect(await screen.findByText('Your organization')).toBeInTheDocument();
    expect(getSkill).toHaveBeenCalledWith('@org/deck');
    expect(screen.getByText('Your organization publishes this skill. This published version is read-only.'))
      .toBeInTheDocument();
    expect(screen.queryByText('Published by Nerve')).not.toBeInTheDocument();
  });

  it('locks the switch of a required library skill', async () => {
    getSkill.mockResolvedValue(detail({
      id: '@nerve/deck', name: 'deck', source: 'library', installed_by: 'required', locked: true,
      managed_by: { name: 'Example Corp', url: 'https://console.example.com/library' },
    }));
    renderPage('/skills/%40nerve%2Fdeck');

    expect(await screen.findByText('Published by Nerve')).toBeInTheDocument();
    expect(screen.getByText('This published version is read-only.'))
      .toBeInTheDocument();
    const enabled = screen.getByRole('button', { name: 'Enabled' });
    expect(enabled).toBeDisabled();
    expect(enabled).toHaveAccessibleDescription('Required by Example Corp');
    await userEvent.click(enabled);
    expect(toggleSkill).not.toHaveBeenCalled();
    expect(screen.getByRole('link', { name: /Managed by Example Corp/ }))
      .toHaveAttribute('href', 'https://console.example.com/library');
  });

  it('keeps the switch of a library skill that is installed by default', async () => {
    getSkill.mockResolvedValue(detail({
      id: '@nerve/deck', name: 'deck', source: 'library', installed_by: 'default', locked: false,
      managed_by: { name: 'Example Corp', url: 'https://console.example.com/library' },
    }));
    toggleSkill.mockResolvedValue({ id: '@nerve/deck', enabled: false });
    renderPage('/skills/%40nerve%2Fdeck');

    const toggle = await screen.findByRole('button', { name: 'Enabled' });
    expect(toggle).not.toHaveAttribute('aria-describedby');
    await userEvent.click(toggle);
    expect(toggleSkill).toHaveBeenCalledWith('@nerve/deck', false);
    expect(screen.queryByText('Required by Example Corp')).not.toBeInTheDocument();
  });

  it('keeps the edit and delete controls for a workspace skill', async () => {
    getSkill.mockResolvedValue(detail({ source: 'workspace' }));
    renderPage();

    expect(await screen.findByRole('button', { name: 'Delete skill' })).toBeInTheDocument();
    expect(screen.queryByText('Platform')).not.toBeInTheDocument();

    const editor = screen.getByRole('textbox');
    expect(editor).not.toHaveAttribute('readonly');
    await userEvent.type(editor, 'more');
    expect(screen.getByRole('button', { name: /Save/ })).toBeInTheDocument();
  });

  it('shows why a save was refused, and keeps the edits', async () => {
    getSkill.mockResolvedValue(detail({ source: 'workspace' }));
    listSkills.mockResolvedValue({ skills: [], library: null });
    const sentence = 'The frontmatter is not a YAML mapping: YAML reads it as a list.';
    updateSkill.mockRejectedValueOnce(new Error(`HTTP 400: ${JSON.stringify({ detail: sentence })}`));
    renderPage();

    const editor = await screen.findByRole('textbox');
    await userEvent.type(editor, 'more');
    await userEvent.click(screen.getByRole('button', { name: /Save/ }));
    expect(await screen.findByRole('alert')).toHaveTextContent(`Not saved: ${sentence}`);
    expect(editor).toHaveValue(`${RAW}more`);
    expect(screen.getByText('unsaved')).toBeInTheDocument();
    expect(getSkill).toHaveBeenCalledTimes(1);

    updateSkill.mockResolvedValueOnce({ id: 'beta', name: 'beta', updated: true });
    await userEvent.click(screen.getByRole('button', { name: /Save/ }));
    expect(updateSkill).toHaveBeenLastCalledWith('beta', `${RAW}more`);
    await waitFor(() => expect(screen.queryByRole('alert')).not.toBeInTheDocument());
  });
});

describe('SkillDetailPage library version', () => {
  beforeEach(() => {
    listSkills.mockResolvedValue({ skills: [], library: null });
  });

  it('pins the version that the page shows', async () => {
    getSkill.mockResolvedValueOnce(detail(LIBRARY_SKILL));
    getSkill.mockResolvedValue(detail({ ...LIBRARY_SKILL, pin: PINNED }));
    pinLibraryItem.mockResolvedValue(CHANGE);
    renderPage(DECK_PATH);
    const panel = await screen.findByRole('region', { name: 'Library version' });
    expect(within(panel).getByText(/Follows updates/)).toBeInTheDocument();
    await userEvent.click(within(panel).getByRole('button', { name: 'Pin this version' }));
    expect(pinLibraryItem).toHaveBeenCalledWith('@nerve/deck', 1, OLD);
    expect(await within(panel).findByText(/Pinned to version 1\./)).toBeInTheDocument();
    expect(screen.getByText('Pinned')).toBeInTheDocument();
  });

  it('shows the changes of a newer version, and updates to it', async () => {
    getSkill.mockResolvedValueOnce(detail({ ...LIBRARY_SKILL, pin: PINNED, latest: LATEST }));
    getSkill.mockResolvedValue(detail({
      ...LIBRARY_SKILL, version: 2, digest: NEW, pin: { ...PINNED, version: 2 },
    }));
    getLibraryOffer.mockResolvedValue({
      id: '@nerve/deck',
      served: { version: 1, digest: OLD, name: 'Deck', description: 'Old text.' },
      latest: LATEST,
      files: [
        { path: 'SKILL.md', short_path: 'SKILL.md', status: 'modified', binary: false, stats: { additions: 1, deletions: 1 }, hunks: [], patch: '-Old body.\n+New body.', truncated: false },
        { path: 'references/a.md', short_path: 'references/a.md', status: 'unchanged', binary: false, stats: { additions: 0, deletions: 0 }, hunks: [], patch: '', truncated: false },
      ],
    });
    pinLibraryItem.mockResolvedValue(CHANGE);
    renderPage(DECK_PATH);
    const panel = await screen.findByRole('region', { name: 'Library version' });
    expect(within(panel).getByText('Version 2 is available.')).toBeInTheDocument();
    await userEvent.click(within(panel).getByRole('button', { name: 'Show changes' }));
    const dialog = await screen.findByRole('dialog', { name: 'Changes in version 2' });
    expect(within(dialog).getByText('Old text.')).toBeInTheDocument();
    expect(within(dialog).getByText('New text.')).toBeInTheDocument();
    const skillFile = within(dialog).getByRole('region', { name: 'Changes in SKILL.md' });
    expect(await within(skillFile).findByText(/\+New body\./)).toBeInTheDocument();
    expect(within(dialog).queryByRole('region', { name: 'Changes in references/a.md' })).not.toBeInTheDocument();
    expect(within(dialog).getByText('1 other file did not change.')).toBeInTheDocument();
    await userEvent.click(within(dialog).getByRole('button', { name: 'Update to 2' }));
    expect(pinLibraryItem).toHaveBeenCalledWith('@nerve/deck', 2, NEW);
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument());
    expect(await within(panel).findByText(/Pinned to version 2\./)).toBeInTheDocument();
  });

  it('shows release_changed and loads the skill again', async () => {
    getSkill.mockResolvedValueOnce(detail({ ...LIBRARY_SKILL, pin: PINNED, latest: LATEST }));
    getSkill.mockResolvedValue(detail({
      ...LIBRARY_SKILL, pin: PINNED, latest: { ...LATEST, version: 3, digest: 'sha256:' + 'c'.repeat(64) },
    }));
    pinLibraryItem.mockRejectedValue(conflict('release_changed', 'The library has another version of this skill now.'));
    renderPage(DECK_PATH);
    const panel = await screen.findByRole('region', { name: 'Library version' });
    await userEvent.click(within(panel).getByRole('button', { name: 'Update to 2' }));
    expect(await within(panel).findByRole('alert')).toHaveTextContent('The library has another version of this skill now.');
    expect(await within(panel).findByText('Version 3 is available.')).toBeInTheDocument();
  });

  it('closes the changes dialog when the library has another release, and shows it', async () => {
    const newer = { ...LATEST, version: 3, digest: 'sha256:' + 'c'.repeat(64) };
    getSkill.mockResolvedValueOnce(detail({ ...LIBRARY_SKILL, pin: PINNED, latest: LATEST }));
    getSkill.mockResolvedValue(detail({ ...LIBRARY_SKILL, pin: PINNED, latest: newer }));
    getLibraryOffer.mockResolvedValue({
      id: '@nerve/deck',
      served: { version: 1, digest: OLD, name: 'Deck', description: 'Old text.' },
      latest: LATEST,
      files: [],
    });
    pinLibraryItem.mockRejectedValue(conflict('release_changed', 'The library has another version of this skill now.'));
    renderPage(DECK_PATH);
    const panel = await screen.findByRole('region', { name: 'Library version' });
    await userEvent.click(within(panel).getByRole('button', { name: 'Show changes' }));
    const dialog = await screen.findByRole('dialog', { name: 'Changes in version 2' });
    await userEvent.click(within(dialog).getByRole('button', { name: 'Update to 2' }));
    expect(pinLibraryItem).toHaveBeenCalledTimes(1);
    await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument());
    expect(await within(panel).findByRole('alert')).toHaveTextContent('another version');
    expect(await within(panel).findByText('Version 3 is available.')).toBeInTheDocument();
    expect(within(panel).getByRole('button', { name: 'Update to 3' })).toBeInTheDocument();
  });

  it('follows updates', async () => {
    getSkill.mockResolvedValueOnce(detail({ ...LIBRARY_SKILL, pin: PINNED }));
    getSkill.mockResolvedValue(detail(LIBRARY_SKILL));
    followLibraryItem.mockResolvedValue(CHANGE);
    renderPage(DECK_PATH);
    const panel = await screen.findByRole('region', { name: 'Library version' });
    await userEvent.click(within(panel).getByRole('button', { name: 'Follow updates' }));
    expect(followLibraryItem).toHaveBeenCalledWith('@nerve/deck');
    expect(await within(panel).findByRole('button', { name: 'Pin this version' })).toBeInTheDocument();
  });

  it('says why a pin is not in effect, with Follow and Update', async () => {
    getSkill.mockResolvedValue(detail({
      ...LIBRARY_SKILL, version: 2, digest: NEW,
      pin: { version: 1, in_effect: false, reason: 'withdrawn' },
    }));
    pinLibraryItem.mockResolvedValue(CHANGE);
    renderPage(DECK_PATH);
    const panel = await screen.findByRole('region', { name: 'Library version' });
    expect(within(panel).getByText(
      'Pin not in effect: the library withdrew version 1. This agent has version 2.',
    )).toBeInTheDocument();
    expect(screen.queryByText('Pinned')).not.toBeInTheDocument();
    expect(within(panel).getByRole('button', { name: 'Follow updates' })).toBeInTheDocument();
    await userEvent.click(within(panel).getByRole('button', { name: 'Update pin to 2' }));
    expect(pinLibraryItem).toHaveBeenCalledWith('@nerve/deck', 2, NEW);
  });

  it('offers only Follow for the pin of a required skill', async () => {
    getSkill.mockResolvedValue(detail({
      ...LIBRARY_SKILL, installed_by: 'required', locked: true,
      pin: { version: 1, in_effect: false, reason: 'required' },
    }));
    renderPage(DECK_PATH);
    const panel = await screen.findByRole('region', { name: 'Library version' });
    expect(within(panel).getByText(
      'Pin not in effect: Example Corp requires this skill. It has the current version.',
    )).toBeInTheDocument();
    expect(within(panel).getAllByRole('button').map(b => b.textContent)).toEqual(['Follow updates']);
  });

  it('has no version panel for a required skill without a pin', async () => {
    getSkill.mockResolvedValue(detail({ ...LIBRARY_SKILL, installed_by: 'required', locked: true }));
    renderPage(DECK_PATH);
    await screen.findByText('Required by Example Corp');
    expect(screen.queryByRole('region', { name: 'Library version' })).not.toBeInTheDocument();
  });

  it('has no version panel on a locked instance', async () => {
    getSkill.mockResolvedValue(detail({ ...LIBRARY_SKILL, pin: PINNED, changes_allowed: false }));
    renderPage(DECK_PATH);
    await screen.findByText('Pinned');
    expect(screen.queryByRole('region', { name: 'Library version' })).not.toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Make own copy' })).not.toBeInTheDocument();
  });

  it('makes an own copy and opens it', async () => {
    getSkill.mockResolvedValue(detail(LIBRARY_SKILL));
    copyLibraryItem.mockResolvedValue({ ...CHANGE, enabled: false, copy_id: 'deck' });
    renderPage(DECK_PATH);
    const panel = await screen.findByRole('region', { name: 'Library version' });
    await userEvent.click(within(panel).getByRole('button', { name: 'Make own copy' }));
    const dialog = await screen.findByRole('dialog', { name: 'Make own copy' });
    expect(within(dialog).getByText('skills/deck/')).toBeInTheDocument();
    expect(within(dialog).getByText('Then Nerve turns the library skill off on this agent.')).toBeInTheDocument();
    expect(within(dialog).getByText(/You can remove the library skill/)).toBeInTheDocument();
    await userEvent.click(within(dialog).getByRole('button', { name: 'Make copy' }));
    expect(copyLibraryItem).toHaveBeenCalledWith('@nerve/deck', 1, OLD);
    await waitFor(() => expect(screen.getByTestId('location')).toHaveTextContent(/^\/skills\/deck$/));
  });

  it('says nothing about Remove for a skill that is installed by default', async () => {
    getSkill.mockResolvedValue(detail({ ...LIBRARY_SKILL, installed_by: 'default' }));
    renderPage(DECK_PATH);
    await userEvent.click(await screen.findByRole('button', { name: 'Make own copy' }));
    const dialog = await screen.findByRole('dialog', { name: 'Make own copy' });
    expect(within(dialog).queryByText(/You can remove the library skill/)).not.toBeInTheDocument();
  });

  it('loads the skill again when the copy finds another release', async () => {
    getSkill.mockResolvedValueOnce(detail(LIBRARY_SKILL));
    getSkill.mockResolvedValue(detail({ ...LIBRARY_SKILL, version: 2, digest: NEW }));
    copyLibraryItem.mockRejectedValue(conflict('release_changed', 'The library has another version of this skill now.'));
    renderPage(DECK_PATH);
    await userEvent.click(await screen.findByRole('button', { name: 'Make own copy' }));
    const dialog = await screen.findByRole('dialog', { name: 'Make own copy' });
    await userEvent.click(within(dialog).getByRole('button', { name: 'Make copy' }));
    expect(await within(dialog).findByRole('alert')).toHaveTextContent('another version');
    expect(await within(dialog).findByText(/the files of version\s+2\./)).toBeInTheDocument();
  });

  it('shows the message of a refused copy', async () => {
    getSkill.mockResolvedValue(detail(LIBRARY_SKILL));
    copyLibraryItem.mockRejectedValue(conflict('skill_exists', 'This agent has a skill deck already. Nerve does not change it.'));
    renderPage(DECK_PATH);
    await userEvent.click(await screen.findByRole('button', { name: 'Make own copy' }));
    const dialog = await screen.findByRole('dialog', { name: 'Make own copy' });
    await userEvent.click(within(dialog).getByRole('button', { name: 'Make copy' }));
    expect(await within(dialog).findByRole('alert')).toHaveTextContent('This agent has a skill deck already.');
  });

  it('shows that the skill is not found when its reload after a follow gives 404', async () => {
    const { ApiError } = await import('../api/hosted');
    getSkill.mockResolvedValueOnce(detail({ ...LIBRARY_SKILL, pin: PINNED }));
    getSkill.mockRejectedValue(new ApiError(404, '{"detail": "Skill not found"}'));
    followLibraryItem.mockResolvedValue({ ...CHANGE, installed_by: null, enabled: null });
    renderPage(DECK_PATH);
    await userEvent.click(await screen.findByRole('button', { name: 'Follow updates' }));
    expect(await screen.findByText('Skill not found')).toBeInTheDocument();
  });
});
