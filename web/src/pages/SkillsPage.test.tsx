import { render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter, Route, Routes, useLocation } from 'react-router-dom';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import type { Skill } from '../stores/skillsStore';

vi.mock('../api/client', () => ({
  api: {
    listSkills: vi.fn(),
    toggleSkill: vi.fn(),
    syncSkills: vi.fn(),
    createSkill: vi.fn(),
    removeLibraryItem: vi.fn(),
    pinLibraryItem: vi.fn(),
    followLibraryItem: vi.fn(),
  },
  apiErrorCode: (e: unknown) => {
    const raw = e instanceof Error ? e.message : '';
    try {
      return JSON.parse(raw.slice(raw.indexOf(':') + 1)).detail?.code ?? null;
    } catch {
      return null;
    }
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
const { SkillsPage } = await import('./SkillsPage');

const listSkills = vi.mocked(api.listSkills);
const toggleSkill = vi.mocked(api.toggleSkill);
const removeLibraryItem = vi.mocked(api.removeLibraryItem);
const pinLibraryItem = vi.mocked(api.pinLibraryItem);
const followLibraryItem = vi.mocked(api.followLibraryItem);

const CONSOLE_URL = 'https://console.example.com/tenants/6b0c1d2e-3f40-4a51-8b62-7c83d94ea5f1/library';
const LIBRARY: Partial<Skill> = {
  installed_by: 'default',
  locked: false,
  managed_by: { name: 'Example Corp', url: CONSOLE_URL },
};

function skill(overrides: Partial<Skill>): Skill {
  return {
    id: 'alpha',
    name: 'alpha',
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
    ...overrides,
  };
}

const LIBRARY_STATE = {
  offered: true,
  managed_by: { name: 'Example Corp', url: CONSOLE_URL },
  changes_allowed: true,
  suspended: [],
};

function LocationProbe() {
  const location = useLocation();
  return <div data-testid="location">{location.pathname}</div>;
}

beforeEach(() => {
  vi.clearAllMocks();
  useSkillsStore.setState({ skills: [], library: null, loading: true, showCreateDialog: false });
});

describe('SkillsPage library', () => {
  it('shows Browse library only when the gateway offers a library', async () => {
    listSkills.mockResolvedValue({ skills: [skill({})], library: LIBRARY_STATE });
    render(
      <MemoryRouter initialEntries={['/skills']}>
        <Routes><Route path="*" element={<><SkillsPage /><LocationProbe /></>} /></Routes>
      </MemoryRouter>,
    );
    await userEvent.click(await screen.findByRole('button', { name: 'Browse library' }));
    expect(screen.getByTestId('location')).toHaveTextContent(/^\/library$/);
  });

  it('has no Browse library without a library', async () => {
    listSkills.mockResolvedValue({ skills: [skill({})], library: null });
    render(<MemoryRouter><SkillsPage /></MemoryRouter>);
    await screen.findByRole('heading', { name: 'alpha' });
    expect(screen.queryByRole('button', { name: 'Browse library' })).not.toBeInTheDocument();
  });

  it('says how each library skill got on the agent, with Remove for each install', async () => {
    listSkills.mockResolvedValue({
      skills: [
        skill({ id: '@nerve/a', name: 'Alpha', source: 'library', ...LIBRARY, installed_by: 'default' }),
        skill({ id: '@nerve/b', name: 'Beta', source: 'library', ...LIBRARY, installed_by: 'console' }),
        skill({ id: '@nerve/c', name: 'Gamma', source: 'library', ...LIBRARY, installed_by: 'agent' }),
        skill({ id: '@nerve/r', name: 'Rho', source: 'library', ...LIBRARY, installed_by: 'required', locked: true }),
      ],
      library: LIBRARY_STATE,
    });
    render(<MemoryRouter><SkillsPage /></MemoryRouter>);
    // The heading's row, then the block with the notes of the card.
    const card = async (name: string) => (await screen.findByRole('heading', { name })).parentElement!.parentElement!;
    const alpha = await card('Alpha');
    expect(within(alpha).getByText('Installed by default')).toBeInTheDocument();
    expect(within(alpha).queryByRole('button', { name: /Remove/ })).not.toBeInTheDocument();
    const beta = await card('Beta');
    expect(within(beta).getByText('Installed from the console')).toBeInTheDocument();
    expect(within(beta).getByRole('link', { name: /Managed by Example Corp/ })).toHaveAttribute('href', CONSOLE_URL);
    expect(within(beta).getByRole('button', { name: 'Remove Beta from this agent' })).toBeInTheDocument();
    const gamma = await card('Gamma');
    expect(within(gamma).getByText('Added on this agent')).toBeInTheDocument();
    expect(within(gamma).getByRole('button', { name: 'Remove Gamma from this agent' })).toBeInTheDocument();
    const rho = await card('Rho');
    expect(within(rho).getByText('Required by Example Corp')).toBeInTheDocument();
    expect(within(rho).queryByRole('button', { name: /Remove/ })).not.toBeInTheDocument();
  });

  it('removes an install from the console', async () => {
    listSkills.mockResolvedValueOnce({
      skills: [skill({ id: '@nerve/b', name: 'Beta', source: 'library', ...LIBRARY, installed_by: 'console' })],
      library: LIBRARY_STATE,
    });
    listSkills.mockResolvedValue({ skills: [], library: LIBRARY_STATE });
    removeLibraryItem.mockResolvedValue({ id: '@nerve/b', installed_by: null, enabled: null });
    render(<MemoryRouter><SkillsPage /></MemoryRouter>);
    await userEvent.click(await screen.findByRole('button', { name: 'Remove Beta from this agent' }));
    expect(removeLibraryItem).toHaveBeenCalledWith('@nerve/b');
    expect(await screen.findByText('No skills yet')).toBeInTheDocument();
  });

  it('shows the message of a refused remove', async () => {
    listSkills.mockResolvedValue({
      skills: [skill({ id: '@nerve/c', name: 'Gamma', source: 'library', ...LIBRARY, installed_by: 'agent' })],
      library: LIBRARY_STATE,
    });
    removeLibraryItem.mockRejectedValue(new Error('403: {"detail": {"code": "not_allowed", "message": "The organization does not let you change the skills of this agent."}}'));
    render(<MemoryRouter><SkillsPage /></MemoryRouter>);
    await userEvent.click(await screen.findByRole('button', { name: 'Remove Gamma from this agent' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('The organization does not let you change the skills of this agent.');
    expect(screen.getByRole('heading', { name: 'Gamma' })).toBeInTheDocument();
  });

  it('has no Remove on a locked instance', async () => {
    listSkills.mockResolvedValue({
      skills: [
        skill({ id: '@nerve/b', name: 'Beta', source: 'library', ...LIBRARY, installed_by: 'console' }),
        skill({ id: '@nerve/c', name: 'Gamma', source: 'library', ...LIBRARY, installed_by: 'agent' }),
      ],
      library: { ...LIBRARY_STATE, changes_allowed: false },
    });
    render(<MemoryRouter><SkillsPage /></MemoryRouter>);
    expect(await screen.findByText('Added on this agent')).toBeInTheDocument();
    expect(screen.getByText('Installed from the console')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /Remove/ })).not.toBeInTheDocument();
  });

  it('shows a skill whose files failed as failed, with no switch and no link', async () => {
    listSkills.mockResolvedValue({
      skills: [skill({ id: '@nerve/a', name: 'Alpha', source: 'library', ...LIBRARY, failed: true })],
      library: LIBRARY_STATE,
    });
    render(<MemoryRouter><SkillsPage /></MemoryRouter>);
    expect(await screen.findByText('Failed')).toBeInTheDocument();
    expect(screen.getByText('Published by Nerve')).toBeInTheDocument();
    expect(screen.getByText(/could not get the files of this skill/)).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Enable Alpha' })).not.toBeInTheDocument();
  });

  it('shows the organization badge on a failed skill of the organization', async () => {
    listSkills.mockResolvedValue({
      skills: [skill({ id: '@org/a', name: 'Alpha', source: 'library', ...LIBRARY, failed: true })],
      library: LIBRARY_STATE,
    });
    render(<MemoryRouter><SkillsPage /></MemoryRouter>);
    expect(await screen.findByText('Failed')).toBeInTheDocument();
    expect(screen.getByText('Your organization')).toBeInTheDocument();
  });

  it('shows a done remove also when the reload of the list fails', async () => {
    listSkills.mockResolvedValueOnce({
      skills: [
        skill({ id: '@nerve/c', name: 'Gamma', source: 'library', ...LIBRARY, installed_by: 'agent' }),
        skill({ id: '@nerve/b', name: 'Beta', source: 'library', ...LIBRARY, installed_by: 'console' }),
      ],
      library: LIBRARY_STATE,
    });
    listSkills.mockRejectedValue(new Error('503: {"detail": "Skills system not available"}'));
    removeLibraryItem.mockResolvedValueOnce({ id: '@nerve/c', installed_by: null, enabled: null });
    render(<MemoryRouter><SkillsPage /></MemoryRouter>);
    await userEvent.click(await screen.findByRole('button', { name: 'Remove Gamma from this agent' }));
    await waitFor(() => expect(screen.queryByRole('heading', { name: 'Gamma' })).not.toBeInTheDocument());
    expect(screen.getByRole('heading', { name: 'Beta' })).toBeInTheDocument();
  });

  it('keeps the on or off state of the answer when the organization still gives the skill', async () => {
    listSkills.mockResolvedValueOnce({
      skills: [skill({ id: '@nerve/b', name: 'Beta', source: 'library', ...LIBRARY, installed_by: 'console', enabled: false })],
      library: LIBRARY_STATE,
    });
    listSkills.mockRejectedValue(new Error('503: {"detail": "Skills system not available"}'));
    // The organization made the item Installed by default after the page loaded.
    removeLibraryItem.mockResolvedValue({ id: '@nerve/b', installed_by: 'default', enabled: false });
    render(<MemoryRouter><SkillsPage /></MemoryRouter>);
    await userEvent.click(await screen.findByRole('button', { name: 'Remove Beta from this agent' }));
    await waitFor(() => expect(screen.getByText('Installed by default')).toBeInTheDocument());
    expect(screen.getByRole('button', { name: 'Enable Beta' })).toHaveAttribute('aria-pressed', 'false');
    expect(screen.queryByRole('button', { name: /Remove/ })).not.toBeInTheDocument();
  });

  it('says who requires a skill whose files failed', async () => {
    listSkills.mockResolvedValue({
      skills: [skill({ id: '@nerve/a', name: 'Alpha', source: 'library', ...LIBRARY, installed_by: 'required', locked: true, failed: true })],
      library: LIBRARY_STATE,
    });
    render(<MemoryRouter><SkillsPage /></MemoryRouter>);
    expect(await screen.findByText('Failed')).toBeInTheDocument();
    expect(screen.getByText('Required by Example Corp')).toBeInTheDocument();
    expect(screen.getByRole('link', { name: /Managed by Example Corp/ })).toHaveAttribute('href', CONSOLE_URL);
  });
});

describe('SkillsPage library pins', () => {
  const NEW = 'sha256:' + 'b'.repeat(64);
  const PINNED = { version: '1.0.0', in_effect: true, reason: '' as const };
  const LATEST = { version: '1.1.0', digest: NEW, name: 'Alpha', description: 'New text.' };

  it('shows the Pinned badge and the newer version', async () => {
    listSkills.mockResolvedValue({
      skills: [
        skill({ id: '@nerve/a', name: 'Alpha', source: 'library', ...LIBRARY, pin: PINNED, latest: LATEST }),
        skill({ id: '@nerve/b', name: 'Beta', source: 'library', ...LIBRARY, pin: null, latest: null }),
      ],
      library: LIBRARY_STATE,
    });
    render(<MemoryRouter><SkillsPage /></MemoryRouter>);
    expect(await screen.findByRole('heading', { name: 'Beta' })).toBeInTheDocument();
    // Alpha only.
    expect(screen.getAllByText('Pinned')).toHaveLength(1);
    expect(screen.getAllByText(/is available/)).toHaveLength(1);
    expect(screen.getByText('Version 1.1.0 is available.')).toBeInTheDocument();
  });

  it('says why a pin is not in effect, with no Pinned badge', async () => {
    listSkills.mockResolvedValue({
      skills: [
        skill({
          id: '@nerve/a', name: 'Alpha', source: 'library', ...LIBRARY, version: '1.1.0',
          pin: { version: '1.0.0', in_effect: false, reason: 'withdrawn' },
        }),
        skill({
          id: '@nerve/b', name: 'Beta', source: 'library', ...LIBRARY, installed_by: 'required', locked: true,
          pin: { version: '2.0.0', in_effect: false, reason: 'required' },
        }),
      ],
      library: LIBRARY_STATE,
    });
    render(<MemoryRouter><SkillsPage /></MemoryRouter>);
    expect(await screen.findByText(
      'Pin not in effect: the library withdrew version 1.0.0. This agent has version 1.1.0.',
    )).toBeInTheDocument();
    expect(screen.getByText(
      'Pin not in effect: Example Corp requires this skill. It has the current version.',
    )).toBeInTheDocument();
    expect(screen.queryByText('Pinned')).not.toBeInTheDocument();
  });

  it('offers Update and Follow on a pinned skill whose files failed', async () => {
    const failed = skill({
      id: '@nerve/a', name: 'Alpha', source: 'library', ...LIBRARY, failed: true, pin: PINNED, latest: LATEST,
    });
    listSkills.mockResolvedValue({ skills: [failed], library: LIBRARY_STATE });
    pinLibraryItem.mockResolvedValue({ id: '@nerve/a', installed_by: 'default', enabled: true });
    followLibraryItem.mockResolvedValue({ id: '@nerve/a', installed_by: 'default', enabled: true });
    render(<MemoryRouter><SkillsPage /></MemoryRouter>);
    await userEvent.click(await screen.findByRole('button', { name: 'Update to 1.1.0' }));
    expect(pinLibraryItem).toHaveBeenCalledWith('@nerve/a', '1.1.0', NEW);
    await userEvent.click(screen.getByRole('button', { name: 'Follow updates' }));
    expect(followLibraryItem).toHaveBeenCalledWith('@nerve/a');
  });

  it('shows the message of a refused update on a failed card', async () => {
    const failed = skill({
      id: '@nerve/a', name: 'Alpha', source: 'library', ...LIBRARY, failed: true, pin: PINNED, latest: LATEST,
    });
    listSkills.mockResolvedValue({ skills: [failed], library: LIBRARY_STATE });
    pinLibraryItem.mockRejectedValue(new Error(
      'HTTP 409: {"detail": {"code": "release_changed", "message": "The library has another version of this skill now."}}',
    ));
    render(<MemoryRouter><SkillsPage /></MemoryRouter>);
    await userEvent.click(await screen.findByRole('button', { name: 'Update to 1.1.0' }));
    expect(await screen.findByRole('alert')).toHaveTextContent('The library has another version of this skill now.');
    // The list loads again, so the card shows the release that the library has now.
    await waitFor(() => expect(listSkills).toHaveBeenCalledTimes(2));
  });

  it('has no pin actions on a locked instance', async () => {
    const failed = skill({
      id: '@nerve/a', name: 'Alpha', source: 'library', ...LIBRARY, failed: true, pin: PINNED, latest: LATEST,
    });
    listSkills.mockResolvedValue({ skills: [failed], library: { ...LIBRARY_STATE, changes_allowed: false } });
    render(<MemoryRouter><SkillsPage /></MemoryRouter>);
    expect(await screen.findByText('Version 1.1.0 is available.')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Follow updates' })).not.toBeInTheDocument();
  });
});

describe('SkillsPage', () => {
  it('shows a Platform badge on platform skills only', async () => {
    listSkills.mockResolvedValue({
      skills: [
        skill({ id: 'alpha', name: 'alpha' }),
        skill({ id: 'beta', name: 'beta', source: 'platform' }),
      ],
    });

    render(<MemoryRouter><SkillsPage /></MemoryRouter>);

    const beta = (await screen.findByRole('heading', { name: 'beta' })).parentElement!;
    const alpha = screen.getByRole('heading', { name: 'alpha' }).parentElement!;
    expect(within(beta).getByText('Platform')).toBeInTheDocument();
    expect(within(alpha).queryByText('Platform')).not.toBeInTheDocument();
  });

  it("puts workspace skills under This agent's skills and the others under Provided", async () => {
    listSkills.mockResolvedValue({
      skills: [
        skill({ id: 'alpha', name: 'alpha' }),
        skill({ id: 'beta', name: 'beta', source: 'platform' }),
        skill({ id: '@acme/gamma', name: 'gamma', source: 'acme' }),
      ],
    });

    render(<MemoryRouter><SkillsPage /></MemoryRouter>);

    const own = await screen.findByRole('region', { name: "This agent's skills" });
    const provided = screen.getByRole('region', { name: 'Provided' });
    expect(within(own).getByRole('heading', { name: 'alpha' })).toBeInTheDocument();
    expect(within(own).queryByRole('heading', { name: 'beta' })).not.toBeInTheDocument();

    const platform = within(provided).getByRole('region', { name: 'From the platform' });
    const acme = within(provided).getByRole('region', { name: 'From acme' });
    expect(within(platform).getByRole('heading', { name: 'beta', level: 4 })).toBeInTheDocument();
    expect(within(acme).getByRole('heading', { name: 'gamma', level: 4 })).toBeInTheDocument();
    expect(within(provided).queryByRole('heading', { name: 'alpha' })).not.toBeInTheDocument();

    // "From the platform" is the first group.
    const groups = within(provided).getAllByRole('region').map(r => r.getAttribute('aria-labelledby'));
    expect(groups[0]).toBe(platform.getAttribute('aria-labelledby'));
  });

  it('hides Provided when there are no read-only skills', async () => {
    listSkills.mockResolvedValue({ skills: [skill({ id: 'alpha', name: 'alpha' })] });

    render(<MemoryRouter><SkillsPage /></MemoryRouter>);

    expect(await screen.findByRole('region', { name: "This agent's skills" })).toBeInTheDocument();
    expect(screen.queryByRole('region', { name: 'Provided' })).not.toBeInTheDocument();
    expect(screen.queryByText('Provided')).not.toBeInTheDocument();
  });

  it("says that the agent has no own skills when only provided skills exist", async () => {
    listSkills.mockResolvedValue({ skills: [skill({ id: 'beta', name: 'beta', source: 'platform' })] });

    render(<MemoryRouter><SkillsPage /></MemoryRouter>);

    const own = await screen.findByRole('region', { name: "This agent's skills" });
    expect(within(own).getByText(/This agent has no skills of its own yet/)).toBeInTheDocument();
    expect(screen.getByRole('region', { name: 'Provided' })).toBeInTheDocument();
  });

  it('turns a provided skill off with its switch', async () => {
    listSkills.mockResolvedValue({
      skills: [skill({ id: 'beta', name: 'beta', source: 'platform', enabled: true })],
    });
    toggleSkill.mockResolvedValue({ id: 'beta', enabled: false });

    render(<MemoryRouter><SkillsPage /></MemoryRouter>);

    const provided = await screen.findByRole('region', { name: 'Provided' });
    const toggle = within(provided).getByRole('button', { name: 'Enable beta' });
    expect(toggle).toHaveAttribute('aria-pressed', 'true');
    await userEvent.click(toggle);

    expect(toggleSkill).toHaveBeenCalledWith('beta', false);
  });

  it('gives a provided skill no edit or delete control', async () => {
    listSkills.mockResolvedValue({
      skills: [skill({ id: 'beta', name: 'beta', source: 'platform' })],
    });

    render(<MemoryRouter><SkillsPage /></MemoryRouter>);

    const provided = await screen.findByRole('region', { name: 'Provided' });
    expect(within(provided).getAllByRole('button').map(b => b.getAttribute('aria-label')))
      .toEqual(['Enable beta']);
    expect(within(provided).queryByRole('button', { name: /edit|delete/i })).not.toBeInTheDocument();
  });

  it('puts library skills under From the Nerve skills library, after the platform', async () => {
    listSkills.mockResolvedValue({
      skills: [
        skill({ id: '@acme/gamma', name: 'gamma', source: 'acme' }),
        skill({ id: '@nerve/deck', name: 'Slide deck', source: 'library', version: '2.1.0', ...LIBRARY }),
        skill({ id: 'beta', name: 'beta', source: 'platform' }),
      ],
    });

    render(<MemoryRouter><SkillsPage /></MemoryRouter>);

    const provided = await screen.findByRole('region', { name: 'Provided' });
    const groups = within(provided).getAllByRole('region').map(r => within(r).getByRole('heading', { level: 3 }).textContent);
    expect(groups).toEqual(['From the platform', 'From the Nerve skills library', 'From acme']);
    const organization = within(provided).getByRole('region', { name: 'From the Nerve skills library' });
    const card = within(organization).getByRole('heading', { name: 'Slide deck', level: 4 }).parentElement!;
    expect(within(card).getByText('Published by Nerve')).toBeInTheDocument();
    expect(within(card).getByText('v2.1.0')).toBeInTheDocument();
  });

  it('groups library skills by scope: the organization, then the platform', async () => {
    listSkills.mockResolvedValue({
      skills: [
        skill({ id: '@acme/gamma', name: 'gamma', source: 'acme' }),
        skill({ id: '@nerve/deck', name: 'Slide deck', source: 'library', ...LIBRARY }),
        skill({ id: '@org/deck', name: 'Our deck', source: 'library', version: '1.1.0', ...LIBRARY }),
        skill({ id: 'beta', name: 'beta', source: 'platform' }),
      ],
      library: LIBRARY_STATE,
    });

    render(<MemoryRouter><SkillsPage /></MemoryRouter>);

    const provided = await screen.findByRole('region', { name: 'Provided' });
    const groups = within(provided).getAllByRole('region').map(r => within(r).getByRole('heading', { level: 3 }).textContent);
    expect(groups).toEqual(['From the platform', 'From your organization', 'From the Nerve skills library', 'From acme']);
    const own = within(provided).getByRole('region', { name: 'From your organization' });
    const card = within(own).getByRole('heading', { name: 'Our deck', level: 4 }).parentElement!;
    expect(within(card).getByText('Your organization')).toBeInTheDocument();
    expect(within(own).queryByText('Slide deck')).not.toBeInTheDocument();
  });

  it('shows each suspended library skill with the reason as plain text', async () => {
    listSkills.mockResolvedValue({
      skills: [skill({ id: '@nerve/notes', name: 'notes', source: 'library', ...LIBRARY })],
      library: {
        ...LIBRARY_STATE,
        suspended: [
          { id: '@nerve/incident-review', name: 'Incident review', reason: 'The platform team reviews it.' },
          { id: '@org/escalation-guide', name: 'Escalation **guide**', reason: '<b>Out of date</b> [see](https://example.com)' },
        ],
      },
    });

    render(<MemoryRouter><SkillsPage /></MemoryRouter>);

    const section = await screen.findByRole('region', { name: 'Suspended' });
    const entries = within(section).getAllByRole('listitem');
    expect(entries.map(e => within(e).getByRole('heading', { level: 3 }).textContent))
      .toEqual(['Incident review', 'Escalation **guide**']);
    expect(within(entries[0]).getByText('Reason: The platform team reviews it.')).toBeInTheDocument();
    expect(within(entries[0]).getByText('Example Corp suspended this skill. This agent does not use it until it is resumed.'))
      .toBeInTheDocument();
    expect(within(entries[1]).getByText('Reason: <b>Out of date</b> [see](https://example.com)')).toBeInTheDocument();
    expect(within(entries[1]).getByText('@org/escalation-guide')).toBeInTheDocument();
    expect(within(section).queryByRole('link')).not.toBeInTheDocument();
    expect(section.querySelector('b, strong')).toBeNull();
    // A suspended skill has no card and no switch.
    expect(screen.queryByRole('button', { name: 'Enable Incident review' })).not.toBeInTheDocument();
  });

  it('shows a suspended skill, and no first-use text, when the agent has no other skill', async () => {
    listSkills.mockResolvedValue({
      skills: [],
      library: { ...LIBRARY_STATE, suspended: [{ id: '@org/deck', name: 'Our deck', reason: 'Under review.' }] },
    });

    render(<MemoryRouter><SkillsPage /></MemoryRouter>);

    const section = await screen.findByRole('region', { name: 'Suspended' });
    expect(within(section).getByText('Reason: Under review.')).toBeInTheDocument();
    expect(screen.queryByText('No skills yet')).not.toBeInTheDocument();
    expect(screen.getByRole('region', { name: "This agent's skills" })).toBeInTheDocument();
  });

  it('shows no suspended section without suspended skills', async () => {
    listSkills.mockResolvedValue({
      skills: [skill({ id: '@nerve/notes', name: 'notes', source: 'library', ...LIBRARY })],
      library: LIBRARY_STATE,
    });

    render(<MemoryRouter><SkillsPage /></MemoryRouter>);

    await screen.findByRole('region', { name: 'Provided' });
    expect(screen.queryByRole('region', { name: 'Suspended' })).not.toBeInTheDocument();
  });

  it('locks the switch of a required library skill and links to the console', async () => {
    listSkills.mockResolvedValue({
      skills: [
        skill({ id: '@nerve/deck', name: 'deck', source: 'library', ...LIBRARY, installed_by: 'required', locked: true }),
        skill({ id: '@nerve/notes', name: 'notes', source: 'library', ...LIBRARY }),
      ],
    });
    function Where() {
      return <p data-testid="where">{useLocation().pathname}</p>;
    }

    render(
      <MemoryRouter initialEntries={['/skills']}>
        <Routes>
          <Route path="/skills" element={<><SkillsPage /><Where /></>} />
        </Routes>
      </MemoryRouter>,
    );

    const locked = await screen.findByRole('button', { name: 'Enable deck' });
    expect(locked).toBeDisabled();
    expect(locked).toHaveAttribute('aria-pressed', 'true');
    expect(locked).toHaveAccessibleDescription('Required by Example Corp');
    // The visible text describes the switch, not only its tooltip.
    expect(document.getElementById(locked.getAttribute('aria-describedby')!))
      .toHaveTextContent('Required by Example Corp');
    await userEvent.click(locked);
    expect(toggleSkill).not.toHaveBeenCalled();

    const link = screen.getByRole('link', { name: /Managed by Example Corp/ });
    expect(link).toHaveAttribute('href', CONSOLE_URL);
    expect(link).toHaveAttribute('target', '_blank');
    expect(link).toHaveAttribute('rel', 'noopener noreferrer');
    expect(link).toHaveAccessibleName('Managed by Example Corp (opens in a new tab)');
    // The link opens the console, not the skill.
    link.addEventListener('click', (e) => e.preventDefault());
    await userEvent.click(link);
    expect(screen.getByTestId('where')).toHaveTextContent(/^\/skills$/);

    // Installed by default: a switch that works, and no note.
    const open = screen.getByRole('button', { name: 'Enable notes' });
    expect(open).toBeEnabled();
    expect(open).toHaveAccessibleDescription('Turning this skill on or off affects everyone who uses this agent.');
    expect(screen.getAllByText('Required by Example Corp')).toHaveLength(1);
    expect(screen.getAllByRole('link')).toHaveLength(1);
  });

  it('says that a required skill stays on only when one is required', async () => {
    listSkills.mockResolvedValue({
      skills: [skill({ id: '@nerve/notes', name: 'notes', source: 'library', ...LIBRARY })],
    });
    const { unmount } = render(<MemoryRouter><SkillsPage /></MemoryRouter>);
    const provided = await screen.findByRole('region', { name: 'Provided' });
    expect(within(provided).getByText('Read-only skills. You can turn them on or off.')).toBeInTheDocument();
    unmount();

    useSkillsStore.setState({ skills: [], loading: true });
    listSkills.mockResolvedValue({
      skills: [skill({ id: '@nerve/deck', name: 'deck', source: 'library', ...LIBRARY, installed_by: 'required', locked: true })],
    });
    render(<MemoryRouter><SkillsPage /></MemoryRouter>);
    const required = await screen.findByRole('region', { name: 'Provided' });
    expect(within(required).getByText(
      'Read-only skills. You can turn them on or off. A skill that your organization requires stays on.',
    )).toBeInTheDocument();
  });

  it('shows no link for a console URL that is not http or https', async () => {
    listSkills.mockResolvedValue({
      skills: [skill({
        id: '@nerve/deck', name: 'deck', source: 'library', installed_by: 'required', locked: true,
        managed_by: { name: '<b>Example Corp</b>', url: 'javascript:alert(1)' },
      })],
    });

    render(<MemoryRouter><SkillsPage /></MemoryRouter>);

    expect(await screen.findByText('Required by <b>Example Corp</b>')).toBeInTheDocument();
    expect(screen.queryByRole('link')).not.toBeInTheDocument();
  });

  it('shows the name of the organization as text', async () => {
    listSkills.mockResolvedValue({
      skills: [skill({
        id: '@nerve/deck', name: 'deck', source: 'library', installed_by: 'required', locked: true,
        managed_by: { name: '<b>Example Corp</b>', url: CONSOLE_URL },
      })],
    });

    render(<MemoryRouter><SkillsPage /></MemoryRouter>);

    const link = await screen.findByRole('link', { name: /Managed by/ });
    expect(link).toHaveTextContent('Managed by <b>Example Corp</b>');
    expect(link.querySelector('b')).toBeNull();
  });

  it('opens a skill with a qualified id at an encoded path', async () => {
    listSkills.mockResolvedValue({
      skills: [skill({ id: '@acme/gamma', name: 'gamma', source: 'acme' })],
    });
    function Where() {
      return <p data-testid="where">{useLocation().pathname}</p>;
    }

    render(
      <MemoryRouter initialEntries={['/skills']}>
        <Routes>
          <Route path="/skills" element={<SkillsPage />} />
          <Route path="/skills/:skillId" element={<Where />} />
        </Routes>
      </MemoryRouter>,
    );
    await userEvent.click(await screen.findByRole('heading', { name: 'gamma' }));

    expect(screen.getByTestId('where')).toHaveTextContent('/skills/%40acme%2Fgamma');
  });
});
