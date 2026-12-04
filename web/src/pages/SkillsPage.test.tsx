import { render, screen, within } from '@testing-library/react';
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
  },
}));

const { api } = await import('../api/client');
const { useSkillsStore } = await import('../stores/skillsStore');
const { SkillsPage } = await import('./SkillsPage');

const listSkills = vi.mocked(api.listSkills);
const toggleSkill = vi.mocked(api.toggleSkill);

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

beforeEach(() => {
  vi.clearAllMocks();
  useSkillsStore.setState({ skills: [], loading: true, showCreateDialog: false });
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
