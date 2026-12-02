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
