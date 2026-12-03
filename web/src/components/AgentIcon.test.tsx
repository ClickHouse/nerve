import { afterEach, describe, expect, it } from 'vitest';
import { fireEvent, render, screen } from '@testing-library/react';
import { AgentIcon } from './AgentIcon';
import { AGENT_ICON_SRC, resetAgentIcon } from '../stores/agentIconStore';
import { AssistantAvatar } from './Chat/AssistantAvatar';

afterEach(() => resetAgentIcon());

const fallback = <span>N</span>;

describe('AgentIcon', () => {
  it('shows the icon of the browser tab', () => {
    const { container } = render(<AgentIcon className="w-7 h-7" fallback={fallback} />);
    const image = container.querySelector('img');
    expect(image).not.toBeNull();
    expect(image!.getAttribute('src')).toBe(AGENT_ICON_SRC);
    expect(AGENT_ICON_SRC).toBe('/favicon.ico');
    expect(screen.queryByText('N')).toBeNull();
  });

  it('shows the fallback when the icon does not load', () => {
    const { container } = render(<AgentIcon className="w-7 h-7" fallback={fallback} />);
    fireEvent.error(container.querySelector('img')!);
    expect(container.querySelector('img')).toBeNull();
    expect(screen.getByText('N')).toBeInTheDocument();
  });

  it('asks no more after one failure: every icon on the page shows its fallback', () => {
    const first = render(<AgentIcon className="w-7 h-7" fallback={fallback} />);
    const second = render(<AgentIcon className="w-7 h-7" fallback={fallback} />);
    fireEvent.error(first.container.querySelector('img')!);
    expect(second.container.querySelector('img')).toBeNull();

    const later = render(<AgentIcon className="w-7 h-7" fallback={fallback} />);
    expect(later.container.querySelector('img')).toBeNull();
    expect(screen.getAllByText('N')).toHaveLength(3);
  });
});

describe('AssistantAvatar', () => {
  it('is the agent icon, else the letter N', () => {
    const { container } = render(<AssistantAvatar className="mt-0.5" />);
    expect(container.querySelector('img')?.getAttribute('src')).toBe(AGENT_ICON_SRC);
    fireEvent.error(container.querySelector('img')!);
    expect(screen.getByText('N')).toBeInTheDocument();
  });
});
