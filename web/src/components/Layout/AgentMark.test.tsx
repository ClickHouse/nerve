import { describe, expect, it } from 'vitest';
import { fireEvent, render, screen } from '@testing-library/react';
import { AGENT_ICON_SRC, AgentMark } from './AgentMark';

describe('AgentMark', () => {
  it('shows the icon of the browser tab', () => {
    const { container } = render(<AgentMark />);
    const image = container.querySelector('img');
    expect(image).not.toBeNull();
    expect(image!.getAttribute('src')).toBe(AGENT_ICON_SRC);
    expect(AGENT_ICON_SRC).toBe('/favicon.ico');
    expect(screen.queryByText('N')).toBeNull();
  });

  it('shows the letter N when the icon does not load', () => {
    const { container } = render(<AgentMark />);
    fireEvent.error(container.querySelector('img')!);
    expect(container.querySelector('img')).toBeNull();
    expect(screen.getByText('N')).toBeInTheDocument();
  });
});
