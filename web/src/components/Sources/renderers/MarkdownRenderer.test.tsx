import { render as renderAlone } from '@testing-library/react';
import type { ReactElement } from 'react';
import { describe, expect, it } from 'vitest';

import { MarkdownRenderer } from './MarkdownRenderer';
import { AppMessageView } from '../../Chat/view/AppMessageView';

// The message components take the environment of the app from its provider.
const render = (ui: ReactElement) => renderAlone(ui, { wrapper: AppMessageView });

describe('MarkdownRenderer images', () => {
  it('does not load an image from another site', () => {
    const { container } = render(
      <MarkdownRenderer content={"New comment\n\n![screenshot](https://images.example/s.png)"} />,
    );
    expect(container.querySelector('img')).toBeNull();
    expect(container.querySelector('[data-remote-image]')).toHaveTextContent('screenshot');
  });

  it('loads an image of this app\'s own origin', () => {
    const { container } = render(<MarkdownRenderer content="![logo](/api/files/logo.png)" />);
    expect(container.querySelector('img')).toHaveAttribute('src', '/api/files/logo.png');
  });
});
