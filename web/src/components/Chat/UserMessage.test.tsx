import { render, screen } from '@testing-library/react';
import { expect, it } from 'vitest';
import { UserMessage } from './UserMessage';
import { AppMessageView } from './view/AppMessageView';

it('shows an attached file as a download card with its kind', () => {
  render(
    <UserMessage message={{ role: 'user', blocks: [{ type: 'file', url: '/api/files/uploads/1', filename: 'paper.pdf' }] }} />,
    { wrapper: AppMessageView },
  );
  const card = screen.getByRole('link', { name: 'paper.pdf' });
  expect(card).toHaveAttribute('href', '/api/files/uploads/1');
  expect(card).toHaveAttribute('download', 'paper.pdf');
  expect(card).toHaveAccessibleDescription('PDF');
});
