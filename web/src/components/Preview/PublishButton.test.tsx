import { fireEvent, render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

const publishArtifact = vi.fn();
const listArtifacts = vi.fn();
vi.mock('../../api/client', async (orig) => ({
  ...(await orig<typeof import('../../api/client')>()),
  api: {
    publishArtifact: (...args: unknown[]) => publishArtifact(...args),
    listArtifacts: (...args: unknown[]) => listArtifacts(...args),
  },
}));
const copyToClipboard = vi.fn();
vi.mock('../../utils/clipboard', () => ({
  copyToClipboard: (...args: unknown[]) => copyToClipboard(...args),
}));

const { useHostedStore } = await import('../../api/hosted');
const { useArtifactStore, resetArtifactConfig, applyViewerArtifacts } = await import('../../stores/artifactStore');
const { PublishButton, UNKNOWN_TEXT } = await import('./PublishButton');
const { defaultTitle } = await import('./title');
const { ApiError } = await import('../../api/hosted');

const VIEWER = 'https://artifacts.example.test';
const PUBLISHED = {
  artifact_id: '7d1c2b3a-4e5f-4a6b-8c7d-9e0f1a2b3c4d', version: 1,
  viewer_url: `${VIEWER}/t/0b9d6c1e-5c3f-4e43-9f0a-1d2c3b4a5f60/a/7d1c2b3a-4e5f-4a6b-8c7d-9e0f1a2b3c4d`,
  expires_at: '2026-12-25T10:00:00Z', title: 'q3',
};

beforeEach(() => {
  publishArtifact.mockReset();
  listArtifacts.mockReset().mockResolvedValue({ artifacts: [] });
  copyToClipboard.mockReset();
});
afterEach(() => {
  resetArtifactConfig();
  useHostedStore.setState({ mode: 'local' });
});

function on() {
  useHostedStore.setState({ mode: 'external' });
  useArtifactStore.setState({ publish: true, viewerOrigin: VIEWER });
}

describe('the Publish button of the Preview tab', () => {
  it('is absent in local mode and with the switch off', () => {
    useArtifactStore.setState({ publish: true });
    const { rerender } = render(<PublishButton path="decks/q3" disabled={false} />);
    expect(screen.queryByRole('button', { name: 'Publish' })).toBeNull();
    useArtifactStore.setState({ publish: false });
    useHostedStore.setState({ mode: 'external' });
    rerender(<PublishButton path="decks/q3" disabled={false} />);
    expect(screen.queryByRole('button', { name: 'Publish' })).toBeNull();
  });

  it('publishes the path with the title, then the next publish is a new version', async () => {
    on();
    publishArtifact.mockResolvedValueOnce(PUBLISHED).mockResolvedValueOnce({ ...PUBLISHED, version: 2, changed_after: true });
    render(<PublishButton path="decks/q3/index.html" disabled={false} />);
    await userEvent.click(screen.getByRole('button', { name: 'Publish' }));
    const dialog = screen.getByRole('dialog');
    const field = screen.getByLabelText('Title');
    expect(field).toHaveValue('q3');
    await userEvent.clear(field);
    await userEvent.type(field, 'Q3 review');
    await userEvent.click(screen.getAllByRole('button', { name: 'Publish' }).at(-1)!);
    expect(publishArtifact).toHaveBeenLastCalledWith('decks/q3/index.html', 'Q3 review', undefined);
    expect(dialog).toHaveTextContent('q3 is published as version 1.');
    expect(dialog).toHaveTextContent('open it and select Share');
    expect(dialog).not.toHaveTextContent('Publish again');
    expect(screen.getByRole('link', { name: /Open/ })).toHaveAttribute('href', PUBLISHED.viewer_url);
    await userEvent.click(screen.getByRole('button', { name: 'Close' }));

    await userEvent.click(screen.getByRole('button', { name: 'Publish' }));
    expect(screen.getByRole('dialog')).toHaveTextContent('a new version of q3');
    expect(listArtifacts).toHaveBeenCalledOnce();
    await userEvent.click(screen.getAllByRole('button', { name: 'Publish' }).at(-1)!);
    expect(publishArtifact).toHaveBeenLastCalledWith('decks/q3/index.html', 'Q3 review', PUBLISHED.artifact_id);
    expect(await screen.findByText(/This version does not have the changes/)).toBeInTheDocument();
  });

  it('publishes a new version of the newest artifact of the path', async () => {
    on();
    const older = { ...PUBLISHED, artifact_id: '0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d', title: 'Old' };
    let answer: (value: unknown) => void = () => {};
    listArtifacts.mockReturnValueOnce(new Promise((resolve) => { answer = resolve; }));
    publishArtifact.mockResolvedValue({ ...PUBLISHED, version: 2 });
    render(<PublishButton path="decks/q3" disabled={false} />);
    await userEvent.click(screen.getByRole('button', { name: 'Publish' }));
    expect(listArtifacts).toHaveBeenCalledExactlyOnceWith('decks/q3');

    // No publish before the answer: it could make a second artifact.
    expect(screen.getByRole('dialog')).toHaveTextContent('Checking for an earlier version...');
    expect(screen.getAllByRole('button', { name: 'Publish' }).at(-1)).toBeDisabled();
    fireEvent.submit(screen.getByLabelText('Title').closest('form')!);
    expect(publishArtifact).not.toHaveBeenCalled();

    answer({ artifacts: [{ ...PUBLISHED, title: 'Q3 review' }, older] });
    expect(await screen.findByText('This publishes a new version of Q3 review at the same link.')).toBeInTheDocument();
    expect(screen.getByLabelText('Title')).toHaveValue('Q3 review');
    await userEvent.click(screen.getAllByRole('button', { name: 'Publish' }).at(-1)!);
    expect(publishArtifact).toHaveBeenLastCalledWith('decks/q3', 'Q3 review', PUBLISHED.artifact_id);
    expect(await screen.findByText(/is published as version 2/)).toBeInTheDocument();
  });

  it('makes a new artifact after the platform does not know the earlier one', async () => {
    on();
    listArtifacts.mockResolvedValue({ artifacts: [PUBLISHED] });
    const refusal = (status: number) => new ApiError(status, JSON.stringify({
      detail: { code: 'not_found', message: status === 404 ? 'The artifact does not exist.' : 'The path does not exist.' },
    }));
    publishArtifact.mockRejectedValueOnce(refusal(422)).mockRejectedValueOnce(refusal(404)).mockResolvedValueOnce(PUBLISHED);
    render(<PublishButton path="decks/q3" disabled={false} />);
    await userEvent.click(screen.getByRole('button', { name: 'Publish' }));
    const publish = () => userEvent.click(screen.getAllByRole('button', { name: 'Publish' }).at(-1)!);
    await screen.findByText(/a new version of q3/);

    // The path does not exist: the artifact is still the one of the path.
    await publish();
    expect(await screen.findByRole('alert')).toHaveTextContent('The path does not exist.');
    await publish();
    expect(publishArtifact).toHaveBeenLastCalledWith('decks/q3', 'q3', PUBLISHED.artifact_id);
    expect(await screen.findByText('The artifact does not exist.')).toBeInTheDocument();
    await publish();
    expect(publishArtifact).toHaveBeenLastCalledWith('decks/q3', 'q3', undefined);
    expect(await screen.findByText(/is published as version 1/)).toBeInTheDocument();
  });

  it('can publish when the earlier artifact cannot be read, and says what that does', async () => {
    on();
    listArtifacts.mockRejectedValueOnce(new Error('offline'));
    publishArtifact.mockResolvedValue(PUBLISHED);
    render(<PublishButton path="decks/q3" disabled={false} />);
    await userEvent.click(screen.getByRole('button', { name: 'Publish' }));
    expect(await screen.findByRole('alert')).toHaveTextContent(UNKNOWN_TEXT);
    await userEvent.click(screen.getAllByRole('button', { name: 'Publish' }).at(-1)!);
    expect(await screen.findByText(/is published as version 1/)).toBeInTheDocument();
  });

  it('copies the link', async () => {
    on();
    publishArtifact.mockResolvedValue(PUBLISHED);
    copyToClipboard.mockResolvedValueOnce(true).mockResolvedValueOnce(false);
    render(<PublishButton path="decks/q3" disabled={false} />);
    await userEvent.click(screen.getByRole('button', { name: 'Publish' }));
    expect(screen.getByRole('dialog')).toHaveTextContent('Only members of this agent will see it.');
    await userEvent.click(screen.getAllByRole('button', { name: 'Publish' }).at(-1)!);

    await userEvent.click(await screen.findByRole('button', { name: 'Copy link' }));
    expect(copyToClipboard).toHaveBeenLastCalledWith(PUBLISHED.viewer_url);
    expect(screen.getByRole('button', { name: 'Copied' })).toBeInTheDocument();
    expect(await screen.findByRole('button', { name: 'Copy link' }, { timeout: 3000 })).toBeInTheDocument();

    await userEvent.click(screen.getByRole('button', { name: 'Copy link' }));
    expect(screen.getByRole('alert')).toHaveTextContent('Could not copy the link.');
  });

  it('says the sentence of a refusal', async () => {
    on();
    const error = new ApiError(422, JSON.stringify({
      detail: { code: 'restricted_egress', message: 'Agents with restricted internet access cannot publish artifacts.' },
    }));
    publishArtifact.mockRejectedValueOnce(error);
    render(<PublishButton path="decks/q3" disabled={false} />);
    await userEvent.click(screen.getByRole('button', { name: 'Publish' }));
    await userEvent.click(screen.getAllByRole('button', { name: 'Publish' }).at(-1)!);
    expect(await screen.findByRole('alert')).toHaveTextContent(
      'Agents with restricted internet access cannot publish artifacts.',
    );
  });

  it('is disabled while the preview has no bundle', () => {
    on();
    render(<PublishButton path="decks/q3" disabled />);
    expect(screen.getByRole('button', { name: 'Publish' })).toBeDisabled();
  });

  it('starts from the name of the folder or the file', () => {
    expect(defaultTitle('decks/q3-infra/index.html')).toBe('q3-infra');
    expect(defaultTitle('reports/cost.csv')).toBe('cost');
    expect(defaultTitle('decks/q3/')).toBe('q3');
  });
});

describe('the settings of the web UI', () => {
  it('take only an origin', () => {
    applyViewerArtifacts({ publish: true, viewer_origin: VIEWER });
    expect(useArtifactStore.getState()).toMatchObject({ publish: true, viewerOrigin: VIEWER });
    for (const value of [`${VIEWER}/t/x`, `${VIEWER}?a=1`, 'javascript:alert(1)', '', null]) {
      applyViewerArtifacts({ publish: true, viewer_origin: value });
      expect(useArtifactStore.getState().viewerOrigin).toBeNull();
    }
    applyViewerArtifacts(undefined);
    expect(useArtifactStore.getState()).toMatchObject({ publish: false, viewerOrigin: null });
  });
});
