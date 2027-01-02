import { act, fireEvent, render, screen } from '@testing-library/react';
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
const { BEFORE_TEXT, NEW_LINK_TEXT, PublishButton, UNKNOWN_TEXT } = await import('./PublishButton');
const { defaultTitle } = await import('./title');
const { ApiError } = await import('../../api/hosted');

const VIEWER = 'https://artifacts.example.test';
const PUBLISHED = {
  artifact_id: '7d1c2b3a-4e5f-4a6b-8c7d-9e0f1a2b3c4d', version: 1,
  viewer_url: `${VIEWER}/t/0b9d6c1e-5c3f-4e43-9f0a-1d2c3b4a5f60/a/7d1c2b3a-4e5f-4a6b-8c7d-9e0f1a2b3c4d`,
  expires_at: '2026-12-25T10:00:00Z', title: 'q3',
};

interface Lookup { resolve: (list: unknown) => void; reject: (error: Error) => void }

const refusal = (status: number, code: string, message: string) =>
  new ApiError(status, JSON.stringify({ detail: { code, message } }));
const openDialog = () => userEvent.click(screen.getByRole('button', { name: 'Publish' }));
const publish = () => userEvent.click(screen.getAllByRole('button', { name: 'Publish' }).at(-1)!);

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

    listArtifacts.mockResolvedValueOnce({ artifacts: [PUBLISHED] });
    await userEvent.click(screen.getByRole('button', { name: 'Publish' }));
    expect(await screen.findByText(/a new version of q3/)).toBeInTheDocument();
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

  it('makes a new artifact at a new link when the earlier one takes no new version', async () => {
    on();
    listArtifacts.mockResolvedValue({ artifacts: [{ ...PUBLISHED, title: 'Q3 review' }] });
    for (const [status, code] of [[404, 'not_found'], [422, 'limit_version_count']] as const) {
      // The path does not exist: the artifact is still the one of the path.
      publishArtifact.mockReset()
        .mockRejectedValueOnce(refusal(422, 'not_found', 'The path does not exist.'))
        .mockRejectedValueOnce(refusal(status, code, 'Publish a new artifact.'))
        .mockResolvedValueOnce(PUBLISHED);
      const { unmount } = render(<PublishButton path="decks/q3" disabled={false} />);
      await openDialog();
      await screen.findByText(/a new version of Q3 review/);
      await publish();
      expect(await screen.findByRole('alert')).toHaveTextContent('The path does not exist.');
      await publish();
      expect(publishArtifact).toHaveBeenLastCalledWith('decks/q3', 'Q3 review', PUBLISHED.artifact_id);
      expect(await screen.findByText('Publish a new artifact.')).toBeInTheDocument();
      expect(screen.getByText(NEW_LINK_TEXT)).toBeInTheDocument();
      await publish();
      expect(publishArtifact).toHaveBeenLastCalledWith('decks/q3', 'Q3 review', undefined);
      expect(await screen.findByText(/is published as version 1/)).toBeInTheDocument();
      await userEvent.click(screen.getByRole('button', { name: 'Close' }));
      listArtifacts.mockResolvedValueOnce({ artifacts: [] });
      await openDialog();
      expect(await screen.findByText(BEFORE_TEXT)).toBeInTheDocument();
      unmount();
    }
  });

  it('asks for the newest artifact at each opening, and keeps a title that the person typed', async () => {
    on();
    const moved = { ...PUBLISHED, artifact_id: '0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d', title: 'Newer' };
    listArtifacts.mockResolvedValueOnce({ artifacts: [PUBLISHED] })
      .mockResolvedValueOnce({ artifacts: [moved, PUBLISHED] })
      .mockResolvedValueOnce({ artifacts: [] })
      .mockResolvedValueOnce({ artifacts: [moved] });
    publishArtifact.mockResolvedValue(moved);
    render(<PublishButton path="decks/plan" disabled={false} />);
    for (const [text, title] of [[/a new version of q3/, 'q3'], [/a new version of Newer/, 'Newer'], [BEFORE_TEXT, 'plan']] as const) {
      await openDialog();
      expect(await screen.findByText(text)).toBeInTheDocument();
      expect(screen.getByLabelText('Title')).toHaveValue(title);
      if (title !== 'plan') await userEvent.click(screen.getByRole('button', { name: 'Cancel' }));
    }
    await userEvent.type(screen.getByLabelText('Title'), ' B');
    await userEvent.click(screen.getByRole('button', { name: 'Cancel' }));
    await openDialog();
    expect(await screen.findByText(/a new version of Newer/)).toBeInTheDocument();
    await publish();
    expect(publishArtifact).toHaveBeenLastCalledWith('decks/plan', 'plan B', moved.artifact_id);
  });

  it.each([
    ['an answer', (early: Lookup) => early.resolve({ artifacts: [{ ...PUBLISHED, title: 'Old' }] })],
    ['an error', (early: Lookup) => early.reject(new Error('offline'))],
  ])('ignores %s for an earlier opening, before and after the one of the last opening', async (_name, settle) => {
    on();
    const lookups: Lookup[] = [];
    listArtifacts.mockImplementation(() => new Promise((resolve, reject) => { lookups.push({ resolve, reject }); }));
    publishArtifact.mockResolvedValue({ ...PUBLISHED, title: 'Mine' });
    render(<PublishButton path="decks/q3" disabled={false} />);
    for (let i = 0; i < 2; i += 1) {
      await openDialog();
      await userEvent.click(screen.getByRole('button', { name: 'Cancel' }));
    }
    await openDialog();

    // Before: the dialog still waits, also for Enter.
    await act(async () => settle(lookups[0]));
    expect(screen.getByRole('dialog')).toHaveTextContent('Checking for an earlier version...');
    expect(screen.queryByRole('alert')).toBeNull();
    expect(screen.getAllByRole('button', { name: 'Publish' }).at(-1)).toBeDisabled();
    fireEvent.submit(screen.getByLabelText('Title').closest('form')!);
    expect(publishArtifact).not.toHaveBeenCalled();

    // After: the publish stays on the screen.
    await act(async () => lookups[2].resolve({ artifacts: [] }));
    await userEvent.clear(screen.getByLabelText('Title'));
    await userEvent.type(screen.getByLabelText('Title'), 'Mine{Enter}');
    expect(publishArtifact).toHaveBeenCalledExactlyOnceWith('decks/q3', 'Mine', undefined);
    await act(async () => settle(lookups[1]));
    expect(screen.getByRole('dialog')).toHaveTextContent('Mine is published as version 1.');
    expect(screen.queryByRole('alert')).toBeNull();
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
