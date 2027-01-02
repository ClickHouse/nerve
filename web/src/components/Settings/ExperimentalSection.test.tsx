import { act, cleanup, render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import type { ExperimentalSettings } from '../../api/settings';

const api = vi.hoisted(() => ({
  settingsExperimental: vi.fn(),
  saveSettingsExperimental: vi.fn(),
  getViewer: vi.fn(),
}));
vi.mock('../../api/client', async () => ({
  ...await vi.importActual<typeof import('../../api/client')>('../../api/client'), api,
}));

import { useExperimentalStore } from '../../stores/experimentalStore';
import { ExperimentalSection } from './ExperimentalSection';

type Field = ExperimentalSettings['fields']['ui.experimental'];

function settings(field: Partial<Field> = {}, over: Partial<ExperimentalSettings> = {}): ExperimentalSettings {
  return {
    read_only_reason: null,
    fields: { 'ui.experimental': { value: false, state: 'editable', file: 'settings.yaml', reason: null, ...field } },
    summaries: { available: true, reason: null },
    ...over,
  };
}

const viewer = (on: boolean) => ({
  actor: { id: 'actor-1', kind: 'human', display_name: 'Ada' }, account: null, ...(on ? { experimental_ui: true } : {}),
});
const refusal = (status: number, body: object) => new Error(`${status}: ${JSON.stringify(body)}`);

async function open(body = settings()) {
  api.settingsExperimental.mockResolvedValue(body);
  render(<ExperimentalSection />);
  return screen.findByRole('switch', { name: 'New chat page' });
}

beforeEach(() => {
  vi.clearAllMocks();
  useExperimentalStore.setState({ enabled: false });
});

describe('Settings > Experimental', () => {
  it('turns the pages on for this tab when the server saved the switch', async () => {
    api.saveSettingsExperimental.mockResolvedValue({ ...settings({ value: true }), reload_errors: {} });
    api.getViewer.mockResolvedValue(viewer(true));
    const control = await open();
    expect(control).not.toBeChecked();

    await userEvent.click(control);

    expect(api.saveSettingsExperimental).toHaveBeenCalledExactlyOnceWith(true);
    expect(control).toBeChecked();
    expect(screen.getByText('Saved')).toBeInTheDocument();
    expect(useExperimentalStore.getState().enabled).toBe(true);
  });

  it('turns them off again', async () => {
    useExperimentalStore.setState({ enabled: true });
    api.saveSettingsExperimental.mockResolvedValue({ ...settings(), reload_errors: {} });
    api.getViewer.mockResolvedValue(viewer(false));
    const control = await open(settings({ value: true }));

    await userEvent.click(control);

    expect(api.saveSettingsExperimental).toHaveBeenCalledExactlyOnceWith(false);
    expect(useExperimentalStore.getState().enabled).toBe(false);
  });

  it('sends one change while a save runs', async () => {
    let answer!: (body: ExperimentalSettings) => void;
    api.saveSettingsExperimental.mockReturnValue(new Promise((resolve) => { answer = resolve; }));
    api.getViewer.mockResolvedValue(viewer(true));
    const control = await open();

    await userEvent.click(control);
    await userEvent.click(control);
    expect(api.saveSettingsExperimental).toHaveBeenCalledTimes(1);

    await act(async () => { answer(settings({ value: true })); });
    await userEvent.click(control);
    expect(api.saveSettingsExperimental).toHaveBeenLastCalledWith(false);
  });

  it('keeps the newest save when an older one of a closed page is read later', async () => {
    let answerFirst!: (body: ReturnType<typeof viewer>) => void;
    api.saveSettingsExperimental.mockImplementation(async (on: boolean) => ({ ...settings({ value: on }), reload_errors: {} }));
    api.getViewer.mockReturnValueOnce(new Promise((resolve) => { answerFirst = resolve; }));
    await userEvent.click(await open());
    cleanup();

    api.getViewer.mockResolvedValueOnce(viewer(false));
    await userEvent.click(await open(settings({ value: true })));
    expect(api.saveSettingsExperimental.mock.calls).toEqual([[true], [false]]);
    expect(useExperimentalStore.getState().enabled).toBe(false);

    await act(async () => { answerFirst(viewer(true)); });
    expect(useExperimentalStore.getState().enabled).toBe(false);
  });

  it('shows a refusal and keeps the pages of this tab', async () => {
    api.saveSettingsExperimental.mockRejectedValue(refusal(409, { detail: 'Set by your platform.', field: 'ui.experimental' }));
    const control = await open();

    await userEvent.click(control);

    expect(screen.getByText('Set by your platform.')).toBeInTheDocument();
    expect(control).not.toBeChecked();
    expect(screen.queryByText('Saved')).toBeNull();
    expect(api.getViewer).not.toHaveBeenCalled();
  });

  it('says to load the page again when the saved switch cannot be read', async () => {
    api.saveSettingsExperimental.mockResolvedValue({ ...settings({ value: true }), reload_errors: {} });
    api.getViewer.mockRejectedValue(new TypeError('network'));
    const control = await open();

    await userEvent.click(control);

    expect(screen.getByText('Saved, but this tab does not show it yet. Load the page again.')).toBeInTheDocument();
    expect(useExperimentalStore.getState().enabled).toBe(false);
  });

  it('names the parts that did not reload', async () => {
    api.saveSettingsExperimental.mockResolvedValue({ ...settings({ value: true }), reload_errors: { cron: 'bad file' } });
    api.getViewer.mockResolvedValue(viewer(true));
    await userEvent.click(await open());
    expect(screen.getByText('Saved, but these parts did not reload: cron (bad file)')).toBeInTheDocument();
  });

  it('says why Nerve cannot write summaries, in the words of the server', async () => {
    await open(settings({}, { summaries: { available: false, reason: 'Summaries need an API key.' } }));
    expect(screen.getByText('Summaries need an API key.')).toBeInTheDocument();
  });

  it('locks a switch that is set elsewhere, with the reason', async () => {
    const control = await open(settings({ value: true, state: 'managed', file: null, reason: 'Set in the control plane.' }));
    expect(control).toBeDisabled();
    expect(control).toBeChecked();
    expect(screen.getByText('Set in the control plane.')).toBeInTheDocument();
  });

  it('locks the switch in lockdown, with the reason', async () => {
    const control = await open(settings(
      { state: 'read_only', file: null }, { read_only_reason: 'Settings are locked.' },
    ));
    expect(control).toBeDisabled();
    expect(screen.getByText('Settings are locked.')).toBeInTheDocument();
  });

  it('offers to load again after a failed load', async () => {
    api.settingsExperimental.mockRejectedValueOnce(new Error('500: {"detail": "No answer."}'));
    render(<ExperimentalSection />);
    expect(await screen.findByRole('alert')).toHaveTextContent('No answer.');

    api.settingsExperimental.mockResolvedValue(settings());
    await userEvent.click(screen.getByRole('button', { name: 'Retry' }));
    expect(await screen.findByRole('switch', { name: 'New chat page' })).toBeInTheDocument();
  });
});
