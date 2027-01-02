import { useCallback, useEffect, useId, useState } from 'react';
import { api } from '../../api/client';
import type { ExperimentalSettings } from '../../api/settings';
import { errorDetail } from '../../stores/accountStore';
import { viewerExperimentalRead } from '../../stores/experimentalStore';
import { Button, Switch } from '../ui';
import { MessagesSquare } from '../ui/icons';
import { Notice } from '../Setup/Notice';
import { canEdit } from './sections';
import { FileNote, ManagedNote, SectionHeading, SettingRow, SettingsGroup } from './SettingsRows';

type SaveState =
  | { step: 'idle' | 'saving' | 'saved' }
  /** The server saved the switch, and this tab could not read it again. */
  | { step: 'unread' }
  | { step: 'refused'; detail: string };

/** Settings > Experimental: the switch of the experimental pages. */
export function ExperimentalSection() {
  const [data, setData] = useState<ExperimentalSettings | null>(null);
  const [loadError, setLoadError] = useState<string | null>(null);
  const [save, setSave] = useState<SaveState>({ step: 'idle' });

  const load = useCallback(() => {
    api.settingsExperimental().then(
      (answer) => { setData(answer); setLoadError(null); },
      (e) => setLoadError(errorDetail(e, 'Settings could not be loaded.')),
    );
  }, []);
  useEffect(load, [load]);

  const change = async (on: boolean) => {
    if (save.step === 'saving') return;
    setSave({ step: 'saving' });
    try {
      setData(await api.saveSettingsExperimental(on));
    } catch (e) {
      setSave({ step: 'refused', detail: errorDetail(e, 'Not saved.') });
      return;
    }
    // This tab follows at once. Another tab follows when it loads again.
    try {
      const apply = viewerExperimentalRead();
      apply((await api.getViewer()).experimental_ui);
      setSave({ step: 'saved' });
    } catch {
      setSave({ step: 'unread' });
    }
  };

  return (
    <section aria-labelledby="settings-experimental-heading" className="flex flex-col gap-6">
      <SectionHeading
        id="settings-experimental-heading"
        title="Experimental"
        description="New pages to try out. They can still change."
        saved={save.step === 'saved'}
      />
      {data ? <SectionBody data={data} save={save} onChange={(on) => void change(on)} /> : loadError ? (
        <div className="flex flex-col items-start gap-2">
          <p role="alert" className="text-sm text-error">{loadError}</p>
          <Button variant="secondary" size="sm" onClick={load}>Retry</Button>
        </div>
      ) : (
        <p role="status" className="text-sm text-text-dim">Loading…</p>
      )}
    </section>
  );
}

function SectionBody({ data, save, onChange }: {
  data: ExperimentalSettings;
  save: SaveState;
  onChange: (on: boolean) => void;
}) {
  const titleId = useId();
  const field = data.fields['ui.experimental'];
  const notReloaded = Object.entries(data.reload_errors ?? {});
  return (
    <>
      {data.read_only_reason && <Notice tone="locked">{data.read_only_reason}</Notice>}
      {save.step === 'refused' && <Notice tone="error">{save.detail}</Notice>}
      {save.step === 'unread' && (
        <Notice tone="warning">Saved, but this tab does not show it yet. Load the page again.</Notice>
      )}
      {notReloaded.length > 0 && (
        <Notice tone="warning">
          Saved, but these parts did not reload: {notReloaded.map(([part, error]) => `${part} (${error})`).join('; ')}
        </Notice>
      )}
      {data.summaries.reason && <Notice tone="warning">{data.summaries.reason}</Notice>}

      <SettingsGroup title="Pages" description="For everybody who uses this agent. Other open tabs change when they load again.">
        <SettingRow
          icon={<MessagesSquare size={16} />}
          title="New chat page"
          titleId={titleId}
          description="Shows a chat as short summaries, with the full log one click away. To write the summaries, Nerve calls a model after each turn."
          control={(
            <Switch
              checked={field.value}
              aria-labelledby={titleId}
              aria-busy={save.step === 'saving' || undefined}
              disabled={!canEdit(field)}
              onChange={onChange}
            />
          )}
        >
          <ManagedNote field={field} />
          <FileNote fields={[field]} />
        </SettingRow>
      </SettingsGroup>
    </>
  );
}
