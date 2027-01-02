import { Switch } from '../ui';
import { ExternalLink } from '../ui/icons';
import { useLangfuseTrace } from '../../hooks/useLangfuseTrace';

const LINK_CLASS =
  'flex items-center gap-1 px-2 py-1 rounded text-xs text-text-faint hover:text-text-secondary hover:bg-surface-raised transition-colors cursor-pointer';

/** The chat header's Langfuse controls: the link to the traces and the switch of `useLangfuseTrace`. */
export function LangfuseControls(props: Parameters<typeof useLangfuseTrace>[0]) {
  const { url, control } = useLangfuseTrace(props);
  if (!control) {
    return url ? (
      <a
        href={url}
        target="_blank"
        rel="noopener noreferrer"
        className={`hidden md:flex ${LINK_CLASS}`}
        title="View this session's trace in Langfuse"
      >
        <ExternalLink size={12} />
        <span>Langfuse</span>
      </a>
    ) : null;
  }
  return (
    <div className="hidden md:flex items-center gap-1">
      <Switch
        checked={control.on}
        onChange={control.toggle}
        label={<span className="text-xs">Langfuse</span>}
        title={control.title}
      />
      {url && (
        <a
          href={url}
          target="_blank"
          rel="noopener noreferrer"
          className={LINK_CLASS}
          title="View this session's traces in Langfuse"
          aria-label="View this session's traces in Langfuse"
        >
          <ExternalLink size={12} />
        </a>
      )}
    </div>
  );
}
