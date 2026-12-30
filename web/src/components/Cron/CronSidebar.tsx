import { useCronStore } from '../../stores/cronStore';
import { Timer } from '../ui/icons';
import { chatPath, jobLabel } from './utils';
import { ChatLink, TriggerButton, JobTypeIcon, RunStatusIcon } from './controls';

export function CronSidebar({ inDrawer = false, onSelect }: {
  inDrawer?: boolean;
  /**
   * Fired after every plain selection, including one that re-picks the job
   * already selected. Drawer mode closes on it — watching `selectedJobId`
   * instead misses that case and leaves the list parked over the table.
   * Modified and middle clicks open a new tab and select nothing, so they
   * are exempt.
   */
  onSelect?: () => void;
}) {
  const { jobs, selectedJobId, selectJob } = useCronStore();

  return (
    <div className={inDrawer
      // In drawer mode the panel supplies the width and the edge, so the
      // fixed 220px column and its own border would fight them.
      ? 'w-full flex-1 min-h-0 flex flex-col overflow-y-auto'
      : 'w-[220px] border-r border-border-subtle flex flex-col shrink-0 overflow-y-auto'}>
      {/* Native buttons, not `Button`: these are `justify-between` rows — label
          on the left, count or hover controls on the right — and the
          primitive's base `justify-center` wins over a `justify-between` from
          the call site (Tailwind emits it later), so the layout cannot come
          from there. The job rows below also carry their own controls
          (`ChatLink`, `TriggerButton`), which makes each row a container for
          interactive children as much as a control. Selected treatment is
          `subtle active`'s. */}
      <div data-tour="cron-jobs" className="p-2 space-y-1">
        <button onClick={() => { selectJob(null); onSelect?.(); }}
          className={`w-full flex items-center justify-between px-2 py-1.5 rounded text-sm transition-colors cursor-pointer
            ${selectedJobId === null ? 'bg-accent/15 text-accent' : 'text-text-muted hover:text-text-secondary hover:bg-surface-raised'}`}>
          <span className="flex items-center gap-2"><Timer size={14} /> All jobs</span>
          <span className="text-xs opacity-70">{jobs.length}</span>
        </button>

        {jobs.map(job => (
          <div key={job.id} className={`group ${!job.enabled ? 'opacity-50' : ''}`}>
            <button title={job.description || job.id}
              onClick={(e) => {
                // Cmd/ctrl+click opens the cron's chat in a new tab;
                // plain click keeps the in-page select behaviour.
                if ((e.metaKey || e.ctrlKey) && job.last_session_id) {
                  window.open(chatPath(job.last_session_id), '_blank', 'noopener');
                  return;
                }
                selectJob(job.id);
                onSelect?.();
              }}
              onAuxClick={(e) => {
                // Middle-click → new tab, like a link.
                if (e.button === 1 && job.last_session_id) {
                  window.open(chatPath(job.last_session_id), '_blank', 'noopener');
                }
              }}
              className={`w-full flex items-center justify-between px-2 py-1.5 rounded text-sm transition-colors cursor-pointer
                ${selectedJobId === job.id ? 'bg-accent/15 text-accent' : 'text-text-muted hover:text-text-secondary hover:bg-surface-raised'}`}>
              <span className="flex items-center gap-2 min-w-0 truncate">
                <JobTypeIcon kind={job.kind} />
                <span className="truncate">{jobLabel(job)}</span>
                {/* A job whose latest run failed shows it in the list. */}
                {job.last_run?.status === 'error' && <RunStatusIcon status="error" size={12} />}
              </span>
              <span className="flex items-center gap-1 shrink-0">
                {job.last_session_id && (
                  <span className="opacity-0 group-hover:opacity-100 transition-opacity">
                    <ChatLink sessionId={job.last_session_id} small />
                  </span>
                )}
                {job.enabled && (
                  <span className="opacity-0 group-hover:opacity-100 transition-opacity">
                    <TriggerButton jobId={job.id} small />
                  </span>
                )}
              </span>
            </button>
          </div>
        ))}

        {jobs.length === 0 && (
          <div className="text-xs text-text-faint text-center py-4">No jobs configured</div>
        )}
      </div>
    </div>
  );
}
