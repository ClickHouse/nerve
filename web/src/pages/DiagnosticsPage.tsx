import { useEffect, useState } from 'react';
// import { useNavigate } from 'react-router-dom';
import { api } from '../api/client';
import { Server, HardDrive, RefreshCw, Clock, CheckCircle2, XCircle, Database, Activity, Brain, Play, Loader2, DollarSign, Zap, BarChart3, ExternalLink } from '../components/ui/icons';
import { Button, IconButton } from '../components/ui';
import { ExternalAgentsSection } from '../components/ExternalAgents/ExternalAgentsSection';
import { StatusBadge } from '../components/Cron/controls';
import { httpLink } from '../utils/httpLink';
import { totalInputTokens, type UsageTokens } from '../utils/usageTokens';
import { langfuseProjectUrl } from '../utils/langfuseLinks';

const INPUT_HEADER_TITLE = 'Uncached input + cache reads + cache writes';

function formatUptime(isoDate: string): string {
  const diff = Date.now() - new Date(isoDate).getTime();
  const hours = Math.floor(diff / 3600000);
  const minutes = Math.floor((diff % 3600000) / 60000);
  if (hours >= 24) {
    const days = Math.floor(hours / 24);
    return `${days}d ${hours % 24}h`;
  }
  return `${hours}h ${minutes}m`;
}

function formatTokens(n: number): string {
  if (n >= 1_000_000_000) return `${(n / 1_000_000_000).toFixed(1)}B`;
  if (n >= 1_000_000) return `${(n / 1_000_000).toFixed(1)}M`;
  if (n >= 1_000) return `${(n / 1_000).toFixed(1)}K`;
  return String(n);
}

/** Hover text for an Input cell: the parts that make up the total. */
function inputTitle(row: UsageTokens): string {
  return `${formatTokens(row.input_tokens || 0)} uncached + ${formatTokens(row.cache_read || 0)} cache read`
    + ` + ${formatTokens(row.cache_creation || 0)} cache write`;
}

/** Shorten model identifiers for display (e.g. "claude-opus-4-8-20260528" → "Opus 4.8") */
function formatModelName(model: string): string {
  const m = model.replace(/^claude-/, '').replace(/-\d{8}$/, '');
  const match = m.match(/^(\w+)-(\d+)-(\d+)/);
  if (match) return `${match[1].charAt(0).toUpperCase() + match[1].slice(1)} ${match[2]}.${match[3]}`;
  const match2 = m.match(/^(\w+)-(\d+)/);
  if (match2) return `${match2[1].charAt(0).toUpperCase() + match2[1].slice(1)} ${match2[2]}`;
  return model;
}

function RunButton({ onClick, label, title }: { onClick: () => Promise<void>; label: string; title: string }) {
  const [running, setRunning] = useState(false);

  const handleClick = async () => {
    if (running) return;
    setRunning(true);
    try {
      await onClick();
    } finally {
      setRunning(false);
    }
  };

  return (
    // `disabled` carries the running state: `Button` already dims the control
    // and blocks the cursor.
    <Button variant="secondary" onClick={handleClick} disabled={running} title={title}>
      {running
        ? <><Loader2 size={12} className="animate-spin" /> Running...</>
        : <><Play size={12} /> {label}</>
      }
    </Button>
  );
}

export function DiagnosticsPage() {
  // const navigate = useNavigate();
  const [data, setData] = useState<any>(null);
  const [cronLogs, setCronLogs] = useState<any[]>([]);
  const [memuHealth, setMemuHealth] = useState<any>(null);
  const [loading, setLoading] = useState(true);

  const load = async () => {
    try {
      const [diag, logs, health] = await Promise.all([
        api.getDiagnostics(),
        api.getCronLogs(undefined, 30),
        api.getMemuHealth().catch(() => null),
      ]);
      setData(diag);
      setCronLogs(logs.logs);
      setMemuHealth(health);
    } catch (e) {
      console.error('Failed to load diagnostics:', e);
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => { load(); }, []);

  if (loading) return <div className="flex-1 flex items-center justify-center text-text-faint">Loading...</div>;
  if (!data) return <div className="flex-1 flex items-center justify-center text-hue-red">Failed to load</div>;

  const usage = data.usage;

  return (
    <div className="h-full overflow-y-auto">
      <div className="border-b border-border-subtle px-6 py-3 flex items-center justify-between bg-bg shrink-0">
        <h1 className="text-lg font-semibold">Diagnostics</h1>
        <IconButton label="Refresh diagnostics" onClick={load}>
          <RefreshCw size={16} />
        </IconButton>
      </div>

      <div className="p-6 max-w-5xl mx-auto space-y-6">
        {/* System Info */}
        <div className="grid grid-cols-2 md:grid-cols-4 gap-3">
          <InfoCard icon={Server} label="Hostname" value={data.system?.hostname} />
          <InfoCard icon={Server} label="Platform" value={data.system?.platform?.split('-')[0]} />
          <InfoCard icon={HardDrive} label="Memory" value={`${data.system?.memory_mb} MB`} />
          <InfoCard icon={HardDrive} label="Disk Free" value={`${data.system?.disk_free_gb} / ${data.system?.disk_total_gb} GB`} />
        </div>

        {/* Observability — Langfuse status */}
        {data.langfuse && (
          <div className="text-xs text-text-dim flex items-center gap-3 flex-wrap">
            <span className="flex items-center gap-1.5">
              {data.langfuse.enabled ? (
                <CheckCircle2 size={12} className="text-hue-green" />
              ) : (
                <XCircle size={12} className="text-text-faint" />
              )}
              <span>
                Langfuse:{' '}
                <span className={data.langfuse.enabled ? 'text-text-secondary' : 'text-text-faint'}>
                  {data.langfuse.enabled ? 'enabled' : 'disabled'}
                </span>
              </span>
            </span>
            {data.langfuse.host && (
              <a
                href={langfuseProjectUrl(data.langfuse) ?? data.langfuse.host}
                target="_blank"
                rel="noopener noreferrer"
                className="text-text-faint hover:text-text-secondary underline-offset-2 hover:underline"
              >
                {data.langfuse.host.replace(/^https?:\/\//, '')}
              </a>
            )}
            {data.langfuse.last_flush_at && (
              <span className="text-text-faint">
                last flush {new Date(data.langfuse.last_flush_at).toLocaleString()}
              </span>
            )}
          </div>
        )}

        {/* Usage & Cost */}
        {usage?.last_7d && (
          <section>
            <h2 className="text-sm font-medium text-text-muted mb-3 flex items-center gap-2">
              <DollarSign size={14} /> Usage & Cost (7 days)
            </h2>

            {/* Summary cards */}
            <div className="grid grid-cols-2 md:grid-cols-4 gap-3 mb-3">
              <InfoCard icon={BarChart3} label="Tokens (in/out)"
                value={`${formatTokens(totalInputTokens({
                  input_tokens: usage.last_7d.total_input,
                  cache_read: usage.last_7d.total_cache_read,
                  cache_creation: usage.last_7d.total_cache_creation,
                }))} / ${formatTokens(usage.last_7d.total_output)}`} />
              <InfoCard icon={DollarSign} label="Cost"
                value={`$${usage.last_7d.total_cost_usd?.toFixed(2) ?? '0.00'}`} />
              <InfoCard icon={Zap} label="Cache Hit Rate"
                value={`${((usage.cache_hit_rate?.rate ?? 0) * 100).toFixed(1)}%`} />
              <InfoCard icon={Activity} label="Turns / Sessions"
                value={`${usage.last_7d.turns} / ${usage.last_7d.sessions}`} />
            </div>

            {/* Daily usage chart — simple CSS bar chart */}
            {usage.daily?.length > 0 && (
              <div className="mb-3">
                <div className="text-xs text-text-dim mb-2">Daily cost</div>
                <div className="flex items-end gap-1 h-20">
                  {[...usage.daily].reverse().map((day: any) => {
                    const cost = day.cost_usd || 0;
                    const maxCost = Math.max(...usage.daily.map((d: any) => d.cost_usd || 0));
                    const heightPct = maxCost > 0 ? Math.max(2, (cost / maxCost) * 100) : 2;
                    const dateLabel = day.date?.slice(5) || ''; // MM-DD
                    return (
                      <div key={day.date} className="flex-1 flex flex-col items-center gap-0.5 min-w-0 h-full">
                        {/* Bar track. The bar's percentage height needs a parent
                            with a definite height to resolve against, so the
                            column is h-full and the track takes the space left
                            over after the date label. */}
                        <div className="flex-1 w-full flex items-end min-h-0">
                          <div
                            className="w-full bg-accent/30 rounded-t-sm hover:bg-accent/50 transition-colors relative group"
                            style={{ height: `${heightPct}%` }}
                          >
                            <div className="absolute -top-6 left-1/2 -translate-x-1/2 hidden group-hover:block z-10
                              bg-surface-raised border border-border-subtle rounded px-1.5 py-0.5 text-2xs text-text-secondary whitespace-nowrap shadow-lg">
                              {formatTokens(totalInputTokens(day) + (day.output_tokens || 0))} &middot; ${cost.toFixed(2)}
                            </div>
                          </div>
                        </div>
                        <span className="text-2xs text-text-faint tabular-nums">{dateLabel}</span>
                      </div>
                    );
                  })}
                </div>
              </div>
            )}

            {/* By model breakdown */}
            {usage.by_model?.length > 0 && (
              <div className="border border-border-subtle rounded-lg overflow-hidden mb-3">
                <table className="w-full text-sm">
                  <thead>
                    <tr className="bg-surface text-text-muted">
                      <th className="text-left px-4 py-2 font-medium">Model</th>
                      <th className="text-right px-4 py-2 font-medium">Turns</th>
                      <th className="text-right px-4 py-2 font-medium" title={INPUT_HEADER_TITLE}>Input</th>
                      <th className="text-right px-4 py-2 font-medium">Output</th>
                      <th className="text-right px-4 py-2 font-medium">Cost</th>
                    </tr>
                  </thead>
                  <tbody>
                    {usage.by_model.map((m: any) => (
                      <tr key={m.model} className="border-t border-border-subtle hover:bg-surface">
                        <td className="px-4 py-2 font-mono text-text-secondary text-xs">{formatModelName(m.model)}</td>
                        <td className="px-4 py-2 text-right text-text-dim tabular-nums">{m.turns}</td>
                        <td className="px-4 py-2 text-right text-text-secondary tabular-nums" title={inputTitle(m)}>{formatTokens(totalInputTokens(m))}</td>
                        <td className="px-4 py-2 text-right text-text-secondary tabular-nums">{formatTokens(m.output_tokens || 0)}</td>
                        <td className="px-4 py-2 text-right text-text-secondary tabular-nums">${(m.cost_usd || 0).toFixed(2)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}

            {/* By source breakdown */}
            {usage.by_source?.length > 0 && (
              <div className="border border-border-subtle rounded-lg overflow-hidden">
                <table className="w-full text-sm">
                  <thead>
                    <tr className="bg-surface text-text-muted">
                      <th className="text-left px-4 py-2 font-medium">Source</th>
                      <th className="text-right px-4 py-2 font-medium">Sessions</th>
                      <th className="text-right px-4 py-2 font-medium">Turns</th>
                      <th className="text-right px-4 py-2 font-medium" title={INPUT_HEADER_TITLE}>Input</th>
                      <th className="text-right px-4 py-2 font-medium">Output</th>
                      <th className="text-right px-4 py-2 font-medium">Cost</th>
                    </tr>
                  </thead>
                  <tbody>
                    {usage.by_source.map((src: any) => (
                      <tr key={src.source} className="border-t border-border-subtle hover:bg-surface">
                        <td className="px-4 py-2 font-mono text-text-secondary">{src.source}</td>
                        <td className="px-4 py-2 text-right text-text-dim tabular-nums">{src.sessions}</td>
                        <td className="px-4 py-2 text-right text-text-dim tabular-nums">{src.turns}</td>
                        <td className="px-4 py-2 text-right text-text-secondary tabular-nums" title={inputTitle(src)}>{formatTokens(totalInputTokens(src))}</td>
                        <td className="px-4 py-2 text-right text-text-secondary tabular-nums">{formatTokens(src.output_tokens || 0)}</td>
                        <td className="px-4 py-2 text-right text-text-secondary tabular-nums">${(src.cost_usd || 0).toFixed(2)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}

            {/* By cron job breakdown */}
            {usage.by_cron_job?.length > 0 && (
              <div className="border border-border-subtle rounded-lg overflow-x-auto mt-3">
                <table className="w-full text-sm">
                  <thead>
                    <tr className="bg-surface text-text-muted">
                      <th className="text-left px-4 py-2 font-medium">Cron job</th>
                      <th className="text-right px-4 py-2 font-medium">Runs</th>
                      <th className="text-right px-4 py-2 font-medium">Turns</th>
                      <th className="text-right px-4 py-2 font-medium" title={INPUT_HEADER_TITLE}>Input</th>
                      <th className="text-right px-4 py-2 font-medium">Output</th>
                      <th className="text-right px-4 py-2 font-medium">Cost</th>
                      <th className="text-right px-4 py-2 font-medium" title="Average cost per run that started agent work">Per run</th>
                    </tr>
                  </thead>
                  <tbody>
                    {usage.by_cron_job.map((job: any) => {
                      const cost = job.cost_usd || 0;
                      return (
                        <tr key={job.job_id} className="border-t border-border-subtle hover:bg-surface">
                          <td className="px-4 py-2 font-mono text-text-secondary text-xs break-all">{job.job_id}</td>
                          <td className="px-4 py-2 text-right text-text-dim tabular-nums">{job.runs}</td>
                          <td className="px-4 py-2 text-right text-text-dim tabular-nums">{job.turns}</td>
                          <td className="px-4 py-2 text-right text-text-secondary tabular-nums" title={inputTitle(job)}>{formatTokens(totalInputTokens(job))}</td>
                          <td className="px-4 py-2 text-right text-text-secondary tabular-nums">{formatTokens(job.output_tokens || 0)}</td>
                          <td className="px-4 py-2 text-right text-text-secondary tabular-nums">${cost.toFixed(2)}</td>
                          <td className="px-4 py-2 text-right text-text-dim tabular-nums">
                            {job.runs > 0 ? `$${(cost / job.runs).toFixed(2)}` : '-'}
                          </td>
                        </tr>
                      );
                    })}
                  </tbody>
                </table>
              </div>
            )}
          </section>
        )}

        {/* Memory backend health (memU, or Loom through the MCP gateway) */}
        {memuHealth && (
          <section>
            <h2 className="text-sm font-medium text-text-muted mb-3 flex items-center gap-2">
              <Database size={14} /> {memuHealth.backend === 'loom' ? 'Loom Memory Service' : 'memU Memory Service'}
              {memuHealth.backend === 'loom' && httpLink(memuHealth.dashboard_url) && (
                <a
                  href={httpLink(memuHealth.dashboard_url) ?? undefined}
                  target="_blank"
                  rel="noopener noreferrer"
                  className="ml-auto inline-flex items-center gap-1 text-xs font-normal text-text-faint hover:text-text-secondary underline-offset-2 hover:underline"
                >
                  Open dashboard <ExternalLink size={11} />
                </a>
              )}
            </h2>

            {/* Summary cards */}
            <div className="grid grid-cols-2 md:grid-cols-4 gap-3 mb-3">
              <InfoCard icon={Activity} label="Status"
                value={memuHealth.service_available ? 'Available' : 'Unavailable'} />
              <InfoCard icon={Clock} label="Uptime"
                value={memuHealth.initialized_at ? formatUptime(memuHealth.initialized_at) : 'N/A'} />
              <InfoCard icon={Database} label="Total Items"
                value={String(memuHealth.database?.total_items ?? 0)} />
              {memuHealth.backend === 'loom' ? (
                <InfoCard icon={HardDrive} label="Namespace"
                  value={memuHealth.loom?.namespace || 'not resolved'} />
              ) : (
                <InfoCard icon={HardDrive} label="DB Size"
                  value={`${memuHealth.database?.db_size_mb ?? 0} MB`} />
              )}
            </div>

            {memuHealth.backend === 'loom' && memuHealth.loom && (
              <div className="mb-3 text-xs text-text-faint break-words">
                Through the MCP gateway at {memuHealth.loom.gateway_url || 'no address'}
                {memuHealth.loom.org && <> · org {memuHealth.loom.org}</>}
                {memuHealth.loom.identity_source && (
                  <> · namespace from {memuHealth.loom.identity_source === 'config' ? 'the settings' : 'Loom'}</>
                )}
                {memuHealth.loom.checked_at && <> · checked {new Date(memuHealth.loom.checked_at).toLocaleTimeString()}</>}
              </div>
            )}

            {memuHealth.backend === 'loom' && memuHealth.loom?.error && (
              <div className="mb-3 p-3 bg-warning-bg border border-warning-border rounded-lg text-xs text-warning break-words">
                {memuHealth.loom.error}
              </div>
            )}

            {/* Type distribution badges */}
            {memuHealth.database?.type_distribution && (
              <div className="flex gap-2 mb-3 flex-wrap">
                {Object.entries(memuHealth.database.type_distribution).map(([type, count]) => (
                  <span key={type} className="text-xs px-2 py-1 bg-surface border border-border-subtle rounded">
                    <span className="text-text-muted">{type}:</span>{' '}
                    <span className="text-text-secondary">{String(count)}</span>
                  </span>
                ))}
                {memuHealth.database?.total_categories > 0 && (
                  <span className="text-xs px-2 py-1 bg-surface border border-border-subtle rounded">
                    <span className="text-text-muted">categories:</span>{' '}
                    <span className="text-text-secondary">{memuHealth.database.total_categories}</span>
                  </span>
                )}
                {memuHealth.database?.total_resources > 0 && (
                  <span className="text-xs px-2 py-1 bg-surface border border-border-subtle rounded">
                    <span className="text-text-muted">resources:</span>{' '}
                    <span className="text-text-secondary">{memuHealth.database.total_resources}</span>
                  </span>
                )}
                {memuHealth.database?.events_missing_happened_at > 0 && (
                  <span className="text-xs px-2 py-1 bg-warning-bg border border-warning-border rounded text-warning">
                    {memuHealth.database.events_missing_happened_at} events missing happened_at
                  </span>
                )}
              </div>
            )}

            {/* In-flight operations */}
            {memuHealth.in_flight?.length > 0 && (
              <div className="mb-3 p-3 bg-info-bg border border-info-border rounded-lg">
                <div className="text-xs text-info mb-1">In-flight operations:</div>
                {memuHealth.in_flight.map((op: any, i: number) => (
                  <div key={i} className="text-xs text-text-secondary">
                    {op.operation} — <span className="text-text-muted">{op.description}</span> ({op.elapsed_s}s)
                  </div>
                ))}
              </div>
            )}

            {/* Operation stats table */}
            <div className="border border-border-subtle rounded-lg overflow-hidden">
              <table className="w-full text-sm">
                <thead>
                  <tr className="bg-surface text-text-muted">
                    <th className="text-left px-4 py-2 font-medium">Operation</th>
                    <th className="text-left px-4 py-2 font-medium">Calls</th>
                    <th className="text-left px-4 py-2 font-medium">Avg Duration</th>
                    <th className="text-left px-4 py-2 font-medium">Errors</th>
                    <th className="text-left px-4 py-2 font-medium">Last Error</th>
                  </tr>
                </thead>
                <tbody>
                  {Object.entries(memuHealth.operations || {}).map(([name, stats]: [string, any]) => (
                    <tr key={name} className="border-t border-border-subtle hover:bg-surface">
                      <td className="px-4 py-2 font-mono text-text-secondary">{name}</td>
                      <td className="px-4 py-2 text-text-secondary">{stats.call_count}</td>
                      <td className="px-4 py-2 text-text-dim">
                        {stats.call_count > 0 ? `${stats.avg_duration_s}s` : '-'}
                      </td>
                      <td className="px-4 py-2">
                        {stats.error_count > 0
                          ? <span className="text-hue-red">{stats.error_count}</span>
                          : <span className="text-text-dim">0</span>
                        }
                      </td>
                      <td className="px-4 py-2 text-hue-red text-xs truncate max-w-xs">{stats.last_error || ''}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </section>
        )}

        {/* Memorization Sweep */}
        {data.memorization && (
          <section>
            <h2 className="text-sm font-medium text-text-muted mb-3 flex items-center gap-2">
              <Brain size={14} /> Memorization Sweep
            </h2>
            <div className="grid grid-cols-2 md:grid-cols-4 gap-3 mb-3">
              <InfoCard icon={Clock} label="Interval" value={`${data.memorization.interval_minutes}m`} />
              <InfoCard icon={Activity} label="Total Runs" value={String(data.memorization.total_runs)} />
              <InfoCard icon={Database} label="Pending" value={String(data.memorization.sessions_pending)} />
              <InfoCard icon={Activity} label="Errors" value={String(data.memorization.total_errors)} />
            </div>

            {/* Last run details */}
            <div className="flex items-center gap-3 mb-3">
              <div className="flex-1 p-3 bg-surface border border-border-subtle rounded-lg">
                <div className="text-xs text-text-dim mb-1">Last run</div>
                <div className="text-sm text-text-secondary">
                  {data.memorization.last_run_at
                    ? new Date(data.memorization.last_run_at).toLocaleString()
                    : 'Not yet'}
                </div>
                {data.memorization.last_result && !data.memorization.last_result.error && (
                  <div className="text-xs text-text-dim mt-1">
                    {data.memorization.last_result.sessions_indexed > 0
                      ? `${data.memorization.last_result.sessions_indexed} sessions, ${data.memorization.last_result.messages_indexed} messages indexed`
                      : 'Nothing to index'}
                  </div>
                )}
                {data.memorization.last_result?.error && (
                  <div className="text-xs text-hue-red mt-1 truncate">
                    Error: {data.memorization.last_result.error}
                  </div>
                )}
              </div>
              <RunButton
                onClick={async () => { await api.triggerMemorizationSweep(); await load(); }}
                label="Run now"
                title="Run memorization sweep now"
              />
            </div>
          </section>
        )}

        {/* External Agents — Codex / Claude Code / ... */}
        <ExternalAgentsSection />

        {/* Cron Logs */}
        <section>
          <h2 className="text-sm font-medium text-text-muted mb-3 flex items-center gap-2">
            <Clock size={14} /> Cron Logs
          </h2>
          {cronLogs.length === 0 ? (
            <div className="text-text-faint text-sm">No cron logs</div>
          ) : (
            <div className="border border-border-subtle rounded-lg overflow-hidden">
              <table className="w-full text-sm">
                <thead>
                  <tr className="bg-surface text-text-muted">
                    <th className="text-left px-4 py-2 font-medium">Job</th>
                    <th className="text-left px-4 py-2 font-medium">Status</th>
                    <th className="text-left px-4 py-2 font-medium">Started</th>
                    <th className="text-left px-4 py-2 font-medium">Reason</th>
                  </tr>
                </thead>
                <tbody>
                  {cronLogs.map((log) => (
                    <tr key={log.id} className="border-t border-border-subtle hover:bg-surface">
                      <td className="px-4 py-2 font-mono text-text-secondary">{log.job_id}</td>
                      <td className="px-4 py-2">
                        <StatusBadge status={log.status} />
                      </td>
                      <td className="px-4 py-2 text-text-dim">{log.started_at}</td>
                      {/* The reason of a run that was stopped or missed is not an error. */}
                      <td className={`px-4 py-2 text-xs truncate max-w-xs ${log.status === 'error' ? 'text-hue-red' : 'text-text-dim'}`}>
                        {log.error || ''}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </section>

        <div className="text-xs text-text-faint pt-2">
          Workspace: {data.workspace} | Sessions: {data.sessions_count}
        </div>
      </div>
    </div>
  );
}

function InfoCard({ icon: Icon, label, value }: { icon: typeof Server; label: string; value: string }) {
  return (
    <div className="p-3 bg-surface border border-border-subtle rounded-lg">
      <div className="flex items-center gap-1.5 text-xs text-text-dim mb-1">
        <Icon size={12} /> {label}
      </div>
      <div className="text-sm text-text-secondary truncate">{value}</div>
    </div>
  );
}
