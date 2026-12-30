import { useEffect, useId, useState } from 'react';
import { useParams, useNavigate } from 'react-router-dom';
import { ArrowLeft, Save, Trash2, Zap, CheckCircle, XCircle, Clock, FileText } from '../components/ui/icons';
import { useSkillsStore } from '../stores/skillsStore';
import { apiErrorSentence } from '../api/client';
import { Badge, Button, IconButton, Modal, TextArea } from '../components/ui';
import { isPinned, isProvided, providedOf, showsReleasePanel, skillSwitchNote } from './skillSources';
import { SkillSwitchNote } from './SkillSwitchNote';
import { LibraryReleasePanel } from './LibraryReleasePanel';

function UsageBar({ total, success }: { total: number; success: number }) {
  if (total === 0) return null;
  const pct = Math.round((success / total) * 100);
  return (
    <div className="w-full bg-surface-raised rounded-full h-1.5">
      <div
        className={`h-1.5 rounded-full ${pct >= 90 ? 'bg-success' : pct >= 70 ? 'bg-warning' : 'bg-error'}`}
        style={{ width: `${pct}%` }}
      />
    </div>
  );
}

export function SkillDetailPage() {
  const { skillId } = useParams<{ skillId: string }>();
  const navigate = useNavigate();
  const { selectedSkill, detailLoading, actionLoading, loadSkill, updateSkill, deleteSkill, toggleSkill, clearSelectedSkill } = useSkillsStore();
  const [editContent, setEditContent] = useState('');
  const [hasChanges, setHasChanges] = useState(false);
  // Why the last save did not change the skill. The edits stay unsaved.
  const [saveError, setSaveError] = useState<string | null>(null);
  const [showDeleteConfirm, setShowDeleteConfirm] = useState(false);
  const switchNoteId = useId();
  const filesHeadingId = useId();

  useEffect(() => {
    if (skillId) loadSkill(decodeURIComponent(skillId));
    return () => clearSelectedSkill();
  }, [skillId]);

  useEffect(() => {
    if (selectedSkill) {
      setEditContent(selectedSkill.raw);
      setHasChanges(false);
      setSaveError(null);
    }
  }, [selectedSkill]);

  const handleSave = async () => {
    if (!selectedSkill || !hasChanges) return;
    setSaveError(null);
    try {
      await updateSkill(selectedSkill.id, editContent);
      setHasChanges(false);
    } catch (e) {
      setSaveError(apiErrorSentence(e) ?? 'The request failed. Try again.');
    }
  };

  const handleDelete = async () => {
    if (!selectedSkill) return;
    await deleteSkill(selectedSkill.id);
    navigate('/skills');
  };

  if (detailLoading) {
    return (
      <div className="flex-1 flex items-center justify-center">
        <div className="text-sm text-text-dim">Loading skill...</div>
      </div>
    );
  }

  if (!selectedSkill) {
    return (
      <div className="flex-1 flex items-center justify-center">
        <div className="text-sm text-text-dim">Skill not found</div>
      </div>
    );
  }

  // A skill of any source but the workspace is read only: the server refuses
  // to change or delete it.
  const readOnly = isProvided(selectedSkill.source);
  const provider = readOnly ? providedOf(selectedSkill) : null;
  // A skill that its source made required: on, and the switch is locked.
  const locked = !!selectedSkill.locked;
  const switchNote = skillSwitchNote(selectedSkill);
  const stats = selectedSkill.stats;
  const successRate = stats.total_invocations > 0
    ? Math.round((stats.success_count / stats.total_invocations) * 100)
    : null;

  return (
    <div className="flex-1 flex flex-col h-full overflow-hidden">
      {/* Header */}
      <div className="flex items-center justify-between px-4 py-3 border-b border-border shrink-0">
        <div className="flex items-center gap-3">
          <IconButton label="Back to skills" onClick={() => navigate('/skills')}>
            <ArrowLeft size={16} />
          </IconButton>
          <div>
            <div className="flex items-center gap-2">
              <h1 className="text-sm font-medium text-text">{selectedSkill.name}</h1>
              <Badge>v{selectedSkill.version}</Badge>
              {provider && <Badge tone="accent">{provider.badge}</Badge>}
              {isPinned(selectedSkill) && <Badge>Pinned</Badge>}
            </div>
            <p className="text-2xs text-text-dim mt-0.5">{selectedSkill.id}</p>
            {switchNote && <SkillSwitchNote note={switchNote} skill={selectedSkill} id={switchNoteId} className="mt-1" />}
          </div>
        </div>
        <div className="flex items-center gap-2">
          {/* A state readout that toggles: `success` when on, plain when off.
              Not `pill active` — accent would read as a selected filter. */}
          <Button
            variant={selectedSkill.enabled ? 'success' : 'secondary'}
            size="xs"
            aria-pressed={selectedSkill.enabled}
            disabled={locked}
            aria-describedby={switchNote ? switchNoteId : undefined}
            onClick={() => toggleSkill(selectedSkill.id, !selectedSkill.enabled)}
          >
            {selectedSkill.enabled ? 'Enabled' : 'Disabled'}
          </Button>
          {hasChanges && !readOnly && (
            <Button variant="primary" size="xs" onClick={handleSave} disabled={actionLoading}>
              <Save size={12} />
              Save
            </Button>
          )}
          {!readOnly && (
            <IconButton
              label="Delete skill"
              variant="dangerGhost"
              size="xs"
              onClick={() => setShowDeleteConfirm(true)}
            >
              <Trash2 size={12} />
            </IconButton>
          )}
        </div>
      </div>

      {/* Body */}
      <div className="flex-1 flex overflow-hidden">
        {/* Editor */}
        <div className="flex-1 flex flex-col overflow-hidden border-r border-border">
          <div className="px-4 py-2 border-b border-border flex items-center gap-2">
            <FileText size={12} className="text-text-dim" />
            <span className="text-xs text-text-muted">SKILL.md</span>
            {hasChanges && <span className="text-2xs text-hue-amber">unsaved</span>}
            {provider && (
              <span className="text-2xs text-text-dim">{provider.readOnlyNote}</span>
            )}
          </div>
          {saveError && (
            <p role="alert" className="px-4 py-2 border-b border-border text-2xs text-error">
              Not saved: {saveError}
            </p>
          )}
          {/* `bare`: a full-bleed editor pane, so no surface, border or radius
              — FIELD_BARE leaves the spacing and colour to this call site. */}
          <TextArea
            bare
            readOnly={readOnly}
            value={editContent}
            onChange={e => { setEditContent(e.target.value); setHasChanges(true); }}
            className="flex-1 text-text-secondary text-xs font-mono p-4 leading-relaxed"
            spellCheck={false}
            onKeyDown={e => {
              if ((e.metaKey || e.ctrlKey) && e.key === 's') {
                e.preventDefault();
                handleSave();
              }
            }}
          />
        </div>

        {/* Side Panel */}
        <div className="w-[300px] shrink-0 overflow-y-auto bg-surface">
          {showsReleasePanel(selectedSkill) && <LibraryReleasePanel skill={selectedSkill} />}
          {/* Stats */}
          <div className="p-4 border-b border-border">
            <h3 className="text-xs font-medium text-text-muted mb-3">Usage Statistics</h3>
            <div className="space-y-2">
              <div className="flex items-center justify-between">
                <div className="flex items-center gap-1 text-xs text-text-muted">
                  <Zap size={10} />
                  <span>Invocations</span>
                </div>
                <span className="text-xs text-text font-mono">{stats.total_invocations}</span>
              </div>
              {successRate !== null && (
                <>
                  <div className="flex items-center justify-between">
                    <div className="flex items-center gap-1 text-xs text-text-muted">
                      <CheckCircle size={10} />
                      <span>Success Rate</span>
                    </div>
                    <span className={`text-xs font-mono ${successRate >= 90 ? 'text-hue-emerald' : 'text-hue-amber'}`}>
                      {successRate}%
                    </span>
                  </div>
                  <UsageBar total={stats.total_invocations} success={stats.success_count} />
                </>
              )}
              {stats.avg_duration_ms != null && (
                <div className="flex items-center justify-between">
                  <div className="flex items-center gap-1 text-xs text-text-muted">
                    <Clock size={10} />
                    <span>Avg Duration</span>
                  </div>
                  <span className="text-xs text-text font-mono">{stats.avg_duration_ms}ms</span>
                </div>
              )}
              {stats.last_used && (
                <div className="flex items-center justify-between">
                  <span className="text-xs text-text-muted">Last Used</span>
                  <span className="text-xs text-text">{new Date(stats.last_used).toLocaleString()}</span>
                </div>
              )}
            </div>
          </div>

          {/* Metadata */}
          <div className="p-4 border-b border-border">
            <h3 className="text-xs font-medium text-text-muted mb-3">Metadata</h3>
            <div className="space-y-2 text-xs">
              <div className="flex justify-between">
                <span className="text-text-dim">User Invocable</span>
                <span className={selectedSkill.user_invocable ? 'text-hue-emerald' : 'text-text-dim'}>
                  {selectedSkill.user_invocable ? 'Yes' : 'No'}
                </span>
              </div>
              <div className="flex justify-between">
                <span className="text-text-dim">Model Invocable</span>
                <span className={selectedSkill.model_invocable ? 'text-hue-emerald' : 'text-text-dim'}>
                  {selectedSkill.model_invocable ? 'Yes' : 'No'}
                </span>
              </div>
              {selectedSkill.allowed_tools && (
                <div>
                  <span className="text-text-dim">Allowed Tools</span>
                  <div className="flex flex-wrap gap-1 mt-1">
                    {selectedSkill.allowed_tools.map(t => (
                      <Badge key={t}>{t}</Badge>
                    ))}
                  </div>
                </div>
              )}
            </div>
          </div>

          {/* Files: each file other than SKILL.md and scripts/ */}
          {selectedSkill.files.length > 0 && (
            <section aria-labelledby={filesHeadingId} className="p-4 border-b border-border">
              <h3 id={filesHeadingId} className="text-xs font-medium text-text-muted mb-2">Files</h3>
              <ul className="space-y-1">
                {selectedSkill.files.map(path => (
                  <li key={path} className="text-xs text-accent font-mono truncate">{path}</li>
                ))}
              </ul>
            </section>
          )}

          {/* Recent Usage */}
          {selectedSkill.recent_usage.length > 0 && (
            <div className="p-4">
              <h3 className="text-xs font-medium text-text-muted mb-2">Recent Usage</h3>
              <div className="space-y-2">
                {selectedSkill.recent_usage.map(u => (
                  <div key={u.id} className="flex items-center justify-between text-2xs">
                    <div className="flex items-center gap-1.5">
                      {u.success ? (
                        <CheckCircle size={10} className="text-hue-emerald" />
                      ) : (
                        <XCircle size={10} className="text-hue-red" />
                      )}
                      <span className="text-text-muted">{u.invoked_by}</span>
                    </div>
                    <div className="flex items-center gap-2 text-text-dim">
                      {u.duration_ms != null && <span>{u.duration_ms}ms</span>}
                      <span>{new Date(u.created_at).toLocaleString()}</span>
                    </div>
                  </div>
                ))}
              </div>
            </div>
          )}
        </div>
      </div>

      {/* Delete Confirmation */}
      <Modal
        open={showDeleteConfirm}
        onClose={() => setShowDeleteConfirm(false)}
        title="Delete Skill"
        size="sm"
        footer={
          <>
            <Button variant="ghost" onClick={() => setShowDeleteConfirm(false)}>
              Cancel
            </Button>
            <Button variant="dangerSolid" onClick={handleDelete} disabled={actionLoading}>
              {actionLoading ? 'Deleting...' : 'Delete'}
            </Button>
          </>
        }
      >
        <p className="px-5 py-4 text-xs text-text-muted">
          This will permanently delete <strong>{selectedSkill.name}</strong> and all its files. This cannot be undone.
        </p>
      </Modal>
    </div>
  );
}
