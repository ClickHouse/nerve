import { useEffect, useId, useState } from 'react';
import { useNavigate } from 'react-router-dom';
import { Plus, RefreshCw, Zap, CheckCircle, XCircle, Clock, Search, ExternalLink, AlertTriangle } from '../components/ui/icons';
import { useSkillsStore, type LibraryState, type Skill } from '../stores/skillsStore';
import { Badge, Button, Modal, TextArea, TextField } from '../components/ui';
import { apiErrorDetail } from '../api/client';
import { groupProvided, isPinned, isProvided, isRemovable, libraryOriginNote, managedByLink, pinNote, providedOf, skillSwitchNote } from './skillSources';
import { SkillSwitchNote } from './SkillSwitchNote';

/** The sentence of a failed request: `detail.message` of Nerve, else `fallback`. */
export function errorMessage(e: unknown, fallback: string): string {
  const message = apiErrorDetail(e)?.message;
  return typeof message === 'string' ? message : fallback;
}

/** How a library skill got on this agent: the console link of a console
 * install, and "Remove" for an install from the console or from this
 * agent. */
function LibraryOrigin({ skill }: { skill: Skill }) {
  const { library, removeLibraryItem } = useSkillsStore();
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const note = libraryOriginNote(skill);
  if (!note) return null;
  const link = skill.installed_by === 'console' ? managedByLink(skill.managed_by) : null;
  const canRemove = isRemovable(skill.installed_by) && !!library?.changes_allowed;
  const remove = async () => {
    setBusy(true);
    setError(null);
    try {
      await removeLibraryItem(skill.id);
    } catch (e) {
      setError(errorMessage(e, 'The skill was not removed.'));
    } finally {
      setBusy(false);
    }
  };
  return (
    <div className="mt-1 text-2xs text-text-muted">
      <p className="flex flex-wrap items-center gap-x-3 gap-y-1">
        {note && <span>{note}</span>}
        {link && skill.managed_by && (
          <a
            href={link}
            target="_blank"
            rel="noopener noreferrer"
            onClick={(e) => e.stopPropagation()}
            className="inline-flex items-center gap-1 text-accent underline underline-offset-2"
          >
            Managed by {skill.managed_by.name}{' '}
            <ExternalLink size={10} aria-hidden="true" />
            <span className="sr-only">(opens in a new tab)</span>
          </a>
        )}
        {canRemove && (
          <Button
            variant="link"
            size="xs"
            disabled={busy}
            onClick={(e) => { e.stopPropagation(); void remove(); }}
            aria-label={`Remove ${skill.name} from this agent`}
          >
            Remove
          </Button>
        )}
      </p>
      {error && <p role="alert" className="text-error mt-1">{error}</p>}
    </div>
  );
}

/** The pin of a library skill: why a pin is not in effect, and the newer
 * version that a pinned skill can update to. */
function LibraryPinState({ skill }: { skill: Skill }) {
  const { library } = useSkillsStore();
  const note = pinNote(skill, skill.managed_by?.name ?? library?.managed_by?.name);
  const latest = skill.source === 'library' ? skill.latest : null;
  if (!note && !latest) return null;
  return (
    <div className="mt-1 text-2xs">
      {note && <p className="text-text-muted">{note}</p>}
      {latest && <p className="text-text">Version {latest.version} is available.</p>}
    </div>
  );
}

/** A pinned skill whose files Nerve could not get: "Follow updates", and
 * "Update to X" for a newer version. The changes of the newer version are
 * on the detail page, which this skill does not have now. */
function FailedPinActions({ skill }: { skill: Skill }) {
  const { library, pinLibraryItem, followLibraryUpdates } = useSkillsStore();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  if (!library?.changes_allowed || !skill.pin) return null;
  const run = async (action: () => Promise<void>, fallback: string) => {
    setBusy(true);
    setError(null);
    try {
      await action();
    } catch (e) {
      setError(errorMessage(e, fallback));
    } finally {
      setBusy(false);
    }
  };
  const latest = skill.latest;
  return (
    <div className="mt-2 text-2xs">
      <p className="flex flex-wrap items-center gap-x-3 gap-y-1">
        {latest && (
          <Button
            variant="link"
            size="xs"
            disabled={busy}
            onClick={() => void run(() => pinLibraryItem(skill.id, latest.version, latest.digest), 'The skill was not updated.')}
          >
            Update to {latest.version}
          </Button>
        )}
        <Button
          variant="link"
          size="xs"
          disabled={busy}
          onClick={() => void run(() => followLibraryUpdates(skill.id), 'The pin was not removed.')}
        >
          Follow updates
        </Button>
      </p>
      {error && <p role="alert" className="text-error mt-1">{error}</p>}
    </div>
  );
}

/** A library item that Nerve serves but whose files it could not get. It
 * has no detail page and no switch. */
function FailedSkillCard({ skill, headingLevel }: { skill: Skill; headingLevel: 3 | 4 }) {
  const Heading = headingLevel === 4 ? 'h4' : 'h3';
  const noteId = useId();
  // A required item says who requires it, with the console link.
  const requiredNote = skill.locked ? skillSwitchNote(skill) : undefined;
  return (
    <div className="bg-surface-raised border border-border rounded-lg p-4">
      <div className="flex items-center gap-2">
        <Heading className="text-sm font-medium text-text truncate">{skill.name}</Heading>
        <Badge>v{skill.version}</Badge>
        <Badge tone="accent">{providedOf(skill).badge}</Badge>
        <Badge tone="danger"><AlertTriangle size={10} aria-hidden="true" />Failed</Badge>
        {isPinned(skill) && <Badge>Pinned</Badge>}
      </div>
      <p className="text-xs text-text-muted mt-1 line-clamp-2">{skill.description}</p>
      <p className="text-2xs text-text-muted mt-2">
        Nerve could not get the files of this skill. It tries again at the next library read.
      </p>
      {requiredNote && <SkillSwitchNote note={requiredNote} skill={skill} id={noteId} className="mt-2" />}
      <LibraryOrigin skill={skill} />
      <LibraryPinState skill={skill} />
      <FailedPinActions skill={skill} />
    </div>
  );
}

function SkillCard({ skill, headingLevel }: { skill: Skill; headingLevel: 3 | 4 }) {
  if (skill.failed) return <FailedSkillCard skill={skill} headingLevel={headingLevel} />;
  return <ServedSkillCard skill={skill} headingLevel={headingLevel} />;
}

function ServedSkillCard({ skill, headingLevel }: { skill: Skill; headingLevel: 3 | 4 }) {
  const navigate = useNavigate();
  const { toggleSkill } = useSkillsStore();
  const Heading = headingLevel === 4 ? 'h4' : 'h3';
  const provided = isProvided(skill.source);
  // A skill that its source made required: on, and the switch is locked.
  const locked = !!skill.locked;
  const switchNote = skillSwitchNote(skill);
  const switchNoteId = useId();
  const successRate = skill.total_invocations > 0
    ? Math.round((skill.success_count / skill.total_invocations) * 100)
    : null;

  return (
    <div
      className="bg-surface-raised border border-border rounded-lg p-4 hover:border-border cursor-pointer transition-colors"
      onClick={() => navigate(`/skills/${encodeURIComponent(skill.id)}`)}
    >
      <div className="flex items-start justify-between mb-2">
        <div className="flex-1 min-w-0">
          <div className="flex items-center gap-2">
            <Heading className="text-sm font-medium text-text truncate">{skill.name}</Heading>
            <Badge>v{skill.version}</Badge>
            {provided && <Badge tone="accent">{providedOf(skill).badge}</Badge>}
            {isPinned(skill) && <Badge>Pinned</Badge>}
          </div>
          <p className="text-xs text-text-muted mt-1 line-clamp-2">{skill.description}</p>
          {switchNote && <SkillSwitchNote note={switchNote} skill={skill} id={switchNoteId} className="mt-2" />}
          <LibraryOrigin skill={skill} />
          <LibraryPinState skill={skill} />
        </div>
        {/* A switch, not an icon button: the track *is* the control, so there
            is no glyph for `IconButton` to take as children.

            `bg-success-solid`, not `bg-success`: the white knob has to stay
            legible on the track, and the bare token is a feedback *foreground*
            — pale mint in dark mode, where the knob would vanish.

            A locked switch is disabled and names the reason with
            `aria-describedby`. */}
        <button
          type="button"
          onClick={(e) => { e.stopPropagation(); toggleSkill(skill.id, !skill.enabled); }}
          disabled={locked}
          className={`ml-3 w-8 h-4 rounded-full transition-colors flex items-center shrink-0 cursor-pointer disabled:cursor-not-allowed disabled:opacity-60 ${
            skill.enabled ? 'bg-success-solid justify-end' : 'bg-border-subtle justify-start'
          }`}
          title={locked ? switchNote : skill.enabled ? 'Enabled' : 'Disabled'}
          aria-label={`Enable ${skill.name}`}
          aria-pressed={skill.enabled}
          aria-describedby={switchNote ? switchNoteId : undefined}
        >
          <div className="w-3 h-3 rounded-full bg-white mx-0.5" />
        </button>
      </div>

      <div className="flex items-center gap-4 mt-3 text-2xs text-text-dim">
        <div className="flex items-center gap-1">
          <Zap size={10} />
          <span>{skill.total_invocations} uses</span>
        </div>
        {successRate !== null && (
          <div className="flex items-center gap-1">
            {successRate >= 90 ? <CheckCircle size={10} className="text-hue-emerald" /> : <XCircle size={10} className="text-hue-amber" />}
            <span>{successRate}%</span>
          </div>
        )}
        {skill.last_used && (
          <div className="flex items-center gap-1">
            <Clock size={10} />
            <span>{new Date(skill.last_used).toLocaleDateString()}</span>
          </div>
        )}
        {!skill.enabled && (
          <span className="text-hue-amber/70">disabled</span>
        )}
      </div>
    </div>
  );
}

function SkillGrid({ skills, headingLevel }: { skills: Skill[]; headingLevel: 3 | 4 }) {
  return (
    <div className="grid gap-3 grid-cols-1 md:grid-cols-2 xl:grid-cols-3">
      {skills.map(skill => (
        <SkillCard key={skill.id} skill={skill} headingLevel={headingLevel} />
      ))}
    </div>
  );
}

/** "Provided": the read-only skills, one group for each source. A person can
 * turn them on and off, except a skill that its source made required, and
 * cannot change or delete them. */
function ProvidedSection({ skills }: { skills: Skill[] }) {
  const headingId = useId();
  const groups = groupProvided(skills);
  if (groups.length === 0) return null;
  const anyLocked = groups.some(group => group.skills.some(skill => skill.locked));
  return (
    <section aria-labelledby={headingId} className="space-y-3">
      <div>
        <h2 id={headingId} className="text-xs font-medium text-text-muted uppercase tracking-wide">
          Provided
        </h2>
        <p className="text-2xs text-text-dim mt-0.5">
          Read-only skills. You can turn them on or off.
          {anyLocked && ' A skill that your organization requires stays on.'}
        </p>
      </div>
      {groups.map(group => (
        <ProvidedGroupSection key={group.source} heading={group.heading} skills={group.skills} />
      ))}
    </section>
  );
}

function ProvidedGroupSection({ heading, skills }: { heading: string; skills: Skill[] }) {
  const headingId = useId();
  return (
    <section aria-labelledby={headingId} className="space-y-2">
      <h3 id={headingId} className="text-xs text-text-secondary">{heading}</h3>
      <SkillGrid skills={skills} headingLevel={4} />
    </section>
  );
}

/** The library skills that the organization suspended, each with its
 * reason: the agent does not get them until the organization resumes them.
 * The name and the reason are text of the organization, shown as plain
 * text. */
function SuspendedSection({ library }: { library: LibraryState | null }) {
  const headingId = useId();
  const suspended = library?.suspended ?? [];
  if (suspended.length === 0) return null;
  const organization = library?.managed_by?.name || 'Your organization';
  return (
    <section aria-labelledby={headingId} className="space-y-2">
      <h2 id={headingId} className="text-xs font-medium text-text-muted uppercase tracking-wide">
        Suspended
      </h2>
      <ul className="grid gap-3 grid-cols-1 md:grid-cols-2 xl:grid-cols-3">
        {suspended.map(item => (
          <li key={item.id} className="bg-surface-raised border border-border rounded-lg p-4">
            <div className="flex items-center gap-2">
              <h3 className="text-sm font-medium text-text truncate">{item.name}</h3>
              <Badge tone="warning"><AlertTriangle size={10} aria-hidden="true" />Suspended</Badge>
            </div>
            <p className="text-2xs text-text-dim mt-0.5">{item.id}</p>
            <p className="text-xs text-text-muted mt-2">
              {organization} suspended this skill. This agent does not use it until it is resumed.
            </p>
            <p className="text-xs text-text-muted mt-1">Reason: {item.reason}</p>
          </li>
        ))}
      </ul>
    </section>
  );
}

function OwnSection({ skills }: { skills: Skill[] }) {
  const headingId = useId();
  return (
    <section aria-labelledby={headingId} className="space-y-3">
      <h2 id={headingId} className="text-xs font-medium text-text-muted uppercase tracking-wide">
        This agent's skills
      </h2>
      {skills.length === 0 ? (
        <p className="text-xs text-text-faint">
          This agent has no skills of its own yet. Skills are stored as SKILL.md
          files in <code className="text-accent">workspace/skills/</code>.
        </p>
      ) : (
        <SkillGrid skills={skills} headingLevel={3} />
      )}
    </section>
  );
}

function CreateSkillDialog() {
  const { createSkill, actionLoading, setShowCreateDialog } = useSkillsStore();
  const navigate = useNavigate();
  const [name, setName] = useState('');
  const [description, setDescription] = useState('');
  const [content, setContent] = useState('');

  const handleCreate = async () => {
    if (!name.trim() || !description.trim()) return;
    const id = await createSkill({ name: name.trim(), description: description.trim(), content: content.trim() });
    if (id) {
      navigate(`/skills/${encodeURIComponent(id)}`);
    }
  };

  return (
    <Modal
      open
      onClose={() => setShowCreateDialog(false)}
      title="New Skill"
      size="lg"
      // Three fields of typing behind a backdrop click is too much to lose.
      closeOnBackdrop={false}
      footer={
        <>
          <Button variant="ghost" onClick={() => setShowCreateDialog(false)}>
            Cancel
          </Button>
          <Button
            variant="primary"
            onClick={handleCreate}
            disabled={!name.trim() || !description.trim() || actionLoading}
          >
            {actionLoading ? 'Creating...' : 'Create Skill'}
          </Button>
        </>
      }
    >
      <div className="p-4 space-y-3">
        <div>
          <label className="text-xs text-text-muted block mb-1">Name</label>
          <TextField
            value={name} onChange={e => setName(e.target.value)}
            placeholder="e.g. code-review"
            autoFocus
          />
        </div>
        <div>
          <label className="text-xs text-text-muted block mb-1">Description</label>
          <TextArea
            value={description} onChange={e => setDescription(e.target.value)}
            resizable
            className="min-h-[60px]"
            placeholder='This skill should be used when the user asks to "review code"...'
          />
        </div>
        <div>
          <label className="text-xs text-text-muted block mb-1">Instructions (optional)</label>
          <TextArea
            value={content} onChange={e => setContent(e.target.value)}
            resizable
            className="min-h-[120px] font-mono text-xs"
            placeholder="Markdown instructions for the agent..."
          />
        </div>
      </div>
    </Modal>
  );
}

export function SkillsPage() {
  const { skills, library, loading, showCreateDialog, loadSkills, syncSkills, setShowCreateDialog, actionLoading } = useSkillsStore();
  const navigate = useNavigate();

  useEffect(() => { loadSkills(); }, []);

  return (
    <div className="flex-1 flex flex-col h-full overflow-hidden">
      {/* Header */}
      <div className="flex items-center justify-between px-4 py-3 border-b border-border shrink-0">
        <div className="flex items-center gap-2">
          <h1 className="text-sm font-medium text-text">Skills</h1>
          <Badge>{skills.length}</Badge>
        </div>
        <div className="flex items-center gap-2">
          <Button
            variant="subtle"
            size="xs"
            onClick={syncSkills}
            disabled={actionLoading}
            title="Re-scan filesystem for new skills"
          >
            <RefreshCw size={12} className={actionLoading ? 'animate-spin' : ''} />
            Sync
          </Button>
          {library?.offered && (
            <Button variant="subtle" size="xs" onClick={() => navigate('/library')}>
              <Search size={12} />
              Browse library
            </Button>
          )}
          <Button variant="primary" size="xs" onClick={() => setShowCreateDialog(true)}>
            <Plus size={12} />
            New Skill
          </Button>
        </div>
      </div>

      {/* Content */}
      <div className="flex-1 overflow-y-auto p-4 space-y-6">
        {!loading && <SuspendedSection library={library} />}
        {loading ? (
          <div className="text-center text-text-dim text-sm py-12">Loading skills...</div>
        ) : skills.length === 0 && !library?.suspended?.length ? (
          <div className="text-center py-12">
            <Zap size={32} className="mx-auto text-text-faint mb-3" />
            <p className="text-sm text-text-dim mb-1">No skills yet</p>
            <p className="text-xs text-text-faint">
              Create skills to extend the agent with specialized workflows.
              <br />
              Skills are stored as SKILL.md files in <code className="text-accent">workspace/skills/</code>
            </p>
          </div>
        ) : (
          <div className="space-y-6">
            <OwnSection skills={skills.filter(skill => !isProvided(skill.source))} />
            <ProvidedSection skills={skills} />
          </div>
        )}
      </div>

      {showCreateDialog && <CreateSkillDialog />}
    </div>
  );
}
