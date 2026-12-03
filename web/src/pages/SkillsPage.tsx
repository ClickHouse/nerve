import { useEffect, useId, useState } from 'react';
import { useNavigate } from 'react-router-dom';
import { Plus, RefreshCw, Zap, CheckCircle, XCircle, Clock } from '../components/ui/icons';
import { useSkillsStore, type Skill } from '../stores/skillsStore';
import { Badge, Button, Modal, TextArea, TextField } from '../components/ui';
import { groupProvided, isProvided, providedSource, skillSwitchNote } from './skillSources';
import { SkillSwitchNote } from './SkillSwitchNote';

function SkillCard({ skill, headingLevel }: { skill: Skill; headingLevel: 3 | 4 }) {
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
            {provided && <Badge tone="accent">{providedSource(skill.source).badge}</Badge>}
          </div>
          <p className="text-xs text-text-muted mt-1 line-clamp-2">{skill.description}</p>
          {switchNote && <SkillSwitchNote note={switchNote} skill={skill} id={switchNoteId} className="mt-2" />}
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
  const { skills, loading, showCreateDialog, loadSkills, syncSkills, setShowCreateDialog, actionLoading } = useSkillsStore();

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
          <Button variant="primary" size="xs" onClick={() => setShowCreateDialog(true)}>
            <Plus size={12} />
            New Skill
          </Button>
        </div>
      </div>

      {/* Content */}
      <div className="flex-1 overflow-y-auto p-4">
        {loading ? (
          <div className="text-center text-text-dim text-sm py-12">Loading skills...</div>
        ) : skills.length === 0 ? (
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
