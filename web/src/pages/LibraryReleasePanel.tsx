import { lazy, Suspense, useId, useState } from 'react';
import { useNavigate } from 'react-router-dom';
import { api, apiErrorCode, type LibraryOffer } from '../api/client';
import { Button, Modal } from '../components/ui';
import { useSkillsStore, type SkillDetail } from '../stores/skillsStore';
import { errorMessage } from './SkillsPage';
import { isRemovable, pinNote } from './skillSources';

// The diff renderer is a large chunk: it loads with the first diff.
const DiffView = lazy(() => import('../components/Chat/DiffView').then((m) => ({ default: m.DiffView })));

/** The slug of a library item id: `@nerve/deck` gives `deck`. */
function slugOf(id: string): string {
  return id.slice(id.indexOf('/') + 1);
}

/**
 * The release of a library skill on its detail page: whether it follows
 * updates or is pinned, a pin that is not in effect and why, the newer
 * version of a pinned skill with its changes, and "Make own copy". Each
 * pin names the release that the page shows; the library refuses it when
 * that is not the current release, and the page loads the skill again.
 * A skill that the organization requires has the panel only for its pin.
 */
export function LibraryReleasePanel({ skill }: { skill: SkillDetail }) {
  const navigate = useNavigate();
  const { managed_by } = skill;
  const { pinLibraryItem, followLibraryUpdates, copyLibraryItem, reloadLibrarySkill } = useSkillsStore();
  const headingId = useId();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [offer, setOffer] = useState<LibraryOffer | null>(null);
  const [offerOpen, setOfferOpen] = useState(false);
  const [copyOpen, setCopyOpen] = useState(false);
  const pin = skill.pin ?? null;
  const latest = skill.latest ?? null;
  const digest = skill.digest ?? '';
  // The release that the agent has: a library skill has a version number.
  const version = Number(skill.version);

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

  /** Pin the release `releaseVersion`, `releaseDigest`. When the library has another
   * release now, the store loads the skill again, and the changes dialog
   * closes with the release that it showed: the person sees the new
   * release before a new pin. */
  const pinRelease = (releaseVersion: number, releaseDigest: string, fallback: string) => run(async () => {
    try {
      await pinLibraryItem(skill.id, releaseVersion, releaseDigest);
    } catch (e) {
      if (apiErrorCode(e) === 'release_changed') {
        setOfferOpen(false);
        setOffer(null);
      }
      throw e;
    }
    setOfferOpen(false);
  }, fallback);

  const showChanges = () => run(async () => {
    setOffer(null);
    setOfferOpen(true);
    try {
      setOffer(await api.getLibraryOffer(skill.id));
    } catch (e) {
      setOfferOpen(false);
      throw e;
    }
  }, 'Nerve could not get the changes.');

  const copy = () => run(async () => {
    let id: string;
    try {
      // The release that the dialog shows.
      id = await copyLibraryItem(skill.id, version, digest);
    } catch (e) {
      // Another release, or a required skill now: load it again, so the
      // page shows what a copy takes now, and the person confirms again.
      const code = apiErrorCode(e);
      if (code === 'release_changed' || code === 'item_required') await reloadLibrarySkill(skill.id);
      throw e;
    }
    setCopyOpen(false);
    navigate(`/skills/${encodeURIComponent(id)}`);
  }, 'Nerve did not make the copy.');

  const follow = () => run(() => followLibraryUpdates(skill.id), 'The pin was not removed.');
  const note = pin && !pin.in_effect ? pinNote(skill, managed_by?.name) : null;

  return (
    <section aria-labelledby={headingId} className="p-4 border-b border-border space-y-2">
      <h3 id={headingId} className="text-xs font-medium text-text-muted">Library version</h3>
      <p className="text-xs text-text-secondary">
        {note ?? (pin
          ? `Pinned to version ${skill.version}. New versions do not apply until you update.`
          : 'Follows updates: each new version of the library applies.')}
      </p>
      {latest && <p className="text-xs text-text">Version {latest.version} is available.</p>}
      <div className="flex flex-wrap gap-2">
        {latest && (
          <>
            <Button size="xs" variant="secondary" disabled={busy} onClick={() => void showChanges()}>
              Show changes
            </Button>
            <Button
              size="xs"
              variant="primary"
              disabled={busy}
              onClick={() => void pinRelease(latest.version, latest.digest, 'The skill was not updated.')}
            >
              Update to {latest.version}
            </Button>
          </>
        )}
        {pin && pin.reason === 'withdrawn' && (
          <Button
            size="xs"
            variant="secondary"
            disabled={busy || !digest}
            // The release that the agent has now: the current one.
            onClick={() => void pinRelease(version, digest, 'The pin was not updated.')}
          >
            Update pin to {skill.version}
          </Button>
        )}
        {pin ? (
          <Button size="xs" variant="secondary" disabled={busy} onClick={() => void follow()}>
            Follow updates
          </Button>
        ) : (
          <Button
            size="xs"
            variant="secondary"
            disabled={busy || !digest}
            onClick={() => void pinRelease(version, digest, 'The skill was not pinned.')}
          >
            Pin this version
          </Button>
        )}
        {!skill.locked && (
          <Button
            size="xs"
            variant="secondary"
            disabled={busy || !digest}
            onClick={() => { setError(null); setCopyOpen(true); }}
          >
            Make own copy
          </Button>
        )}
      </div>
      {error && !offerOpen && !copyOpen && <p role="alert" className="text-2xs text-error">{error}</p>}

      <Modal
        open={offerOpen}
        onClose={() => setOfferOpen(false)}
        title={offer ? `Changes in version ${offer.latest.version}` : 'Changes'}
        size="wide"
        footer={offer && (
          <>
            <Button variant="ghost" onClick={() => setOfferOpen(false)}>Close</Button>
            <Button
              variant="primary"
              disabled={busy}
              onClick={() => void pinRelease(offer.latest.version, offer.latest.digest, 'The skill was not updated.')}
            >
              Update to {offer.latest.version}
            </Button>
          </>
        )}
      >
        {error && offerOpen && <p role="alert" className="px-5 pt-4 text-xs text-error">{error}</p>}
        {offer ? <OfferChanges offer={offer} /> : (
          <p className="px-5 py-4 text-xs text-text-dim">Loading the changes...</p>
        )}
      </Modal>

      <Modal
        open={copyOpen}
        onClose={() => setCopyOpen(false)}
        title="Make own copy"
        size="sm"
        footer={
          <>
            <Button variant="ghost" onClick={() => setCopyOpen(false)}>Cancel</Button>
            <Button variant="primary" disabled={busy} onClick={() => void copy()}>
              {busy ? 'Copying...' : 'Make copy'}
            </Button>
          </>
        }
      >
        <div className="px-5 py-4 space-y-2 text-xs text-text-muted">
          <p>
            Nerve writes <code>skills/{slugOf(skill.id)}/</code> with the files of version{' '}
            {skill.version}. The copy is a skill of this agent that you can change. It has no
            link to the library and gets no updates.
          </p>
          <p>Then Nerve turns the library skill off on this agent.</p>
          {isRemovable(skill.installed_by) && (
            <p>You can remove the library skill from this agent in the Skills library.</p>
          )}
          {error && copyOpen && <p role="alert" className="text-error">{error}</p>}
        </div>
      </Modal>
    </section>
  );
}

/** The name, the description and the files of two releases, as diffs. The
 * text is plain text. */
function OfferChanges({ offer }: { offer: LibraryOffer }) {
  const changed = offer.files.filter(file => file.status !== 'unchanged');
  const unchanged = offer.files.length - changed.length;
  return (
    <div className="px-5 py-4 space-y-4 text-xs">
      <p className="text-text-muted">
        From version {offer.served.version} to version {offer.latest.version}.
      </p>
      <TextChange label="Name" before={offer.served.name} after={offer.latest.name} />
      <TextChange label="Description" before={offer.served.description} after={offer.latest.description} />
      {changed.map(file => (
        <section key={file.path} aria-label={`Changes in ${file.path}`} className="space-y-1">
          <h4 className="font-mono text-text-secondary">
            {file.path}
            {file.status === 'created' && ' (new)'}
            {file.status === 'deleted' && ' (removed)'}
          </h4>
          <div className="border border-border rounded overflow-hidden">
            <Suspense fallback={<p className="px-3 py-2 text-text-dim">Loading the diff...</p>}>
              <DiffView diff={file} wrap />
            </Suspense>
          </div>
        </section>
      ))}
      {changed.length === 0 && <p className="text-text-dim">The files did not change.</p>}
      {unchanged > 0 && changed.length > 0 && (
        <p className="text-text-dim">
          {unchanged === 1 ? '1 other file did not change.' : `${unchanged} other files did not change.`}
        </p>
      )}
    </div>
  );
}

function TextChange({ label, before, after }: { label: string; before: string; after: string }) {
  if (before === after) {
    return (
      <div>
        <h4 className="text-text-dim">{label} (no change)</h4>
        <p className="text-text-secondary whitespace-pre-wrap">{after}</p>
      </div>
    );
  }
  return (
    <div>
      <h4 className="text-text-dim">{label}</h4>
      <p className="text-text-secondary whitespace-pre-wrap"><span className="sr-only">Before: </span><del>{before}</del></p>
      <p className="text-text whitespace-pre-wrap"><span className="sr-only">After: </span><ins>{after}</ins></p>
    </div>
  );
}
