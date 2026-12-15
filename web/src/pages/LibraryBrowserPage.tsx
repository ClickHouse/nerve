import { useCallback, useEffect, useId, useState } from 'react';
import { useNavigate, useSearchParams } from 'react-router-dom';
import { ArrowLeft, Search, FileText, Tag } from '../components/ui/icons';
import { Badge, Button, IconButton, Modal, TextArea, TextField } from '../components/ui';
import {
  api,
  type LibraryBrowseAnswer,
  type LibraryChange,
  type LibraryInstalledBy,
  type LibraryItemDetail,
  type LibraryResult,
} from '../api/client';
import { useSkillsStore } from '../stores/skillsStore';
import { errorMessage } from './SkillsPage';
import { isOrganizationItem, isRemovable, PROVIDED_SOURCES, ORGANIZATION_GROUP } from './skillSources';

/** The wait after the last key press before the search runs. */
export const SEARCH_DEBOUNCE_MS = 300;
/** The gateway takes at most this many tags in the filter. */
export const MAX_TAG_FILTER = 5;

const INSTALLED_BY_LABEL: Record<LibraryInstalledBy, string> = {
  required: 'Required',
  default: 'Installed by default',
  console: 'Installed from the console',
  agent: 'Added',
};

/** How an item is on this agent, or `null` when a person can add it. */
function stateLabel(item: { installed_by: LibraryInstalledBy | null }): string | null {
  return item.installed_by ? INSTALLED_BY_LABEL[item.installed_by] : null;
}

function usedBy(agents: number): string {
  return `Used by ${agents} ${agents === 1 ? 'agent' : 'agents'}`;
}

/** A size in bytes for a person: bytes below 1 KiB, else KiB with one
 * decimal. */
function formatSize(bytes: number): string {
  if (bytes < 1024) return `${bytes} ${bytes === 1 ? 'byte' : 'bytes'}`;
  return `${(bytes / 1024).toFixed(1)} KiB`;
}

const LOCKED_NOTE = 'This instance is locked: a person cannot add or remove library skills here.';

function AddButton({ item, changesAllowed, onChanged, noteId }: {
  item: LibraryResult | LibraryItemDetail;
  changesAllowed: boolean;
  onChanged: (change: LibraryChange) => void;
  noteId?: string;
}) {
  const { addLibraryItem, removeLibraryItem } = useSkillsStore();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const state = stateLabel(item);
  // Remove takes away the install, from the console or from this agent.
  const canRemove = isRemovable(item.installed_by);
  const run = async (action: 'add' | 'remove') => {
    setBusy(true);
    setError(null);
    try {
      const change = action === 'add' ? await addLibraryItem(item.id) : await removeLibraryItem(item.id);
      onChanged(change);
    } catch (e) {
      setError(errorMessage(e, action === 'add' ? 'The skill was not added.' : 'The skill was not removed.'));
    } finally {
      setBusy(false);
    }
  };
  return (
    <div className="flex flex-col items-end gap-1">
      <div className="flex items-center gap-2">
        {state && <Badge tone={item.installed_by === 'required' ? 'warning' : 'success'}>{state}</Badge>}
        {!state && (
          <Button
            variant="primary"
            size="xs"
            disabled={busy || !changesAllowed}
            aria-describedby={!changesAllowed ? noteId : undefined}
            aria-label={`Add ${item.name}`}
            onClick={(e) => { e.stopPropagation(); void run('add'); }}
          >
            Add
          </Button>
        )}
        {canRemove && changesAllowed && (
          <Button
            variant="ghost"
            size="xs"
            disabled={busy}
            aria-label={`Remove ${item.name}`}
            onClick={(e) => { e.stopPropagation(); void run('remove'); }}
          >
            Remove
          </Button>
        )}
      </div>
      {error && <p role="alert" className="text-2xs text-error">{error}</p>}
    </div>
  );
}

function TagList({ tags }: { tags: string[] }) {
  if (tags.length === 0) return null;
  return (
    <ul aria-label="Tags" className="flex flex-wrap gap-1">
      {tags.map(tag => (
        <li key={tag}><Badge><Tag size={10} aria-hidden="true" />{tag}</Badge></li>
      ))}
    </ul>
  );
}

/** The badge of an item of the organization (`@org/<slug>`); nothing for an
 * item of the platform. */
function OrganizationBadge({ id }: { id: string }) {
  if (!isOrganizationItem(id)) return null;
  return <Badge tone="accent">{PROVIDED_SOURCES[ORGANIZATION_GROUP].badge}</Badge>;
}

function ResultCard({ item, changesAllowed, onOpen, onChanged, noteId }: {
  item: LibraryResult;
  changesAllowed: boolean;
  onOpen: () => void;
  onChanged: (change: LibraryChange) => void;
  noteId: string;
}) {
  return (
    <li className="bg-surface-raised border border-border-subtle rounded-lg p-4 flex flex-col gap-2">
      <div className="flex items-start justify-between gap-3">
        <div className="min-w-0">
          <div className="flex items-center gap-2">
            <h2 className="text-sm font-medium text-text truncate">
              <button type="button" className="text-left hover:underline cursor-pointer" onClick={onOpen}>
                {item.name}
              </button>
            </h2>
            <Badge>v{item.version}</Badge>
            <OrganizationBadge id={item.id} />
          </div>
          <p className="text-2xs text-text-dim mt-0.5">{item.id}</p>
        </div>
        <AddButton item={item} changesAllowed={changesAllowed} onChanged={onChanged} noteId={noteId} />
      </div>
      <p className="text-xs text-text-muted line-clamp-3">{item.description}</p>
      <TagList tags={item.tags} />
      <p className="text-2xs text-text-dim">{usedBy(item.agents)}</p>
    </li>
  );
}

/** The files of an item, read only: the viewer of the skill detail page.
 * A text file (also an SVG) shows as its source text; an image shows its
 * size only. */
function ItemDetail({ id, agents, changesAllowed, onClose, onChanged }: {
  id: string;
  /** The use count of the result that opened the detail. The detail of an
   * item of the set has none. */
  agents: number | null;
  changesAllowed: boolean;
  onClose: () => void;
  onChanged: (change: LibraryChange) => void;
}) {
  const [detail, setDetail] = useState<LibraryItemDetail | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [path, setPath] = useState('SKILL.md');
  const noteId = useId();

  const load = useCallback(async () => {
    try {
      const answer = await api.getLibraryItem(id);
      setDetail(answer);
      setError(null);
    } catch (e) {
      setError(errorMessage(e, 'Nerve could not get the files of this item.'));
    }
  }, [id]);

  useEffect(() => { void load(); }, [load]);

  const file = detail?.files.find(f => f.path === path) ?? detail?.files[0];
  return (
    <Modal
      open
      onClose={onClose}
      size="wide"
      title={detail?.name ?? 'Library skill'}
      footer={
        <>
          {detail && (
            <AddButton
              item={detail}
              changesAllowed={changesAllowed}
              noteId={noteId}
              onChanged={(change) => {
                // The change is done: the dialog shows it also when the
                // reload of the detail fails.
                setDetail(current => (current
                  ? { ...current, installed_by: change.installed_by }
                  : current));
                onChanged(change);
                void load();
              }}
            />
          )}
          <Button variant="ghost" onClick={onClose}>Close</Button>
        </>
      }
    >
      <div className="p-4 space-y-3">
        {error && <p role="alert" className="text-xs text-error">{error}</p>}
        {!detail && !error && <p className="text-xs text-text-dim">Loading the files...</p>}
        {detail && (
          <>
            <div className="flex flex-wrap items-center gap-2 text-2xs text-text-dim">
              <span>{detail.id}</span>
              <Badge>v{detail.version}</Badge>
              <OrganizationBadge id={detail.id} />
              {(detail.agents ?? agents) !== null && <span>{usedBy((detail.agents ?? agents)!)}</span>}
            </div>
            <p className="text-xs text-text-muted">{detail.description}</p>
            <TagList tags={detail.tags} />
            {!changesAllowed && <p id={noteId} className="text-2xs text-text-muted">{LOCKED_NOTE}</p>}
            <div role="group" aria-label="Files" className="flex flex-wrap gap-1">
              {detail.files.map(f => (
                <Button
                  key={f.path}
                  variant="pill"
                  size="xs"
                  active={f.path === file?.path}
                  aria-pressed={f.path === file?.path}
                  onClick={() => setPath(f.path)}
                >
                  <FileText size={10} aria-hidden="true" />
                  {f.path}
                </Button>
              ))}
            </div>
            {file?.binary && (
              <p className="text-xs text-text-muted">
                Binary file, {formatSize(file.size)}. It cannot be shown here.
              </p>
            )}
            {file && !file.binary && (
              <TextArea
                readOnly
                value={file.content}
                aria-label={`Content of ${file.path}`}
                className="min-h-[320px] text-text-secondary text-xs font-mono leading-relaxed"
                spellCheck={false}
              />
            )}
          </>
        )}
      </div>
    </Modal>
  );
}

export function LibraryBrowserPage() {
  const navigate = useNavigate();
  const { library, loading, loadSkills } = useSkillsStore();
  const [text, setText] = useState('');
  const [q, setQ] = useState('');
  const [tags, setTags] = useState<string[]>([]);
  const [page, setPage] = useState(1);
  // Each answer with the query that it answers: the page shows the results
  // of the current query only.
  const [answered, setAnswered] = useState<{ key: string; data: LibraryBrowseAnswer } | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [searching, setSearching] = useState(false);
  const [open, setOpen] = useState<{ id: string; agents: number | null } | null>(null);
  // `?item=<id>` opens the detail of that item (a link from a chat card).
  const [searchParams, setSearchParams] = useSearchParams();
  const linkedItem = searchParams.get('item');
  const shown = open ?? (linkedItem ? { id: linkedItem, agents: null } : null);
  const closeDetail = () => {
    setOpen(null);
    if (linkedItem !== null) {
      setSearchParams(params => {
        params.delete('item');
        return params;
      }, { replace: true });
    }
  };
  const [reload, setReload] = useState(0);
  const noteId = useId();
  const searchId = useId();

  useEffect(() => { void loadSkills(); }, []);

  // The search runs a moment after the last key press.
  useEffect(() => {
    const timer = setTimeout(() => {
      setQ(text.trim());
      setPage(1);
    }, SEARCH_DEBOUNCE_MS);
    return () => clearTimeout(timer);
  }, [text]);

  const offered = !!library?.offered;
  const queryKey = JSON.stringify({ q, tags, page });
  const answer = answered && answered.key === queryKey ? answered.data : null;
  useEffect(() => {
    if (!offered) return;
    const controller = new AbortController();
    setSearching(true);
    setError(null);
    api.browseLibrary({ q, tags, page }, controller.signal)
      .then((result) => { setAnswered({ key: queryKey, data: result }); })
      .catch((e) => {
        if (controller.signal.aborted) return;
        // A failed request of another query shows no results, also not
        // those of before. A failed refresh of the same query (after a
        // change) keeps its results, with the change applied.
        setAnswered(current => (current && current.key === queryKey ? current : null));
        setError(errorMessage(e, 'The library is not available now.'));
      })
      .finally(() => { if (!controller.signal.aborted) setSearching(false); });
    return () => controller.abort();
  }, [offered, q, tags, page, reload]);

  const toggleTag = (tag: string) => {
    setTags(current => current.includes(tag) ? current.filter(t => t !== tag) : [...current, tag].sort());
    setPage(1);
  };
  // A done change shows on its result at once, also when the refresh fails.
  const changed = (change: LibraryChange) => {
    setAnswered(current => (current
      ? {
        ...current,
        data: {
          ...current.data,
          items: current.data.items.map(item => (item.id === change.id
            ? { ...item, installed_by: change.installed_by }
            : item)),
        },
      }
      : current));
    setReload(n => n + 1);
  };

  // The results can shrink while a later page loads: go to the last page.
  useEffect(() => {
    if (answer && answer.page > answer.pages) setPage(answer.pages);
  }, [answer]);
  const changesAllowed = !!library?.changes_allowed;

  // The selected tags stay in the filter when no result has them.
  // The filter keeps the tags of the last answer while the next one loads.
  const tagCounts = (answer ?? answered?.data)?.tags ?? [];
  const shownTags = [
    ...tagCounts,
    ...tags.filter(tag => !tagCounts.some(t => t.tag === tag)).map(tag => ({ tag, count: 0 })),
  ];

  return (
    <div className="flex-1 flex flex-col h-full overflow-hidden">
      <div className="flex items-center gap-3 px-4 py-3 border-b border-border shrink-0">
        <IconButton label="Back to skills" onClick={() => navigate('/skills')}>
          <ArrowLeft size={16} />
        </IconButton>
        <div>
          <h1 className="text-sm font-medium text-text">Skills library</h1>
          {library?.managed_by && (
            <p className="text-2xs text-text-dim">Offered by {library.managed_by.name}</p>
          )}
        </div>
      </div>

      <div className="flex-1 overflow-y-auto p-4 space-y-4">
        {loading ? (
          <p className="text-sm text-text-dim">Loading...</p>
        ) : !offered ? (
          <p className="text-sm text-text-dim">This agent has no skills library.</p>
        ) : (
          <>
            <div className="max-w-xl">
              <label htmlFor={searchId} className="text-xs text-text-muted block mb-1">Search the library</label>
              <div className="relative">
                <Search size={12} className="absolute left-2 top-1/2 -translate-y-1/2 text-text-dim" aria-hidden="true" />
                <TextField
                  id={searchId}
                  type="search"
                  value={text}
                  onChange={e => setText(e.target.value)}
                  maxLength={128}
                  placeholder="Name, description or tag"
                  className="pl-7"
                />
              </div>
            </div>
            {!changesAllowed && <p id={noteId} className="text-2xs text-text-muted">{LOCKED_NOTE}</p>}

            {shownTags.length > 0 && (
              <div role="group" aria-label="Filter by tag" className="flex flex-wrap gap-1">
                {shownTags.map(({ tag, count }) => {
                  const selected = tags.includes(tag);
                  return (
                    <Button
                      key={tag}
                      variant="pill"
                      size="xs"
                      active={selected}
                      aria-pressed={selected}
                      disabled={!selected && tags.length >= MAX_TAG_FILTER}
                      onClick={() => toggleTag(tag)}
                    >
                      {tag} <span className="text-text-dim">{count}</span>
                    </Button>
                  );
                })}
              </div>
            )}

            <p role="status" aria-live="polite" className="text-xs text-text-dim">
              {error ?? (searching && !answer ? 'Searching...' : answer
                ? `${answer.total} ${answer.total === 1 ? 'skill' : 'skills'}`
                : '')}
            </p>

            {answer && answer.items.length > 0 && (
              <ul aria-label="Results" className="grid gap-3 grid-cols-1 md:grid-cols-2 xl:grid-cols-3">
                {answer.items.map(item => (
                  <ResultCard
                    key={item.id}
                    item={item}
                    changesAllowed={changesAllowed}
                    onOpen={() => setOpen({ id: item.id, agents: item.agents })}
                    onChanged={changed}
                    noteId={noteId}
                  />
                ))}
              </ul>
            )}

            {answer && answer.pages > 1 && (
              <nav aria-label="Pages" className="flex items-center gap-3 text-xs text-text-muted">
                <Button size="xs" variant="ghost" disabled={page <= 1} onClick={() => setPage(p => p - 1)}>
                  Previous
                </Button>
                <span>Page {answer.page} of {answer.pages}</span>
                <Button size="xs" variant="ghost" disabled={page >= answer.pages} onClick={() => setPage(p => p + 1)}>
                  Next
                </Button>
              </nav>
            )}
          </>
        )}
      </div>

      {shown && (
        <ItemDetail
          id={shown.id}
          agents={shown.agents}
          changesAllowed={changesAllowed}
          onClose={closeDetail}
          onChanged={changed}
        />
      )}
    </div>
  );
}
