import { useEffect, useMemo, useRef, useState } from 'react';
import { api } from '../../api/client';
import { Button, IconButton } from '../ui';
import { Check, ChevronDown, ChevronRight, ChevronUp, Rocket, Sparkle, SquareTerminal, Star } from '../ui/icons';
import { groupModels, modelGroupKey, modelLabel, providerLabel, type ModelEntry } from '../../utils/modelNames';
import { starKey, useStarredModels } from '../../stores/starredModelsStore';

/**
 * Chat and plan approval share the model menu. In a new session the model
 * also sets the backend. The top level has one row per provider (Claude,
 * ChatGPT, Gemini, Ollama), and each belongs to one backend. A provider opens a
 * submenu with its models, in the configured order. Starred models, when
 * there are any, come first.
 *
 * On a wide screen a provider opens beside the menu. On a phone it
 * opens in place, under its row, because two columns do not fit.
 *
 * The popup is a disclosure of ordinary buttons (no ARIA menu roles), the
 * same recipe as the composer's "More options".
 */

export interface BackendChoice {
  id: string;
  label: string;
  available?: boolean;
  reason?: string | null;
}

const BACKEND_ICONS: Record<string, { icon: typeof Sparkle; color: string }> = {
  claude: { icon: Sparkle, color: 'text-hue-orange' },
  codex: { icon: SquareTerminal, color: 'text-hue-teal' },
  antigravity: { icon: Rocket, color: 'text-hue-blue' },
};

// The provider of a backend's own models. Its name is the backend's name in
// this menu: "ChatGPT" for the Codex backend, "Gemini" for Antigravity.
const BACKEND_PROVIDERS: Record<string, string> = {
  claude: 'anthropic',
  codex: 'openai',
  antigravity: 'google',
};

export function BackendIcon({ backend }: { backend: string }) {
  const style = BACKEND_ICONS[backend] ?? BACKEND_ICONS.claude;
  const Icon = style.icon;
  return <Icon size={14} className={`shrink-0 ${style.color}`} aria-hidden="true" />;
}

// The popup sits on `bg-surface-raised`, where the ghost hover colour is that
// same surface and would not show.
const STAR_BUTTON = 'mr-1.5 hover:bg-surface-hover';

interface ModelMenuProps {
  /** Every model of every backend. */
  models: ModelEntry[];
  /** The agent backends, in display order. */
  backends: BackendChoice[];
  /** The backend of this chat, or the one a new chat will use. */
  activeBackend: string;
  currentModel: string | null;
  /**
   * The chat exists, so its backend cannot change. Models of the other
   * backends stay in the menu, but they cannot be picked.
   */
  backendFixed: boolean;
  onPick: (backend: string, id: string) => void;
}

function useModelPopup(onPick: ModelMenuProps['onPick']) {
  const [open, setOpen] = useState(false);
  const wrapRef = useRef<HTMLDivElement>(null);
  const triggerRef = useRef<HTMLButtonElement>(null);

  useEffect(() => {
    if (!open) return;
    const onDown = (e: MouseEvent) => {
      if (wrapRef.current && !wrapRef.current.contains(e.target as Node)) setOpen(false);
    };
    const onKey = (e: KeyboardEvent) => {
      if (e.key !== 'Escape') return;
      e.preventDefault();
      e.stopPropagation();
      setOpen(false);
      triggerRef.current?.focus();
    };
    document.addEventListener('mousedown', onDown);
    // The plan dialog and chat shortcuts also handle Escape on document.
    window.addEventListener('keydown', onKey, true);
    return () => {
      document.removeEventListener('mousedown', onDown);
      window.removeEventListener('keydown', onKey, true);
    };
  }, [open]);

  const pick = (backend: string, model: string) => {
    setOpen(false);
    onPick(backend, model);
  };
  return { open, toggleMenu: () => setOpen(v => !v), wrapRef, triggerRef, pick };
}

export function ModelSelector({
  disabled, title, ...menu
}: ModelMenuProps & { disabled?: boolean; title?: string }) {
  const { open, toggleMenu, wrapRef, triggerRef, pick } = useModelPopup(menu.onPick);
  const triggerLabel = menu.currentModel ? modelLabel(menu.currentModel) : 'Model';

  return (
    <div ref={wrapRef} className="relative min-w-0">
      <button
        ref={triggerRef}
        type="button"
        onClick={toggleMenu}
        disabled={disabled}
        aria-expanded={open}
        aria-label={`Model: ${triggerLabel}`}
        title={title}
        className="h-8 max-w-[220px] min-w-0 px-2 rounded-lg flex items-center gap-1.5 text-sm text-text-secondary hover:bg-surface-hover cursor-pointer transition-colors disabled:opacity-50 disabled:cursor-not-allowed"
      >
        <BackendIcon backend={menu.activeBackend} />
        <span className="truncate">{triggerLabel}</span>
        <ChevronDown size={14} className="shrink-0 text-text-muted" aria-hidden="true" />
      </button>
      {open && (
        <div className={`${POPUP} left-0 w-64`}>
          <ModelMenu {...menu} onPick={pick} />
        </div>
      )}
    </div>
  );
}

// On a phone the providers open in place. On a wide screen the popup must
// allow overflow for the second column.
const POPUP = 'absolute bottom-full mb-1 z-50 max-h-[60vh] overflow-y-auto md:max-h-none md:overflow-visible bg-surface-raised border border-border-subtle rounded-lg shadow-xl py-1';

export function PlanModelSelector({ disabled, onPick }: {
  disabled: boolean;
  onPick: ModelMenuProps['onPick'];
}) {
  const { open, toggleMenu, wrapRef, triggerRef, pick } = useModelPopup(onPick);
  return (
    <div ref={wrapRef} className="flex">
      <Button
        ref={triggerRef}
        variant="primary"
        aria-label="Choose a model"
        title="Choose a model"
        disabled={disabled}
        aria-expanded={open && !disabled}
        onClick={toggleMenu}
        className="w-11 md:w-9 rounded-l-none border-l border-on-accent/20 px-0"
      >
        <ChevronUp size={15} aria-hidden="true" className={open ? 'rotate-180' : ''} />
      </Button>
      {open && !disabled && (
        <div className={`${POPUP} right-0 w-full md:w-64 max-md:[&_button]:min-h-10 max-md:[&_button]:min-w-10 max-md:[&_button]:text-sm`}>
          <div className="px-3 py-2 mb-1 border-b border-border">
            <div className="text-sm font-medium text-text">Choose a model</div>
            <div className="text-xs text-text-muted">Choosing a model approves this plan.</div>
          </div>
          <PlanModels onPick={pick} />
        </div>
      )}
    </div>
  );
}

/** The plan may be open over a chat with a different, fixed backend. */
function PlanModels({ onPick }: Pick<ModelMenuProps, 'onPick'>) {
  const [catalog, setCatalog] = useState<Awaited<ReturnType<typeof api.getModels>> | null>();
  useEffect(() => {
    let cancelled = false;
    api.getModels().then(
      data => { if (!cancelled) setCatalog(data); },
      () => { if (!cancelled) setCatalog(null); },
    );
    return () => { cancelled = true; };
  }, []);

  if (catalog === undefined) return <p role="status" className="px-3 py-2 text-xs">Loading models…</p>;
  if (!catalog?.models.length) {
    return <p role="alert" className="px-3 py-2 text-xs text-hue-red">No models available. Reopen to retry.</p>;
  }
  const backend = catalog.backends?.default ?? 'claude';
  return (
    <ModelMenu
      forPlan
      models={catalog.models}
      backends={catalog.backends?.options ?? []}
      activeBackend={backend}
      currentModel={catalog.defaults?.[backend] ?? catalog.default}
      backendFixed={false}
      onPick={onPick}
    />
  );
}

function ModelMenu({
  models, backends, activeBackend, currentModel, backendFixed, onPick, forPlan,
}: ModelMenuProps & { forPlan?: boolean }) {
  const [openGroup, setOpenGroup] = useState(() => {
    const current = models.find(m => m.id === currentModel && m.backend === activeBackend);
    return current ? modelGroupKey(current) : null;
  });
  const starred = useStarredModels(s => s.starred);
  const toggleStar = useStarredModels(s => s.toggle);

  const groups = useMemo(
    () => groupModels(models, backends.map(b => b.id)),
    [models, backends],
  );
  // A backend that fails its preflight lists no models, so it has no
  // group. It gets a greyed-out row of its own that says why.
  const unavailable = useMemo(
    () => backends.filter(b => b.available === false && !models.some(m => m.backend === b.id)),
    [backends, models],
  );
  const starredModels = useMemo(
    () => starred
      .map(key => models.find(m => starKey(m.backend, m.id) === key))
      .filter((m): m is ModelEntry => m !== undefined),
    [starred, models],
  );

  const backendName = (backend: string) => {
    const provider = BACKEND_PROVIDERS[backend];
    return provider ? providerLabel(provider) : (backends.find(b => b.id === backend)?.label ?? backend);
  };

  /** Why a backend's models cannot be picked here, or null when they can. */
  const blocker = (backend: string): { note: string; why: string } | null => {
    if (backend === activeBackend) return null;
    const label = backendName(backend);
    if (backendFixed) {
      return { note: 'New chat', why: `${label} models are for a new chat. The agent backend is fixed once the conversation starts.` };
    }
    const option = backends.find(b => b.id === backend);
    if (!option || option.available === false) {
      return { note: 'Unavailable', why: `${label} unavailable: ${option?.reason ?? 'preflight failed'}` };
    }
    return null;
  };

  // Starred rows name their backend: they mix the models of all providers.
  const row = (model: ModelEntry, keyPrefix: string, showBackend = false) => {
    const label = modelLabel(model.id);
    const isStarred = starred.includes(starKey(model.backend, model.id));
    const isCurrent = model.id === currentModel && model.backend === activeBackend;
    const blocked = blocker(model.backend);
    return (
      <div key={`${keyPrefix}${model.backend}/${model.id}`} className="flex items-center">
        <Button
          variant="subtle"
          size="sm"
          fullWidth
          onClick={() => onPick(model.backend, model.id)}
          disabled={blocked !== null}
          aria-current={isCurrent ? 'true' : undefined}
          title={blocked ? blocked.why : model.id}
          className="flex-1 min-w-0 justify-start gap-2 px-3 py-1.5 rounded-none text-left"
        >
          {!forPlan && <Check size={14} className={`shrink-0 ${isCurrent ? '' : 'invisible'}`} aria-hidden="true" />}
          {showBackend && <BackendIcon backend={model.backend} />}
          <span className="truncate">{label}</span>
          {forPlan && isCurrent && <>{' '}<span className="ml-auto text-2xs text-text-muted">Default</span></>}
          {/* The space keeps the accessible name "Opus 5 New chat", not
              "Opus 5New chat". A flex container does not render it. */}
          {blocked && <>{' '}<span className="ml-auto shrink-0 text-2xs text-text-muted">{blocked.note}</span></>}
        </Button>
        <IconButton
          label={isStarred ? `Unstar ${label}` : `Star ${label}`}
          aria-pressed={isStarred}
          size="xs"
          onClick={() => toggleStar(starKey(model.backend, model.id))}
          className={isStarred ? `${STAR_BUTTON} text-hue-amber hover:text-hue-amber` : STAR_BUTTON}
        >
          <Star size={14} fill={isStarred ? 'currentColor' : 'none'} aria-hidden="true" />
        </IconButton>
      </div>
    );
  };

  return (
    <>
      {starredModels.length > 0 && (
        <div className={forPlan ? 'md:max-h-[30vh] md:overflow-y-auto' : undefined}>
          <div className="px-3 pt-1 pb-0.5 text-2xs font-medium uppercase tracking-wider text-text-muted">Starred</div>
          {starredModels.map(m => row(m, 'starred:', true))}
          <div className="my-1 border-t border-border" />
        </div>
      )}

      {groups.map(group => {
        const blocked = blocker(group.backend);
        const isOpen = openGroup === group.key;
        const backend = backends.find(b => b.id === group.backend);
        return (
          <div key={group.key} className="relative">
            <Button
              variant="subtle"
              size="sm"
              fullWidth
              onClick={() => setOpenGroup(isOpen ? null : group.key)}
              aria-expanded={isOpen}
              title={blocked?.why}
              className={`justify-between gap-2.5 px-3 py-1.5 rounded-none text-left ${forPlan && isOpen ? 'bg-border' : ''}`}
            >
              <span className="flex items-center gap-2.5 min-w-0">
                {forPlan && <ChevronRight size={14} aria-hidden="true" className="hidden md:block rotate-180 text-text-muted" />}
                <BackendIcon backend={group.backend} />
                <span className="truncate">{group.label}</span>
              </span>
              {' '}
              <span className="flex items-center gap-1.5 shrink-0">
                {blocked && <span className="text-2xs text-text-muted">{blocked.note}</span>}
                {forPlan && !blocked && (
                  <span className="text-xs text-text-muted">
                    {group.backend === 'claude' ? 'Claude Code' : backend?.label}
                  </span>
                )}
                <ChevronRight
                  size={14}
                  aria-hidden="true"
                  className={forPlan
                    ? `md:hidden ${isOpen ? '-rotate-90' : 'rotate-90'}`
                    : `transition-transform ${isOpen ? 'rotate-90 md:rotate-0' : ''}`}
                />
              </span>
            </Button>
            {isOpen && (
              <div className={`pl-4 md:pl-0 md:absolute md:bottom-0 md:w-60 md:max-h-[60vh] md:overflow-y-auto md:bg-surface-raised md:border md:border-border-subtle md:rounded-lg md:shadow-xl md:py-1 ${forPlan ? 'md:right-full md:mr-1' : 'md:left-full md:ml-1'}`}>
                {group.models.map(m => row(m, `${group.key}:`))}
              </div>
            )}
          </div>
        );
      })}

      {/* Greyed out like a provider that cannot open; the tooltip says
          why. `aria-disabled` rather than `disabled`, so that the row
          still gets the pointer and focus that show the tooltip. */}
      {unavailable.map(backend => (
        <Button
          key={`unavailable:${backend.id}`}
          variant="subtle"
          size="sm"
          fullWidth
          aria-disabled="true"
          title={`${backendName(backend.id)} unavailable: ${backend.reason ?? 'preflight failed'}`}
          className="justify-between gap-2.5 px-3 py-1.5 rounded-none text-left opacity-50 cursor-not-allowed hover:text-text-secondary hover:bg-transparent"
        >
          <span className="flex items-center gap-2.5 min-w-0">
            <BackendIcon backend={backend.id} />
            <span className="truncate">{backendName(backend.id)}</span>
          </span>
          {' '}
          <span className="flex items-center gap-1.5 shrink-0">
            <span className="text-2xs">Unavailable</span>
            <ChevronRight size={14} aria-hidden="true" />
          </span>
        </Button>
      ))}
    </>
  );
}
