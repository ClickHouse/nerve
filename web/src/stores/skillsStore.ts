import { create } from 'zustand';
import { ApiError } from '../api/hosted';
import {
  api, apiErrorCode, type LibraryChange, type LibraryInstalledBy, type LibraryPin, type LibraryRelease,
} from '../api/client';

/**
 * Where a skill comes from. `workspace`: this agent's own skills, which can be
 * changed. `platform`: the operator or the hosting platform wrote it in the
 * config directory, and it is read only here. `library`: the organization's
 * library, from the MCP gateway (external mode), read only. Any other value
 * is another source of read-only skills.
 */
export type SkillSource = 'workspace' | 'platform' | 'library' | (string & {});

/** Who manages a library skill, and the page of its console. */
export interface ManagedBy {
  name: string;
  url: string;
}

/** A library skill that the organization suspended: the agent does not get
 * it. `name` and `reason` are text of the organization. */
export interface SuspendedSkill {
  id: string;
  name: string;
  reason: string;
}

/** The library of the agent (external mode with an MCP gateway). */
export interface LibraryState {
  /** Whether the gateway offers a library. */
  offered: boolean;
  managed_by: ManagedBy | null;
  /** A person can add, remove, pin and copy items: the instance is not
   * locked. */
  changes_allowed: boolean;
  /** The skills that the agent would get if the organization had not
   * suspended them, in id order. */
  suspended: SuspendedSkill[];
}

export interface Skill {
  id: string;
  name: string;
  description: string;
  /** The version number of a library skill; the version text of the
   * frontmatter of another skill. */
  version: string | number;
  enabled: boolean;
  source: SkillSource;
  user_invocable: boolean;
  model_invocable: boolean;
  allowed_tools: string[] | null;
  total_invocations: number;
  success_count: number;
  avg_duration_ms: number | null;
  last_used: string | null;
  created_at: string;
  updated_at: string;
  /** A library skill only: how it got on the agent. */
  installed_by?: LibraryInstalledBy;
  /** A library skill that the organization made required: a person cannot
   * turn it off. */
  locked?: boolean;
  /** A library skill only. */
  managed_by?: ManagedBy | null;
  /** A library skill whose files Nerve could not get. */
  failed?: boolean;
  /** A library skill only: the digest of the release that the agent has. */
  digest?: string;
  /** A library skill only: its pin, `null` when it follows updates. */
  pin?: LibraryPin | null;
  /** The current release of a library skill whose pin is in effect, when
   * it is higher than `version`; else `null`. */
  latest?: LibraryRelease | null;
}

export interface SkillDetail extends Skill {
  /** A library skill only: a person can pin and copy it (the instance is
   * not locked). */
  changes_allowed?: boolean;
  content: string;
  raw: string;
  has_references: boolean;
  has_scripts: boolean;
  has_assets: boolean;
  /** The files under `references/`, as paths relative to it. */
  references: string[];
  /** Each file of the skill folder other than `SKILL.md` and `scripts/`,
   * as paths relative to the skill folder: the files that `skill_get`
   * lists. */
  files: string[];
  stats: {
    total_invocations: number;
    success_count: number;
    avg_duration_ms: number | null;
    last_used: string | null;
  };
  recent_usage: Array<{
    id: number;
    skill_id: string;
    session_id: string | null;
    invoked_by: string;
    duration_ms: number | null;
    success: boolean;
    error: string | null;
    created_at: string;
  }>;
}

interface SkillsState {
  skills: Skill[];
  /** `null` without a library document (local mode, no MCP gateway, or a
   * gateway that offers no library). */
  library: LibraryState | null;
  selectedSkill: SkillDetail | null;
  loading: boolean;
  detailLoading: boolean;
  actionLoading: boolean;
  showCreateDialog: boolean;

  loadSkills: () => Promise<void>;
  loadSkill: (id: string) => Promise<void>;
  createSkill: (data: { name: string; description: string; content?: string }) => Promise<string | null>;
  /** Write the SKILL.md of a workspace skill, then load the skill and the
   * list again. Throws the error of the request: the skill did not change. */
  updateSkill: (id: string, content: string) => Promise<void>;
  deleteSkill: (id: string) => Promise<void>;
  toggleSkill: (id: string, enabled: boolean) => Promise<void>;
  syncSkills: () => Promise<void>;
  /** Install (Add) or remove a library item on this agent, then load the
   * skills again. Gives the answer of the change; throws the error of the
   * request. */
  addLibraryItem: (id: string) => Promise<LibraryChange>;
  removeLibraryItem: (id: string) => Promise<LibraryChange>;
  /** Pin a library item to the release `version` and `digest` that the
   * page shows (Pin, Update), or remove its pin (Follow updates). Each
   * loads the skills and the open skill again, also when the library has
   * another release now (`release_changed`), and throws the error of the
   * request. */
  pinLibraryItem: (id: string, version: number, digest: string) => Promise<void>;
  followLibraryUpdates: (id: string) => Promise<void>;
  /** Make an own copy of the release that the page shows. Gives the id of
   * the copy. */
  copyLibraryItem: (id: string, version: number, digest: string) => Promise<string>;
  /** Load the list and the open skill again, the open one in place. */
  reloadLibrarySkill: (id: string) => Promise<void>;
  setShowCreateDialog: (show: boolean) => void;
  clearSelectedSkill: () => void;
}

/** After a change of a library item: the list, and the open skill when it
 * is the item. The open skill stays on the page while it loads. */
async function reloadAfterLibraryChange(
  get: () => SkillsState, set: (state: Partial<SkillsState>) => void, id: string,
): Promise<void> {
  await get().loadSkills();
  if (get().selectedSkill?.id !== id) return;
  try {
    const skill = await api.getSkill(id);
    if (get().selectedSkill?.id === id) set({ selectedSkill: skill });
  } catch (e) {
    // The item is not on this agent now: the page says so.
    if (e instanceof ApiError && e.status === 404) {
      if (get().selectedSkill?.id === id) set({ selectedSkill: null });
      return;
    }
    console.error('Failed to load skill:', e);
  }
}

export const useSkillsStore = create<SkillsState>((set, get) => ({
  skills: [],
  library: null,
  selectedSkill: null,
  loading: true,
  detailLoading: false,
  actionLoading: false,
  showCreateDialog: false,

  loadSkills: async () => {
    try {
      const { skills, library } = await api.listSkills();
      set({ skills: skills ?? [], library: library ?? null, loading: false });
    } catch (e) {
      console.error('Failed to load skills:', e);
      set({ loading: false });
    }
  },

  loadSkill: async (id: string) => {
    set({ detailLoading: true, selectedSkill: null });
    try {
      const skill = await api.getSkill(id);
      set({ selectedSkill: skill, detailLoading: false });
    } catch (e) {
      console.error('Failed to load skill:', e);
      set({ detailLoading: false });
    }
  },

  createSkill: async (data) => {
    set({ actionLoading: true });
    try {
      const result = await api.createSkill(data);
      await get().loadSkills();
      set({ actionLoading: false, showCreateDialog: false });
      return result.id;
    } catch (e) {
      console.error('Failed to create skill:', e);
      set({ actionLoading: false });
      return null;
    }
  },

  updateSkill: async (id: string, content: string) => {
    set({ actionLoading: true });
    try {
      await api.updateSkill(id, content);
      // Refresh detail
      await get().loadSkill(id);
      await get().loadSkills();
    } finally {
      set({ actionLoading: false });
    }
  },

  deleteSkill: async (id: string) => {
    set({ actionLoading: true });
    try {
      await api.deleteSkill(id);
      set({ selectedSkill: null });
      await get().loadSkills();
    } catch (e) {
      console.error('Failed to delete skill:', e);
    } finally {
      set({ actionLoading: false });
    }
  },

  toggleSkill: async (id: string, enabled: boolean) => {
    try {
      await api.toggleSkill(id, enabled);
      // Update local state immediately
      set(state => ({
        skills: state.skills.map(s => s.id === id ? { ...s, enabled } : s),
        selectedSkill: state.selectedSkill?.id === id
          ? { ...state.selectedSkill, enabled }
          : state.selectedSkill,
      }));
    } catch (e) {
      console.error('Failed to toggle skill:', e);
    }
  },

  syncSkills: async () => {
    set({ actionLoading: true });
    try {
      await api.syncSkills();
      await get().loadSkills();
    } catch (e) {
      console.error('Failed to sync skills:', e);
    } finally {
      set({ actionLoading: false });
    }
  },

  addLibraryItem: async (id: string) => {
    const change = await api.addLibraryItem(id);
    await get().loadSkills();
    return change;
  },

  removeLibraryItem: async (id: string) => {
    const change = await api.removeLibraryItem(id);
    // The remove is done: the page shows it also when the reload fails. An
    // item that the organization still gives stays with that way, with the
    // on or off state of the answer.
    const supplier = change.installed_by;
    set(state => ({
      skills: supplier
        ? state.skills.map(s => (s.id === id
          ? { ...s, installed_by: supplier, locked: supplier === 'required', enabled: change.enabled ?? s.enabled }
          : s))
        : state.skills.filter(s => s.id !== id),
    }));
    await get().loadSkills();
    return change;
  },

  pinLibraryItem: async (id: string, version: number, digest: string) => {
    try {
      await api.pinLibraryItem(id, version, digest);
    } catch (e) {
      // The page shows the release that the library has now, so that the
      // person sees it before a new pin.
      if (apiErrorCode(e) === 'release_changed') await reloadAfterLibraryChange(get, set, id);
      throw e;
    }
    await reloadAfterLibraryChange(get, set, id);
  },

  followLibraryUpdates: async (id: string) => {
    await api.followLibraryItem(id);
    await reloadAfterLibraryChange(get, set, id);
  },

  copyLibraryItem: async (id: string, version: number, digest: string) => {
    const copy = await api.copyLibraryItem(id, version, digest);
    await get().loadSkills();
    return copy.copy_id;
  },

  reloadLibrarySkill: async (id: string) => {
    await reloadAfterLibraryChange(get, set, id);
  },

  setShowCreateDialog: (show: boolean) => set({ showCreateDialog: show }),
  clearSelectedSkill: () => set({ selectedSkill: null }),
}));
