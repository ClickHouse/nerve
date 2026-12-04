import { create } from 'zustand';
import { api, type LibraryChange, type LibraryInstalledBy } from '../api/client';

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

/** The library of the agent (external mode with an MCP gateway). */
export interface LibraryState {
  /** Whether the gateway offers a library. */
  offered: boolean;
  managed_by: ManagedBy | null;
  /** A person can add and remove items: the instance is not locked. */
  changes_allowed: boolean;
}

export interface Skill {
  id: string;
  name: string;
  description: string;
  version: string;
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
}

export interface SkillDetail extends Skill {
  content: string;
  raw: string;
  has_references: boolean;
  has_scripts: boolean;
  has_assets: boolean;
  references: string[];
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
  updateSkill: (id: string, content: string) => Promise<void>;
  deleteSkill: (id: string) => Promise<void>;
  toggleSkill: (id: string, enabled: boolean) => Promise<void>;
  syncSkills: () => Promise<void>;
  /** Install (Add) or remove a library item on this agent, then load the
   * skills again. Gives the answer of the change; throws the error of the
   * request. */
  addLibraryItem: (id: string) => Promise<LibraryChange>;
  removeLibraryItem: (id: string) => Promise<LibraryChange>;
  setShowCreateDialog: (show: boolean) => void;
  clearSelectedSkill: () => void;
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
      set({ skills, library: library ?? null, loading: false });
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
    } catch (e) {
      console.error('Failed to update skill:', e);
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

  setShowCreateDialog: (show: boolean) => set({ showCreateDialog: show }),
  clearSelectedSkill: () => set({ selectedSkill: null }),
}));
