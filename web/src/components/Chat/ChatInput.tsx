import { useState, useRef, useEffect, useLayoutEffect, useCallback, type KeyboardEvent, type ClipboardEvent, type DragEvent, type MouseEvent as ReactMouseEvent } from 'react';
import { ArrowUp, X, Plus, Trash2, Sparkles, HelpCircle, StickyNote, Paperclip, Loader2, Repeat, MoreHorizontal, Clock, ChevronRight } from '../ui/icons';
import { Button, IconButton, Select, TextField } from '../ui';
import { modelLabel } from '../../utils/modelNames';
import { useChatStore, EMPTY_REVIEW_LOOP, registerComposerFlush, registerDelayedDraftWrite, daybreakPrograms, offersDaybreak, offersPersistent, takesContextWindow, backendCanCompact, backendTakesSideQuestions, PERSISTENT_EFFORT } from '../../stores/chatStore';
import type { QuoteAction, QuoteEntry } from '../../stores/chatStore';
import { useAgentStore } from '../../stores/agentStore';
import { useContextPanelStore } from '../../stores/contextPanelStore';
import { useSideQuestionStore } from '../../stores/sideQuestionStore';
import { useSkillsStore } from '../../stores/skillsStore';
import { useStarredModels } from '../../stores/starredModelsStore';
import { useIsTouch } from '../../hooks/useMediaQuery';
import { dockLine } from '../../stores/helpers/agentSelectors';
import { draftWipes } from '../../stores/helpers/draftStorage';
import { api } from '../../api/client';
import { randomUUID } from '../../utils/uuid';
import { findSessionById } from '../../utils/findSession';
import { fileKind } from '../../utils/fileKind';
import { FOCUS_COMPOSER_COMBO, formatCombo, isTypingTarget } from '../../utils/keyboard';
import { PromptRewriteCard } from './PromptRewriteCard';
import { DaybreakToggle } from './DaybreakToggle';
import { FileTile } from './FileTile';
import { ModelSelector } from './ModelSelector';
import { contextTokens, sizeLabel, windowSizes } from './contextUsage';
import { modelOptions, otherModelsNote } from './commands/modelOptions';
import { skillCommands } from './commands/skillCommands';
import { SLASH_MENU_ID, SlashMenu, slashRowId } from './commands/SlashMenu';
import type { SlashCommand } from './commands/slashCommands';
import { useSlashMenu } from './commands/useSlashMenu';
import { ReviewLoopPanel } from './ReviewLoopPanel';
import { SideQuestionCard } from './SideQuestionCard';
import { QueuedMessages } from './agents/QueuedMessages';
import { WakeupRow } from './WakeupRow';
import { StopSplitButton } from './agents/StopSplitButton';
import { QUEUE_COMBO, SendSplitButton } from './agents/SendSplitButton';

const ACTION_CONFIG: Record<QuoteAction, { icon: typeof Plus; label: string; color: string; placeholder: string }> = {
  add:      { icon: Plus,       label: 'Add',     color: 'var(--theme-accent)',     placeholder: 'Instructions...' },
  remove:   { icon: Trash2,     label: 'Remove',  color: 'var(--theme-hue-red)',    placeholder: 'Instructions...' },
  improve:  { icon: Sparkles,   label: 'Improve', color: 'var(--theme-hue-purple)', placeholder: 'Instructions...' },
  question: { icon: HelpCircle, label: 'Ask',     color: 'var(--theme-hue-amber)',  placeholder: 'What do you want to know?' },
  note:     { icon: StickyNote, label: 'Note',    color: 'var(--theme-text-muted)', placeholder: 'Your note...' },
};

// Actions that auto-focus the instruction input (need user input)
const FOCUS_ACTIONS = new Set<QuoteAction>(['add', 'question', 'note']);

/** The cards of a chat that has none: one array, so that the store selector returns the same value. */
const NO_QUOTES: QuoteEntry[] = [];
const NO_COMMANDS: SlashCommand[] = [];

const FOCUS_HINT = `${formatCombo(FOCUS_COMPOSER_COMBO)} to focus`;

// The composer's controls sit on its own surface (`bg-surface-raised`), where
// the ghost hover colour is that same surface and would not show. The hover
// goes one step lighter, and the icon is `text-muted` so it stays visible at
// rest.
const ROW_ICON = 'rounded-lg text-text-muted hover:text-text hover:bg-surface-hover';

// "Run later" submenu — exactly these four, in this order. The three timed
// delays schedule a one-shot wakeup; "none" ("Just accept it") saves the
// prompt for the user to run manually.
const RUN_LATER_OPTIONS: Array<{ delay: string; label: string }> = [
  { delay: '30m', label: 'Run in 30 mins' },
  { delay: '1h', label: 'Run in 1 hour' },
  { delay: '24h', label: 'Run in 24 hours' },
  { delay: 'none', label: 'Just accept it' },
];

// Reasoning effort levels, weakest first (the server's vocabulary).
const EFFORT_LEVELS = ['low', 'medium', 'high', 'xhigh', 'max'];

/** The level a model actually runs ``level`` at: itself when the model takes
 *  it, else the strongest level it takes below it — the cap the server
 *  applies (ClaudeBackend._effective_effort). ``null`` when nothing fits. */
function capEffort(level: string, allowed: string[]): string | null {
  if (allowed.includes(level)) return level;
  const rank = EFFORT_LEVELS.indexOf(level);
  if (rank < 0) return null;
  for (let i = rank - 1; i >= 0; i--) {
    if (allowed.includes(EFFORT_LEVELS[i])) return EFFORT_LEVELS[i];
  }
  return null;
}

// Prompt rewrite — refine the first message of a new chat before sending.
const REWRITE_PREF_KEY = 'nerve_prompt_rewrite';
const REWRITE_MIN_CHARS = 20;    // shorter prompts are sent as-is
const REWRITE_MAX_CHARS = 6000;  // matches the backend cap

type RewriteFlowState =
  | { status: 'idle' }
  | { status: 'loading'; original: string }
  | { status: 'ready'; original: string; rewritten: string; model: string }
  | { status: 'error'; original: string; message: string };

interface SendOptions {
  queue?: boolean;
  skill?: string;
}

interface AttachmentFile {
  id: string;
  file: File;
  preview?: string;
  uploading: boolean;
  uploadedId?: string;
  uploadedMeta?: { filename: string; media_type: string; file_type: string };
  error?: string;
}

export function ChatInput({ onSend, onStop, isStreaming, disabled, seed = null }: {
  /** `opts.queue`: the message waits for the running turn to end, also on a
   *  runtime that can take it into the turn. `opts.skill`: the id of the
   *  skill that the message starts. */
  onSend: (message: string, fileIds?: string[], imageBlocks?: Array<{ url: string; filename: string; media_type: string }>, opts?: SendOptions) => void;
  /** Stop the turn; the store's stop is async (it answers with what happened). */
  onStop: () => void | Promise<void>;
  /** A turn is running. Typing and sending stay possible. On a runtime that
   *  can steer, Send sends into the turn and its caret (and Cmd/Ctrl+Enter)
   *  queues; on another runtime, Send becomes Queue: the message runs after
   *  the turn. The split Stop is next to it. */
  isStreaming: boolean;
  disabled?: boolean;
  /**
   * Text to put in the composer once, for the first session that has no
   * draft of its own — the setup wizard's suggested first message. Never
   * overwrites a draft somebody typed.
   */
  seed?: string | null;
}) {
  const [input, setInput] = useState('');
  const seedRef = useRef<string | null>(seed);
  const [attachments, setAttachments] = useState<AttachmentFile[]>([]);
  const [isDragging, setIsDragging] = useState(false);
  const [textFocused, setTextFocused] = useState(false);
  // "Run later" kebab menu (mirrors the SessionSidebar three-dots menu).
  const [menuOpen, setMenuOpen] = useState(false);
  const [runLaterOpen, setRunLaterOpen] = useState(false);
  const menuRef = useRef<HTMLDivElement>(null);
  const textareaRef = useRef<HTMLTextAreaElement>(null);
  const lastInstructionRef = useRef<HTMLInputElement>(null);
  const fileInputRef = useRef<HTMLInputElement>(null);
  const dragCountRef = useRef(0);
  // Shell-style prompt history (ArrowUp/ArrowDown recall previously-sent
  // prompts of this chat). -1 = not navigating (live draft); 0 = most recent.
  const historyIndexRef = useRef(-1);
  const historyStashRef = useRef('');

  // The quote cards of the chat on screen: each chat keeps its own.
  const quotes = useChatStore(s => s.quoteDrafts[s.activeSession] ?? NO_QUOTES);
  const removeQuote = useChatStore(s => s.removeQuote);
  const updateQuoteInstruction = useChatStore(s => s.updateQuoteInstruction);
  const clearQuotes = useChatStore(s => s.clearQuotes);
  const setDraft = useChatStore(s => s.setDraft);
  const activeSession = useChatStore(s => s.activeSession);
  const ensureRealSession = useChatStore(s => s.ensureRealSession);
  const runLater = useChatStore(s => s.runLater);
  const isNewChat = useChatStore(s => s.messages.length === 0);

  // Persist the composer draft, but NOT on every keystroke. Writing to the
  // global store per character re-renders every store subscriber (the message
  // list included), which stalls typing on long chats. Debounce the write and
  // flush it on blur / send so no draft is lost.
  const draftTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  // The write that waits for the timer: the chat it is for, the text, and how
  // many times the drafts had been wiped when the text was typed.
  const delayedDraftRef = useRef<{ sessionId: string; text: string; wipes: number } | null>(null);
  const cancelDraftFlush = useCallback(() => {
    if (draftTimerRef.current !== null) {
      clearTimeout(draftTimerRef.current);
      draftTimerRef.current = null;
    }
    delayedDraftRef.current = null;
  }, []);
  /** Do the write that waits, now. The timer runs it; so do the store, and the
   *  composer when its chat changes or it goes out of sight. */
  const writeDelayedDraft = useCallback(() => {
    const delayed = delayedDraftRef.current;
    cancelDraftFlush();
    // A sign-out wipes the drafts, so that nothing is left for the next
    // person at this browser. A write that waited through the wipe is dropped.
    if (delayed && delayed.wipes === draftWipes()) setDraft(delayed.sessionId, delayed.text);
  }, [cancelDraftFlush, setDraft]);
  const scheduleDraft = useCallback((sessionId: string, text: string) => {
    cancelDraftFlush();
    delayedDraftRef.current = { sessionId, text, wipes: draftWipes() };
    draftTimerRef.current = setTimeout(writeDelayedDraft, 400);
  }, [cancelDraftFlush, writeDelayedDraft]);
  // The composer goes out of sight (the person opens another page): the write
  // that waits is done now. Dropped, the chat would lose the last words.
  useEffect(() => writeDelayedDraft, [writeDelayedDraft]);
  // The store does the write that waits before it reads a draft to decide
  // something: when a new chat takes the server's id and its draft is carried
  // to that id, and when another chat opens.
  useEffect(() => registerDelayedDraftWrite(writeDelayedDraft), [writeDelayedDraft]);
  // Re-entry leaves the page at once, so it writes the text without the delay.
  useEffect(() => registerComposerFlush(() => {
    cancelDraftFlush();
    setDraft(activeSession, input);
  }), [activeSession, input, cancelDraftFlush, setDraft]);

  // Backend selector renders only while the chat is virtual (unsent):
  // the choice binds at server-side session creation and is sticky.
  const isVirtualChat = useChatStore(
    s => s.virtualSession !== null && s.virtualSession.id === s.activeSession,
  );
  const newChatBackend = useChatStore(s => s.newChatBackend);
  const newChatReviewLoop = useChatStore(s => s.newChatReviewLoop);
  const setNewChatReviewLoop = useChatStore(s => s.setNewChatReviewLoop);
  const backendDefault = useChatStore(s => s.backendDefault);
  const chosenBackend = newChatBackend ?? backendDefault;
  const sessions = useChatStore(s => s.sessions);
  const archivedSessions = useChatStore(s => s.archivedSessions);
  const systemSessions = useChatStore(s => s.systemSessions);
  // The active session row may live in the feed or a lazy archived/system group.
  const activeSessionRow = findSessionById(activeSession, sessions, archivedSessions, systemSessions);
  const activeBackend = isVirtualChat
    ? (chosenBackend ?? 'claude')
    : (activeSessionRow?.backend ?? 'claude');

  // ── Model picker (per-chat) ──
  // A virtual chat's pick lives in newChatModels until the session is
  // created; a real session's model IS its row (sessions[].model), so the
  // picker always shows — and only ever changes — the current chat.
  const availableModels = useChatStore(s => s.availableModels);
  const newChatModels = useChatStore(s => s.newChatModels);
  const modelDefaults = useChatStore(s => s.modelDefaults);
  const setNewChatModel = useChatStore(s => s.setNewChatModel);
  const setSessionModel = useChatStore(s => s.setSessionModel);
  const loadModels = useChatStore(s => s.loadModels);
  const backendOptions = useChatStore(s => s.backendOptions);
  const setNewChatBackend = useChatStore(s => s.setNewChatBackend);
  const modelsDefault = modelDefaults[activeBackend] ?? null;
  const currentModel = isVirtualChat
    ? (newChatModels[activeBackend] ?? modelsDefault)
    : (activeSessionRow?.model ?? modelsDefault);
  // What the model menu can switch to. A new chat can take a model of any
  // available backend, and the backend comes with it. A chat that exists
  // keeps its backend.
  const pickableModels = availableModels.filter(m => m.backend === activeBackend
    || (isVirtualChat && backendOptions.some(o => o.id === m.backend && o.available !== false)));

  // ── Daybreak switch (per-chat, Codex only) ──
  // Like the model: a virtual chat's switch lives in newChatDaybreak until
  // the session is created; a real session's switch IS its row.
  const newChatDaybreak = useChatStore(s => s.newChatDaybreak);
  const setNewChatDaybreak = useChatStore(s => s.setNewChatDaybreak);
  const setSessionDaybreak = useChatStore(s => s.setSessionDaybreak);
  const daybreakModels = Object.keys(daybreakPrograms(backendOptions));
  const daybreakOffered = offersDaybreak(backendOptions, currentModel);
  const daybreakOn = isVirtualChat
    ? newChatDaybreak && daybreakOffered
    : activeSessionRow?.codex_daybreak === true;
  const toggleDaybreak = (enabled: boolean) => {
    if (isVirtualChat) setNewChatDaybreak(enabled);
    else void setSessionDaybreak(activeSession, enabled);
  };

  const pickModel = (backend: string, id: string) => {
    if (isVirtualChat) {
      if (backend !== activeBackend) setNewChatBackend(backend === backendDefault ? null : backend);
      setNewChatModel(backend, id === (modelDefaults[backend] ?? null) ? null : id);
      // A new chat keeps Daybreak only on a model that offers it.
      if (!offersDaybreak(backendOptions, id)) setNewChatDaybreak(false);
    } else if (backend === activeBackend) {
      void setSessionModel(activeSession, id);
    }
    setTimeout(() => textareaRef.current?.focus(), 0);
  };
  // Switching the model recreates the runtime, which would end every live
  // agent of this session (the server refuses it too).
  const liveAgents = useAgentStore(s => (s.sessionId === activeSession ? s.summary.live : 0));
  // The running turn takes a message into it (Codex, Claude): Enter and Send steer,
  // and Cmd/Ctrl+Enter or the caret queues.
  const steerable = useAgentStore(s => s.sessionId === activeSession && !!s.capabilities.steer) && isStreaming;

  // ── Effort picker (per-chat) ──
  // Bound exactly like the model: a virtual chat's pick waits in
  // newChatEffort until the session is created; a real session's effort is
  // its row (sessions[].effort). null = the server's default. Subagents the
  // chat spawns inherit it unless a call asks for its own.
  const effortDefault = useChatStore(s => s.effortDefault);
  const effortLevels = useChatStore(s => s.effortLevels);
  const newChatEffort = useChatStore(s => s.newChatEffort);
  const setNewChatEffort = useChatStore(s => s.setNewChatEffort);
  const setSessionEffort = useChatStore(s => s.setSessionEffort);
  // Persistent mode (the effort `persistent`) is offered where the chat can
  // run it. A new chat shows the pick only while its model offers it; a
  // session keeps its pick over a model change and then runs at the default.
  const persistentOffered = offersPersistent(
    backendOptions, activeBackend, currentModel, isVirtualChat ? 'web' : activeSessionRow?.source,
  );
  const currentEffort = isVirtualChat
    ? (newChatEffort === PERSISTENT_EFFORT && !persistentOffered ? null : newChatEffort)
    : (activeSessionRow?.effort ?? null);
  // Levels the current model takes: absent from the map = all of them,
  // [] = effort doesn't apply to it (e.g. a local Ollama model).
  const modelEffortLevels: string[] | undefined = currentModel ? effortLevels[currentModel] : undefined;
  const allowedEfforts = modelEffortLevels ?? EFFORT_LEVELS;
  const effortNotApplicable = modelEffortLevels !== undefined && modelEffortLevels.length === 0;
  // The default as this model runs it (a `max` default on a model that tops
  // out at `high` runs at `high`).
  const effectiveDefault = effortDefault && !effortNotApplicable
    ? capEffort(effortDefault, allowedEfforts)
    : null;
  // The choices of the effort picker and of `/effort`. '' = the default.
  const effortChoices: Array<{ value: string; label: string; disabled?: boolean }> = [
    { value: '', label: effectiveDefault ? `Default (${effectiveDefault})` : 'Default' },
    ...EFFORT_LEVELS.map(level => {
      const capped = capEffort(level, allowedEfforts);
      const allowed = capped === level;
      // A chat can hold a level its (since switched) model doesn't take: keep
      // it selectable-as-is and say what it runs at.
      const held = !allowed && level === currentEffort;
      return { value: level, label: held && capped ? `${level} → ${capped}` : level, disabled: !allowed && !held };
    }),
    // Persistent mode, where the chat can run it. A chat that holds it on a
    // model without it keeps the pick and says what it runs at.
    ...(persistentOffered || currentEffort === PERSISTENT_EFFORT ? [{
      value: PERSISTENT_EFFORT,
      label: persistentOffered ? PERSISTENT_EFFORT : `${PERSISTENT_EFFORT} → ${effectiveDefault ?? 'default'}`,
    }] : []),
    // An effort outside the five levels (set through the API by an older or
    // newer server) stays visible instead of the control silently snapping to
    // Default.
    ...(currentEffort && currentEffort !== PERSISTENT_EFFORT && !EFFORT_LEVELS.includes(currentEffort)
      ? [{ value: currentEffort, label: currentEffort }] : []),
  ];
  const pickEffort = (effort: string | null) => {
    if (isVirtualChat) setNewChatEffort(effort);
    else void setSessionEffort(activeSession, effort);
  };

  // ── Context window (per-chat, on a backend that takes one) ──
  // How full the chat's context gets before the conversation is compacted.
  // Bound like the effort: a virtual chat's pick waits in
  // newChatContextWindow until the session is created, so that its first
  // message already runs with it; a real session's pick is its row
  // (sessions[].context_window). null = the default. Two sessions get no
  // choice here, and keep the one in the context popover of the header,
  // which reads the session from the server: the session of a cron job (it
  // follows its job, and the popover says so), and a session whose row no
  // loaded list has (its size is not known here).
  const contextWindowDefault = useChatStore(s => s.contextWindowDefault);
  const newChatContextWindow = useChatStore(s => s.newChatContextWindow);
  const setNewChatContextWindow = useChatStore(s => s.setNewChatContextWindow);
  const setSessionContextWindow = useChatStore(s => s.setSessionContextWindow);
  const windowOffered = takesContextWindow(backendOptions, activeBackend)
    && (isVirtualChat || (!!activeSessionRow && activeSessionRow.source !== 'cron'));
  const currentWindow = isVirtualChat
    ? newChatContextWindow
    : (activeSessionRow?.context_window ?? null);

  // ── Slash commands ──
  // The commands of this chat. They offer what the pickers below the text and
  // the header's context popover offer, under the same conditions.
  const contextUsage = useChatStore(s => s.contextUsage);
  const starredModels = useStarredModels(s => s.starred);
  const skills = useSkillsStore(s => s.skills);
  // A new `/btw` gets a card of its own, without the follow-up text of the last.
  const [sideCardId, setSideCardId] = useState(0);
  const buildCommands = (): SlashCommand[] => {
    const backendOrder = backendOptions.map(o => o.id);
    // A change of the model or the effort restarts the runtime.
    const restart = isStreaming ? 'Available when the agent is idle'
      : liveAgents > 0 ? `Would stop ${liveAgents} running agent${liveAgents === 1 ? '' : 's'}`
      : null;
    const noContext = contextUsage ? null : 'After the first reply';
    const archived = activeSessionRow?.status === 'archived' ? 'Unarchive the chat first' : null;
    const used = contextUsage && contextUsage.max_context_tokens > 0
      ? Math.min(100, Math.round((contextTokens(contextUsage).tokens / contextUsage.max_context_tokens) * 100))
      : null;
    const commands: SlashCommand[] = [];
    if (pickableModels.length > 1) {
      commands.push({
        kind: 'options', name: 'model', description: 'Change the model of this chat',
        value: currentModel ? modelLabel(currentModel) : undefined,
        blocked: restart,
        options: modelOptions({
          models: pickableModels, backendOrder, starred: starredModels, newChat: isVirtualChat,
          isCurrent: m => m.id === currentModel && m.backend === activeBackend,
          pick: pickModel,
        }),
        note: isVirtualChat
          ? undefined
          : otherModelsNote(availableModels.filter(m => m.backend !== activeBackend), backendOrder),
      });
    }
    commands.push({
      kind: 'options', name: 'effort', description: 'Change how hard the model thinks',
      value: effortNotApplicable ? undefined : effortChoices.find(c => c.value === (currentEffort ?? ''))?.label,
      blocked: effortNotApplicable ? 'Not on this model' : restart,
      options: effortChoices.map(c => ({
        key: c.value || 'default', label: c.label, group: 'Effort for this chat',
        current: c.value === (currentEffort ?? ''),
        blocked: c.disabled ? 'Not on this model' : null,
        pick: () => pickEffort(c.value || null),
      })),
    });
    commands.push({
      kind: 'action', name: 'context', description: 'See what fills the context window',
      value: used === null ? undefined : `${used}% used`,
      blocked: noContext,
      run: () => useContextPanelStore.getState().ask(activeSession, 'open'),
    });
    if (backendCanCompact(backendOptions, activeBackend)) {
      commands.push({
        kind: 'action', name: 'compact', description: 'Summarize the chat to free up context',
        blocked: archived ?? noContext ?? (isStreaming ? 'Available when the agent is idle' : null),
        run: () => useContextPanelStore.getState().ask(activeSession, 'compact'),
      });
    }
    if (backendTakesSideQuestions(backendOptions, activeBackend)) {
      commands.push({
        kind: 'text', name: 'btw', argument: '<question>',
        description: 'Ask about this chat without adding to it',
        blocked: archived ?? (isVirtualChat || isNewChat ? 'After the first message' : null),
        run: question => {
          useSideQuestionStore.getState().start(activeSession, question);
          setSideCardId(id => id + 1);
        },
      });
    }
    return [...commands, ...skillCommands(skills, commands)];
  };
  // Built only while the text is a command: the lists are of no use otherwise.
  const isCommand = input.startsWith('/');
  const commands = isCommand ? buildCommands() : NO_COMMANDS;
  // Loaded before the first command, so that a name typed fast is known. The
  // skills can change at any time, so each new command reads them again.
  useEffect(() => {
    const store = useSkillsStore.getState();
    if (isCommand || store.skills.length === 0) void store.loadSkills();
  }, [isCommand]);
  /** Replace the text, with the caret at its end. A text that is left to
   *  complete needs the focus, which a click on Send took. */
  const replaceText = (text: string) => {
    if (text) textareaRef.current?.focus();
    setInput(text);
    historyIndexRef.current = -1;
    scheduleDraft(activeSession, text);
    setCaretToEnd();
  };
  const slash = useSlashMenu({ text: input, commands, focused: textFocused, setText: replaceText });
  const resetSlash = slash.reset;
  const sideCard = useSideQuestionStore(s => s.cards[activeSession]);
  const closeSideCard = () => {
    useSideQuestionStore.getState().close(activeSession);
    textareaRef.current?.focus();
  };

  // ── Prompt rewrite ──
  // Server-side availability (config master switch) + per-user toggle.
  const [rewriteAvailable, setRewriteAvailable] = useState(false);
  const [rewriteEnabled, setRewriteEnabled] = useState(
    () => localStorage.getItem(REWRITE_PREF_KEY) === '1',
  );
  const [rewrite, setRewrite] = useState<RewriteFlowState>({ status: 'idle' });
  const rewriteAbortRef = useRef<AbortController | null>(null);
  const rewriteActive = rewrite.status !== 'idle';

  useEffect(() => {
    api.getPromptRewriteStatus()
      .then(s => setRewriteAvailable(s.enabled))
      .catch(() => setRewriteAvailable(false));
  }, []);

  // Load selectable models once — the picker renders when the active backend
  // offers more than one model (the configured Claude list, the Codex
  // app-server's models, local Ollama models).
  useEffect(() => { loadModels(); }, [loadModels]);

  useEffect(() => {
    localStorage.setItem(REWRITE_PREF_KEY, rewriteEnabled ? '1' : '0');
  }, [rewriteEnabled]);

  const cancelRewrite = useCallback((refocus = true) => {
    rewriteAbortRef.current?.abort();
    rewriteAbortRef.current = null;
    setRewrite({ status: 'idle' });
    if (refocus) setTimeout(() => textareaRef.current?.focus(), 0);
  }, []);

  // Discard any pending rewrite preview when switching sessions.
  useEffect(() => {
    cancelRewrite(false);
  }, [activeSession, cancelRewrite]);

  // A chat that opens takes the focus, so you can start typing right away. The
  // chat that opens with the page leaves it in a field where you type already:
  // Cmd+K on another page opens this page for its session search. That chat is
  // an ordinary one as soon as another one was open.
  const openedWithPage = useRef<string | null>('');
  const focusOpenedChat = useCallback(() => {
    if (openedWithPage.current === '') openedWithPage.current = activeSession;
    else if (openedWithPage.current !== activeSession) openedWithPage.current = null;
    if (openedWithPage.current !== null && isTypingTarget(document.activeElement)) return;
    textareaRef.current?.focus();
  }, [activeSession]);

  // Load this chat's saved draft when switching sessions — an empty box for a
  // chat with no draft, the unfinished text for one that has it. Reads via
  // getState so a draft mutation (the keystrokes below) doesn't reload mid-edit.
  useEffect(() => {
    // A write that still waits is for the chat that the composer leaves. It
    // is done now, however the chat changed: the first keystroke, send or
    // blur in the next chat would drop it, and that chat would lose the text.
    writeDelayedDraft();
    let text = useChatStore.getState().drafts[activeSession] ?? '';
    // The one-time seed takes the first session that has no draft, and is
    // persisted as that session's draft so a reload keeps it.
    if (!text && activeSession && seedRef.current) {
      text = seedRef.current;
      seedRef.current = null;
      setDraft(activeSession, text);
    }
    setInput(text);
    resetSlash();
    historyIndexRef.current = -1;
    historyStashRef.current = '';
    if (activeSession) setTimeout(focusOpenedChat, 0);
  }, [activeSession, setDraft, writeDelayedDraft, resetSlash, focusOpenedChat]);

  // The latest composer text, for the agent-store subscription below.
  const inputRef = useRef(input);
  useEffect(() => { inputRef.current = input; }, [input]);

  // Whether the composer holds text, for what must not write into text of
  // the person's own (a view of an MCP App).
  useEffect(() => {
    useAgentStore.getState().setComposerHasText(input.trim().length > 0);
  }, [input]);
  useEffect(() => () => useAgentStore.getState().setComposerHasText(false), []);

  // Text other surfaces put into the composer (Follow up…, Relaunch…, a
  // cancelled queued message): applied once per request — it replaces an
  // empty composer and goes on a new paragraph after existing text — then
  // the composer takes focus with the caret at the end.
  //
  // An `offer` is text the person neither wrote nor asked for: it goes in
  // only when the composer is empty, and the focus stays where it is. Put
  // next to their own words, or under their caret, it would go out with
  // their next Enter.
  useEffect(() => {
    let handled = useAgentStore.getState().composerInsert?.nonce ?? null;
    return useAgentStore.subscribe((state) => {
      const insert = state.composerInsert;
      if (!insert || insert.nonce === handled) return;
      handled = insert.nonce;
      if (insert.mode === 'offer') {
        const empty = !inputRef.current.trim();
        if (empty) {
          inputRef.current = insert.text;
          setInput(insert.text);
          historyIndexRef.current = -1;
          scheduleDraft(activeSession, insert.text);
        }
        insert.taken?.(empty);
        return;
      }
      const current = inputRef.current;
      const next = insert.mode === 'replace' || !current.trim()
        ? insert.text
        : `${current.replace(/\s+$/, '')}\n\n${insert.text}`;
      inputRef.current = next;
      setInput(next);
      historyIndexRef.current = -1;
      scheduleDraft(activeSession, next);
      setTimeout(() => {
        const el = textareaRef.current;
        if (!el) return;
        el.focus();
        el.setSelectionRange(el.value.length, el.value.length);
      }, 0);
    });
  }, [activeSession, scheduleDraft]);

  // Keep the textarea height in sync with its content (typing + draft load).
  useLayoutEffect(() => {
    const el = textareaRef.current;
    if (!el) return;
    el.style.height = 'auto';
    el.style.height = Math.min(el.scrollHeight, 200) + 'px';
  }, [input]);

  // Esc anywhere dismisses the preview (cancels an in-flight rewrite).
  useEffect(() => {
    if (!rewriteActive) return;
    const onKey = (e: globalThis.KeyboardEvent) => {
      if (e.key === 'Escape') cancelRewrite();
    };
    document.addEventListener('keydown', onKey);
    return () => document.removeEventListener('keydown', onKey);
  }, [rewriteActive, cancelRewrite]);

  // Auto-focus instruction input when a new quote is added. A chat that
  // opens with cards of its own is not that: the focus stays in the message.
  const quotesSeenRef = useRef({ session: activeSession, count: quotes.length });
  useEffect(() => {
    const seen = quotesSeenRef.current;
    quotesSeenRef.current = { session: activeSession, count: quotes.length };
    if (seen.session !== activeSession || quotes.length <= seen.count) return;
    if (FOCUS_ACTIONS.has(quotes[quotes.length - 1].action)) {
      setTimeout(() => lastInstructionRef.current?.focus(), 0);
    }
  }, [activeSession, quotes]);

  // Auto-focus textarea when active session changes (new chat or session switch)
  useEffect(() => {
    if (activeSession && !disabled) focusOpenedChat();
  }, [activeSession, disabled, focusOpenedChat]);

  // Cleanup object URLs on unmount
  useEffect(() => {
    return () => {
      attachments.forEach(a => { if (a.preview) URL.revokeObjectURL(a.preview); });
    };
  }, []); // eslint-disable-line react-hooks/exhaustive-deps

  const addFiles = useCallback(async (files: File[]) => {
    // Uploading materializes the session (ensureRealSession) — which would
    // BIND AND START a filled review-loop config prematurely. Block uploads
    // while the loop form is dirty; start the loop (or clear the form) first.
    const rl = useChatStore.getState().newChatReviewLoop;
    const virtual = useChatStore.getState().virtualSession;
    if (virtual && virtual.id === useChatStore.getState().activeSession
        && rl && (rl.goal.trim() || rl.verifier.trim())) {
      return;
    }
    const newAttachments: AttachmentFile[] = files.map(file => ({
      id: randomUUID(),
      file,
      preview: file.type.startsWith('image/') ? URL.createObjectURL(file) : undefined,
      uploading: true,
    }));

    setAttachments(prev => [...prev, ...newAttachments]);

    // Upload all files
    try {
      // A brand-new chat is only a client-side "virtual" session until its
      // first message. The upload endpoint requires a persisted session, so
      // materialize it first and upload against the real server id — otherwise
      // the temp id 404s ("Session not found").
      const sid = await ensureRealSession();
      const result = await api.uploadFiles(files, sid);
      setAttachments(prev => prev.map(a => {
        const idx = newAttachments.findIndex(n => n.id === a.id);
        if (idx >= 0 && result.files[idx]) {
          const meta = result.files[idx];
          return {
            ...a,
            uploading: false,
            uploadedId: meta.id,
            uploadedMeta: { filename: meta.filename, media_type: meta.media_type, file_type: meta.file_type },
          };
        }
        return a;
      }));
    } catch (err) {
      setAttachments(prev => prev.map(a => {
        if (newAttachments.some(n => n.id === a.id)) {
          return { ...a, uploading: false, error: String(err) };
        }
        return a;
      }));
    }
  }, [ensureRealSession]);

  const removeAttachment = useCallback((id: string) => {
    setAttachments(prev => {
      const removed = prev.find(a => a.id === id);
      if (removed?.preview) URL.revokeObjectURL(removed.preview);
      return prev.filter(a => a.id !== id);
    });
  }, []);

  const composeMessage = (): string => {
    const parts: string[] = [];
    const ACTION_LABELS: Record<QuoteAction, string> = {
      add: 'Add', remove: 'Remove', improve: 'Improve', question: 'Question', note: 'Note',
    };

    for (const q of quotes) {
      const blockquote = q.text.split('\n').map(l => `> ${l}`).join('\n');
      const instr = q.instruction.trim();
      const label = ACTION_LABELS[q.action];
      parts.push(instr ? `${blockquote}\n${label}: ${instr}` : blockquote);
    }

    const text = input.trim();
    // The text of a skill comes first, so that a message that comes back into
    // the composer (edited, refused, recalled) still starts the skill.
    if (text && slash.skillId) parts.unshift(text);
    else if (text) parts.push(text);

    return parts.join('\n\n');
  };

  const allUploaded = attachments.length === 0 || attachments.every(a => !a.uploading);
  const hasContent = input.trim() || quotes.length > 0 || attachments.some(a => a.uploadedId);
  // Not gated on `isStreaming`: while a turn runs, a message goes into it or
  // waits for it on the server.
  const canSend = !disabled && !rewriteActive && !!hasContent && allUploaded;
  // An on-screen keyboard has no Shift+Enter, so on a touch device Enter types
  // a newline and the Send button sends. Cmd/Ctrl+Enter sends everywhere, for
  // a tablet with a hardware keyboard; while a turn that takes steering runs,
  // it queues.
  const enterSends = !useIsTouch();

  /** Actually dispatch a message (with current attachments) and reset the composer. */
  const dispatchSend = (message: string, opts?: SendOptions) => {
    const fileIds = attachments.filter(a => a.uploadedId).map(a => a.uploadedId!);
    const imageBlocks = attachments
      .filter(a => a.uploadedId && a.uploadedMeta?.file_type === 'image')
      .map(a => ({
        url: `/api/files/uploads/${a.uploadedId}`,
        filename: a.uploadedMeta!.filename,
        media_type: a.uploadedMeta!.media_type,
      }));

    onSend(message, fileIds.length > 0 ? fileIds : undefined, imageBlocks.length > 0 ? imageBlocks : undefined, opts);
    cancelDraftFlush();
    setInput('');
    resetSlash();
    historyIndexRef.current = -1;
    historyStashRef.current = '';
    setDraft(activeSession, '');
    clearQuotes(activeSession);
    // Clean up previews
    attachments.forEach(a => { if (a.preview) URL.revokeObjectURL(a.preview); });
    setAttachments([]);
    rewriteAbortRef.current?.abort();
    rewriteAbortRef.current = null;
    setRewrite({ status: 'idle' });
  };

  /** Request a rewrite and open the preview card. Sends nothing by itself. */
  const startRewrite = async (message: string) => {
    rewriteAbortRef.current?.abort();
    const ctrl = new AbortController();
    rewriteAbortRef.current = ctrl;
    setRewrite({ status: 'loading', original: message });
    try {
      const res = await api.rewritePrompt(message, ctrl.signal);
      if (ctrl.signal.aborted) return;
      if (!res.changed) {
        // Model judged the prompt fine as-is — send the original directly.
        dispatchSend(message);
        return;
      }
      setRewrite({
        status: 'ready',
        original: message,
        rewritten: res.rewritten,
        model: res.model,
      });
    } catch (e) {
      if (ctrl.signal.aborted) return;
      setRewrite({
        status: 'error',
        original: message,
        message: e instanceof Error ? e.message : String(e),
      });
    }
  };

  /** Send the composer's message. Without `opts` it goes into a running turn
   *  that can take it, and waits for a turn that cannot. */
  const handleSend = (opts?: { queue?: boolean }) => {
    // The text is a command: it runs, and no message goes out.
    if (slash.submit()) return;
    const queue = opts?.queue ?? (isStreaming && !steerable);
    const message = composeMessage();
    if (!message && attachments.length === 0) return;

    // The text of a skill is its input, so it stays as it is.
    const skill = slash.skillId ?? undefined;
    // First message of a new chat with rewrite on → preview instead of send.
    const shouldRewrite = !skill &&
      rewriteAvailable && rewriteEnabled && isNewChat && rewrite.status === 'idle' &&
      message.trim().length >= REWRITE_MIN_CHARS && message.length <= REWRITE_MAX_CHARS;
    if (shouldRewrite) {
      void startRewrite(message);
      return;
    }

    dispatchSend(message, { queue, skill });
  };

  /** "Stop turn and send": the message queues behind the stopping turn and runs next. */
  const handleStopAndSend = async () => {
    await onStop();
    handleSend({ queue: true });
  };

  // Close the kebab menu on an outside click (mirrors SessionSidebar).
  useEffect(() => {
    if (!menuOpen) return;
    const onDown = (e: MouseEvent) => {
      if (menuRef.current && !menuRef.current.contains(e.target as Node)) {
        setMenuOpen(false);
        setRunLaterOpen(false);
      }
    };
    document.addEventListener('mousedown', onDown);
    return () => document.removeEventListener('mousedown', onDown);
  }, [menuOpen]);

  /** Defer the composed message via a chosen "Run later" option, then clear
   *  the composer exactly as a normal send does. */
  const handleRunLater = (delay: string) => {
    const message = composeMessage();
    if (!message && attachments.length === 0) return;
    const fileIds = attachments.filter(a => a.uploadedId).map(a => a.uploadedId!);
    const imageBlocks = attachments
      .filter(a => a.uploadedId && a.uploadedMeta?.file_type === 'image')
      .map(a => ({
        url: `/api/files/uploads/${a.uploadedId}`,
        filename: a.uploadedMeta!.filename,
        media_type: a.uploadedMeta!.media_type,
      }));
    setMenuOpen(false);
    setRunLaterOpen(false);
    // Fire the deferred create, then clear the composer synchronously — same
    // ordering as dispatchSend so the carried draft ends up empty.
    void runLater(
      message, delay,
      fileIds.length > 0 ? fileIds : undefined,
      imageBlocks.length > 0 ? imageBlocks : undefined,
    ).catch((e) => console.error('Run later failed:', e));
    cancelDraftFlush();
    setInput('');
    historyIndexRef.current = -1;
    historyStashRef.current = '';
    setDraft(activeSession, '');
    clearQuotes(activeSession);
    attachments.forEach(a => { if (a.preview) URL.revokeObjectURL(a.preview); });
    setAttachments([]);
  };

  // Previously-sent user prompts of this chat, newest first (adjacent dupes dropped).
  const getPromptHistory = (): string[] => {
    const msgs = useChatStore.getState().messages;
    const out: string[] = [];
    for (let i = msgs.length - 1; i >= 0; i--) {
      if (msgs[i].role !== 'user') continue;
      const text = msgs[i].blocks.find(b => b.type === 'text')?.content || '';
      if (!text.trim()) continue;
      if (out.length > 0 && out[out.length - 1] === text) continue;
      out.push(text);
    }
    return out;
  };

  // Put the caret at the end after a programmatic recall (next tick, once React
  // has committed the new value to the textarea).
  const setCaretToEnd = () => {
    setTimeout(() => {
      const el = textareaRef.current;
      if (el) el.setSelectionRange(el.value.length, el.value.length);
    }, 0);
  };

  const handleKeyDown = (e: KeyboardEvent) => {
    // Never intercept mid-IME-composition (Enter commits the candidate, etc.).
    if (e.nativeEvent.isComposing) return;
    // An open menu takes its keys before the prompt history and the agents.
    if (slash.onKeyDown(e)) return;
    if (e.key === 'Escape' && sideCard) {
      // Escape must not also stop the running turn.
      e.stopPropagation();
      closeSideCard();
      return;
    }

    if (e.key === 'Enter' && !e.shiftKey && (enterSends || e.metaKey || e.ctrlKey)) {
      e.preventDefault();
      if (canSend) handleSend(steerable && (e.metaKey || e.ctrlKey) ? { queue: true } : undefined);
      return;
    }

    // ↓ in an empty composer (not browsing the prompt history) opens the
    // Agents panel with focus in its list, while the session has agents.
    if (e.key === 'ArrowDown' && !e.shiftKey && !e.metaKey && !e.ctrlKey && !e.altKey
        && historyIndexRef.current === -1 && input.length === 0) {
      const agents = useAgentStore.getState();
      const visible = agents.sessionId === activeSession
        && dockLine(agents.agents, agents.seen, Date.now(), agents.capabilities.quiet_after_minutes).visible;
      if (visible) {
        e.preventDefault();
        useChatStore.getState().openAgentsPanel(true);
        return;
      }
    }

    // Shell-style history recall — only when the arrow wouldn't just move the
    // caret within existing multi-line text: Up on the first line, Down on the
    // last line, no active selection, no modifier held.
    if ((e.key === 'ArrowUp' || e.key === 'ArrowDown') &&
        !e.shiftKey && !e.metaKey && !e.ctrlKey && !e.altKey) {
      const el = textareaRef.current;
      if (!el || el.selectionStart !== el.selectionEnd) return;
      const caret = el.selectionStart;

      if (e.key === 'ArrowUp') {
        if (input.slice(0, caret).includes('\n')) return;   // not on first line
        const history = getPromptHistory();
        if (history.length === 0) return;
        let idx = historyIndexRef.current;
        if (idx === -1) historyStashRef.current = input;     // stash live draft
        if (idx >= history.length - 1) return;               // already oldest
        idx += 1;
        historyIndexRef.current = idx;
        e.preventDefault();
        setInput(history[idx]);
        slash.onRecalled();
        setCaretToEnd();
      } else {
        if (historyIndexRef.current === -1) return;          // not navigating
        if (input.slice(caret).includes('\n')) return;       // not on last line
        e.preventDefault();
        const history = getPromptHistory();
        const idx = historyIndexRef.current;
        if (idx <= 0) {
          historyIndexRef.current = -1;
          setInput(historyStashRef.current);                 // restore live draft
          slash.reset();
        } else {
          historyIndexRef.current = idx - 1;
          setInput(history[idx - 1] ?? '');
          slash.onRecalled();
        }
        setCaretToEnd();
      }
    }
  };

  const handlePaste = (e: ClipboardEvent) => {
    const items = e.clipboardData?.items;
    if (!items) return;

    const files: File[] = [];
    for (let i = 0; i < items.length; i++) {
      const item = items[i];
      if (item.kind === 'file') {
        const file = item.getAsFile();
        if (file) files.push(file);
      }
    }

    if (files.length > 0) {
      e.preventDefault();
      addFiles(files);
    }
  };

  const handleDragEnter = (e: DragEvent) => {
    e.preventDefault();
    e.stopPropagation();
    dragCountRef.current++;
    if (e.dataTransfer.types.includes('Files')) {
      setIsDragging(true);
    }
  };

  const handleDragLeave = (e: DragEvent) => {
    e.preventDefault();
    e.stopPropagation();
    dragCountRef.current--;
    if (dragCountRef.current === 0) {
      setIsDragging(false);
    }
  };

  const handleDragOver = (e: DragEvent) => {
    e.preventDefault();
    e.stopPropagation();
  };

  const handleDrop = (e: DragEvent) => {
    e.preventDefault();
    e.stopPropagation();
    dragCountRef.current = 0;
    setIsDragging(false);

    const files = Array.from(e.dataTransfer.files);
    if (files.length > 0) {
      addFiles(files);
    }
  };

  // The box reads as one text field: a press on its padding or between the
  // controls puts the caret in the message text. A press on a control or a
  // card does what that element does.
  const focusFromBlank = (e: ReactMouseEvent<HTMLDivElement>) => {
    if (e.target instanceof HTMLElement && e.target.hasAttribute('data-composer-blank')) {
      e.preventDefault();
      textareaRef.current?.focus();
    }
  };

  return (
    <div
      data-tour="composer"
      className="bg-bg shrink-0 relative"
      onDragEnter={handleDragEnter}
      onDragLeave={handleDragLeave}
      onDragOver={handleDragOver}
      onDrop={handleDrop}
    >
      {/* Drag overlay */}
      {isDragging && (
        <div className="absolute inset-0 z-50 bg-accent/10 border-2 border-dashed border-accent rounded-lg flex items-center justify-center">
          <span className="text-accent font-medium text-sm">Drop files here</span>
        </div>
      )}

      {/* Review-loop config panel — new chats only */}
      {isVirtualChat && newChatReviewLoop && (
        <ReviewLoopPanel disabled={disabled || isStreaming || rewriteActive} />
      )}

      {/* Prompt rewrite preview */}
      {rewrite.status !== 'idle' && (
        <div className="px-4 pt-3 pb-1">
          <div>
            <PromptRewriteCard
              state={
                rewrite.status === 'loading' ? { status: 'loading' }
                : rewrite.status === 'ready' ? { status: 'ready', rewritten: rewrite.rewritten, model: rewrite.model }
                : { status: 'error', message: rewrite.message }
              }
              original={rewrite.original}
              onApprove={(text) => dispatchSend(text)}
              onSendOriginal={() => dispatchSend(rewrite.original)}
              onDiscard={() => cancelRewrite()}
              onRetry={() => void startRewrite(rewrite.original)}
            />
          </div>
        </div>
      )}

      {/* The composer is one rounded box. From top to bottom it holds the
          quote cards, the attachment previews, the message text and one row
          of controls. The text has the full width of the box at all viewport
          widths, and the controls take no width from it.

          The composer does not carry `max-w-[var(--chat-width)]`, which
          everything on the transcript side does. A reading column stays
          narrow for prose. The composer is a control surface: a narrow cap
          leaves the control row less room for the model picker and the send
          controls, so the composer fills the pane. */}
      <div className="px-4 pt-2 pb-3">
        <WakeupRow />
        {/* Messages waiting for the running turn, and this tab's unconfirmed sends. */}
        <QueuedMessages />
        {sideCard && (
          <SideQuestionCard key={`${activeSession}:${sideCardId}`} sessionId={activeSession} card={sideCard} onClose={closeSideCard} />
        )}
        {/* `relative` is the anchor for the run-later popup. The popup aligns
            to the right edge of the box and opens above it, so it stays in
            the viewport. */}
        <div
          data-composer-blank=""
          onMouseDown={focusFromBlank}
          className="relative cursor-text rounded-2xl border border-border bg-surface-raised transition-colors has-[textarea:focus]:border-accent/50"
        >
          {slash.open && <SlashMenu menu={slash} />}
          {quotes.length > 0 && (
            <div data-composer-blank="" className="px-3 pt-3 space-y-2">
              {quotes.map((quote, idx) => (
                <QuoteCard
                  key={quote.id}
                  quote={quote}
                  instructionRef={idx === quotes.length - 1 ? lastInstructionRef : undefined}
                  onRemove={() => removeQuote(quote.id)}
                  onUpdateInstruction={(v) => updateQuoteInstruction(quote.id, v)}
                  onSend={canSend ? (queued) => handleSend(steerable && queued ? { queue: true } : undefined) : undefined}
                />
              ))}
            </div>
          )}
          {attachments.length > 0 && (
            <div data-composer-blank="" className="px-3 pt-3 flex gap-2 flex-wrap">
              {attachments.map(a => (
                <AttachmentPreview key={a.id} attachment={a} onRemove={() => removeAttachment(a.id)} />
              ))}
            </div>
          )}

          <div className="relative">
            <textarea
              id="nerve-chat-input"
              ref={textareaRef}
              value={input}
              onChange={(e) => { const v = e.target.value; slash.onTyped(); setInput(v); historyIndexRef.current = -1; scheduleDraft(activeSession, v); }}
              onFocus={() => setTextFocused(true)}
              onBlur={() => { setTextFocused(false); cancelDraftFlush(); setDraft(activeSession, input); }}
              onKeyDown={handleKeyDown}
              onPaste={handlePaste}
              aria-autocomplete="list"
              aria-haspopup="listbox"
              aria-controls={slash.open ? SLASH_MENU_ID : undefined}
              aria-activedescendant={slash.open && slash.view?.rows.length ? slashRowId(slash.active) : undefined}
              // The label of the Enter key on an on-screen keyboard. It agrees
              // with what Enter does.
              enterKeyHint={enterSends ? 'send' : 'enter'}
              placeholder={
                quotes.length > 0 ? 'Add context (optional)...'
                : attachments.length > 0 ? 'Add a message (optional)...'
                : steerable ? (enterSends ? `Add to this turn (${QUEUE_COMBO} queues it)...` : 'Add to this turn...')
                : isStreaming ? 'Queue a message — it runs after this turn...'
                : rewriteAvailable && rewriteEnabled && isNewChat ? 'Send a message — it will be refined before sending...'
                : 'Send a message...'
              }
              rows={1}
              disabled={disabled || rewriteActive}
              // `text-sm` matches the other inputs in the app (`FIELD_SIZES.md`
              // is `text-sm` too). At `text-base` (16px) the text looks too
              // large next to the transcript, and a line holds less of it.
              // The minimum height gives an empty box room to type into; the
              // layout effect above grows it with the text, up to 200px.
              className="block w-full min-h-14 md:min-h-[4.5rem] px-4 pt-3 pb-1 bg-transparent text-sm text-text outline-none resize-none disabled:opacity-50 placeholder:text-text-faint"
            />
            {/* Shows only while the box is empty and has no focus, so it
                cannot cover text. Not on a phone, which has no shortcut keys.
                It lets pointer presses through to the text below it. */}
            {!textFocused && !input && !disabled && (
              <span
                aria-hidden="true"
                className="hidden md:block absolute top-3 right-4 text-xs text-text-muted pointer-events-none select-none"
              >
                {FOCUS_HINT}
              </span>
            )}
          </div>

          {/* One row of controls: the settings for this chat, then the
              actions on the message at the right edge. On a phone a new chat
              has more controls than one line holds. The row then wraps, and
              the actions move to the next line as one group. */}
          <div data-composer-blank="" className="flex flex-wrap items-center gap-1 px-2 pb-2">
            {/* PER-CHAT model menu. A pick here re-points only this chat:
                virtual chats bind it at creation, real sessions PATCH their
                own row, never a global preference. In a new chat a model of
                the other backend also picks that backend (Claude or Codex),
                which binds at session creation and is fixed after that. It
                picks the OBSERVER session's backend; loop legs use the panel
                config. A new chat shows it whenever there is more than one
                backend, so that a backend that is unavailable says why. */}
            {(pickableModels.length > 1 || (isVirtualChat && backendOptions.length > 1)) && (
              <ModelSelector
                models={availableModels}
                backends={backendOptions}
                activeBackend={activeBackend}
                currentModel={currentModel}
                backendFixed={!isVirtualChat}
                onPick={pickModel}
                disabled={disabled || isStreaming || rewriteActive || liveAgents > 0}
                title={liveAgents > 0
                  ? `Switching model restarts the runtime and would stop ${liveAgents} running agent${liveAgents === 1 ? '' : 's'}`
                  : 'Model for this chat (other chats keep theirs)'}
              />
            )}
            {/* PER-CHAT Daybreak switch, for a Codex chat whose account has
                Daybreak on some model. Like the model: a virtual chat binds
                it at creation, a real session PATCHes its own row, and it
                applies from the chat's next message. A chat that has it on
                always shows it, so that it can be turned off. */}
            {activeBackend === 'codex' && (daybreakModels.length > 0 || daybreakOn) && (
              <DaybreakToggle
                enabled={daybreakOn}
                offered={daybreakOffered}
                models={daybreakModels}
                onToggle={toggleDaybreak}
                disabled={disabled || isStreaming || rewriteActive}
              />
            )}
            {/* PER-CHAT reasoning effort, beside the model it applies to.
                Subagents the chat spawns inherit it. Same binding as the
                model picker: virtual chats bind it at creation, real sessions
                PATCH their own row; changing it restarts the runtime, so it
                locks while agents run. */}
            <Select
              aria-label="Effort"
              value={currentEffort ?? ''}
              onChange={(e) => pickEffort(e.target.value || null)}
              disabled={disabled || isStreaming || rewriteActive || liveAgents > 0 || effortNotApplicable}
              title={effortNotApplicable
                ? "Effort doesn't apply to this model"
                : liveAgents > 0
                  ? `Switching effort restarts the runtime and would stop ${liveAgents} running agent${liveAgents === 1 ? '' : 's'}`
                  : currentEffort === PERSISTENT_EFFORT && persistentOffered
                    ? 'Persistent mode: a turn can stay open for hours while the model waits and reports'
                    : 'Reasoning effort for this chat; subagents inherit it (other chats keep theirs)'}
              // Looks like the model menu's trigger beside it: no box, h-8.
              className="h-8 py-0 px-2 shrink-0 truncate max-w-[140px] rounded-lg border-0 bg-transparent text-sm text-text-secondary hover:bg-surface-hover"
            >
              {effortChoices.map(c => (
                <option key={c.value} value={c.value} disabled={c.disabled}>{c.label}</option>
              ))}
            </Select>
            {/* PER-CHAT context window, on a backend that takes one. Same
                binding as the effort: a virtual chat binds it at creation,
                so the first message already runs with it; a real session
                PATCHes its own row, and the size applies from its next
                message. Changing it restarts the runtime, so it locks while
                agents run. The context popover of the header offers the
                same choice, beside the numbers it changes. On a phone a chat
                that exists has only that one: with this choice its row of
                controls would not fit on one line. A new chat has no popover
                yet, and its row wraps anyway. */}
            {windowOffered && (
              <Select
                aria-label="Context window"
                value={currentWindow == null ? '' : String(currentWindow)}
                onChange={(e) => {
                  const picked = e.target.value ? Number(e.target.value) : null;
                  if (isVirtualChat) {
                    setNewChatContextWindow(picked);
                  } else {
                    void setSessionContextWindow(activeSession, picked);
                  }
                }}
                disabled={disabled || isStreaming || rewriteActive || liveAgents > 0}
                title={liveAgents > 0
                  ? `Changing the context window restarts the runtime and would stop ${liveAgents} running agent${liveAgents === 1 ? '' : 's'}`
                  : 'Context window for this chat: how full its context gets before the conversation is compacted (other chats keep theirs)'}
                // Looks like the effort choice beside it: no box, h-8.
                className={`${isVirtualChat ? '' : 'hidden md:block '}h-8 py-0 px-2 shrink-0 truncate max-w-[190px] rounded-lg border-0 bg-transparent text-sm text-text-secondary hover:bg-surface-hover`}
              >
                <option value="">
                  {contextWindowDefault ? `Default context (${sizeLabel(contextWindowDefault)})` : 'Default context'}
                </option>
                {windowSizes(currentWindow).map(size => (
                  <option key={size} value={size}>{sizeLabel(size)} context</option>
                ))}
              </Select>
            )}
            {/* Prompt rewrite toggle, only on a fresh chat, where it applies */}
            {rewriteAvailable && isNewChat && (
              <button
                onClick={() => setRewriteEnabled(v => !v)}
                disabled={disabled || isStreaming || rewriteActive}
                className={`w-8 h-8 rounded-lg flex items-center justify-center cursor-pointer transition-all shrink-0 disabled:opacity-30 ${
                  rewriteEnabled
                    ? 'text-hue-purple bg-hue-purple/10 hover:bg-hue-purple/15 ring-1 ring-inset ring-hue-purple/25'
                    : 'text-text-muted hover:text-text-secondary hover:bg-surface-hover'
                }`}
                title={rewriteEnabled
                  ? 'Prompt rewrite on — your first message will be refined for approval before sending'
                  : 'Prompt rewrite off — click to refine your first message with AI before sending'}
              >
                <Sparkles size={16} />
              </button>
            )}
            {/* Review-loop toggle, new chats only. Opens the Goal/Verifier
                panel; the loop binds at session creation. */}
            {isVirtualChat && (
              <button
                onClick={() => setNewChatReviewLoop(newChatReviewLoop ? null : { ...EMPTY_REVIEW_LOOP })}
                disabled={disabled || isStreaming || rewriteActive}
                className={`w-8 h-8 rounded-lg flex items-center justify-center cursor-pointer transition-all shrink-0 disabled:opacity-30 ${
                  newChatReviewLoop
                    ? 'text-hue-emerald bg-hue-emerald/10 hover:bg-hue-emerald/15 ring-1 ring-inset ring-hue-emerald/25'
                    : 'text-text-muted hover:text-text-secondary hover:bg-surface-hover'
                }`}
                title={newChatReviewLoop
                  ? 'Review loop on — configure Goal + Verifier criteria; an implementer/verifier agent pair iterates until the criteria pass'
                  : 'Review loop — set a Goal and Verifier criteria; an implementer/verifier agent pair iterates until the criteria pass'}
              >
                <Repeat size={16} />
              </button>
            )}

            {/* Actions on the message: more options, attach, send. */}
            <div data-composer-blank="" className="ml-auto flex shrink-0 items-center gap-1">
              {/* Run-later kebab. Its submenu defers the composed prompt into
                  a new session without spending tokens now. It opens upward,
                  because the composer sits at the bottom of the page. */}
              <div className="shrink-0" ref={menuRef}>
                <IconButton
                  label="More options"
                  size="sm"
                  onClick={() => { setMenuOpen(v => !v); setRunLaterOpen(false); }}
                  disabled={disabled || isStreaming || rewriteActive}
                  // `aria-expanded` only. `aria-haspopup="menu"` would promise the
                  // ARIA menu pattern — `menu`/`menuitem` roles, focus moving into
                  // the popup, arrow-key navigation, Escape to close — but the popup
                  // below is a `div` of ordinary buttons. It is a disclosure, so it
                  // says so rather than announcing a keyboard model that is not
                  // there.
                  aria-expanded={menuOpen}
                  className={ROW_ICON}
                >
                  <MoreHorizontal size={16} />
                </IconButton>
                {menuOpen && (
                  // A fixed width, not a minimum. The popup is anchored to the
                  // composer, so it has ~500px to shrink-to-fit against and would
                  // take all of it for four short labels. `w-max` does not help:
                  // Chrome's max-content for these `w-full` children lands in the
                  // same place.
                  <div className="absolute right-0 bottom-full mb-1 z-50 w-[170px] bg-surface-raised border border-border-subtle rounded-lg shadow-xl py-1">
                    <Button
                      variant="subtle"
                      size="sm"
                      fullWidth
                      onClick={() => setRunLaterOpen(v => !v)}
                      aria-expanded={runLaterOpen}
                      className="justify-between gap-2.5 px-3 py-1.5 rounded-none text-left"
                    >
                      <span className="flex items-center gap-2.5"><Clock size={14} /> Run later</span>
                      <ChevronRight size={14} className={`transition-transform ${runLaterOpen ? 'rotate-90' : ''}`} />
                    </Button>
                    {runLaterOpen && (
                      <div className="border-t border-border mt-1 pt-1">
                        {RUN_LATER_OPTIONS.map(opt => (
                          <Button
                            key={opt.delay}
                            variant="subtle"
                            size="sm"
                            fullWidth
                            onClick={() => handleRunLater(opt.delay)}
                            disabled={!canSend}
                            className="justify-start px-3 py-1.5 pl-8 rounded-none text-left"
                          >
                            {opt.label}
                          </Button>
                        ))}
                      </div>
                    )}
                  </div>
                )}
              </div>

              {/* File attach button */}
              <IconButton
                size="sm"
                onClick={() => fileInputRef.current?.click()}
                disabled={disabled || isStreaming || rewriteActive
                  || (isVirtualChat && !!(newChatReviewLoop && (newChatReviewLoop.goal.trim() || newChatReviewLoop.verifier.trim())))}
                label={isVirtualChat && newChatReviewLoop && (newChatReviewLoop.goal.trim() || newChatReviewLoop.verifier.trim())
                  ? 'Attaching files would start the review loop — start it or clear the form first'
                  : 'Attach files'}
                className={ROW_ICON}
              >
                <Paperclip size={16} />
              </IconButton>

              {isStreaming ? (
                <>
                  {steerable ? (
                    <SendSplitButton
                      onSend={() => handleSend()}
                      onQueue={() => handleSend({ queue: true })}
                      disabled={!canSend}
                    />
                  ) : (
                    <IconButton label="Queue message" variant="primary" size="sm" onClick={() => handleSend({ queue: true })} disabled={!canSend} className="rounded-lg">
                      <Clock size={16} />
                    </IconButton>
                  )}
                  <StopSplitButton
                    onStopTurn={() => { void onStop(); }}
                    hasContent={canSend}
                    onStopAndSend={() => { void handleStopAndSend(); }}
                  />
                </>
              ) : (
                <IconButton label="Send" variant="primary" size="sm" onClick={() => handleSend()} disabled={!canSend} className="rounded-lg">
                  <ArrowUp size={16} />
                </IconButton>
              )}
            </div>
          </div>
        </div>
      </div>

      <input
        ref={fileInputRef}
        type="file"
        multiple
        className="hidden"
        onChange={(e) => {
          const files = Array.from(e.target.files || []);
          if (files.length > 0) addFiles(files);
          e.target.value = '';
        }}
      />
    </div>
  );
}


function AttachmentPreview({ attachment, onRemove }: { attachment: AttachmentFile; onRemove: () => void }) {
  const isImage = attachment.file.type.startsWith('image/');

  return (
    <div className="relative group rounded-lg border border-border bg-surface overflow-hidden flex items-center gap-2">
      {isImage && attachment.preview ? (
        <img src={attachment.preview} alt={attachment.file.name} className="w-16 h-16 object-cover" />
      ) : (
        <div className="h-16 pl-3 flex items-center">
          <FileTile kind={fileKind(attachment.file.name)} />
        </div>
      )}
      <div className="pr-7 py-1.5 min-w-0">
        <div className="text-xs text-text-secondary truncate max-w-[120px]">{attachment.file.name}</div>
        <div className="text-xs text-text-muted">
          {attachment.uploading ? (
            <span className="flex items-center gap-1"><Loader2 size={10} className="animate-spin" /> Uploading...</span>
          ) : attachment.error ? (
            <span className="text-error">Failed</span>
          ) : (
            <span className="text-success">Ready</span>
          )}
        </div>
      </div>
      <IconButton
        label={`Remove ${attachment.file.name}`}
        size="xs"
        onClick={onRemove}
        className="absolute top-1 right-1 rounded-full bg-bg/80 opacity-0 group-hover:opacity-100 transition-opacity"
      >
        <X size={12} />
      </IconButton>
    </div>
  );
}


function QuoteCard({ quote, instructionRef, onRemove, onUpdateInstruction, onSend }: {
  quote: QuoteEntry;
  instructionRef?: React.RefObject<HTMLInputElement | null>;
  onRemove: () => void;
  onUpdateInstruction: (v: string) => void;
  /** `queued`: Cmd/Ctrl+Enter, which queues while a turn that takes steering runs. */
  onSend?: (queued: boolean) => void;
}) {
  const config = ACTION_CONFIG[quote.action];
  const Icon = config.icon;
  const truncated = quote.text.length > 120 ? quote.text.slice(0, 120) + '…' : quote.text;

  return (
    <div
      className="quote-card rounded-lg bg-surface border border-border overflow-hidden"
      style={{ borderLeftColor: config.color, borderLeftWidth: '3px' }}
    >
      <div className="flex items-start gap-2 px-3 py-2">
        {/* Icon + label */}
        <div className="flex items-center gap-1.5 shrink-0 pt-0.5">
          <Icon size={13} style={{ color: config.color }} />
          <span className="text-xs font-medium uppercase tracking-wider" style={{ color: config.color }}>
            {config.label}
          </span>
        </div>

        {/* Content */}
        <div className="flex-1 min-w-0">
          <div className="text-xs text-text-muted leading-relaxed line-clamp-2">{truncated}</div>
          <TextField
            bare
            ref={instructionRef}
            value={quote.instruction}
            onChange={(e) => onUpdateInstruction(e.target.value)}
            onKeyDown={(e) => { if (e.key === 'Enter' && onSend) { e.preventDefault(); onSend(e.metaKey || e.ctrlKey); } }}
            enterKeyHint="send"
            placeholder={config.placeholder}
            className="mt-1.5 py-0.5 text-sm text-text-secondary border-b border-border transition-colors"
          />
        </div>

        {/* Remove */}
        <IconButton label="Remove this quote" size="xs" onClick={onRemove} className="shrink-0 mt-0.5">
          <X size={14} />
        </IconButton>
      </div>
    </div>
  );
}
