import { ContextBar } from '../components/Chat/ContextBar';
import { Badge, Button, PaneToggle } from '../components/ui';
import { Files, ListChecks, ListTree, Loader2, Repeat, type Icon } from '../components/ui/icons';
import type { ChatPageState } from '../hooks/useChatPage';
import { useAgentStore } from '../stores/agentStore';
import { AGENTS_PANEL_ID, TASKS_PANEL_ID, useChatStore } from '../stores/chatStore';
import { modelLabel } from '../utils/modelNames';
import { ChatMenu } from './ChatMenu';
import { backendName, reviewLoopFacts } from './chatFacts';

/**
 * The top bar of the experimental chat page: the session list toggle, the
 * name of the chat with what happens in it now, the context meter, the menu
 * of the chat, and its lists (files, tasks, agents).
 *
 * The layout follows the width of the bar itself (`@container`), because the
 * session list and the side panel take their width from it:
 * - from 36rem: one row, 48 px high like `PageHeader`.
 * - below (a phone, or a small window with the side panel open): the lists go
 *   to a second row, and the line under the name says what happens now.
 *
 * `z-20` keeps the popups of the bar above the messages.
 */
export function ChatTopBar({ page }: { page: ChatPageState }) {
  const {
    activeSession, activeSessionRow, sessionMissing, contextUsage, isStreaming,
    sessionListOpen, toggleSessionList,
  } = page;
  return (
    <header className="@container relative z-20 shrink-0">
      <div className="flex flex-wrap items-center gap-x-2 border-b border-border-subtle bg-bg px-4 @xl:flex-nowrap lg:px-6">
        <PaneToggle open={sessionListOpen} onToggle={toggleSessionList} label="sidebar" />
        <ChatName page={page} />
        {contextUsage && activeSession && (
          <ContextBar
            key={`context-${activeSession}`}
            usage={contextUsage}
            sessionId={activeSession}
            backend={activeSessionRow?.backend ?? 'claude'}
            busy={isStreaming}
            sessionCostUsd={activeSessionRow?.total_cost_usd}
            short
          />
        )}
        {activeSession && !sessionMissing && <ChatMenu key={`menu-${activeSession}`} page={page} />}
        <ChatLists page={page} />
      </div>
    </header>
  );
}

/**
 * The name of the chat, then what the person must see without a click: the
 * review loop, a model that answers in place of the chat's own, and the
 * status of the turn. In two rows they stand under the name. While there is
 * none of them, a long name takes both lines, and under a short name stands
 * the model.
 */
function ChatName({ page }: { page: ChatPageState }) {
  const {
    chatTitle, activeSessionRow, sessionMissing, serving, model, shownModel, effort, backend, statusLabel,
  } = page;
  const loop = activeSessionRow?.review_loop && reviewLoopFacts(activeSessionRow.review_loop);
  const notes = !!serving || !!loop || !!statusLabel;
  return (
    // 47 px and the border of the bar are the 48 px of `PageHeader`.
    <div className="flex h-[47px] min-w-0 flex-1 items-center">
      {/* Two lines of text. What does not fit is cut, whole lines only. */}
      <div className="flex h-10 min-w-0 flex-1 flex-col overflow-hidden @xl:h-auto">
        <div className="my-auto min-w-0 @xl:flex @xl:items-center @xl:gap-2.5">
          <h1
            title={chatTitle}
            className={`min-w-0 text-sm/5 font-medium text-text @xl:block @xl:truncate ${
              notes ? 'truncate' : 'line-clamp-2 break-words'
            }`}
          >
            {chatTitle}
          </h1>
          {notes ? (
            // In one row, the name gives way first, down to 6rem and the gap.
            <div className="flex h-5 min-w-0 items-center gap-2 @xl:max-w-[calc(100%-6.625rem)] @xl:shrink-0">
              {/* When not all of it fits, the status gives way first, down to
                  its spinner. Then the two chips get shorter, and both stay. */}
              {loop && (
                <Badge
                  tone={loop.tone}
                  title={loop.reason ? `Review loop: ${loop.reason}` : 'Review loop'}
                  className="min-w-0"
                >
                  <Repeat size={11} className="shrink-0" aria-hidden="true" />
                  <span className="sr-only">Review loop </span>
                  <span className="truncate">{loop.text}</span>
                  {loop.live && <span className="h-1.5 w-1.5 shrink-0 rounded-full bg-current motion-safe:animate-pulse" aria-hidden="true" />}
                </Badge>
              )}
              {serving && (
                <Badge
                  tone="warning"
                  title={model ? `Served by ${serving} in place of this chat's model, ${model}` : undefined}
                  className="min-w-0"
                >
                  <span className="truncate">{modelLabel(serving)} answers</span>
                </Badge>
              )}
              {statusLabel && (
                <span className="flex min-w-3 flex-1 items-center gap-1.5 overflow-hidden text-xs text-text-muted">
                  <Loader2 size={12} className="shrink-0 animate-spin text-accent" aria-hidden="true" />
                  <span className="truncate">{statusLabel}</span>
                </span>
              )}
            </div>
          ) : !sessionMissing && (
            <p className="truncate text-xs/5 text-text-dim @xl:hidden">
              {shownModel ? modelLabel(shownModel) : backendName(backend)}{effort ? ` · ${effort}` : ''}
            </p>
          )}
        </div>
      </div>
    </div>
  );
}

/** The lists of the chat in the side panel. A list with nothing in it has no button. */
function ChatLists({ page }: { page: ChatPageState }) {
  const { activeSession, fileCount, taskCount, openFilesPanel, openTasksPanel } = page;
  const agentCount = useAgentStore((s) => (s.sessionId === activeSession ? s.summary.total : 0));
  const openAgentsPanel = () => useChatStore.getState().openAgentsPanel(true);
  if (!fileCount && !taskCount && !agentCount) return null;
  return (
    <div className="flex basis-full items-center justify-end gap-1 pb-1.5 @xl:basis-auto @xl:pb-0">
      <span className="mr-1 hidden h-5 w-px bg-border-subtle @xl:block" aria-hidden="true" />
      {fileCount > 0 && (
        <ListButton panelId="files-panel" name="Files" count={fileCount} icon={Files} hue="text-hue-teal" open={openFilesPanel} />
      )}
      {taskCount > 0 && (
        <ListButton panelId={TASKS_PANEL_ID} name="Tasks" count={taskCount} icon={ListChecks} hue="text-hue-blue" open={openTasksPanel} />
      )}
      {agentCount > 0 && (
        <ListButton panelId={AGENTS_PANEL_ID} name="Agents" count={agentCount} icon={ListTree} hue="text-text-muted" open={openAgentsPanel} />
      )}
    </div>
  );
}

/** Opens one list in the side panel. Pressed while the panel shows it, and then it hides the panel. */
function ListButton({ panelId, name, count, icon: Glyph, hue, open }: {
  panelId: string;
  name: string;
  count: number;
  icon: Icon;
  hue: string;
  open: () => void;
}) {
  const showing = useChatStore((s) => s.panelVisible && s.activePanelId === panelId);
  return (
    <Button
      variant="subtle"
      size="xs"
      aria-pressed={showing}
      aria-label={`${name}, ${count}`}
      title={name}
      onClick={() => { if (showing) useChatStore.getState().togglePanel(); else open(); }}
      // In two rows, 36 px high with a tap target of 44 px.
      className={`relative h-9 min-w-11 before:absolute before:inset-x-0 before:-inset-y-1 @xl:h-7 @xl:min-w-0 @xl:before:hidden ${
        showing ? 'bg-surface-hover text-text' : ''
      }`}
    >
      <Glyph size={14} className={showing ? hue : undefined} aria-hidden="true" />
      <span className="tabular-nums">{count}</span>
    </Button>
  );
}
