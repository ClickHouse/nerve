import { useEffect } from 'react';
import { useIsTouch } from '../../../hooks/useMediaQuery';
import { useAgentStore } from '../../../stores/agentStore';

/**
 * Ctrl+B on every platform, also on macOS: the key of Claude Code, which the
 * line names.
 */
function isBackgroundKey(e: KeyboardEvent): boolean {
  return e.ctrlKey && !e.metaKey && !e.altKey && !e.shiftKey
    && (e.code === 'KeyB' || e.key.toLowerCase() === 'b');
}

const TITLES = {
  command: 'Move this command to the background. The turn goes on, and the agent gets a note when the command ends.',
  agent: 'Move this agent to the background. The turn goes on, and the agent reports when it ends.',
} as const;

/**
 * The faint line under a running Bash call or sub-agent that the runtime can
 * move to the background, in the words of Claude Code:
 * "(ctrl+b to run in background)". The server lists such calls
 * (`agent_foreground`) once the CLI reports them as tasks, about 3 s after a
 * Bash call starts, so a short command never shows the line.
 *
 * The words, and Ctrl+B while the line shows, move this call: it returns at
 * once and the turn goes on. With more than one line on screen, Ctrl+B moves
 * every call that shows one. A touch screen shows only the words.
 */
export function BackgroundHint({ toolUseId, running, what }: {
  toolUseId: string;
  /** The call still runs (its block has no result yet). */
  running: boolean;
  what: keyof typeof TITLES;
}) {
  const shown = useAgentStore(
    s => running && !!s.capabilities.background_task && s.foreground.includes(toolUseId),
  );
  const touch = useIsTouch();

  useEffect(() => {
    if (!shown) return;
    const onKey = (e: KeyboardEvent) => {
      if (!isBackgroundKey(e)) return;
      e.preventDefault();
      if (e.repeat) return;
      void useAgentStore.getState().backgroundTask(toolUseId);
    };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, [shown, toolUseId]);

  if (!shown) return null;

  const move = () => { void useAgentStore.getState().backgroundTask(toolUseId); };
  const words = touch ? 'Run in background' : 'run in background';
  const button = (
    <button
      type="button"
      onClick={move}
      title={TITLES[what]}
      className={`cursor-pointer rounded-sm underline decoration-transparent underline-offset-2 transition-colors hover:text-text-secondary hover:decoration-current focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-accent/60 ${touch ? 'py-1.5' : ''}`}
    >
      {words}
    </button>
  );

  return (
    <div className="-mt-0.5 mb-1.5 ml-3 text-xs text-text-faint" data-background-hint={toolUseId}>
      {touch ? button : (
        <>
          (<kbd className="px-1 py-px font-mono text-2xs leading-none text-text-dim border border-border rounded">ctrl+b</kbd>
          {' to '}{button})
        </>
      )}
    </div>
  );
}
