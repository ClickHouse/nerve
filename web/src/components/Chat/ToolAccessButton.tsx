import { useEffect, useState } from 'react';
import { useCronStore, type CronMcpChoice, type McpToolsOff } from '../../stores/cronStore';
import type { ToolAccess } from '../../types/chat';
import { ToolAccessControls } from '../ToolAccessControls';
import { Modal } from '../ui';
import { ShieldCheck } from '../ui/icons';

function choiceFrom(access: ToolAccess | null): CronMcpChoice {
  if (access?.mcp_only) return { mode: 'only', servers: access.mcp_only };
  if (access?.mcp_exclude) return { mode: 'exclude', servers: access.mcp_exclude };
  return { mode: 'all', servers: [] };
}

/** The whole `tool_access` value: the server tools that are off stay when the
 *  servers or the strict list change, since a change replaces the value. */
function accessFrom(
  choice: CronMcpChoice, toolsOnly: string[] | null, toolsOff: McpToolsOff | null,
): ToolAccess | null {
  const access: ToolAccess = {
    ...(choice.mode === 'only' ? { mcp_only: choice.servers } : {}),
    ...(choice.mode === 'exclude' ? { mcp_exclude: choice.servers } : {}),
    ...(toolsOnly ? { tools_only: toolsOnly } : {}),
    ...(toolsOff && Object.keys(toolsOff).length ? { mcp_tools_exclude: toolsOff } : {}),
  };
  return Object.keys(access).length ? access : null;
}

/**
 * The composer's choice of the MCP servers and tools of one chat. The button
 * is lit while the chat is limited; the dialog saves each change at once.
 */
export function ToolAccessButton({ access, strictOffered, disabled, lockedTitle, className = '', onChange }: {
  access: ToolAccess | null;
  /** The chat's backend can keep to a list of tools. */
  strictOffered: boolean;
  disabled?: boolean;
  /** Why it is locked, for the tooltip. */
  lockedTitle?: string;
  className?: string;
  /** Resolves to the problem when the change was refused. */
  onChange: (access: ToolAccess | null) => Promise<string | null>;
}) {
  const [open, setOpen] = useState(false);
  const [saving, setSaving] = useState(false);
  const [problem, setProblem] = useState<string | null>(null);
  const { mcpServers, tools, serverTools, loadMcpServers, loadTools, loadServerTools } = useCronStore();

  useEffect(() => {
    if (!open) return;
    void loadMcpServers();
    void loadTools();
  }, [open, loadMcpServers, loadTools]);

  const choice = choiceFrom(access);
  const toolsOnly = access?.tools_only ?? null;
  const toolsOff = access?.mcp_tools_exclude ?? null;
  const save = async (next: ToolAccess | null) => {
    setSaving(true);
    try {
      setProblem(await onChange(next));
    } finally {
      setSaving(false);
    }
  };

  return (
    <>
      <button
        type="button"
        aria-label="Tools of this chat"
        aria-haspopup="dialog"
        onClick={() => { setProblem(null); setOpen(true); }}
        disabled={disabled}
        title={lockedTitle ?? (access
          ? 'The MCP servers or tools of this chat are limited'
          : 'Choose the MCP servers and tools of this chat')}
        className={`${className} w-8 h-8 rounded-lg flex items-center justify-center cursor-pointer transition-all shrink-0 disabled:opacity-30 ${
          access
            ? 'text-hue-emerald bg-hue-emerald/10 hover:bg-hue-emerald/15 ring-1 ring-inset ring-hue-emerald/25'
            : 'text-text-muted hover:text-text-secondary hover:bg-surface-hover'
        }`}
      >
        <ShieldCheck size={16} />
      </button>
      <Modal open={open} onClose={() => setOpen(false)} title="Tools of this chat">
        <div className="p-4">
          <ToolAccessControls
            subject="chat"
            mcpServers={mcpServers}
            tools={tools}
            choice={choice}
            toolsOnly={toolsOnly}
            // The answer in the chat needs no tool.
            strictTools={[]}
            strictOffered={strictOffered}
            saving={saving || !!disabled}
            onChoice={(next) => void save(accessFrom(next, toolsOnly, toolsOff))}
            onTools={(tools) => void save(accessFrom(choice, tools, toolsOff))}
            toolsOff={toolsOff}
            serverTools={serverTools}
            loadServerTools={(server) => void loadServerTools(server)}
            onToolsOff={(next) => void save(accessFrom(choice, toolsOnly, next))}
          />
          <p className="mt-3 text-xs text-text-dim">
            Applies from the next message. What the chat has already read stays in it.
          </p>
          {problem && <p role="alert" className="mt-2 text-xs text-error">{problem}</p>}
        </div>
      </Modal>
    </>
  );
}
