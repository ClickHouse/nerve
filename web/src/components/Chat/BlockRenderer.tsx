import { useMemo } from 'react';
import { Download, FileText, Clock, TrendingDown, TrendingUp } from '../ui/icons';
import type { MessageBlock } from '../../types/chat';
import type { RenderItem } from '../../types/renderBlocks';
import { LibraryDecisionCard } from './LibraryDecisionCard';
import { ThinkingBlock } from './ThinkingBlock';
import { ToolCallGroupBlock } from './ToolCallGroupBlock';
import { ToolBurstBlock } from './ToolBurstBlock';
import { groupToolBursts } from './toolBursts';
import { MarkdownContent } from './MarkdownContent';
import { groupToolCalls } from '../../utils/groupToolCalls';
import { findRepeatWorkflowRunCalls } from '../../utils/workflowRunCards';
import { useMessageViewEnv } from './view/messageViewEnv';

interface BlockRendererProps {
  blocks: MessageBlock[];
  /** Show streaming cursor on last block + streaming prop on last ThinkingBlock. */
  streaming?: boolean;
  /** Tailwind bg class for text cursor (default: 'bg-accent'). */
  cursorColor?: string;
  /** Optional wrapper class for text blocks (e.g. 'text-sm my-1'). */
  textClassName?: string;
  /** Fold each run of thinking and tool calls to one summary line (the chat transcript). */
  rollUpTools?: boolean;
}

export function BlockRenderer({
  blocks,
  streaming = false,
  cursorColor = 'bg-accent',
  textClassName,
  rollUpTools = false,
}: BlockRendererProps) {
  const env = useMessageViewEnv();
  const { ToolCall, AutoTurn } = env;
  const repeatRunCalls = useMemo(() => findRepeatWorkflowRunCalls(blocks), [blocks]);
  // On a Nerve that hosts MCP Apps, a call with a view stays out of the bursts.
  const mcpApps = env.useMcpApps();
  const renderItems = useMemo<RenderItem[]>(
    () => (rollUpTools ? groupToolBursts(blocks, repeatRunCalls, mcpApps) : groupToolCalls(blocks)),
    [blocks, rollUpTools, repeatRunCalls, mcpApps],
  );

  return (
    <>
      {renderItems.map((item, i) => {
        const isLast = streaming && i === renderItems.length - 1;

        switch (item.type) {
          case 'wakeup':
            return (
              <div key={i} className="flex items-center gap-1.5 my-1.5 text-xs text-text-muted">
                <span className="h-px flex-1 bg-border" />
                <span className="inline-flex items-center gap-1 px-2 py-0.5 rounded-full border border-border bg-surface">
                  <Clock size={11} />
                  Scheduled wakeup
                </span>
                <span className="h-px flex-1 bg-border" />
              </div>
            );
          case 'auto':
            return AutoTurn ? <AutoTurn key={i} block={item} /> : null;
          case 'model_change':
            // The API switched the model serving this session — amber when
            // it moved away from the configured model (downgrade), muted
            // when it changed back (recovery).
            return (
              <div key={i} className="flex items-center gap-1.5 my-1.5 text-xs text-text-muted">
                <span className="h-px flex-1 bg-border" />
                <span
                  className={`inline-flex items-center gap-1 px-2 py-0.5 rounded-full border ${
                    item.downgrade
                      ? 'border-warning-border bg-warning-bg text-warning'
                      : 'border-border bg-surface'
                  }`}
                  title={
                    item.downgrade
                      ? 'The API downgraded this session away from its configured model'
                      : 'The model serving this session changed'
                  }
                >
                  {item.downgrade ? <TrendingDown size={11} /> : <TrendingUp size={11} />}
                  {item.downgrade ? 'Model downgraded' : 'Model changed'}:
                  {item.from ? ` ${item.from} → ` : ' '}{item.to}
                </span>
                <span className="h-px flex-1 bg-border" />
              </div>
            );
          case 'library_decision':
            return <LibraryDecisionCard key={i} block={item} />;
          case 'thinking':
            return <ThinkingBlock key={i} content={item.content} streaming={isLast} />;
          case 'tool_call':
            return <ToolCall key={i} block={item} repeatRunCard={repeatRunCalls.has(item.toolUseId)} />;
          case 'tool_call_group':
            return <ToolCallGroupBlock key={i} group={item} repeatRunCalls={repeatRunCalls} />;
          case 'tool_burst':
            return <ToolBurstBlock key={i} burst={item} live={isLast} repeatRunCalls={repeatRunCalls} />;
          case 'text': {
            const inner = (
              <>
                <MarkdownContent content={item.content} streaming={isLast} />
                {isLast && (
                  <span
                    className={`streaming-cursor inline-block w-1.5 h-4 ${cursorColor} ml-0.5 align-text-bottom`}
                  />
                )}
              </>
            );
            return textClassName ? (
              <div key={i} className={textClassName}>{inner}</div>
            ) : (
              <div key={i}>{inner}</div>
            );
          }
          case 'image': {
            const image = <img src={env.imageSrc(item.url)} alt={item.filename} className="max-w-[300px] max-h-[300px] object-contain" />;
            const link = env.imageLink(item.url, item.filename);
            return (
              <div key={i} className="my-2">
                {link ? (
                  <a {...link} className="inline-block rounded-lg overflow-hidden border border-border hover:border-accent/50 transition-colors">
                    {image}
                  </a>
                ) : (
                  <span className="inline-block rounded-lg overflow-hidden border border-border">{image}</span>
                )}
              </div>
            );
          }
          case 'file': {
            const link = env.fileLink(item);
            if ('note' in link) {
              return (
                <div key={i} className="my-2">
                  <span className="inline-flex items-center gap-2 px-3 py-2 rounded-lg border border-border bg-surface text-sm text-text-secondary">
                    <FileText size={14} />
                    <span className="truncate max-w-[200px]">{item.filename}</span>
                    <span className="text-text-muted text-xs">{link.note}</span>
                  </span>
                </div>
              );
            }
            return (
              <div key={i} className="my-2">
                <a
                  href={link.href}
                  download={item.filename}
                  className="inline-flex items-center gap-2 px-3 py-2 rounded-lg border border-border bg-surface hover:bg-surface-hover transition-colors text-sm text-text-secondary"
                >
                  <FileText size={14} />
                  <span className="truncate max-w-[200px]">{item.filename}</span>
                  {item.size != null && <span className="text-text-muted text-xs">({(item.size / 1024).toFixed(1)}KB)</span>}
                  <Download size={12} className="text-text-muted" />
                </a>
              </div>
            );
          }
          default:
            return null;
        }
      })}
    </>
  );
}
