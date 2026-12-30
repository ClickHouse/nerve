import { AgentIcon } from '../AgentIcon';
import { AssistantLetter } from './AssistantLetter';

/**
 * The avatar beside an assistant message: the agent's icon, else a circle
 * with the letter N. rounded-md: the corner radius of the agent icon tile at
 * this size. `className` is added to both, for example a top margin.
 */
export function AssistantAvatar({ className }: { className?: string }) {
  const extra = className ? ` ${className}` : '';
  return (
    <AgentIcon
      className={`w-7 h-7 rounded-md shrink-0${extra}`}
      fallback={<AssistantLetter className={className} />}
    />
  );
}
