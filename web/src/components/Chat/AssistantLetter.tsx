/**
 * The avatar of the agent without its icon: a circle with one letter, N by
 * default. `className` is added, for example a top margin.
 */
export function AssistantLetter({ className, letter = 'N' }: { className?: string; letter?: string }) {
  const extra = className ? ` ${className}` : '';
  return (
    <div className={`w-7 h-7 rounded-full bg-accent/20 flex items-center justify-center text-xs font-medium text-accent shrink-0${extra}`}>
      {letter}
    </div>
  );
}
