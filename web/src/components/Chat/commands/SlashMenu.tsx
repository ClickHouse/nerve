import { Fragment, useEffect, type ReactNode } from 'react';
import { Check } from '../../ui/icons';
import { cx } from '../../ui/styles';
import type { SlashCommand, SlashOption } from './slashCommands';
import type { SlashMenuState } from './useSlashMenu';

export const SLASH_MENU_ID = 'slash-menu';
// eslint-disable-next-line react-refresh/only-export-components -- the message box names the selected row with it.
export const slashRowId = (index: number) => `${SLASH_MENU_ID}-row-${index}`;

/**
 * The list above the message box while its text is a slash command. The focus
 * stays in the message box, which takes the keys (`useSlashMenu`).
 */
export function SlashMenu({ menu }: { menu: SlashMenuState }) {
  const { view, active } = menu;

  useEffect(() => {
    document.getElementById(slashRowId(active))?.scrollIntoView?.({ block: 'nearest' });
  }, [active, view]);

  if (!view) return null;
  const rows: Array<SlashCommand | SlashOption> = view.rows;
  const note = view.kind === 'options' ? view.note : undefined;

  return (
    <div
      // A press on the list must not take the focus from the message box.
      onMouseDown={e => e.preventDefault()}
      className="absolute inset-x-0 bottom-full mb-2 z-50 cursor-default overflow-hidden rounded-xl border border-border bg-surface shadow-xl"
    >
      <div
        id={SLASH_MENU_ID}
        role="listbox"
        aria-label={view.kind === 'commands' ? 'Commands' : 'Choices'}
        className="max-h-[min(24rem,45dvh)] overflow-y-auto p-1"
      >
        {rows.map((row, index) => (
          <Fragment key={'key' in row ? row.key : row.name}>
            {row.group && row.group !== rows[index - 1]?.group && (
              <div role="presentation" className="px-3 pt-2 pb-1 text-2xs font-medium uppercase tracking-wider text-text-muted">
                {row.group}
              </div>
            )}
            <div
              id={slashRowId(index)}
              role="option"
              aria-selected={index === active}
              aria-disabled={row.blocked ? true : undefined}
              onMouseMove={() => { if (index !== active) menu.setActive(index); }}
              onClick={() => menu.choose(index)}
              className={cx(
                'flex flex-wrap items-center gap-x-3 rounded-lg px-3 py-1.5 text-sm md:flex-nowrap',
                index === active && 'bg-accent/15',
                row.blocked ? 'cursor-not-allowed' : 'cursor-pointer',
              )}
            >
              {'key' in row ? <OptionRow option={row} query={view.query} /> : <CommandRow command={row} />}
            </div>
          </Fragment>
        ))}
        {rows.length === 0 && (
          <p role="status" className="px-3 py-2 text-sm text-text-muted">Nothing matches “{view.query}”.</p>
        )}
      </div>
      <div className="flex flex-wrap items-center gap-x-4 gap-y-1 border-t border-border-subtle px-4 py-1.5 text-xs text-text-muted">
        <span className="hidden md:inline"><Key>↑↓</Key> move</span>
        <span className="hidden md:inline"><Key>Enter</Key> pick</span>
        {/* A phone has no Escape key. */}
        <button type="button" onClick={menu.close} className="order-last ml-auto cursor-pointer py-1 hover:text-text md:order-none md:ml-0 md:py-0">
          <Key><span className="hidden md:inline">Esc </span></Key>
          <span className="capitalize md:normal-case">close</span>
        </button>
        {note && <span className="md:ml-auto">{note}</span>}
      </div>
    </div>
  );
}

const Key = ({ children }: { children: ReactNode }) => (
  <kbd className="font-sans font-medium text-text-secondary">{children}</kbd>
);

function CommandRow({ command }: { command: SlashCommand }) {
  return (
    <>
      <span className={cx('min-w-28 max-w-full shrink-0 truncate font-medium', command.blocked ? 'text-text-faint' : 'text-text')}>
        /{command.name}
        {command.kind === 'text' && <span className="font-normal text-text-muted"> {command.argument}</span>}
      </span>
      <span className={cx('order-last min-w-0 basis-full truncate md:order-none md:flex-1 md:basis-0', command.blocked ? 'text-text-faint' : 'text-text-secondary')}>
        {command.description}
      </span>
      {(command.blocked || command.value) && (
        <span className="ml-auto shrink-0 text-xs text-text-muted">{command.blocked || command.value}</span>
      )}
    </>
  );
}

function OptionRow({ option, query }: { option: SlashOption; query: string }) {
  return (
    <>
      <Check size={14} aria-hidden="true" className={cx('shrink-0', !option.current && 'invisible')} />
      {option.icon}
      <span className={cx('min-w-0 flex-1 truncate', option.blocked ? 'text-text-faint' : 'text-text')}>
        <Highlight text={option.label} query={query} />
      </span>
      {(option.blocked || option.current) && (
        <span className="shrink-0 text-xs text-text-muted">{option.blocked || 'current'}</span>
      )}
    </>
  );
}

/** `text` with the first occurrence of `query` marked. */
function Highlight({ text, query }: { text: string; query: string }) {
  const at = query ? text.toLowerCase().indexOf(query.toLowerCase()) : -1;
  if (at < 0) return text;
  return (
    <>
      {text.slice(0, at)}
      <mark className="bg-transparent font-medium text-accent">{text.slice(at, at + query.length)}</mark>
      {text.slice(at + query.length)}
    </>
  );
}
