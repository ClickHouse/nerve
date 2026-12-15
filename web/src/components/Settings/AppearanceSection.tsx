import { useThemeStore } from '../../stores/themeStore';
import { Monitor, Sun, Moon } from '../ui/icons';

const OPTIONS = [
  { value: 'system', label: 'System', icon: Monitor, hint: 'Match your operating system' },
  { value: 'light', label: 'Light', icon: Sun, hint: 'Always light' },
  { value: 'dark', label: 'Dark', icon: Moon, hint: 'Always dark' },
] as const;

/** Theme preference (System / Light / Dark). Moved here off the nav rail. */
export function AppearanceSection() {
  const preference = useThemeStore((s) => s.preference);
  const setTheme = useThemeStore((s) => s.setTheme);

  return (
    <section className="flex flex-col gap-4">
      <div>
        <h2 className="text-base font-semibold text-text">Appearance</h2>
        <p className="text-sm text-text-muted">Choose the theme for this device.</p>
      </div>
      <div role="radiogroup" aria-label="Theme" className="grid max-w-md grid-cols-3 gap-3">
        {OPTIONS.map(({ value, label, icon: Icon, hint }) => {
          const active = preference === value;
          return (
            <button
              key={value}
              role="radio"
              aria-checked={active}
              onClick={() => setTheme(value)}
              title={hint}
              className={`flex cursor-pointer flex-col items-center gap-2 rounded-lg border p-4 transition-colors ${
                active
                  ? 'border-accent bg-accent/10 text-accent'
                  : 'border-border-subtle text-text-muted hover:border-border hover:bg-surface-hover'
              }`}
            >
              <Icon size={20} />
              <span className="text-sm font-medium">{label}</span>
            </button>
          );
        })}
      </div>
    </section>
  );
}
