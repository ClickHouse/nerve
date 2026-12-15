import {
  MessageSquare, MessagesSquare, FolderOpen, CheckSquare, Inbox, Activity, Brain, Clock,
  Lightbulb, Sparkles, Bell, Plug, Workflow, Rocket, Users, ShieldCheck, type Icon,
} from '../ui/icons';

/** Logical clusters the rail draws a divider between. */
export type NavGroup = 'main' | 'work' | 'build' | 'system';

export type NavItem = {
  path: string;
  /** The destination's glyph. `Icon` is the shape every icon in `ui/icons`
   *  has, so NavRail and BottomNav can both render it as `<Icon size={n}/>`. */
  icon: Icon;
  label: string;
  /** Which cluster this entry belongs to; the rail rules a line between them. */
  group: NavGroup;
  /** Hidden unless the named feature is enabled. `accounts` is enabled in
   *  local mode only: hosted Nerve has no local accounts. `setup` is enabled
   *  in both modes once the setup checklist has been read and while setup is
   *  not finished; hidden while the checklist is unknown (an older backend,
   *  or before the first read answers). When setup is finished, "Run setup
   *  again" in Settings links to `/setup`; the phone's "More" drawer keeps
   *  the entry. `phone` is enabled only in the phone layout: the desktop
   *  chat page already shows the session list next to the chat. */
  feature?: 'ultracode' | 'accounts' | 'setup' | 'phone';
};

export const NAV_ITEMS: NavItem[] = [
  { path: '/inbox', icon: MessagesSquare, label: 'Inbox', group: 'main', feature: 'phone' },
  { path: '/chat', icon: MessageSquare, label: 'Chat', group: 'main' },
  { path: '/notifications', icon: Bell, label: 'Notifications', group: 'main' },
  { path: '/tasks', icon: CheckSquare, label: 'Tasks', group: 'work' },
  { path: '/plans', icon: Lightbulb, label: 'Plans', group: 'work' },
  { path: '/workflow-runs', icon: Rocket, label: 'Runs', group: 'work' },
  { path: '/ultracode', icon: Workflow, label: 'Ultra', group: 'work', feature: 'ultracode' },
  { path: '/skills', icon: Sparkles, label: 'Skills', group: 'build' },
  { path: '/mcp', icon: Plug, label: 'MCP', group: 'build' },
  { path: '/sources', icon: Inbox, label: 'Sources', group: 'build' },
  { path: '/memory', icon: Brain, label: 'Memory', group: 'build' },
  { path: '/files', icon: FolderOpen, label: 'Files', group: 'build' },
  { path: '/cron', icon: Clock, label: 'Cron', group: 'system' },
  { path: '/diagnostics', icon: Activity, label: 'Diagnostics', group: 'system' },
  { path: '/accounts', icon: Users, label: 'Accounts', group: 'system', feature: 'accounts' },
  { path: '/setup', icon: ShieldCheck, label: 'Setup', group: 'system', feature: 'setup' },
];

/** What decides which feature-gated entries show. */
export interface NavVisibility {
  hosted: boolean;
  ultracodeEnabled: boolean;
  /** The setup store has read the checklist at least once. */
  setupKnown: boolean;
  /** The checklist says that setup is finished. */
  setupFinished: boolean;
  /** The phone layout (the bottom bar), not the desktop nav rail. */
  phone: boolean;
}

/**
 * The entries to render, pure in its inputs. Callers subscribe to the stores
 * (`useHostedStore`, `useSetupStore`) and pass the values in — never read a
 * store with `getState()` inside a render-time filter, which would not
 * re-render when the answer changes.
 */
export function visibleNavItems(items: NavItem[], { hosted, ultracodeEnabled, setupKnown, setupFinished, phone }: NavVisibility): NavItem[] {
  return items.filter((item) => {
    if (item.feature === 'phone' && !phone) return false;
    if (item.feature === 'ultracode' && !ultracodeEnabled) return false;
    if (item.feature === 'accounts' && hosted) return false;
    if (item.feature === 'setup' && (!setupKnown || setupFinished)) return false;
    return true;
  });
}

/**
 * The four destinations that keep a permanent slot in the phone's bottom bar;
 * everything else lives behind "More".
 *
 * These are the ones you open to *decide* something — read what the agent
 * said, check a task, answer a blocking question. Inbox is the session list
 * with the sessions that need you at the top, pending plans included, so
 * Plans is behind "More". Notifs earns its slot by carrying the
 * pending-question badge, which is the whole reason to open the panel on a
 * phone and is useless if it is hidden behind a menu. The rest (files,
 * skills, MCP, cron, memory, diagnostics, sources)
 * are configuration and inspection surfaces — reached deliberately, rarely
 * in a hurry. Accounts is the same kind of thing: opened once when somebody
 * joins or leaves, never in a hurry. Setup likewise.
 */
export const PRIMARY_PATHS = ['/inbox', '/chat', '/tasks', '/notifications'];
