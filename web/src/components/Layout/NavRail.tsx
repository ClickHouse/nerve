import { useEffect, useState } from 'react';
import { useLocation, useNavigate } from 'react-router-dom';
import { useAuthStore } from '../../stores/authStore';
import { useNotificationStore } from '../../stores/notificationStore';
import { ws } from '../../api/websocket';
import { api } from '../../api/client';
import { useHostedStore } from '../../api/hosted';
import { IconButton } from '../ui';
import { LogOut, Settings, PanelLeftClose, PanelLeftOpen } from '../ui/icons';
import { useSetupStore } from '../../stores/setupStore';
import { ThemeToggle } from './ThemeToggle';
import { AgentIcon } from '../AgentIcon';
import { navTarget } from '../Tour/stops';
import { NAV_ITEMS, visibleNavItems } from './navItems';

// The rail remembers collapsed/expanded per browser. Read in a lazy
// initialiser so the first paint is already in the right width.
const COLLAPSE_KEY = 'nerve-nav-collapsed';

export function NavRail() {
  const location = useLocation();
  const navigate = useNavigate();
  const { logout } = useAuthStore();
  const pendingCount = useNotificationStore(s => s.pendingCount);
  const loadNotifications = useNotificationStore(s => s.loadNotifications);
  const [ultracodeEnabled, setUltracodeEnabled] = useState(false);
  const hosted = useHostedStore(s => s.mode === 'external');
  // A hook subscription, so the entry appears the moment the checklist is
  // read — not on the next unrelated re-render.
  const setupKnown = useSetupStore(s => s.state !== null);
  const setupFinished = useSetupStore(s => s.state?.finished === true);

  const [collapsed, setCollapsed] = useState(() => {
    try { return localStorage.getItem(COLLAPSE_KEY) === '1'; } catch { return false; }
  });
  const toggleCollapsed = () => setCollapsed(prev => {
    const next = !prev;
    try { localStorage.setItem(COLLAPSE_KEY, next ? '1' : '0'); } catch { /* private mode */ }
    return next;
  });

  // Load notification count + feature flags on mount
  useEffect(() => {
    loadNotifications();
    // A 404 is expected until the dashboard backend is loaded after restart;
    // keep the currently-running UI unchanged in that case.
    api.getUltracodeDashboardStatus().then(s => setUltracodeEnabled(s.enabled)).catch(() => {});
  }, []);

  const visibleItems = visibleNavItems(NAV_ITEMS, { hosted, ultracodeEnabled, setupKnown, setupFinished, phone: false });

  return (
    <div
      className={`${collapsed ? 'w-14 items-center' : 'w-52 items-stretch'} bg-surface border-r border-border flex flex-col py-3 shrink-0 transition-[width] duration-150`}
    >
      {/* Top: agent tile + the collapse toggle. Collapsed stacks them; expanded
          puts the toggle at the right edge. */}
      <div className={`flex shrink-0 mb-4 ${collapsed ? 'flex-col items-center gap-2' : 'items-center justify-between px-2'}`}>
        {/* rounded-md: the corner radius of the agent icon tile at this size. */}
        <AgentIcon
          className="w-7 h-7 rounded-md shrink-0"
          fallback={<div className="text-accent font-bold text-xs tracking-wider">N</div>}
        />
        <IconButton
          label={collapsed ? 'Expand menu' : 'Collapse menu'}
          size="sm"
          onClick={toggleCollapsed}
        >
          {collapsed ? <PanelLeftOpen size={16} /> : <PanelLeftClose size={16} />}
        </IconButton>
      </div>

      <div className={`flex-1 flex flex-col gap-1 ${collapsed ? 'items-center' : 'px-2'}`}>
        {visibleItems.map(({ path, icon: Icon, label }) => {
          const active = location.pathname.startsWith(path);
          const isNotifs = path === '/notifications';
          return (
            // A native button, not `Button`/`IconButton`: the two layouts (a
            // 40×40 icon cell when collapsed, an icon+label row when expanded)
            // need width/padding this cell controls directly, and every `Button`
            // size carries at least `px-2`.
            //
            // The active treatment below is `Button variant="subtle" active`'s,
            // spelled out, so the two agree on what "current" looks like.
            <button
              key={path}
              data-tour={navTarget(path)}
              onClick={() => navigate(path)}
              className={`relative rounded-lg flex items-center cursor-pointer transition-colors
                ${collapsed ? 'w-10 h-10 justify-center' : 'w-full h-9 gap-3 px-2.5'}
                ${active
                  ? 'bg-accent/15 text-accent'
                  : 'text-text-dim hover:text-text-muted hover:bg-surface-hover'
                }`}
              // Collapsed shows the name only on hover (native tooltip). Expanded
              // already shows the label, so no tooltip there.
              title={collapsed ? label : undefined}
            >
              <span className="relative flex items-center justify-center shrink-0">
                <Icon size={18} />
                {/* bg-error-solid, not bg-error. The bare status token is Click
                    UI's feedback *foreground* — pale #ffbaba in dark — so white
                    on it is 1.62:1. `-solid` is a theme-independent ramp entry
                    (#c10000, 6.43:1 both ways). The plain token is still right
                    for the connection dot, which carries no text. */}
                {isNotifs && pendingCount > 0 && (
                  <span className="absolute -top-1.5 -right-1.5 w-4 h-4 bg-error-solid rounded-full text-2xs leading-none text-white flex items-center justify-center font-medium">
                    {pendingCount > 9 ? '9+' : pendingCount}
                  </span>
                )}
              </span>
              {!collapsed && <span className="text-sm leading-none truncate">{label}</span>}
            </button>
          );
        })}
      </div>

      <div className={`flex gap-2 ${collapsed ? 'flex-col items-center' : 'items-center px-2'}`}>
        <div className={`w-2 h-2 rounded-full ${ws.connected ? 'bg-success' : 'bg-error'}`}
             title={ws.connected ? 'Connected' : 'Disconnected'} />
        <ThemeToggle />
        {/* Settings has "Run setup again"; the list keeps Setup while it is unfinished. */}
        <IconButton
          label="Settings"
          size="md"
          active={location.pathname.startsWith('/settings')}
          onClick={() => navigate('/settings')}
        >
          <Settings size={16} />
        </IconButton>
        {!hosted && (
          <IconButton label="Logout" size="md" onClick={logout}>
            <LogOut size={16} />
          </IconButton>
        )}
      </div>
    </div>
  );
}
