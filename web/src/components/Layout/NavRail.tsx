import { useEffect, useLayoutEffect, useState } from 'react';
import { useLocation, useNavigate } from 'react-router-dom';
import { useAuthStore } from '../../stores/authStore';
import { useNotificationStore } from '../../stores/notificationStore';
import { api } from '../../api/client';
import { useHostedStore } from '../../api/hosted';
import { useOffline } from '../../hooks/useOffline';
import { Badge, IconButton, Tooltip } from '../ui';
import { LogOut, Settings, PanelLeftClose, PanelLeftOpen } from '../ui/icons';
import { useSetupStore } from '../../stores/setupStore';
import { DEFAULT_TITLE, useTitleStore } from '../../stores/titleStore';
import { AgentIcon } from '../AgentIcon';
import { navTarget } from '../Tour/stops';
import { FitText } from './FitText';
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
  const offline = useOffline();
  const agentName = useTitleStore(s => s.agentName) ?? DEFAULT_TITLE;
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

  // The cards at the bottom left (SetupBanner, TourOffer) stand beside the rail.
  useLayoutEffect(() => {
    document.documentElement.style.setProperty('--nav-rail-width', collapsed ? '3.5rem' : '10.5rem');
  }, [collapsed]);

  // Load notification count + feature flags on mount
  useEffect(() => {
    loadNotifications();
    // A 404 is expected until the dashboard backend is loaded after restart;
    // keep the currently-running UI unchanged in that case.
    api.getUltracodeDashboardStatus().then(s => setUltracodeEnabled(s.enabled)).catch(() => {});
  }, []);

  const visibleItems = visibleNavItems(NAV_ITEMS, { hosted, ultracodeEnabled, setupKnown, setupFinished, phone: false });
  const iconSize = collapsed ? 18 : 16;

  // Expanded: a full nav row (icon + label). Collapsed: a 40×40 icon cell with
  // the name in a tooltip. Shared active/hover treatment either way.
  const rowClass = (active: boolean) =>
    `relative rounded-lg flex shrink-0 items-center cursor-pointer transition-colors
     ${collapsed ? 'w-10 h-10 justify-center' : 'w-full h-8 gap-3 px-2.5'}
     ${active
        ? 'bg-accent/15 text-accent'
        : 'text-text-dim hover:text-text-muted hover:bg-surface-hover'}`;

  return (
    <div
      className={`${collapsed ? 'w-14 items-center' : 'w-42 items-stretch'} bg-surface border-r border-border flex flex-col py-3 shrink-0 transition-[width] duration-150`}
    >
      {/* Top: the agent's icon, its name when expanded, and the collapse
          toggle. */}
      <div className={`flex shrink-0 mb-3 ${collapsed ? 'flex-col items-center gap-2' : 'items-center justify-between gap-1 pl-2.5 pr-1.5'}`}>
        <div className={`flex items-center gap-2 min-w-0 ${collapsed ? '' : 'flex-1'}`}>
          {/* rounded-md: the corner radius of the agent icon tile at this size. */}
          <AgentIcon
            className={`${collapsed ? 'w-7 h-7' : 'w-6 h-6'} rounded-md shrink-0`}
            fallback={<div className="text-accent font-bold text-xs tracking-wider">N</div>}
          />
          {!collapsed && (
            <FitText
              text={agentName}
              max={15}
              min={10}
              className="flex-1 min-w-0 font-semibold leading-5 tracking-tight text-text"
            />
          )}
        </div>
        <IconButton
          label={collapsed ? 'Expand menu' : 'Collapse menu'}
          size="sm"
          onClick={toggleCollapsed}
        >
          {collapsed ? <PanelLeftOpen size={16} /> : <PanelLeftClose size={16} />}
        </IconButton>
      </div>

      <div className={`flex-1 flex flex-col gap-0.5 min-h-0 overflow-y-auto ${collapsed ? 'items-center' : 'px-2'}`}>
        {visibleItems.map(({ path, icon: Icon, label, group }, i) => {
          const active = location.pathname.startsWith(path);
          const isNotifs = path === '/notifications';
          const newGroup = i > 0 && visibleItems[i - 1].group !== group;
          return (
            <div key={path} className="contents">
              {newGroup && (
                <div className={`my-1.5 h-px shrink-0 bg-border-subtle ${collapsed ? 'w-6' : 'mx-1'}`} />
              )}
              {/* `Tooltip` draws outside the list, which clips what it scrolls. */}
              <Tooltip content={label} side="right" disabled={!collapsed}>
                <button
                  data-tour={navTarget(path)}
                  onClick={() => navigate(path)}
                  aria-label={label}
                  className={rowClass(active)}
                >
                  <span className="relative flex items-center justify-center shrink-0">
                    <Icon size={iconSize} />
                    {/* bg-error-solid, not bg-error: white on the pale feedback
                        token is 1.62:1; the -solid ramp entry is 6.43:1. */}
                    {isNotifs && pendingCount > 0 && (
                      <span className="absolute -top-1.5 -right-1.5 w-4 h-4 bg-error-solid rounded-full text-2xs leading-none text-white flex items-center justify-center font-medium">
                        {pendingCount > 9 ? '9+' : pendingCount}
                      </span>
                    )}
                  </span>
                  {!collapsed && <span className="text-sm leading-none">{label}</span>}
                </button>
              </Tooltip>
            </div>
          );
        })}
      </div>

      <div className={`flex flex-col gap-0.5 shrink-0 ${collapsed ? 'items-center' : 'px-2'}`}>
        {/* Connection: silent when healthy, a Click-UI-style danger badge when
            the socket drops. */}
        {offline && (
          collapsed
            ? <span className="w-2 h-2 rounded-full bg-error-solid mb-1" title="Disconnected" />
            : <div className="px-2.5 pb-1"><Badge tone="danger" size="sm">Offline</Badge></div>
        )}

        {collapsed ? (
          <>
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
          </>
        ) : (
          <>
            <button onClick={() => navigate('/settings')} className={rowClass(location.pathname.startsWith('/settings'))}>
              <span className="flex items-center justify-center shrink-0"><Settings size={16} /></span>
              <span className="text-sm leading-none">Settings</span>
            </button>
            {!hosted && (
              <button onClick={logout} className={rowClass(false)}>
                <span className="flex items-center justify-center shrink-0"><LogOut size={16} /></span>
                <span className="text-sm leading-none">Logout</span>
              </button>
            )}
          </>
        )}
      </div>
    </div>
  );
}
