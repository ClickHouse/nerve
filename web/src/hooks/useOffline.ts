import { useEffect, useState, useSyncExternalStore } from 'react';
import { RECONNECT_DELAY_MS, ws } from '../api/websocket';

/** Long enough for a page load, and for the first retry after a drop to succeed. */
export const OFFLINE_AFTER_MS = RECONNECT_DELAY_MS + 2_000;

const subscribe = (notify: () => void) => ws.onConnectionChange(notify);
const isConnected = () => ws.connected;

/** Whether the live connection to Nerve has been down for longer than a routine reconnect. */
export function useOffline(): boolean {
  const connected = useSyncExternalStore(subscribe, isConnected);
  const [offline, setOffline] = useState(false);
  useEffect(() => {
    if (connected) return;
    const timer = setTimeout(() => setOffline(true), OFFLINE_AFTER_MS);
    return () => {
      clearTimeout(timer);
      setOffline(false);
    };
  }, [connected]);
  return offline;
}
