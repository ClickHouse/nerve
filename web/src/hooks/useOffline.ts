import { useEffect, useState, useSyncExternalStore } from 'react';
import { ws } from '../api/websocket';

/** A socket that is down for less than this is a page load or a short reconnect. */
const OFFLINE_AFTER_MS = 2_000;

const subscribe = (notify: () => void) => ws.onConnectionChange(notify);
const isConnected = () => ws.connected;

/** Whether the live connection to Nerve has been down for longer than a short reconnect. */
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
