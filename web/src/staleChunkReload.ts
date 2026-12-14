// A tab loaded before a deploy still runs the old bundle. When it lazily
// imports a chunk (a page, Mermaid, a diagram type), it asks for the old
// hashed file name, which the new build no longer has, and the import fails.
// Vite reports such a failure with a `vite:preloadError` event on `window`.
// Reloading the page loads the new entry point, whose chunk names exist.
//
// A chunk that is missing from the new build too would fail again right
// after the reload. The time of the last reload is kept in sessionStorage
// (it lasts for the life of the tab, across reloads), and a second failure
// within RELOAD_GUARD_MS does not reload: the error is passed on as usual.
// A later deploy, after the guard interval, reloads the tab again.

export const RELOAD_GUARD_MS = 30_000
export const RELOAD_STORAGE_KEY = 'nerve:stale-chunk-reload-at'

function lastReloadAt(): number {
  try {
    return Number(sessionStorage.getItem(RELOAD_STORAGE_KEY)) || 0
  } catch {
    return 0
  }
}

function rememberReload(now: number): boolean {
  try {
    sessionStorage.setItem(RELOAD_STORAGE_KEY, String(now))
    return true
  } catch {
    // Without storage there is no loop guard, so do not reload.
    return false
  }
}

export function handleStaleChunk(
  event: Event,
  reload: () => void = () => window.location.reload(),
  now: number = Date.now(),
): boolean {
  if (now - lastReloadAt() < RELOAD_GUARD_MS) return false
  if (!rememberReload(now)) return false
  // Stops Vite from rethrowing the import error while the page goes away.
  event.preventDefault()
  reload()
  return true
}

export function installStaleChunkReload(
  target: Window = window,
  reload: () => void = () => window.location.reload(),
): void {
  target.addEventListener('vite:preloadError', event => {
    handleStaleChunk(event, reload)
  })
}
