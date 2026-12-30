// A tab loaded before a deploy still runs the old bundle. When it lazily
// imports a chunk (a page, Mermaid, a diagram type), it asks for the old
// hashed file name, which the new build no longer has, and the import fails.
// Vite reports such a failure with a `vite:preloadError` event on `window`.
// Reloading the page loads the new entry point, whose chunk names exist.
//
// The same event comes when the server is down or the network drops. A
// reload then would leave the browser's error page in place of an app that
// reconnects by itself, so the page reloads only after a request for it
// succeeds. The import error itself is passed on: the feature shows it until
// the page goes away, or for good when the page stays.
//
// A chunk that is missing from the new build too would fail again right
// after the reload. The time of the last reload is kept in sessionStorage
// (it lasts for the life of the tab, across reloads), and a failure within
// RELOAD_GUARD_MS of it does not reload. A later deploy reloads again.

export const RELOAD_GUARD_MS = 30_000
export const RELOAD_STORAGE_KEY = 'nerve:stale-chunk-reload-at'

export interface StaleChunkReloadOptions {
  // Runs at once on every failure, before the server check. A failed lazy
  // component can unmount the app during that check, and the unmount drops
  // work that is saved only later, such as the composer's delayed draft
  // write. It must be harmless when no reload follows.
  onFailure?: () => void
  // Saves what the page would lose, such as unsent text; runs just before the reload.
  beforeReload?: () => void
  reload?: () => void
  // Resolves to true when the server answers for the page.
  serverReachable?: () => Promise<boolean>
  now?: () => number
}

async function pageAnswers(): Promise<boolean> {
  try {
    const response = await fetch(window.location.href, { cache: 'no-store' })
    return response.ok
  } catch {
    return false
  }
}

function lastReloadAt(): number {
  try {
    return Number(sessionStorage.getItem(RELOAD_STORAGE_KEY)) || 0
  } catch {
    return 0
  }
}

function rememberReload(at: number): boolean {
  try {
    sessionStorage.setItem(RELOAD_STORAGE_KEY, String(at))
    return true
  } catch {
    // Without storage there is no loop guard, so do not reload.
    return false
  }
}

// Returns the handler for one `vite:preloadError` event. It resolves to true
// when it reloaded the page. Several chunks of one render fail together; only
// the first failure checks the server, the rest wait for that check.
export function createStaleChunkHandler(
  options: StaleChunkReloadOptions = {},
): () => Promise<boolean> {
  const {
    onFailure,
    beforeReload,
    reload = () => window.location.reload(),
    serverReachable = pageAnswers,
    now = Date.now,
  } = options
  let pending: Promise<boolean> | null = null

  const attempt = async (): Promise<boolean> => {
    if (now() - lastReloadAt() < RELOAD_GUARD_MS) return false
    if (!(await serverReachable())) return false
    if (!rememberReload(now())) return false
    try {
      beforeReload?.()
    } catch (e) {
      console.error('Could not keep the unsent work before reloading:', e)
    }
    reload()
    return true
  }

  return () => {
    try {
      onFailure?.()
    } catch (e) {
      console.error('Could not save the unsent work after a failed chunk:', e)
    }
    pending ??= attempt().finally(() => {
      pending = null
    })
    return pending
  }
}

export function installStaleChunkReload(
  options: StaleChunkReloadOptions = {},
  target: Window = window,
): void {
  const handle = createStaleChunkHandler(options)
  target.addEventListener('vite:preloadError', () => {
    void handle()
  })
}
