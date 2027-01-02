import { afterEach, describe, expect, it, vi } from 'vitest'
import {
  RELOAD_GUARD_MS,
  RELOAD_STORAGE_KEY,
  createStaleChunkHandler,
  installStaleChunkReload,
  keepPageAfter,
  type StaleChunkReloadOptions,
} from './staleChunkReload'

const START = 1_000_000

function setup(overrides: StaleChunkReloadOptions = {}) {
  let clock = START
  const calls: string[] = []
  const options = {
    onFailure: vi.fn(() => {
      calls.push('onFailure')
    }),
    beforeReload: vi.fn(() => {
      calls.push('beforeReload')
    }),
    reload: vi.fn(() => {
      calls.push('reload')
    }),
    serverReachable: vi.fn(async () => true),
    now: () => clock,
    ...overrides,
  }
  return {
    options,
    calls,
    handle: createStaleChunkHandler(options),
    advance: (ms: number) => {
      clock += ms
    },
  }
}

describe('stale chunk reload', () => {
  afterEach(() => {
    sessionStorage.clear()
    vi.restoreAllMocks()
  })

  it('keeps the unsent work, then reloads, when the server answers', async () => {
    const { handle, options, calls } = setup()

    expect(await handle()).toBe(true)
    expect(calls).toEqual(['onFailure', 'beforeReload', 'reload'])
    expect(options.serverReachable).toHaveBeenCalledOnce()
    expect(sessionStorage.getItem(RELOAD_STORAGE_KEY)).toBe(String(START))
  })

  it('saves the composer at once, before the server check, on every failure', async () => {
    let answer: (ok: boolean) => void = () => {}
    const { handle, options, calls, advance } = setup({
      serverReachable: vi.fn(
        () =>
          new Promise<boolean>(resolve => {
            answer = resolve
          }),
      ),
    })

    const result = handle()
    // The check has not answered yet; a failed lazy view may unmount the app now.
    expect(calls).toEqual(['onFailure'])
    answer(true)
    await result

    // Inside the guard interval nothing reloads, but the composer is still saved.
    advance(1)
    expect(await handle()).toBe(false)
    expect(options.onFailure).toHaveBeenCalledTimes(2)
  })

  it('stays on the page when the server does not answer', async () => {
    const { handle, options } = setup({ serverReachable: vi.fn(async () => false) })

    expect(await handle()).toBe(false)
    expect(options.reload).not.toHaveBeenCalled()
    expect(options.beforeReload).not.toHaveBeenCalled()
    // No reload happened, so nothing holds back the next try.
    expect(sessionStorage.getItem(RELOAD_STORAGE_KEY)).toBeNull()
  })

  it('does not reload again right after a reload, so a missing chunk cannot loop', async () => {
    const { handle, options, advance } = setup()
    await handle()

    advance(RELOAD_GUARD_MS - 1)
    expect(await handle()).toBe(false)
    expect(options.reload).toHaveBeenCalledOnce()
    expect(options.serverReachable).toHaveBeenCalledOnce()
  })

  it('reloads again for a later deploy, after the guard interval', async () => {
    const { handle, options, advance } = setup()
    await handle()

    advance(RELOAD_GUARD_MS)
    expect(await handle()).toBe(true)
    expect(options.reload).toHaveBeenCalledTimes(2)
  })

  it('checks the server once when several chunks fail together', async () => {
    let answer: (ok: boolean) => void = () => {}
    const serverReachable = vi.fn(
      () =>
        new Promise<boolean>(resolve => {
          answer = resolve
        }),
    )
    const { handle, options } = setup({ serverReachable })

    const first = handle()
    const second = handle()
    answer(true)

    expect(await first).toBe(true)
    expect(await second).toBe(true)
    expect(serverReachable).toHaveBeenCalledOnce()
    expect(options.reload).toHaveBeenCalledOnce()
  })

  it('does not reload for a chunk that the page on screen does not need', async () => {
    const { handle, options } = setup()
    const error = new TypeError('Failed to fetch dynamically imported module')

    const result = handle(error)
    keepPageAfter(error)

    expect(await result).toBe(false)
    expect(options.onFailure).toHaveBeenCalledOnce()
    expect(options.reload).not.toHaveBeenCalled()
    // The page that needs the chunk later can still reload.
    expect(sessionStorage.getItem(RELOAD_STORAGE_KEY)).toBeNull()
    expect(await handle(new TypeError('Failed to fetch dynamically imported module'))).toBe(true)
  })

  it('reloads when a chunk that the page needs fails at the same time', async () => {
    const { handle, options } = setup()
    const notNeeded = new TypeError('the early page')

    const first = handle(notNeeded)
    keepPageAfter(notNeeded)
    const second = handle(new TypeError('the page on screen'))

    expect(await first).toBe(true)
    expect(await second).toBe(true)
    expect(options.reload).toHaveBeenCalledOnce()
  })

  it('still reloads when saving the unsent work throws', async () => {
    vi.spyOn(console, 'error').mockImplementation(() => {})
    const { handle, options } = setup({
      beforeReload: () => {
        throw new Error('no composer')
      },
    })

    expect(await handle()).toBe(true)
    expect(options.reload).toHaveBeenCalledOnce()
  })

  it('does not reload when sessionStorage is unavailable', async () => {
    vi.spyOn(Storage.prototype, 'setItem').mockImplementation(() => {
      throw new Error('storage disabled')
    })
    const { handle, options } = setup()

    expect(await handle()).toBe(false)
    expect(options.reload).not.toHaveBeenCalled()
    expect(options.beforeReload).not.toHaveBeenCalled()
  })

  it('reloads on the event Vite dispatches and leaves the import error to Vite', async () => {
    const target = new EventTarget() as unknown as Window
    const reload = vi.fn()
    installStaleChunkReload({ reload, serverReachable: async () => true }, target)

    const event = new Event('vite:preloadError', { cancelable: true })
    target.dispatchEvent(event)
    // Not cancelled: Vite rethrows the import error, which shows until the page goes away.
    expect(event.defaultPrevented).toBe(false)
    await vi.waitFor(() => expect(reload).toHaveBeenCalledOnce())
  })

  it('knows the import error of the event', async () => {
    const target = new EventTarget() as unknown as Window
    const reload = vi.fn()
    const serverReachable = vi.fn(async () => true)
    installStaleChunkReload({ reload, serverReachable }, target)

    const error = new TypeError('Failed to fetch dynamically imported module')
    target.dispatchEvent(Object.assign(new Event('vite:preloadError'), { payload: error }))
    keepPageAfter(error)

    await vi.waitFor(() => expect(serverReachable).toHaveBeenCalled())
    await new Promise(resolve => setTimeout(resolve, 0))
    expect(reload).not.toHaveBeenCalled()
  })

  it('checks that the page itself answers, bypassing the cache', async () => {
    const fetchMock = vi.fn(async () => new Response('', { status: 502 }))
    vi.stubGlobal('fetch', fetchMock)
    try {
      const { handle, options } = setup({ serverReachable: undefined })

      expect(await handle()).toBe(false)
      expect(fetchMock).toHaveBeenCalledWith(window.location.href, { cache: 'no-store' })
      expect(options.reload).not.toHaveBeenCalled()
    } finally {
      vi.unstubAllGlobals()
    }
  })
})
