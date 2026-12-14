import { afterEach, describe, expect, it, vi } from 'vitest'
import {
  RELOAD_GUARD_MS,
  RELOAD_STORAGE_KEY,
  handleStaleChunk,
  installStaleChunkReload,
} from './staleChunkReload'

function preloadError(): Event {
  return new Event('vite:preloadError', { cancelable: true })
}

describe('stale chunk reload', () => {
  afterEach(() => {
    sessionStorage.clear()
    vi.restoreAllMocks()
  })

  it('reloads on the first failed chunk and swallows the error', () => {
    const reload = vi.fn()
    const event = preloadError()

    expect(handleStaleChunk(event, reload, 1_000_000)).toBe(true)
    expect(reload).toHaveBeenCalledOnce()
    expect(event.defaultPrevented).toBe(true)
    expect(sessionStorage.getItem(RELOAD_STORAGE_KEY)).toBe('1000000')
  })

  it('does not reload again right after a reload, so a missing chunk cannot loop', () => {
    const reload = vi.fn()
    handleStaleChunk(preloadError(), reload, 1_000_000)

    const second = preloadError()
    expect(handleStaleChunk(second, reload, 1_000_000 + RELOAD_GUARD_MS - 1)).toBe(false)
    expect(reload).toHaveBeenCalledOnce()
    expect(second.defaultPrevented).toBe(false)
  })

  it('reloads again for a later deploy, after the guard interval', () => {
    const reload = vi.fn()
    handleStaleChunk(preloadError(), reload, 1_000_000)

    expect(handleStaleChunk(preloadError(), reload, 1_000_000 + RELOAD_GUARD_MS)).toBe(true)
    expect(reload).toHaveBeenCalledTimes(2)
  })

  it('does not reload when sessionStorage is unavailable', () => {
    vi.spyOn(Storage.prototype, 'setItem').mockImplementation(() => {
      throw new Error('storage disabled')
    })
    const reload = vi.fn()
    const event = preloadError()

    expect(handleStaleChunk(event, reload, 1_000_000)).toBe(false)
    expect(reload).not.toHaveBeenCalled()
    expect(event.defaultPrevented).toBe(false)
  })

  it('listens for the event Vite dispatches on window', () => {
    const target = new EventTarget() as unknown as Window
    const reload = vi.fn()
    installStaleChunkReload(target, reload)

    const event = preloadError()
    target.dispatchEvent(event)
    expect(reload).toHaveBeenCalledOnce()
    expect(event.defaultPrevented).toBe(true)
  })
})
