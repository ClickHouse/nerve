import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { AuthStatus } from '../api/client';

vi.mock('../api/client', () => ({
  api: {
    login: vi.fn(),
    authStatus: vi.fn(),
    getViewer: vi.fn(),
  },
  setToken: vi.fn(),
  clearToken: vi.fn(),
  getToken: vi.fn(),
  setUnauthorizedHandler: vi.fn(),
}));

vi.mock('./helpers/draftStorage', () => ({ clearAllDrafts: vi.fn() }));
vi.mock('./helpers/readStorage', () => ({ clearAllReads: vi.fn() }));

const client = await import('../api/client');
const { useAuthStore, selfActorId } = await import('./authStore');
const { ApiError, handleHostedError, useHostedStore } = await import('../api/hosted');

const api = client.api as unknown as {
  login: ReturnType<typeof vi.fn>;
  authStatus: ReturnType<typeof vi.fn>;
  getViewer: ReturnType<typeof vi.fn>;
};

/** This session's actor and account, as `/api/auth/me` returns them. */
function me(overrides: Record<string, unknown> = {}) {
  return {
    actor: { id: 'actor-1', kind: 'human', display_name: 'Alice' },
    account: {
      id: 'acc-1', actor_id: 'actor-1', username: 'alice', display_name: 'Alice',
      enabled: true, has_password: true, created_at: 't', ...overrides,
    },
  };
}
const getToken = client.getToken as unknown as ReturnType<typeof vi.fn>;
const setToken = client.setToken as unknown as ReturnType<typeof vi.fn>;
const clearToken = client.clearToken as unknown as ReturnType<typeof vi.fn>;
const { clearAllDrafts } = await import('./helpers/draftStorage');
const { clearAllReads } = await import('./helpers/readStorage');

function status(overrides: Partial<AuthStatus> = {}): AuthStatus {
  return {
    auth_required: true,
    login: 'password',
    ...overrides,
  };
}

beforeEach(() => {
  vi.clearAllMocks();
  useAuthStore.setState({
    authenticated: false,
    loading: false,
    ready: false,
    error: null,
    sessionExpired: false,
    loginMode: null,
    viewer: null,
    account: null,
  });
  api.getViewer.mockResolvedValue(me());
});

describe('checkAuth: where a cold start lands', () => {
  it('auto-logs-in only when the instance is passwordless', async () => {
    getToken.mockReturnValue(null);
    api.authStatus.mockResolvedValue(status({ login: 'none', auth_required: false }));
    api.login.mockResolvedValue({ token: 'a-token' });

    await useAuthStore.getState().checkAuth();

    expect(api.login).toHaveBeenCalledWith('');
    expect(setToken).toHaveBeenCalledWith('a-token');
    expect(useAuthStore.getState().authenticated).toBe(true);
    expect(useAuthStore.getState().ready).toBe(true);
  });

  it('asks rather than assumes when the status call fails', async () => {
    getToken.mockReturnValue(null);
    api.authStatus.mockRejectedValue(new Error('network'));

    await useAuthStore.getState().checkAuth();

    // The dangerous default would be 'none', which logs itself in. Failing
    // closed means asking for both fields, which a single-account install
    // still accepts with the username left blank.
    expect(api.login).not.toHaveBeenCalled();
    expect(useAuthStore.getState().loginMode).toBe('username_password');
    expect(useAuthStore.getState().authenticated).toBe(false);
    expect(useAuthStore.getState().ready).toBe(true);
  });

  it('falls through to the login page when the auto-login is refused', async () => {
    getToken.mockReturnValue(null);
    api.authStatus.mockResolvedValue(status({ login: 'none' }));
    api.login.mockRejectedValue(new Error('401'));

    await useAuthStore.getState().checkAuth();

    expect(useAuthStore.getState().authenticated).toBe(false);
    expect(useAuthStore.getState().ready).toBe(true);
  });

});

describe('checkAuth: a tab that already holds a token', () => {
  it('still reads the descriptor, so the expiry overlay asks for the right fields',
    async () => {
      getToken.mockReturnValue('an-existing-token');
      api.getViewer.mockResolvedValue(me());
      api.authStatus.mockResolvedValue(
        status({ login: 'username_password' }),
      );

      await useAuthStore.getState().checkAuth();

      expect(api.authStatus).toHaveBeenCalled();
      expect(useAuthStore.getState().loginMode).toBe('username_password');
      expect(useAuthStore.getState().authenticated).toBe(true);
    });

  it('falls through to the no-token path when its token is dead', async () => {
    // A dead token means this tab holds nothing usable, which is the same
    // position as holding no token at all — so it belongs on the same path. It
    // used to stop at "clear the token", landing a passwordless install on a
    // login form it does not need and cannot use.
    getToken.mockReturnValue('a-dead-token');
    api.getViewer.mockRejectedValue(new Error('401'));
    api.authStatus.mockResolvedValue(
      status({ login: 'none', auth_required: false }),
    );
    api.login.mockResolvedValue({ token: 'a-fresh-token' });

    await useAuthStore.getState().checkAuth();

    expect(api.login).toHaveBeenCalledWith('');
    expect(useAuthStore.getState().authenticated).toBe(true);
    expect(useAuthStore.getState().sessionExpired).toBe(false);
  });

  it('still shows the login page when a dead token meets a password', async () => {
    getToken.mockReturnValue('a-dead-token');
    api.getViewer.mockRejectedValue(new Error('401'));
    api.authStatus.mockResolvedValue(status({ login: 'password' }));

    await useAuthStore.getState().checkAuth();

    expect(api.login).not.toHaveBeenCalled();
    expect(useAuthStore.getState().authenticated).toBe(false);
    expect(useAuthStore.getState().ready).toBe(true);
  });
});

describe('login', () => {
  it('sends the username alongside the password', async () => {
    api.login.mockResolvedValue({ token: 't' });
    await useAuthStore.getState().login('a-passphrase', 'alice');
    expect(api.login).toHaveBeenCalledWith('a-passphrase', 'alice');
    expect(useAuthStore.getState().authenticated).toBe(true);
  });

  it('sends no username when the form did not collect one', async () => {
    api.login.mockResolvedValue({ token: 't' });
    await useAuthStore.getState().login('a-passphrase');
    expect(api.login).toHaveBeenCalledWith('a-passphrase', undefined);
  });

  it('reports a failure without authenticating', async () => {
    api.login.mockRejectedValue(new Error('Unauthorized'));
    await useAuthStore.getState().login('wrong', 'alice');
    expect(useAuthStore.getState().authenticated).toBe(false);
    expect(useAuthStore.getState().error).toBe('Unauthorized');
    expect(useAuthStore.getState().loading).toBe(false);
  });
});

describe('refreshStatus', () => {
  it('picks up the change when a second account is added', async () => {
    api.authStatus.mockResolvedValue(
      status({ login: 'username_password' }),
    );
    await useAuthStore.getState().refreshStatus();
    expect(useAuthStore.getState().loginMode).toBe('username_password');
  });

  it('keeps the last known shape when the call fails', async () => {
    useAuthStore.setState({ loginMode: 'password' });
    api.authStatus.mockRejectedValue(new Error('network'));
    await useAuthStore.getState().refreshStatus();
    expect(useAuthStore.getState().loginMode).toBe('password');
  });

  it('fails closed when it has never had an answer', async () => {
    api.authStatus.mockRejectedValue(new Error('network'));
    await useAuthStore.getState().refreshStatus();
    // Never null — the form would be stranded on its loading state — and never
    // 'none', which is the value that logs the app in without asking.
    expect(useAuthStore.getState().loginMode).toBe('username_password');
  });
});


describe('who the session belongs to', () => {
  it('is read at startup and after signing in', async () => {
    getToken.mockReturnValue('a-token');
    api.authStatus.mockResolvedValue(status());
    api.getViewer.mockResolvedValue(me({ id: 'acc-7', username: 'bob' }));

    await useAuthStore.getState().checkAuth();

    expect(useAuthStore.getState().account).toEqual({ id: 'acc-7', username: 'bob' });
    expect(useAuthStore.getState().viewer)
      .toEqual({ id: 'actor-1', kind: 'human', display_name: 'Alice' });
    expect(selfActorId()).toBe('actor-1');
  });

  it('turns the Preview tab on only when the viewer says so', async () => {
    const { usePreviewStore, resetPreviewConfig } = await import('./previewStore');
    getToken.mockReturnValue('a-token');
    api.authStatus.mockResolvedValue(status());
    api.getViewer.mockResolvedValue(me());
    await useAuthStore.getState().checkAuth();
    expect(usePreviewStore.getState().enabled).toBe(false);

    api.getViewer.mockResolvedValue({ ...me(), preview: { max_bytes: 4096 } });
    await useAuthStore.getState().checkAuth();
    expect(usePreviewStore.getState()).toMatchObject({ enabled: true, maxBytes: 4096 });
    resetPreviewConfig();
  });

  it('takes the agent name for the tab title from the viewer', async () => {
    const { useTitleStore, resetTitle } = await import('./titleStore');
    getToken.mockReturnValue('a-token');
    api.authStatus.mockResolvedValue(status());
    api.getViewer.mockResolvedValue({ ...me(), agent_name: 'Ada' });
    await useAuthStore.getState().checkAuth();
    expect(useTitleStore.getState().agentName).toBe('Ada');

    api.getViewer.mockResolvedValue(me());
    await useAuthStore.getState().checkAuth();
    expect(useTitleStore.getState().agentName).toBeNull();
    resetTitle();
  });

  it('knows the experimental switch of the viewer before a page shows', async () => {
    const { useExperimentalStore } = await import('./experimentalStore');
    const atReady: boolean[] = [];
    const stop = useAuthStore.subscribe((state, before) => {
      if (state.ready && !before.ready) atReady.push(useExperimentalStore.getState().enabled);
    });
    getToken.mockReturnValue('a-token');
    api.authStatus.mockResolvedValue(status());
    api.getViewer.mockResolvedValue({ ...me(), experimental_ui: true });
    await useAuthStore.getState().checkAuth();
    stop();
    expect(atReady).toEqual([true]);

    api.getViewer.mockResolvedValue(me());
    await useAuthStore.getState().checkAuth();
    expect(useExperimentalStore.getState().enabled).toBe(false);
  });

  it('keeps the viewer when the session has no account', async () => {
    getToken.mockReturnValue('a-token');
    api.authStatus.mockResolvedValue(status());
    api.getViewer.mockResolvedValue({
      actor: { id: 'actor-9', kind: 'human', display_name: 'Dana' },
      account: null,
    });

    await useAuthStore.getState().checkAuth();

    expect(useAuthStore.getState().authenticated).toBe(true);
    expect(useAuthStore.getState().account).toBeNull();
    expect(useAuthStore.getState().viewer?.id).toBe('actor-9');
    expect(selfActorId()).toBe('actor-9');
  });

  it('is cleared on logout, along with everything account-scoped', async () => {
    useAuthStore.setState({
      viewer: { id: 'actor-1', kind: 'human', display_name: 'Alice', username: 'alice' },
      account: { id: 'acc-1', username: 'alice' },
    });
    api.authStatus.mockResolvedValue(status());

    useAuthStore.getState().logout();

    expect(useAuthStore.getState().viewer).toBeNull();
    expect(useAuthStore.getState().account).toBeNull();
    expect(clearAllDrafts).toHaveBeenCalled();
    expect(clearAllReads).toHaveBeenCalled();
  });

  it('signs out rather than in when a different account unlocks a mounted app',
    async () => {
      // Unreachable through the overlay, which binds to one account — this is
      // the belt. If it ever happens, nothing of the previous account may
      // survive, so it is a sign-out and not a sign-in.
      useAuthStore.setState({
        account: { id: 'acc-1', username: 'alice' },
        sessionExpired: true,
        authenticated: false,
      });
      api.login.mockResolvedValue({ token: 'bobs-token' });
      api.getViewer.mockResolvedValue(me({ id: 'acc-2', username: 'bob' }));

      await useAuthStore.getState().login('a-passphrase', 'bob');

      expect(useAuthStore.getState().authenticated).toBe(false);
      expect(useAuthStore.getState().viewer).toBeNull();
      expect(useAuthStore.getState().account).toBeNull();
      expect(useAuthStore.getState().error).toMatch(/different account/);
      expect(clearAllDrafts).toHaveBeenCalled();
      expect(clearToken).toHaveBeenCalled();
    });

  it('stays locked when the account cannot be confirmed', async () => {
    // A confirmed *match* is what unlocks a mounted app, not the absence of a
    // mismatch: usernames are mutable and reusable, so the one the overlay
    // submitted can have come to name somebody else since it was read. With no
    // answer, the token is discarded and the overlay stays up.
    useAuthStore.setState({
      account: { id: 'acc-1', username: 'alice' },
      sessionExpired: true,
      authenticated: false,
    });
    api.login.mockResolvedValue({ token: 'a-fresh-token' });
    api.getViewer.mockRejectedValue(new Error('network'));

    await useAuthStore.getState().login('a-passphrase', 'alice');

    expect(useAuthStore.getState().authenticated).toBe(false);
    expect(useAuthStore.getState().sessionExpired).toBe(true);
    expect(useAuthStore.getState().error).toMatch(/Could not confirm/);
    expect(clearToken).toHaveBeenCalled();
    // Nothing was purged either — this is "try again", not "you are somebody
    // else".
    expect(clearAllDrafts).not.toHaveBeenCalled();
  });

  it('keeps the app when the same account unlocks it', async () => {
    useAuthStore.setState({
      account: { id: 'acc-1', username: 'alice' },
      sessionExpired: true,
      authenticated: false,
    });
    api.login.mockResolvedValue({ token: 'a-fresh-token' });
    api.getViewer.mockResolvedValue(me({ id: 'acc-1', username: 'alice' }));

    await useAuthStore.getState().login('a-passphrase', 'alice');

    expect(useAuthStore.getState().authenticated).toBe(true);
    expect(useAuthStore.getState().sessionExpired).toBe(false);
    expect(clearAllDrafts).not.toHaveBeenCalled();
  });

  it('does not purge on an ordinary cold sign-in', async () => {
    api.login.mockResolvedValue({ token: 'a-fresh-token' });
    api.getViewer.mockResolvedValue(me({ id: 'acc-2', username: 'bob' }));

    await useAuthStore.getState().login('a-passphrase', 'bob');

    expect(useAuthStore.getState().authenticated).toBe(true);
    expect(clearAllDrafts).not.toHaveBeenCalled();
  });
});

describe('overlapping status refreshes', () => {
  it('applies the newest request, not the last response', async () => {
    // A 401, a refused sign-in and an overlay mounting can all fire one of
    // these. An older answer arriving last used to restore `password` after a
    // newer one had said `username_password`, leaving a form that can only
    // fail.
    let resolveFirst: (v: unknown) => void = () => {};
    api.authStatus.mockReturnValueOnce(new Promise((r) => { resolveFirst = r; }));
    const first = useAuthStore.getState().refreshStatus();

    api.authStatus.mockResolvedValueOnce(
      status({ login: 'username_password' }),
    );
    await useAuthStore.getState().refreshStatus();
    expect(useAuthStore.getState().loginMode).toBe('username_password');

    // The stale one lands afterwards and must change nothing.
    resolveFirst(status({ login: 'password' }));
    await first;
    expect(useAuthStore.getState().loginMode).toBe('username_password');
  });

  it('a stale failure does not clear a newer answer either', async () => {
    let rejectFirst: (e: unknown) => void = () => {};
    api.authStatus.mockReturnValueOnce(new Promise((_r, reject) => { rejectFirst = reject; }));
    const first = useAuthStore.getState().refreshStatus();

    api.authStatus.mockResolvedValueOnce(status({ login: 'none' }));
    await useAuthStore.getState().refreshStatus();

    rejectFirst(new Error('network'));
    await first;
    expect(useAuthStore.getState().loginMode).toBe('none');
  });
});

describe('hosted mode', () => {
  let fetchMock: ReturnType<typeof vi.fn>;
  let assign: ReturnType<typeof vi.fn>;

  /** The actor of a gateway principal: no account, so no login name. */
  function hostedMe() {
    return {
      actor: { id: 'principal-1', kind: 'human' as const, display_name: 'Carol', username: null },
      account: null,
    };
  }

  beforeEach(() => {
    useHostedStore.setState({ mode: 'local', principalId: null, problem: null, reentering: false });
    getToken.mockReturnValue(null);
    fetchMock = vi.fn(async () => new Response(null, { status: 204 }));
    vi.stubGlobal('fetch', fetchMock);
    assign = vi.fn();
    vi.stubGlobal('location', { ...window.location, pathname: '/chat', search: '', assign });
  });

  afterEach(() => {
    vi.unstubAllGlobals();
    useHostedStore.setState({ mode: 'local', principalId: null, problem: null, reentering: false });
  });

  it('reads the actor without a token and never logs in', async () => {
    api.authStatus.mockResolvedValue(status({ mode: 'external', login: 'none' }));
    api.getViewer.mockResolvedValue(hostedMe());

    await useAuthStore.getState().checkAuth();

    expect(api.getViewer).toHaveBeenCalledOnce();
    expect(api.login).not.toHaveBeenCalled();
    expect(setToken).not.toHaveBeenCalled();
    expect(useAuthStore.getState()).toMatchObject({
      authenticated: true, ready: true, sessionExpired: false, account: null,
    });
    expect(selfActorId()).toBe('principal-1');
  });

  it('takes the agent name for the tab title from the viewer', async () => {
    const { useTitleStore, resetTitle } = await import('./titleStore');
    api.authStatus.mockResolvedValue(status({ mode: 'external', login: 'none' }));
    api.getViewer.mockResolvedValue({ ...hostedMe(), agent_name: 'Ada' });

    await useAuthStore.getState().checkAuth();

    expect(useTitleStore.getState().agentName).toBe('Ada');
    resetTitle();
  });

  it('knows the experimental switch of the viewer before a page shows', async () => {
    const { useExperimentalStore } = await import('./experimentalStore');
    const atReady: boolean[] = [];
    const stop = useAuthStore.subscribe((state, before) => {
      if (state.ready && !before.ready) atReady.push(useExperimentalStore.getState().enabled);
    });
    api.authStatus.mockResolvedValue(status({ mode: 'external', login: 'none' }));
    api.getViewer.mockResolvedValue({ ...hostedMe(), experimental_ui: true });
    await useAuthStore.getState().checkAuth();
    stop();
    expect(atReady).toEqual([true]);

    api.getViewer.mockResolvedValue(hostedMe());
    await useAuthStore.getState().checkAuth();
    expect(useExperimentalStore.getState().enabled).toBe(false);
  });

  it('shows the unavailable screen when the actor cannot be read', async () => {
    api.authStatus.mockResolvedValue(status({ mode: 'external' }));
    api.getViewer.mockRejectedValue(new TypeError('network'));

    await useAuthStore.getState().checkAuth();

    expect(api.login).not.toHaveBeenCalled();
    expect(useAuthStore.getState()).toMatchObject({ authenticated: false, ready: true });
    expect(useHostedStore.getState().problem).toBe('unavailable');
  });

  it('shows nothing more while the tab goes to the gateway login', async () => {
    api.authStatus.mockResolvedValue(status({ mode: 'external' }));
    api.getViewer.mockImplementation(async () => {
      useHostedStore.setState({ reentering: true });
      throw new Error('401: {"reason":"login_required"}');
    });

    await useAuthStore.getState().checkAuth();

    expect(useAuthStore.getState().ready).toBe(true);
    expect(useHostedStore.getState().problem).toBeNull();
  });

  /** A status call that fails the way `api/client` fails it for this body. */
  function statusFails(status: number, body: string) {
    api.authStatus.mockImplementation(async () => {
      const error = new ApiError(status, body);
      handleHostedError(error);
      throw error;
    });
  }

  it('opens hosted mode when the status call fails with a gateway error body', async () => {
    statusFails(503, '{"reason":"agent_starting","requestId":"r-1"}');

    await useAuthStore.getState().checkAuth();

    expect(useHostedStore.getState()).toMatchObject({ mode: 'external', problem: 'unavailable' });
    // The status answer already gives the reason.
    expect(api.getViewer).not.toHaveBeenCalled();
    expect(api.login).not.toHaveBeenCalled();
    expect(useAuthStore.getState()).toMatchObject({ authenticated: false, ready: true });
  });

  it('shows the stop screen when the status call fails with access_denied', async () => {
    statusFails(403, '{"reason":"access_denied","requestId":"r-1"}');

    await useAuthStore.getState().checkAuth();

    expect(useHostedStore.getState()).toMatchObject({ mode: 'external', problem: 'access_denied' });
  });

  it('keeps the local path when the status call fails without a gateway body', async () => {
    statusFails(502, '<html>Bad Gateway</html>');

    await useAuthStore.getState().checkAuth();

    expect(useHostedStore.getState()).toMatchObject({ mode: 'local', problem: null });
    expect(useAuthStore.getState()).toMatchObject({
      authenticated: false, ready: true, loginMode: 'username_password',
    });
  });

  it('keeps the local behavior for an unknown mode', async () => {
    api.authStatus.mockResolvedValue(
      status({ mode: 'other' as never, login: 'none', auth_required: false }),
    );
    api.login.mockResolvedValue({ token: 'a-token' });

    await useAuthStore.getState().checkAuth();

    expect(useHostedStore.getState().mode).toBe('local');
    expect(api.login).toHaveBeenCalledWith('');
  });

  it('leaves hosted identity and account controls with the control plane', () => {
    useHostedStore.setState({ mode: 'external' });
    useAuthStore.setState({
      authenticated: true,
      viewer: hostedMe().actor,
      account: null,
    });

    useAuthStore.getState().logout();

    expect(clearAllDrafts).not.toHaveBeenCalled();
    expect(clearAllReads).not.toHaveBeenCalled();
    expect(clearToken).not.toHaveBeenCalled();
    expect(api.authStatus).not.toHaveBeenCalled();
    expect(useAuthStore.getState()).toMatchObject({
      authenticated: true, viewer: hostedMe().actor, account: null,
    });
    expect(fetchMock).not.toHaveBeenCalled();
    expect(assign).not.toHaveBeenCalled();
  });
});
