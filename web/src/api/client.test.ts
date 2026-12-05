// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi, type Mock } from 'vitest';
import type { ReviewLoopDecisionResult } from './client';

// Node can expose a non-jsdom localStorage. Install the storage the client
// reads at module initialization before importing it.
const data = new Map<string, string>();
const storage = {
  getItem: (key: string) => data.get(key) ?? null,
  setItem: (key: string, value: string) => void data.set(key, String(value)),
  removeItem: (key: string) => void data.delete(key),
  clear: () => data.clear(),
  key: (index: number) => [...data.keys()][index] ?? null,
  get length() { return data.size; },
};
for (const target of [globalThis, globalThis.window]) {
  Object.defineProperty(target, 'localStorage', {
    value: storage, configurable: true, writable: true,
  });
}

const { api, clearToken, getToken, setToken, setUnauthorizedHandler } =
  await import('./client');
const { ApiError, setAuthMode, setBeforeReenter, useHostedStore } = await import('./hosted');

function deferred<T>(): { promise: Promise<T>; resolve: (value: T) => void } {
  let resolve!: (value: T) => void;
  return {
    promise: new Promise<T>((done) => { resolve = done; }),
    resolve: (value) => resolve(value),
  };
}

function response(status: number, refreshedToken?: string): Response {
  const headers = new Headers({ 'Content-Type': 'application/json' });
  if (refreshedToken) headers.set('X-Nerve-Token', refreshedToken);
  return new Response(JSON.stringify({ authenticated: status === 200 }), {
    status,
    headers,
  });
}

let fetchMock: ReturnType<typeof vi.fn>;
let unauthorized: Mock<() => void>;

beforeEach(() => {
  data.clear();
  clearToken();
  unauthorized = vi.fn();
  setUnauthorizedHandler(unauthorized);
  fetchMock = vi.fn();
  vi.stubGlobal('fetch', fetchMock);
});

afterEach(() => vi.unstubAllGlobals());

describe('token response ownership', () => {
  it('absorbs a refreshed token for the revision that sent the request', async () => {
    setToken('session-one');
    fetchMock.mockResolvedValue(response(200, 'session-one-slid'));

    await api.checkAuth();

    expect(getToken()).toBe('session-one-slid');
  });

  it('ignores a late refresh after logout and another login', async () => {
    setToken('session-one');
    const pending = deferred<Response>();
    fetchMock.mockReturnValue(pending.promise);
    const request = api.checkAuth();

    clearToken();
    setToken('session-two');
    pending.resolve(response(200, 'session-one-slid'));
    await request;

    expect(getToken()).toBe('session-two');
  });

  it('clears and reports a 401 from the current revision', async () => {
    setToken('session-one');
    fetchMock.mockResolvedValue(response(401));

    await expect(api.checkAuth()).rejects.toThrow('Unauthorized');

    expect(getToken()).toBeNull();
    expect(unauthorized).toHaveBeenCalledOnce();
  });

  it('does not let a stale 401 clear or expire a newer login', async () => {
    setToken('session-one');
    const pending = deferred<Response>();
    fetchMock.mockReturnValue(pending.promise);
    const request = api.checkAuth();

    clearToken();
    setToken('session-two');
    pending.resolve(response(401));
    await expect(request).rejects.toThrow('Unauthorized');

    expect(getToken()).toBe('session-two');
    expect(unauthorized).not.toHaveBeenCalled();
  });
});

/** The headers of one recorded `fetch` call. */
function sentHeaders(call = 0): Record<string, string> {
  return fetchMock.mock.calls[call][1].headers as Record<string, string>;
}

function gatewayError(status: number, reason: string): Response {
  return new Response(JSON.stringify({ reason, requestId: 'r-1' }), {
    status, headers: { 'Content-Type': 'application/json' },
  });
}

describe('local requests', () => {
  it('encodes a memory file name without changing its path separators', async () => {
    fetchMock.mockImplementation(async () => response(200));
    const path = 'memory/Weekly notes #2?.md';
    const url = '/api/memory/file/memory/Weekly%20notes%20%232%3F.md';

    await api.readMemoryFile(path);
    await api.writeMemoryFile(path, 'Edited notes');

    expect(fetchMock.mock.calls[0][0]).toBe(url);
    expect(fetchMock.mock.calls[1][0]).toBe(url);
    expect(fetchMock.mock.calls[1][1]).toMatchObject({
      method: 'PUT',
      body: JSON.stringify({ content: 'Edited notes' }),
    });
  });

  it('send the bearer and no CSRF header', async () => {
    setToken('session-one');
    fetchMock.mockResolvedValue(response(200));

    await api.deleteSession('s1');

    expect(sentHeaders()['Authorization']).toBe('Bearer session-one');
    expect(sentHeaders()).not.toHaveProperty('X-Nerve-CSRF');
  });

  it('fail with a typed error that keeps the "status: body" message', async () => {
    fetchMock.mockResolvedValue(new Response('{"detail":"gone"}', { status: 404 }));

    const error = await api.getSession('s1').catch((e: unknown) => e);

    expect(error).toBeInstanceOf(ApiError);
    expect((error as InstanceType<typeof ApiError>).message).toBe('404: {"detail":"gone"}');
    expect((error as InstanceType<typeof ApiError>).status).toBe(404);
  });

  it('keep the local handling for an error without a gateway body', async () => {
    fetchMock.mockResolvedValue(
      new Response('{"detail":{"reason":"refused"}}', { status: 409 }),
    );

    await expect(api.getSession('s1')).rejects.toThrow('409: ');

    expect(useHostedStore.getState().mode).toBe('local');
    expect(useHostedStore.getState().problem).toBeNull();
  });
});

describe('the Daybreak switch', () => {
  const body = (call: number) => JSON.parse(fetchMock.mock.calls[call][1].body as string);

  it('goes into the session requests only when it is used', async () => {
    fetchMock.mockImplementation(async () => response(200));

    await api.createSession(undefined, 'codex', undefined, null, 'gpt-6-sol');
    await api.createSession(undefined, 'codex', undefined, null, 'gpt-6-sol', false);
    await api.createSession(undefined, 'codex', undefined, null, 'gpt-6-sol', true);
    await api.updateSession('s1', { codex_daybreak: false });

    // Off: the request that creates a chat is the one it always was.
    expect(body(0)).toEqual({ backend: 'codex', model: 'gpt-6-sol' });
    expect(body(1)).toEqual(body(0));
    expect(body(2)).toEqual({ backend: 'codex', model: 'gpt-6-sol', codex_daybreak: true });
    expect(fetchMock.mock.calls[3][0]).toBe('/api/sessions/s1');
    expect(body(3)).toEqual({ codex_daybreak: false });
  });
});

describe('review-loop decisions', () => {
  it('return whether the decision was applied apart from the resume result', async () => {
    setToken('session-one');
    fetchMock.mockResolvedValue(new Response(
      JSON.stringify({ ok: false, applied: true, message: 'resume dispatch lost a race' }),
      { status: 200, headers: { 'Content-Type': 'application/json' } },
    ));

    const result: ReviewLoopDecisionResult = await api.decideReviewLoop('rvl-1', 'budget:5');

    expect(result).toEqual({ ok: false, applied: true, message: 'resume dispatch lost a race' });
    const [url, init] = fetchMock.mock.calls[0];
    expect(url).toBe('/api/review-loops/rvl-1/decision');
    expect(init.method).toBe('POST');
    expect(JSON.parse(init.body)).toEqual({ decision: 'budget:5' });
  });
});

describe('a gateway error body in local mode', () => {
  let assign: ReturnType<typeof vi.fn>;

  beforeEach(() => {
    useHostedStore.setState({ mode: 'local', problem: null, reentering: false });
    setBeforeReenter(null);
    assign = vi.fn();
    vi.stubGlobal('location', {
      ...window.location, pathname: '/', search: '', assign,
    });
  });

  afterEach(() => {
    useHostedStore.setState({ mode: 'local', problem: null, reentering: false });
  });

  it('sets hosted mode and shows the screen when the status call fails', async () => {
    fetchMock.mockResolvedValue(gatewayError(503, 'agent_starting'));

    await expect(api.authStatus()).rejects.toThrow('503: ');

    expect(useHostedStore.getState().mode).toBe('external');
    expect(useHostedStore.getState().problem).toBe('unavailable');
  });

  it('signs in through the gateway on a gateway 401, not through the local login', async () => {
    setToken('session-one');
    fetchMock.mockResolvedValue(gatewayError(401, 'login_required'));

    await expect(api.authStatus()).rejects.toThrow('401: ');

    expect(useHostedStore.getState().mode).toBe('external');
    expect(assign).toHaveBeenCalledWith('/_nerve/login?return_to=%2F');
    expect(unauthorized).not.toHaveBeenCalled();
    expect(getToken()).toBe('session-one');
  });
});

describe('hosted requests', () => {
  let assign: ReturnType<typeof vi.fn>;

  beforeEach(() => {
    useHostedStore.setState({ mode: 'local', problem: null, reentering: false });
    setBeforeReenter(null);
    setAuthMode('external');
    assign = vi.fn();
    vi.stubGlobal('location', {
      ...window.location, pathname: '/chat/s1', search: '', assign,
    });
  });

  afterEach(() => {
    useHostedStore.setState({ mode: 'local', problem: null, reentering: false });
  });

  it('send no bearer, also when a token is stored', async () => {
    setToken('stale');
    fetchMock.mockResolvedValue(response(200));

    await api.checkAuth();

    expect(sentHeaders()).not.toHaveProperty('Authorization');
    expect(sentHeaders()).not.toHaveProperty('X-Nerve-CSRF');
  });

  it('ignore a refreshed token', async () => {
    fetchMock.mockResolvedValue(response(200, 'minted'));

    await api.checkAuth();

    expect(getToken()).toBeNull();
    expect(data.has('nerve_token')).toBe(false);
  });

  it('send the CSRF header on a method that can change state', async () => {
    fetchMock.mockImplementation(async () => response(200));

    await api.deleteSession('s1');
    await api.createSession('a title');

    expect(sentHeaders(0)['X-Nerve-CSRF']).toBe('1');
    expect(sentHeaders(1)['X-Nerve-CSRF']).toBe('1');
    expect(sentHeaders(1)['Content-Type']).toBe('application/json');
  });

  it('send the CSRF header and no bearer with an upload', async () => {
    setToken('stale');
    fetchMock.mockResolvedValue(new Response(JSON.stringify({ files: [] }), { status: 200 }));

    await api.uploadFiles([new File(['x'], 'a.txt')], 's1');

    const [url, init] = fetchMock.mock.calls[0];
    expect(url).toBe('/api/files/upload');
    expect(init.method).toBe('POST');
    expect(init.body).toBeInstanceOf(FormData);
    expect(init.headers).toEqual({ 'X-Nerve-CSRF': '1' });
  });

  it('do not sign in again on a 401 from Nerve while the gateway session is valid', async () => {
    // Nerve refuses the request, for example for an actor header that it
    // cannot read. A login would come back to the same 401.
    fetchMock.mockImplementation(async (url: string) => (
      url === '/_nerve/session'
        ? new Response('{"authenticated":true}', { status: 200 })
        : new Response('{"detail":"Invalid actor context"}', { status: 401 })
    ));

    await expect(api.listSessions()).rejects.toThrow('401: ');
    await vi.waitFor(() => expect(useHostedStore.getState().problem).toBe('unavailable'));

    expect(fetchMock.mock.calls.map((call) => call[0])).toEqual(['/api/sessions?offset=0', '/_nerve/session']);
    expect(assign).not.toHaveBeenCalled();
    expect(useHostedStore.getState().reentering).toBe(false);
  });

  it('apply the same rule to a 401 from Nerve on an upload', async () => {
    fetchMock.mockImplementation(async (url: string) => (
      url === '/_nerve/session'
        ? new Response('{"authenticated":true}', { status: 200 })
        : new Response('{"detail":"Invalid actor context"}', { status: 401 })
    ));

    await expect(api.uploadFiles([new File(['x'], 'a.txt')], 's1')).rejects.toThrow('401: ');
    await vi.waitFor(() => expect(useHostedStore.getState().problem).toBe('unavailable'));

    expect(assign).not.toHaveBeenCalled();
  });

  it('sign in again after a 401 from Nerve when the gateway session is gone', async () => {
    fetchMock.mockImplementation(async (url: string) => (
      url === '/_nerve/session'
        ? gatewayError(401, 'login_required')
        : new Response('{"detail":"Not authenticated"}', { status: 401 })
    ));

    await expect(api.listSessions()).rejects.toThrow('401: ');

    await vi.waitFor(() => expect(assign).toHaveBeenCalledWith('/_nerve/login?return_to=%2Fchat%2Fs1'));
  });

  it('keep the drafts and sign in again through the gateway on 401', async () => {
    const keep = vi.fn();
    setBeforeReenter(keep);
    setToken('stale');
    fetchMock.mockResolvedValue(gatewayError(401, 'login_required'));

    const error = await api.listSessions().catch((e: unknown) => e);

    expect(error).toBeInstanceOf(ApiError);
    expect((error as InstanceType<typeof ApiError>).status).toBe(401);
    expect(keep).toHaveBeenCalledOnce();
    expect(assign).toHaveBeenCalledWith('/_nerve/login?return_to=%2Fchat%2Fs1');
    // The local expiry path does not run.
    expect(unauthorized).not.toHaveBeenCalled();
    expect(getToken()).toBe('stale');
  });

  it('sign in again at once on a gateway 401 to an upload', async () => {
    fetchMock.mockResolvedValue(gatewayError(401, 'login_required'));

    await expect(api.uploadFiles([new File(['x'], 'a.txt')], 's1')).rejects.toThrow('401: ');

    expect(assign).toHaveBeenCalledOnce();
    expect(fetchMock).toHaveBeenCalledOnce();
  });

  it('show the no-access screen on 403 access_denied, without a login', async () => {
    fetchMock.mockResolvedValue(gatewayError(403, 'access_denied'));

    const error = await api.listSessions().catch((e: unknown) => e);

    expect((error as InstanceType<typeof ApiError>).reason).toBe('access_denied');
    expect(useHostedStore.getState().problem).toBe('access_denied');
    expect(assign).not.toHaveBeenCalled();
  });

  it('keep the no-access screen when later requests get 401', async () => {
    fetchMock.mockResolvedValueOnce(gatewayError(403, 'access_denied'));
    await api.listSessions().catch(() => {});

    fetchMock.mockResolvedValueOnce(gatewayError(401, 'login_required'));
    await api.listSessions().catch(() => {});

    expect(useHostedStore.getState().problem).toBe('access_denied');
    expect(assign).not.toHaveBeenCalled();
  });

  it('treat another 403 as an ordinary error', async () => {
    fetchMock.mockResolvedValue(gatewayError(403, 'invalid_origin'));

    await expect(api.deleteSession('s1')).rejects.toThrow('403: ');

    expect(useHostedStore.getState().problem).toBeNull();
  });

  it('show the archived screen on 410 agent_archived', async () => {
    fetchMock.mockResolvedValue(gatewayError(410, 'agent_archived'));

    await expect(api.listSessions()).rejects.toThrow('410: ');

    expect(useHostedStore.getState().problem).toBe('agent_archived');
  });

  it.each([
    [503, 'unavailable'], [503, 'backend_unavailable'], [503, 'agent_starting'],
    [503, 'agent_paused'], [503, 'agent_unavailable'], [504, 'backend_timeout'],
  ])('show the unavailable screen on %i %s', async (status, reason) => {
    fetchMock.mockResolvedValue(gatewayError(status, reason));

    await expect(api.listSessions()).rejects.toThrow(`${status}: `);

    expect(useHostedStore.getState().problem).toBe('unavailable');
  });
});

describe('agent routes', () => {
  function json(body: unknown, status = 200): Response {
    return new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } });
  }
  const call = (i = 0) => ({ url: fetchMock.mock.calls[i][0] as string, init: fetchMock.mock.calls[i][1] as RequestInit });

  beforeEach(() => {
    useHostedStore.setState({ mode: 'local', principalId: null, problem: null, reentering: false });
    fetchMock.mockImplementation(async () => json({}));
  });

  it('reads the roster, one agent, its transcript pages and its output', async () => {
    await api.getSessionAgents('s-1234');
    await api.getAgentDetail('s-1234', 'ag_3f9a1c2b7d4e');
    await api.getAgentTranscript('s-1234', 'ag_3f9a1c2b7d4e', {});
    await api.getAgentTranscript('s-1234', 'ag_3f9a1c2b7d4e', { afterSeq: 40, limit: 500 });
    await api.getAgentTranscript('s-1234', 'ag_3f9a1c2b7d4e', { beforeSeq: 201 });
    await api.getAgentOutput('s-1234', 'ag_3f9a1c2b7d4e');
    await api.getQueue('s-1234');

    expect(fetchMock.mock.calls.map(([url]) => url)).toEqual([
      '/api/sessions/s-1234/agents?limit=200',
      '/api/sessions/s-1234/agents/ag_3f9a1c2b7d4e',
      '/api/sessions/s-1234/agents/ag_3f9a1c2b7d4e/transcript',
      '/api/sessions/s-1234/agents/ag_3f9a1c2b7d4e/transcript?after_seq=40&limit=500',
      '/api/sessions/s-1234/agents/ag_3f9a1c2b7d4e/transcript?before_seq=201',
      '/api/sessions/s-1234/agents/ag_3f9a1c2b7d4e/output?tail_bytes=65536',
      '/api/sessions/s-1234/queue',
    ]);
  });

  it('stops an agent, the turn, all agents, or the runtime', async () => {
    await api.stopAgent('s-1234', 'ag_3f9a1c2b7d4e');
    await api.stopSession('s-1234', { scope: 'turn', confirm_kill_background: true });
    await api.stopSession('s-1234', { scope: 'all', include_shells: false });
    await api.stopSession('s-1234', { scope: 'force' });

    expect(call(0)).toMatchObject({ url: '/api/sessions/s-1234/agents/ag_3f9a1c2b7d4e/stop', init: { method: 'POST', body: '{"cascade":true}' } });
    expect([1, 2, 3].map(i => [call(i).url, call(i).init.method, JSON.parse(call(i).init.body as string)])).toEqual([
      ['/api/sessions/s-1234/stop', 'POST', { scope: 'turn', confirm_kill_background: true }],
      ['/api/sessions/s-1234/stop', 'POST', { scope: 'all', include_shells: false }],
      ['/api/sessions/s-1234/stop', 'POST', { scope: 'force' }],
    ]);
  });

  it('cancels a queued message and archives with force', async () => {
    await api.cancelQueued('s-1234', 'q_9c1d2e3f');
    await api.archiveSession('s-1234');
    await api.archiveSession('s-1234', { force: true });

    expect([0, 1, 2].map(i => [call(i).url, call(i).init.method])).toEqual([
      ['/api/sessions/s-1234/queue/q_9c1d2e3f', 'DELETE'],
      ['/api/sessions/s-1234/archive', 'POST'],
      ['/api/sessions/s-1234/archive?force=true', 'POST'],
    ]);
  });

  it('reads the detail code of a failed request', async () => {
    const { apiErrorCode } = await import('./client');
    fetchMock.mockResolvedValueOnce(json({ detail: { code: 'no_runtime', message: 'gone' } }, 409));

    const failure = await api.stopAgent('s-1234', 'ag_3f9a1c2b7d4e').catch((e: unknown) => e);

    expect(failure).toBeInstanceOf(ApiError);
    expect(apiErrorCode(failure)).toBe('no_runtime');
    expect(apiErrorCode(new ApiError(404, JSON.stringify({ detail: 'Session not found' })))).toBeNull();
    expect(apiErrorCode(new ApiError(502, 'Bad gateway'))).toBeNull();
    expect(apiErrorCode(new TypeError('Failed to fetch'))).toBeNull();
    expect(apiErrorCode('409: {"detail": {"code": "x"}}')).toBeNull();
  });
});

describe('Web Push routes', () => {
  const DIGEST = 'q1b2c3d4e5f6g7h8i9j0k1l2m3n4o5p6q7r8s9t0u1v';
  const BODY = { endpoint: 'https://fcm.googleapis.com/fcm/send/x', keys: { p256dh: 'p', auth: 'a' }, level: 'all' as const };
  const json = (status: number, body: unknown) => new Response(JSON.stringify(body), {
    status, headers: { 'Content-Type': 'application/json' },
  });
  const gatewaySubscription = {
    id: '7d0a3c2e-4b1f-4c8e-9a6d-1e2f3a4b5c6d', endpointDigest: DIGEST, level: 'important',
    userAgent: 'Firefox', createdAt: '2026-11-05T09:00:00Z',
  };

  afterEach(() => {
    useHostedStore.setState({ mode: 'local', problem: null, reentering: false });
  });

  it('use the local routes with the bearer in local mode', async () => {
    setToken('session-one');
    fetchMock.mockResolvedValueOnce(json(200, { public_key: 'K', subscriptions: [] }));
    fetchMock.mockResolvedValueOnce(json(200, { deleted: true }));

    expect(await api.pushDevices()).toEqual({ public_key: 'K', subscriptions: [] });
    await api.deletePushDevice(3);

    expect(fetchMock.mock.calls.map((call) => call[0])).toEqual(['/api/push/subscriptions', '/api/push/subscriptions/3']);
    expect(sentHeaders()).toHaveProperty('Authorization', 'Bearer session-one');
  });

  it('use the gateway routes with the cookie in hosted mode and map the answers', async () => {
    setToken('stale');
    setAuthMode('external');
    fetchMock.mockResolvedValueOnce(json(200, { publicKey: 'K', subscriptions: [gatewaySubscription] }));
    fetchMock.mockResolvedValueOnce(json(200, gatewaySubscription));
    fetchMock.mockResolvedValueOnce(new Response(null, { status: 204 }));

    const listed = await api.pushDevices();
    const saved = await api.savePushDevice(BODY);
    await api.deletePushDevice(gatewaySubscription.id);

    const device = {
      id: gatewaySubscription.id, endpoint_digest: DIGEST, level: 'important', user_agent: 'Firefox',
      created_at: '2026-11-05T09:00:00Z',
    };
    expect(listed).toEqual({ public_key: 'K', subscriptions: [device] });
    expect(saved).toEqual(device);
    const calls = fetchMock.mock.calls as [string, RequestInit][];
    expect(calls.map(([url, init]) => [url, init.method ?? 'GET'])).toEqual([
      ['/_nerve/push/subscriptions', 'GET'],
      ['/_nerve/push/subscriptions', 'POST'],
      [`/_nerve/push/subscriptions/${gatewaySubscription.id}`, 'DELETE'],
    ]);
    expect(calls.every(([, init]) => init.credentials === 'same-origin')).toBe(true);
    expect(calls.every(([, init]) => !('Authorization' in (init.headers as Record<string, string>)))).toBe(true);
    expect(sentHeaders(0)).not.toHaveProperty('X-Nerve-CSRF');
    expect(sentHeaders(1)).toMatchObject({ 'X-Nerve-CSRF': '1', 'Content-Type': 'application/json' });
    expect(sentHeaders(2)).toHaveProperty('X-Nerve-CSRF', '1');
    expect(JSON.parse(calls[1][1].body as string)).toEqual(BODY);
  });

  it('send a gateway error through the hosted error handling', async () => {
    setAuthMode('external');
    fetchMock.mockResolvedValueOnce(gatewayError(403, 'access_denied'));

    await expect(api.pushDevices()).rejects.toMatchObject({ status: 403, reason: 'access_denied' });

    expect(useHostedStore.getState().problem).toBe('access_denied');
  });

  it('show no screen when the gateway has no push routes', async () => {
    setAuthMode('external');
    fetchMock.mockResolvedValueOnce(gatewayError(404, 'not_found'));

    await expect(api.pushDevices()).rejects.toBeInstanceOf(ApiError);

    expect(useHostedStore.getState().problem).toBeNull();
  });
});
