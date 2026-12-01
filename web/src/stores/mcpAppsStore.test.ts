import { beforeEach, describe, expect, it, vi } from 'vitest';

vi.mock('../api/client', () => ({ api: { getMcpAppsConfig: vi.fn() } }));

import { api } from '../api/client';
import { setAuthMode } from '../api/hosted';
import { featureEnabled, resetMcpAppsConfig, useMcpAppsStore, viewsShown } from './mcpAppsStore';

const getConfig = vi.mocked(api.getMcpAppsConfig);

beforeEach(() => {
  vi.clearAllMocks();
  setAuthMode('local');
  resetMcpAppsConfig();
});

describe('featureEnabled', () => {
  it('is true for a config that turns the feature on', () => {
    expect(featureEnabled({ enabled: true })).toBe(true);
  });

  it.each([
    ['the feature off', { enabled: false }],
    ['enabled that is not true', { enabled: 'yes' as never }],
    ['a config without the flag', {} as never],
    ['no config', null],
    ['nothing', undefined],
  ])('is false for %s', (_, config) => {
    expect(featureEnabled(config)).toBe(false);
  });
});

describe('viewsShown', () => {
  it('is true with the feature on, where no gateway signs in', () => {
    expect(viewsShown(true, false)).toBe(true);
  });

  it('is false behind the sign-in gateway, where the feature draws widgets only', () => {
    expect(viewsShown(true, true)).toBe(false);
  });

  it('is false with the feature off', () => {
    expect(viewsShown(false, false)).toBe(false);
    expect(viewsShown(false, true)).toBe(false);
  });
});

describe('the feature config', () => {
  it('is off until it is read', () => {
    expect(useMcpAppsStore.getState().enabled).toBe(false);
    expect(useMcpAppsStore.getState().views).toBe(false);
  });

  it('turns the feature on from the config', async () => {
    getConfig.mockResolvedValue({ enabled: true });

    await useMcpAppsStore.getState().load();

    expect(useMcpAppsStore.getState().enabled).toBe(true);
    expect(useMcpAppsStore.getState().views).toBe(true);
    // The read has a deadline.
    expect(getConfig.mock.calls[0][0]).toBeInstanceOf(AbortSignal);
  });

  it('reads the config once, however often it is asked for', async () => {
    getConfig.mockResolvedValue({ enabled: false });

    await Promise.all([useMcpAppsStore.getState().load(), useMcpAppsStore.getState().load()]);
    await useMcpAppsStore.getState().load();

    expect(getConfig).toHaveBeenCalledTimes(1);
    expect(useMcpAppsStore.getState().enabled).toBe(false);
  });

  it('stays off on a gateway without the feature, and reads again the next time', async () => {
    getConfig.mockRejectedValueOnce(new Error('404: {"detail":"Not Found"}'));
    await useMcpAppsStore.getState().load();
    expect(useMcpAppsStore.getState().enabled).toBe(false);

    getConfig.mockResolvedValue({ enabled: true });
    await useMcpAppsStore.getState().load();
    expect(getConfig).toHaveBeenCalledTimes(2);
    expect(useMcpAppsStore.getState().enabled).toBe(true);
  });

  it('draws widgets behind the sign-in gateway, and shows no view', async () => {
    setAuthMode('external');
    getConfig.mockResolvedValue({ enabled: true });

    await useMcpAppsStore.getState().load();

    expect(getConfig).toHaveBeenCalledTimes(1);
    expect(useMcpAppsStore.getState().enabled).toBe(true);
    expect(useMcpAppsStore.getState().views).toBe(false);
  });

  it('stays off behind the sign-in gateway with the feature off', async () => {
    setAuthMode('external');
    getConfig.mockResolvedValue({ enabled: false });

    await useMcpAppsStore.getState().load();

    expect(useMcpAppsStore.getState().enabled).toBe(false);
    expect(useMcpAppsStore.getState().views).toBe(false);
  });
});
