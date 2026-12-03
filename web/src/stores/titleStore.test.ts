import { afterEach, describe, expect, it } from 'vitest';
import { act, renderHook } from '@testing-library/react';
import {
  DEFAULT_TITLE, applyViewerAgentName, pageTitle, resetTitle, setSessionTitle, useDocumentTitle, useTitleStore,
} from './titleStore';

afterEach(() => {
  resetTitle();
  document.title = DEFAULT_TITLE;
});

describe('the tab title', () => {
  it('is the session, then the agent, with both', () => {
    expect(pageTitle('Ada', 'Fix the login test')).toBe('Fix the login test | Ada');
  });

  it('is the one that is there with one of them', () => {
    expect(pageTitle('Ada', null)).toBe('Ada');
    expect(pageTitle(null, 'Fix the login test')).toBe('Fix the login test');
  });

  it('is Nerve with neither', () => {
    expect(pageTitle(null, null)).toBe('Nerve');
  });
});

describe('the agent name from the viewer', () => {
  it('is trimmed', () => {
    applyViewerAgentName('  Ada  ');
    expect(useTitleStore.getState().agentName).toBe('Ada');
  });

  it('is no name when absent, blank or not a string', () => {
    for (const value of [undefined, null, '', '   ', 42]) {
      applyViewerAgentName('Ada');
      applyViewerAgentName(value);
      expect(useTitleStore.getState().agentName, String(value)).toBeNull();
    }
  });
});

describe('useDocumentTitle', () => {
  it('writes the title, and writes it again on each change', () => {
    renderHook(() => useDocumentTitle());
    expect(document.title).toBe('Nerve');

    act(() => applyViewerAgentName('Ada'));
    expect(document.title).toBe('Ada');

    act(() => setSessionTitle('Fix the login test'));
    expect(document.title).toBe('Fix the login test | Ada');

    act(() => setSessionTitle(null));
    expect(document.title).toBe('Ada');
  });
});
