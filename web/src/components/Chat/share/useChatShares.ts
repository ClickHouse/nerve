import { useCallback, useEffect, useMemo, useState } from 'react';
import { api } from '../../../api/client';
import { useHostedStore } from '../../../api/hosted';
import { useArtifactStore } from '../../../stores/artifactStore';
import type { ChatShare, ChatShareResult } from '../../../types/chatShares';

/**
 * Whether a person can share a chat: hosted mode, and `GET /api/auth/me`
 * says `artifacts.publish`. The same switch as the Publish button of the
 * Preview tab; without it the share routes do not exist.
 */
export function useShareEnabled(): boolean {
  const publish = useArtifactStore(s => s.publish);
  const hosted = useHostedStore(s => s.mode === 'external');
  return publish && hosted;
}

export interface ChatShares {
  enabled: boolean;
  /** The share of the whole chat, or null. */
  chat: ChatShare | null;
  /** The shares of answers, by the id of the assistant message; undefined when there is none. */
  answers: Map<number, ChatShare> | undefined;
  /** Keep the version that a share of `sessionId` made. */
  record: (sessionId: string, result: ChatShareResult) => void;
}

const NONE: ChatShare[] = [];

function sharesOf(answer: unknown): ChatShare[] {
  const shares = (answer as { shares?: unknown } | null)?.shares;
  if (!Array.isArray(shares)) return NONE;
  return shares.filter((share): share is ChatShare => !!share && typeof share === 'object'
    && typeof share.version === 'number' && typeof share.viewer_url === 'string'
    && (share.message_id === null || typeof share.message_id === 'number'));
}

/**
 * The shares of the chat `sessionId` (`GET /api/sessions/{id}/shares`),
 * read when the chat opens, for the "Shared" markers and the label of the
 * share button. Nothing is read while sharing is off or without a chat.
 */
export function useChatShares(sessionId: string | null): ChatShares {
  const enabled = useShareEnabled();
  const [known, setKnown] = useState<{ session: string; shares: ChatShare[] } | null>(null);

  useEffect(() => {
    if (!enabled || !sessionId) return;
    let live = true;
    api.listChatShares(sessionId).then(
      (answer) => {
        if (live) setKnown({ session: sessionId, shares: sharesOf(answer) });
      },
      () => {
        // Without the list, the chat shows no marker.
      },
    );
    return () => { live = false; };
  }, [enabled, sessionId]);

  const shares = enabled && known && known.session === sessionId ? known.shares : NONE;
  const chat = useMemo(() => shares.find(share => share.message_id === null) ?? null, [shares]);
  const answers = useMemo(() => {
    const map = new Map<number, ChatShare>();
    for (const share of shares) {
      if (share.message_id !== null) map.set(share.message_id, share);
    }
    return map.size > 0 ? map : undefined;
  }, [shares]);

  const record = useCallback((session: string, result: ChatShareResult) => {
    setKnown((current) => {
      // The person opened another chat during the share: its list stays.
      if (current && current.session !== session) return current;
      const share: ChatShare = {
        message_id: result.message_id,
        artifact_id: result.artifact_id,
        version: result.version,
        viewer_url: result.viewer_url,
        title: result.title,
        updated_at: new Date().toISOString(),
      };
      const others = (current?.shares ?? NONE).filter(s => s.message_id !== result.message_id);
      return { session, shares: [...others, share] };
    });
  }, []);

  return { enabled, chat, answers, record };
}
