import type { ComponentType } from 'react';
import { useChatPage, type ChatPageState } from '../../hooks/useChatPage';
import { ExperimentalFrame } from './ExperimentalFrame';

/**
 * The chat page of `src/experimental/` at its address. The state of the chat
 * is here, in the main bundle: the chat of the address opens at once, while
 * the code of the page (`Page`) can still load.
 */
export function ExperimentalChat({ ready, Page }: { ready: boolean; Page: ComponentType<{ page: ChatPageState }> }) {
  const page = useChatPage();
  return <ExperimentalFrame ready={ready}><Page page={page} /></ExperimentalFrame>;
}
