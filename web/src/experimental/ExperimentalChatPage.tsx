import { ChatComposer, ChatDialogs, ChatMessages, ChatStrips } from '../components/Chat/ChatConversation';
import { SessionSidebar } from '../components/Chat/SessionSidebar';
import { SidePanel } from '../components/Chat/SidePanel';
import { MessageChatContext } from '../components/Chat/messageChat';
import type { ChatPageState } from '../hooks/useChatPage';
import { ChatTopBar } from './ChatTopBar';

/**
 * The chat page of the experimental UI, at the same address as `ChatPage`.
 *
 * It draws the state of `useChatPage`, which `ExperimentalChat` gives it, with
 * its own top bar. The session list, the messages, the composer and the side
 * panel are those of `ChatPage`.
 */
export function ExperimentalChatPage({ page }: { page: ChatPageState }) {
  const {
    sessions, activeSession, agentStatus, handleCreateSession, handleDeleteSession, handleDiscardNewChat,
    isMobile, sessionListOpen, setMobileSidebarOpen, hasPanels, panelCoversColumn,
  } = page;
  return (
    // A widget of an answer keeps what it saves with its chat. A stored
    // message names its chat itself. For the answer that is being written,
    // the page names it.
    <MessageChatContext.Provider value={activeSession || null}>
      {/* `relative` is for the side panel of a phone, which covers this column
          and not the bottom navigation. */}
      <div className="relative flex h-full">
        <SessionSidebar
          sessions={sessions}
          activeSession={activeSession}
          agentStatus={agentStatus}
          onCreate={handleCreateSession}
          onDelete={handleDeleteSession}
          onDiscardNewChat={handleDiscardNewChat}
          collapsed={!sessionListOpen}
          layout={isMobile ? 'drawer' : 'column'}
          onRequestClose={() => setMobileSidebarOpen(false)}
        />
        <div className="flex min-w-0 flex-1">
          {/* On a phone the open side panel covers the column. The column is
              then inert, so the focus cannot go to a part that is not on
              screen. */}
          <div className="flex min-w-0 flex-1 flex-col" inert={panelCoversColumn ? true : undefined}>
            <ChatTopBar page={page} />
            <ChatStrips page={page} />
            <ChatMessages page={page} />
            <ChatComposer page={page} />
            <ChatDialogs page={page} />
          </div>
          {hasPanels && <SidePanel />}
        </div>
      </div>
    </MessageChatContext.Provider>
  );
}
