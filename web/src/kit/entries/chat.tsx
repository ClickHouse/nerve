import { createRoot } from 'react-dom/client';
import { SharedChatPage } from '../chat';
import { readChatData } from '../chatData';
import { pageRoot, whenParsed } from '../source';

whenParsed(() => {
  const data = readChatData();
  if ('chat' in data && data.chat.title) document.title = data.chat.title;
  createRoot(pageRoot()).render(<SharedChatPage data={data} />);
});
