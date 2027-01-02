# Web UI

## Overview

React + Vite + TailwindCSS frontend served by FastAPI as static files. Communicates via WebSocket for real-time streaming and REST API for CRUD operations.

## Architecture

```
web/src/
├── api/
│   ├── client.ts       # REST API client with JWT auth
│   └── websocket.ts    # WebSocket client with auto-reconnect
├── stores/
│   ├── chatStore.ts    # Chat/session state + thin WS dispatcher (Zustand)
│   ├── agentStore.ts   # Agent roster, transcripts, turn queue, stops (Zustand)
│   ├── handlers/       # Domain-specific WebSocket message handlers
│   │   ├── streamingHandlers.ts  # thinking, token, tool_use, tool_result, done, stopped, error, auto_turn
│   │   ├── sessionHandlers.ts    # session lifecycle (updated/status/switched/forked/resumed/archived/running)
│   │   ├── panelHandlers.ts      # plan_update, workflow_progress
│   │   ├── auxiliaryHandlers.ts  # interaction, file_changed, notifications
│   │   └── types.ts              # Shared Get/Set type aliases for handlers
│   ├── helpers/        # Stateless utility functions for chat state
│   │   ├── agentSelectors.ts     # Agent groups, dock line, spawn lookup, transcript segments
│   │   ├── agentSeen.ts          # Per-session "seen" agents (localStorage)
│   │   ├── blockHelpers.ts       # Panel tab limits (completed tabs kept)
│   │   └── bufferReplay.ts       # Session reconnect replay, deriveStatus, extractTodos
│   ├── authStore.ts    # Auth state (Zustand)
│   ├── setupStore.ts   # Setup checklist state, mutations, restart wait, banner (Zustand)
│   ├── taskStore.ts    # Task list/detail state (Zustand)
│   └── skillsStore.ts  # Skills CRUD + usage stats (Zustand)
├── components/
│   ├── Auth/           # Login page and session-expired overlay
│   ├── Setup/          # Setup wizard: shell, progress rail, step forms, restart overlay, banner
│   ├── Settings/       # Settings sections, their rows and controls
│   │   ├── steps/      # ClaimForm, ModeStep, ProviderStep, ProfileStep, …, ReviewStep
│   │   └── copy.ts     # Every heading, intro and hint of the wizard (no JSX)
│   ├── Chat/           # Message list, input, session sidebar, diff viewer
│   │   ├── agents/     # Agent lines, dock, Agents panel, transcripts, stop controls, queued messages
│   │   ├── tools/      # Specialized tool call renderers
│   │   ├── FileChangesPanel.tsx  # Modified files list + detail navigation
│   │   └── DiffView.tsx          # GitHub PR-style unified diff renderer
│   ├── Tasks/          # Task list, search, detail editor
│   ├── Memory/         # File browser with markdown editor
│   ├── Memu/           # Semantic memory browser (categories, items, sources); a Loom note under memory.backend: loom
│   └── Diagnostics/    # System status dashboard
├── experimental/       # The pages of the switch in Settings > Experimental, in their own chunk
├── utils/
│   ├── dateGroups.ts       # Date grouping (Today/Yesterday/This Week/Older)
│   ├── extractResultText.ts # Extract text from MCP content blocks
│   ├── hydrateMessage.ts
│   ├── passwordStrength.ts # The claim form's strength meter
│   ├── timeZones.ts        # Typed Intl.supportedValuesOf shim, browser zone and language
│   └── toolSummary.ts
└── App.tsx             # Main layout
```

## Layout

```
┌──────────┬────────────────────────────────┬──────────────────────┐
│ Sidebar  │  Header [≡] [title]            │  Side Panel          │
│ (toggle) │  [status] [context bar]        │  [Agents][build-api] │
│          ├────────────────────────────────┤  AGENTS · 2 running  │
│ Today    │  Message list                  │  NEEDS ATTENTION     │
│  Chat 1⁵ │  ⟳ build-api  Bash: pytest  ↗■ │  RUNNING             │
│  Chat 2  │  ✓ build-chart "4 files"    ↗  │   ⟳ build-api     ↗■ │
│ Yesterday│  ── Background · build-chart ──│  DONE (1)            │
│  Chat 3  │  ⟳ 2 running · ✓ 1  (dock)     │                      │
│          │  ⏱ Queued: "also run e2e" [×]  │                      │
│ ▶ System │  [input] [Queue] [■▾]          │                      │
└──────────┴────────────────────────────────┴──────────────────────┘
```

The sidebar is collapsible (toggle in header, persists via localStorage). The side panel holds the Agents roster, one tab per opened agent, plan and workflow tabs, the modified files and the session's tasks; it opens when you open something in it (spawning an agent opens nothing by itself). Panel is resizable via drag handle (width persists in localStorage). Toggle with `Cmd/Ctrl + \`.

On a phone (narrower than 768 px), a bar at the bottom replaces the nav rail: **Inbox**, **Chat**, **Tasks**, **Notifications** (with the count of pending notifications) and **More** (all other pages, Plans included). On the chat page the session list is a drawer over the chat.

On a desktop, the top of the nav rail shows the agent's name, the same as in the browser tab title, or `Nerve` without one. The text of a long name gets smaller to fit one line, down to 10 px, then it is cut, and its tooltip has the full name. The button beside it collapses the rail to icons, with each name in a tooltip, and expands it again; the browser remembers the choice. In a window that is too short for the list, the list scrolls. Settings and Logout stay at the bottom. The rail shows nothing about the connection while it is up; an **Offline** badge (a red dot in the collapsed rail) shows after the connection is down for 5 seconds, longer than a routine reconnect.

The top of the nav rail and the avatar beside each assistant message show the icon of the browser tab (`/favicon.ico`). A hosting gateway that answers `/favicon.ico` itself gives the agent's icon there. Without one, they show the instance's [favicon](config.md#favicon), or the letter N when it has none.

The browser tab title is the agent's name, and on the chat page the open session's title, then `|` and the agent's name. The agent's name comes from `NERVE_DISPLAY_NAME`, which a hosting platform sets (see [`GET /api/auth/me`](api.md#get-apiauthme)). Without it the title is `Nerve`, or the session's title alone.

## Features

### Session Management
- **Sidebar** — Collapsible sidebar with sessions split into four groups: **Starred** (pinned, any source), **Conversations** (the feed, grouped by date and paginated with a "…" load-more), **Archived** (lazy, collapsed — archived conversations only; cron/hook sessions are excluded), and **System chats** (lazy, collapsed — live cron/hook sessions as one plain list). The Archived and System chats groups fetch on first expand and drop their rows again on collapse. Above System chats, the **Cron jobs** section has one row for each cron job, with what its latest run did and its chats under it (see [cron.md](cron.md#in-the-session-list)). Toggle the sidebar via header button; state persists in localStorage.
- **Needs you:** the first group of the sidebar holds each session that waits for you, of any source: a pending question or approval, a pending plan that it proposed, a question inside a turn, or a review loop that waits for a decision. When the agent is blocked on you (a question, an approval, a review loop on a decision), the row shows a still dot in the colour of the group, in search results too, with the reason in its tooltip; a plan to review does not block the agent and keeps the normal dot. A session in this group is not in Running, Starred or its parent. One line above the list counts the groups, for example "2 need you · 3 running". The list reloads 500 ms after a notification event, after a session starts or stops waiting for input or for a review loop decision, after a plan decision in the tab, and after a `task_updated` event (a plan decision from another tab, Telegram or the API writes the plan's task).
- **Inbox (phone):** `/inbox` shows the session list on the full page, with the Needs you group first, and a composer at the bottom ("Message Nerve...", with the agent name from `IDENTITY.md`). Sending starts a new chat with the message and opens it. When the message cannot be sent, the text stays in the box with "Could not send. Try again.", and the next send goes to the chat that the failed send created. On a phone `/` opens the Inbox. On desktop `/inbox` opens `/chat`, which shows the same list next to the chat.
- **Row marks**: a dot marks a session that changed since you last opened it, and a pencil marks an unsent draft (text or quote cards).
- **Origin**: above the first message, one line with an icon names where the session comes from, for example "From Slack #general" or "From cron job daily-digest", and links to the plan, the cron jobs or the workflow runs. A session that another session started says "From another session" and links to that session (see [agent-sessions.md](agent-sessions.md)). It names no person: the header names who started the session. The chat of a cron run has a bar with the job and its runs in place of that line, and the prompt of the job is folded there (see [cron.md](cron.md#the-chat-of-a-run)). A fork keeps its own "Forked from" line under the header. See `trigger` in [api.md](api.md#sessions)
- **Tasks from this session**: when a session created, implemented or updated tasks, the chat header shows a tasks button with their count, next to the modified files button. It opens the **Tasks** tab of the side panel: each task with its title, what the session did ("Created", "Implemented", "Updated") and its status (`GET /api/sessions/{id}/tasks`). Click a task to open it in the task dialog over the chat; closing the dialog goes back to the chat with the panel open. The list loads when the session opens and when the tab opens, and loads again on each `task_updated` event that changes a task, and after a reconnect
- **Auto-naming** — New sessions get AI-generated titles via Haiku (e.g. "Italy Summer Vacation Planning" instead of the first message text). Unless `agent.outcome_titles` is off, a session is renamed once more when the agent's answer to its first message ends, from what the agent did; a fork too, which otherwise keeps "Fork of …". A session you renamed is never renamed by Nerve. **Regenerate name** in a session's menu makes such a title on demand
- **Resumable sessions** — Sessions persist across server restarts via SDK `--resume` flag; full conversation context is restored
- **A session that does not exist**: the address of a session is `/chat/<session ID>`, and an address can outlive its session, as a bookmark or as a link in a message. So can the address of a new chat that was reloaded before its first message. The chat page then shows "This session does not exist" with a **New chat** button in place of the messages, and no composer; the header reads "Session not found". The rest of the page works as usual. A new chat, from the button, the sidebar or the shortcut, takes along what was typed for the session, after the text that an unsent chat holds already, and the session's quote cards. A tab that was open on a session when another tab deleted it shows the same after it reloads or reconnects, with nothing of the session left in the view. When the session exists at a later connect, or starts to run, the page shows it again
- **Stop button** — While a turn streams, a split red Stop replaces send. The button stops the orchestrator's turn only: background agents keep running. Its caret offers "Stop turn and send" (stop, then send the composer's text) and "Stop all agents…". If the turn does not end within 5 s while agents run, a banner offers "Force stop…" (it restarts the runtime and lists what ends); on a runtime that cannot spare background agents, the banner asks before stopping them. See [agents.md](agents.md#stopping)
- **Model and effort**: The composer's model menu and effort picker set this chat's model and reasoning effort; other chats keep theirs. A new chat binds both when it is created; in a running chat a change applies from the next message and restarts the chat's runtime (the conversation resumes), so both pickers are disabled while agents run. Effort "Default" follows `agent.effort`; levels the chosen model can't take are greyed out. A Codex chat on a model that offers it also lists `persistent`: Codex's Persistent mode, in which a turn stays open for hours and each wait shows as a "Resting until …" card (see [Persistent mode](config.md#persistent-mode-per-chat-effort)). Sub-agents inherit the chat's effort unless a call asks for its own (see [agents.md](agents.md#effort)). The header badge shows the effort next to the model when it isn't Default
- **Slash commands**: a message that starts with `/` opens a list of commands above the composer. Type to filter it, move with the arrow keys, pick with Enter or Tab (or a click), and close it with Escape (**Close** on a phone). A built-in command runs in the browser or on the server and never goes to the agent as a message; attachments and quote cards stay in the composer.
  - `/model` and `/effort` open a second list with the choices of the two pickers, under the same conditions. `/model` lists starred models first. A chat that has started lists only the models of its backend.
  - `/context` opens the [context popover](#context-window).
  - `/compact` compacts the chat at once, without the confirmation of the **Compact…** button, and opens the popover, which shows the progress and the tokens freed. It is listed only on a backend that can compact.
  - `/btw <question>` asks about the chat without adding to it. The agent answers from the conversation, without tools, in a card above the composer, also while a turn runs. The card is not saved: it is in this tab only, until you close it (× or Escape) or ask another `/btw`. In the card you can ask a follow-up, copy the answer, or put it into your message as a quote card. The cost counts in the session's cost. It is listed in Claude and Codex chats. See [`POST /api/sessions/{id}/side-question`](api.md#post-apisessionsidside-question).
  - `/<skill> [text]` starts a skill. The list has each skill that is on, except the ones with `user-invocable: false`. Enter completes the name; add text for the skill, or press Enter again. It goes out as a normal message, with attachments and quote cards, and can steer or queue. The agent gets the skill's instructions with it, so it does not have to load the skill. The chat shows and stores only what you typed. A skill of the organization's library has its short name and a mark with its scope (`@org`), or its full id when another command has that name. A skill of this agent with the name of a built-in command is not in the list. A skill that cannot be used (it was turned off, or the library added it after the chat started) is refused with the reason. **Run later** sends the text without the instructions.

  A command that cannot run now is greyed out and says why (for example, a turn runs). A text that is no command, such as `/etc/hosts is wrong`, goes out as a normal message. After Escape in the open list, the text goes out as a message too, also when it names a command. So does a text that ↑ brings back from the prompt history.
- **Context window**: next to the effort picker, a Claude chat has a context window choice: Default context, or 200K, 400K, 600K, 800K or 1M context. It is how full this chat's context gets before the runtime compacts the conversation. A new chat can get its size before its first message: the choice is bound when the chat is created, so the first message already runs with it. In a chat that exists, a change applies from the next message and restarts the chat's runtime (the conversation resumes), so the choice is disabled while agents run; a refused change shows as a line in the chat. The header's context popover offers the same choice next to the numbers it changes (see **Window size** below). The composer shows no choice in a chat on a backend without the setting, in the session of a cron job (it follows its job; the popover shows the size), and in a session that no loaded list of the sidebar has (the popover reads that one from the server). On a phone the composer shows the choice in a new chat only; a chat that exists has it in the popover, so that its row of controls stays on one line.
- **Steering**: in a chat whose runtime can take a message into the running turn (Codex, Claude), a message sent while a turn streams goes into that turn: the agent reads it after its current step. Enter and the Send button (↑) do this. To wait for the turn instead, press Cmd/Ctrl+Enter or pick **Queue for after this turn** from the caret next to Send; "Stop turn and send" also queues. Until the agent reads the message, a "Steering…" row above the composer shows it, in every tab, with no actions: the runtime has it. Then the reply so far ends, the message's bubble shows, and the reply goes on below it. Codex stops an answer that it is writing when the message arrives and writes a new one: the text of the stopped answer goes away. Claude reads the message when its running tool call ends, so a long command keeps it waiting (move the command to the background with Ctrl+B to give it to Claude sooner). When Claude ends its answer with no tool call left, it answers the message right after, in the same turn. A message that the turn cannot take (a compact, a stop that started) is queued. A message that the agent did not read before the turn ended (it was stopped first) runs next, as a queued one. An answer to a question of the agent (`ask_user`) goes into the running turn in the same way, with the same row and bubble, whether it was given in the web UI or in a channel; the turn that an answer given in the web UI starts takes messages too. So does a turn that starts by itself in a chat of the web UI: a scheduled wakeup, a "Run later" message, the continuation after a restart, the wake-up when a session that the chat started ends a turn, the first turn of a chat for a plan or a task. In other chats nothing changes: messages sent while a turn streams are queued
- **Queued messages**: The composer always sends. While a turn streams in a chat without steering, Enter queues the message (with steering: Cmd/Ctrl+Enter or the caret of Send): a row above the composer shows it (also in other tabs, with its source when it came from a channel or the API) until it runs, and its bubble shows at the end of the transcript when it starts, in every tab. The rows are in run order, the top one runs next; the arrows on a row move it up or down, for any queued message. Your own rows can be edited (✎: cancel it and continue editing its text in the composer) or cancelled (×); either way its text comes back into the composer, so nothing typed is lost
- **Scheduled turn**: when the agent scheduled a wake-up (`schedule_wakeup`), a row above the composer shows when it comes and why. A click on the row shows the prompt that the agent gets then. The row of a "Run later" message shows when the message runs. **Cancel** removes the scheduled turn, and anyone who can open the chat can use it. The agent is not told: a later turn of the chat can still count on the wake-up. The row goes when the turn starts. See [`GET /api/sessions/{id}/wakeup`](api.md#get-apisessionsidwakeup)
- **Attached files**: the composer takes files of up to 20 MB each. An image (PNG, JPEG, GIF, WebP) or a PDF goes to the model as an image or a document. A message sends at most 50 pages of PDF to the model, so a PDF that would take a message over 50 pages, counted with the PDFs before it in the message, goes as a note with the file's path instead, and the agent reads the parts that it needs with its tools. The text of any other file goes into the message, but all files of one message together add at most 512 KB of text. For a file that does not fit (for example a HAR capture of a few MB) or that is not UTF-8 text, the message gives the model only the file's name, size and path in the workspace's `.uploads/` folder, and the agent reads the parts that it needs with its tools. A message stays in the conversation, so text that is too long for the model's context window would make every later turn of the chat fail
- **Daybreak**: in a Codex chat, when the signed-in Codex account has Daybreak on at least one model, the composer has a **Daybreak** toggle next to the model menu. It turns Codex's Daybreak cyber access program on or off for this chat, from the chat's next message. On a model without Daybreak the toggle is greyed out and names the models that offer it. See [Daybreak](config.md#daybreak-per-chat-switch).

### Agent Status
- **Live indicator** — Header shows current agent state: "Thinking...", "Writing...", "Using Read...", etc.
- **Per-session** — Sidebar shows spinner on the active session when agent is working

### Context window
- **Context bar**: the chat header shows how full the context is and the size of the window (on a phone, the percentage). In a Claude session the runtime measures both at the end of each turn; the window is the one it compacts at, also where nothing names a size and the CLI picks one, so the bar and the popover show the same numbers. A runtime that has just started may not have the CLI's default yet: after a first reply that took one model call, both can show the model's window, and the default from the next reply on. A `~` marks an estimate from the last turn's usage, where the runtime did not answer. In a Codex session the bar shows after the first model call of the first turn and moves after each call.
- **Context popover**: a click on the bar opens it (Escape or a click outside closes it). For a Claude session with a live runtime it shows a bar with one segment per category (system prompt, system tools, MCP tools, skills, messages, and so on), the tokens of each category and the auto-compact threshold. For a Codex session, or a Claude session with no live runtime, it shows the totals only. A Claude runtime stops after `sessions.client_idle_timeout_minutes` (default 60) without a turn and at a restart; the next message or a compact starts it again. Below that are the last turn's tokens and the session cost.
- **Window size**: in a Claude session the popover has a **Window size** choice: Default, 200K, 400K, 600K, 800K or 1M (the same setting as the composer's context window choice; a pick in one shows in the other). It is how full this chat's context gets before the runtime compacts the conversation. Default is the configured size (`agent.context_window`; the choice names it when one is set), else what the CLI picks for the model. The choice is kept with the chat, applies from its next message (the runtime is rebuilt and the conversation resumes) and goes to a fork of the chat. While background agents run in the chat, a change is refused, and the popover says why. In the session of a cron job that names a `context_window`, the popover shows that size and no choice. See [`agent.context_window`](config.md#agent).
- **Compact**: in a Claude or Codex session that has a conversation, **Compact…** asks first ("Summarizes earlier messages to free context. The full transcript stays in Nerve.") and then runs the compact as a turn. When the session has no live runtime, the compact starts one that resumes the conversation, as a message does. Compact is available when the agent is idle; while a turn runs, the button is disabled. The popover then shows the new context use (by category in a Claude session) and the tokens it freed. Codex estimates its context use after a compact; the next reply brings the exact number. A Codex chat with Daybreak on refuses Compact (see [Daybreak](config.md#daybreak-per-chat-switch)). When the runtime has nothing to compact, the popover says so; nothing goes into the chat. See [`POST /api/sessions/{id}/compact`](api.md#post-apisessionsidcompact).

### Tool Call Rendering
In the chat, each run of tool calls and thinking between two text blocks of a message is one **tool burst**. A finished burst with a tool call and at least two blocks shows as one muted line that names the work, for example "Read 3 files, ran 4 commands, searched 2 times, edited 2 files" (reads and edits count distinct files; MCP tools count per server, "used 2 nerve tools"), with "1 failed" in red when calls failed. A click opens the rows. While a turn runs, its last burst stays open, so the newest calls show; it folds when text follows or the turn ends. Question cards (`ask_user`, AskUserQuestion, `ask_form`), the ExitPlanMode decision card, files that the agent sends (`send_file`), published artifacts (`publish_artifact`) and the first card of a workflow run are never in a burst. Agent tabs and plan tabs show the rows without bursts.

Tool calls are collapsed by default with specialized renderers:
- **Edit** — Unified diff with red/green highlighting. With the Preview tab on, an edit of a file that has a preview (an HTML file, an image, a Markdown file or a CSV file) has a **Preview** button (a screen icon) at the end of its row; see [Preview](#preview)
- **Bash** — Terminal-styled with `$` prompt and output
- **Read/Write** — File path prominent, line count, collapsible content. A Write of a file that has a preview has the **Preview** button too
- **Memory** (recall/memorize/history) — Parsed memory items with colored type badges (event, profile, knowledge, behavior)
- **Tasks** (create/list/update/done) — Task cards with status badges
- **Skills** (skill_list/get/create/update/read_reference/run_script) — Purple-themed cards. Load Skill shows skill name badge + line count; Create Skill shows name, description, and content preview; List Skills parses into individual skill cards; Update shows content diff preview.
- **Agents** (Agent/Task tool) — One live line at the spawn point: status, name, type, activity or result, elapsed time, tokens, `[Open]` and a two-step `[■]` stop; the chevron reveals the prompt and result. Groups of agent calls show the last 8. Old history without an agent record keeps the legacy card with its "View →" result tab. A sub-agent's own work never appears in the main chat; it is in the agent's tab.
- **Background continuation** — An autonomous turn (the runtime resumed after background work settled) starts with a divider naming what settled ("Background · build-chart finished").
- **AskUserQuestion** — Interactive question card with clickable options (radio for single-select, checkboxes for multi-select). Each question also offers **Other…**, which opens a "Your answer" field: the typed text (required once chosen) is that question's answer — it replaces the option in a single-select question and is appended to the chosen labels in a multi-select one. A card with one single-select question still answers on one click of an option. Multiple questions grouped in one card with a shared Submit button. Markdown previews on hover. When the agent is paused mid-turn (via `can_use_tool`), answers are sent through the interaction protocol (`answer_interaction` WebSocket message), injecting them into the SDK's `answers` field so the agent continues seamlessly. Once the question is no longer pending (answered here or in another tab, after a reload, or closed by a timeout), the card is read-only and shows the chosen answers; it never posts an answer as a chat message.
- **ask_form** (Nerve's form tool, `mcp__nerve__ask_form`) — One card for up to six questions while the agent's tool call waits for the answers (up to an hour). The call's optional intro (Markdown, the agent's explanation of why it asks) shows above the card as chat text, and stays there after the card is answered and folds. In the card: an optional title, then each question with its label chip (`*` when required, or "Optional"), the question and the agent's reason in muted text. By kind: `choice` is option rows to pick one and `multi` option rows to pick any, each with **Other…** for the person's own words unless the agent turned it off (in `multi` the Other… text is one more answer); `text` is a two-row box that grows (Enter is a new line); `url` is checked to be http(s) with a host and no spaces; `list` is chips (a comma or Enter adds one, Backspace in the empty field removes the last, a paste splits at commas and line breaks, and leaving the field keeps the typed text); `repos` is chips like `list`, each `owner/name` (a pasted GitHub URL becomes `owner/name`; an invalid one is red with a hint and blocks Submit). Defaults are prefilled. **Submit** (or Cmd/Ctrl+Enter anywhere in the card) is enabled once every required question has an answer and nothing is invalid; Escape inside the card never stops the waiting turn. The answers go back through `answer_interaction` (`result: { answers }`), and the agent gets one line per question plus the same answers as JSON. The card answers only while its own form waits; after an answer here or in another tab, a timeout or a reload it is read-only. Answered cards fold, `ask_form` and AskUserQuestion alike: an answered or closed card shows one line per question, `LABEL → answer` (chips for a list, "—" for no answer); **Show questions** opens the full card, read-only, and **Hide** folds it again. Cards start folded, also after a reload, where the answers are read from the tool result; a card that still waits is shown in full. "Closed" means it ended without an answer (a timeout, the form was closed, or the session stopped).
- **ask_user** (Nerve's question tool, `mcp__nerve__ask_user`): the question and its options, answerable in the chat while it waits. The card reads the question's notification, so the chat, the Notifications page and the toast show the same question with the same option list: one full-width row per option with a letter key (A, B, C). While focus is in the list, a letter or a digit 1 to 9 chooses that row. An option that ends in "(recommended)" shows first with a "Recommended" tag. The last row, **Other…**, opens a field for an answer in your own words (Enter sends, Escape closes the field). An approval (`propose_action`, on the Notifications page and in the toast) has no Other… row and says "Nothing happens until you choose."; a question does not, because the agent can continue without the answer. In an approval, Approve (green, ✓), Decline (red, ✕) and Snooze 24h (moon) show their icon in place of the letter, and the answer line shows that icon in place of `✓`. The letter keys also choose these rows. After an answer from any place (the chat, the Notifications page, the toast, Telegram, Slack), each place shows `✓ <answer>` with who answered, when, and through which channel; **Show options** opens the list, read-only. When the server refuses an answer, the card reads the question again and shows the answer from a different place, if there is one; if not, "Could not send the answer. Try again." shows under the options. While a question or an approval waits, **Dismiss** under the options in the chat and on the Notifications page ends it without an answer: the agent that asked a question gets a note, and the Telegram and Slack cards lose their buttons (see [api.md](api.md#post-apinotificationsiddismiss)). A question that expired shows "Expired without an answer"; one that was dismissed in any place shows "Dismissed without an answer". The toast shows all options and stays open until you answer or dismiss it; when the question is answered in another place, the toast shows the answer and closes after 5 seconds. When the action of an approval failed, the answer line has a warning icon and the reason, and a toast with the reason stays open until you close it. A `notify` call shows as a "Notify" row.
- **library_offer_install** (an offer of library skills, see [config.md](config.md#proposals-to-the-library-of-the-organization)): the name, the version, the id and the description of each skill, with **View** to open it in the library browser. While the call waits, each skill has a tick box, and the card has **Install** and **Not now**. An offer that was sent as notifications has **Install** and **Don't install** for each skill, which answer its notification. Each skill then shows Installed, Not installed or Failed with the reason, also after an answer from another place.
- **publish_artifact** (`mcp__nerve__publish_artifact`): the viewer of the platform in a frame, or a link card (see [Published artifacts](#published-artifacts)).
- **send_file** (`mcp__nerve__send_file`): an image file (PNG, JPEG, GIF, WebP, AVIF or SVG) shows in the chat, at most 320 px high, with its name and a download link below it. A click on the image opens it in the [image viewer](#image-viewer). Another file, or an image that does not load (for example, a file that was deleted later), shows as a download card. A call that sent nothing shows "Could not send `<name>`" and the reason, for example a file outside the workspace. The chat shows the image as it is when the agent sends it: `send_file` keeps a copy of an image of up to 20 MB that `GET /api/files/download` serves (none of a file that `files.exclude` hides) in the session's uploads (`<workspace>/.uploads/<session>/`, deleted with the session), its result ends with "The chat keeps copy `<id>`.", and the image comes from `GET /api/files/uploads/{id}`. All copies together keep at most 1 GiB: a new copy deletes the oldest copies over that, and their messages show the download card. A larger or hidden image, or a call whose result names no copy, comes from `GET /api/files/download`, the same as the download card. With the Preview tab on, a sent HTML file, image, Markdown file or CSV file has the **Preview** button next to its card.
- **EnterPlanMode** — A status line, "Entering plan mode…" while it runs and "Entered plan mode" when complete ("Plan mode declined" on an error), with no buttons: entering plan mode only restricts the agent, so no approval is involved (the Claude CLI switches the mode itself; if a CLI asks, the server allows it at once).
- **ExitPlanMode** — The decision card. The agent pauses mid-turn until the person decides. The card shows an autogenerated summary, not the plan itself: up to six short bullets that the server writes with `agent.title_model` when the pause starts (the `plan_summary` event), with "Summarizing…" until they arrive and the plan's first heading and two lines when no summary can be made; the full plan (the interaction's `tool_input.plan`, which the CLI fills with the plan file's text) is in the side panel, which **Read the plan** opens. **Approve** lets the agent go on (it starts on the plan in the same turn) and closes the plan tab. **Request changes…** opens a required "What should change?" field; **Send** refuses the plan with that text, which reaches the agent verbatim: it stays in plan mode, revises the plan and asks again with a new card. **Edit**, offered when the pause carries the plan text, opens the side panel with the plan as a text field ("Edit the plan"); there **Apply edited plan** (enabled once the text changed) approves the person's text instead (`answer_interaction` with `result: { plan }`): the CLI saves it to the plan file and tells the agent the plan was approved with the person's edits. **Cancel** drops the edits. A decided card keeps its outcome line and a **Read the plan** link that opens that plan read-only (the edited text, for an edited approval). In the onboarding conversation the card is titled "Setup proposal" with **Apply setup**, **Change something…** and "Edit the setup proposal". After an approval, while that turn still runs, the card reads "Approved — applying…" ("Approved with your edits — applying…"; "Applying the setup…" in the onboarding conversation), then "Approved" or "Approved with your edits"; a change request reads "Changes requested" with the first line of the feedback, and an error that is not the person's feedback (a timeout, a stopped session, a CLI validation error) reads "Closed" with its reason.

### Image viewer
A click on an image in the chat (one you attached, one that the agent sent with `send_file`, or one in a message's image block) or on the Files page's image preview opens it in the same near-full-screen viewer as a rendered diagram's **Expand**. A picture larger than the window opens fitted, a smaller one at 1:1. Wheel or pinch zooms around the pointer, dragging or the arrow keys pan, `+` `−` `0` (1:1) and the **Fit** and **1:1** buttons set the zoom, a double-click switches between fit and 1:1, and from 200% the pixels stay sharp instead of blurring. All images of the chat are one set, in the order of the page, and the toolbar shows the place in it, for example "2 / 5". The images of messages that **Show earlier messages** has not shown yet are not in the set. Left and Right show the previous and next image while the whole width of the picture is in the window; zoomed in wider, they move the picture, as Shift with an arrow key always does. `N` and `P`, or Page Down and Page Up, always step. With a mouse, arrow buttons over the picture show on hover and on keyboard focus. A touch screen has no arrow buttons: a sideways swipe of at least 50 px steps while the picture fits the width of the window, and a drag up or down moves the picture. Zoomed in, one finger moves the picture and two fingers zoom. The first image has no previous one and the last no next one. The toolbar opens the original in a tab or downloads it. Esc closes the viewer, and focus goes to the image in the chat that showed last. A Cmd-, Ctrl-, Shift- or middle-click still opens the image in a tab, where the server now shows a raster image instead of downloading it.

The viewer is `ImageViewerHost` (`web/src/components/ImageViewer/`), mounted once in `App`. It handles clicks on any `a[data-lightbox]` (`imageLinkProps` in `web/src/utils/imageLinks.ts` sets the attributes), so a new card gets the viewer by marking its link. The set is the links in the outermost `[data-lightbox-group]` (the chat's message list, the Files page), or else in the message (`[data-role]`).

### Images in Markdown
Markdown that the web UI renders (answers, tasks, plans, notifications, the messages of sources) shows an image only when its address is on Nerve's own origin, such as `/api/files/...`. Any other image shows as a small box with the image's alt text ("Image" without one) and its address as text, which the person can read and copy. The browser never asks for that address. The reason: the text is model output, or a message from outside, and a browser loads an image as soon as it is drawn, with no click. An address such as `https://host/p.gif?d=...` would so send what the agent put into it to that host, from the person's browser, past any rule on the agent's own network access. A protocol-relative address (`//host/x.png`) and the same host on another scheme or port are another origin. react-markdown removes an address with an unsafe protocol (`data:`, `javascript:`) first, so such an image shows its alt text only. In local mode an image on the own origin gets the session token in its address (`?token=`, as the other images of the chat), because the browser sends no `Authorization` header for an image. An address on another origin never gets the token. The implementation is `web/src/components/Chat/MarkdownImage.tsx`.

### Rendered code blocks
Three fenced-code languages render instead of printing: ```` ```mermaid ```` draws the diagram (every type mermaid offers — flowchart, sequence, state, class, ER, gantt, pie, gitGraph, xychart, mindmap, timeline, …), ```` ```vega-lite ```` (or ```` ```vega ````) draws the chart from the JSON spec, and ```` ```svg ```` shows the picture itself. Every other fence stays a syntax-highlighted code block. The system prompt's Session Context tells the agent which languages render (`web` sessions, and the `api` sessions the REST API creates, which this UI shows too) or that the channel shows text only (Telegram, Slack, cron), so it draws only where a drawing can be seen, and gives it drawing rules (top-to-bottom flowcharts for long chains, short labels, titled charts without a fixed width); a wakeup turn of a web session still counts as web.

A rendered block is a figure, not a code block: a bordered panel on the app's surface colour with no header, and a toolbar in its corner that appears on hover or keyboard focus (always shown, on its own row, on touch screens and over pictures too short to share the corner): **Fit / 1:1** when the picture is wider than the column, **Expand**, **SVG** and **PNG** downloads, and **Source** (`</>`), which shows the fence as a code block with a **Rendered** button to go back. Pictures are drawn at their natural size; one wider than the column is fitted while its smallest text stays at 11 px or more (the renderers report that size; 14 px is assumed when they don't), otherwise it is shown 1:1 with horizontal scrolling — a diagram shrunk below reading size is the failure this avoids. The choice is kept per block and re-evaluated when the column changes width; width-sized diagrams (gantt, xychart) are redrawn at the new width. A block whose text arrived complete shows the figure frame with a quiet placeholder — at the height it last drew, remembered across reloads — until the picture is ready; renders of a kind take turns, so a block waiting its turn never falls back to its source. **Expand** opens the picture in a near-full-screen viewer at 1:1: wheel or pinch to zoom around the pointer, drag or arrow keys to pan, `+` `−` `1:1` `Fit`, Esc to close. **PNG** is 2× over the theme's surface colour, so a dark-theme diagram stays readable as a file; **SVG** is a standalone document (`diagram.svg`, `chart.svg`, `image.svg`).

Mermaid diagrams use mermaid's `base` theme with every variable taken from the app's tokens (node fill and border, text, arrows, clusters, the categorical palette for slices, series and branches, tinted fills kept at WCAG AA against their text), Inter at 14 px, rounded nodes, no drop shadows. Vega charts get a config from the same tokens (palette as the category range, a quiet grid, no plotting box, Inter, themed tooltips), take the column's width unless the spec sets one, and re-lay out when it changes. Theme switches re-render both.

While a reply streams, a block renders once its text has stopped changing for a moment; a parse error during the stream shows the source without comment (the text may simply not be complete yet), a failure after it shows the source with the renderer's message, and the previous picture stays on screen until the next one has rendered. Rendered content loads nothing from the network — the source is model output, and model output can carry what a tool result put in front of the model: mermaid runs with `securityLevel: strict`, its diagrams cannot set `themeCSS`/`fontFamily`, label HTML is cleaned before rendering, and a source that would fetch (`img:` nodes, image URLs, external `url()`s) is refused and shown as source; Vega gets a loader that refuses every request, a spec with `url` data is rejected before it is compiled (inline `values` only), its `usermeta.embedOptions` are dropped, the action menu is off, and tooltips render fields as text (vega-tooltip would turn an `image` field into a remote `<img>`); SVG goes through DOMPurify's SVG profile with `<image>`, `<feImage>`, `<foreignObject>` and `<style>` elements removed (an inline SVG stylesheet is document-scoped and would style the page), `href`s restricted to `#fragment`s, `style` attributes dropped when they carry a `url()` (or a CSS escape that could spell one) or CSS positioning (`position`, `inset`, `z-index`, `transform`), and the longest side capped at 8192 px; the figure's canvas and each stage use `contain: layout paint`, so nothing a picture does with CSS can reach outside its block. Links inside a diagram open in a new tab without an opener, like links in the text around them. The renderers are their own chunks, fetched the first time a chat shows such a block. Blocks over 200,000 characters stay source. The implementation lives in `web/src/components/Chat/rich/`; the inbox's message renderer (`Sources/`) is a different component and does not render these.

### PR Cards
An assistant message that links to GitHub pull requests
(`https://github.com/<owner>/<repo>/pull/<number>`) shows one card for each
pull request below its content. The links come from the message text. Only when
the text has no such link, they come from each tool result that links to
exactly one pull request, for example the URL that `gh pr create` prints. A
tool result that lists more pull requests gives no cards. A message shows at
most 10 cards. A card shows the title (a link to GitHub), a state chip (Draft,
Open, Merged or Closed), `owner/repo#number` with the branches, the checks
("2 failed", "1 cancelled", "3 running", "12 passed"; a cancelled run that a newer run
of the same job replaced is not counted) and, while the pull request is open, the
review decision. The data comes
from `GET /api/github/pulls`, so the server needs a `gh` login. Without one,
the card shows `owner/repo#number` as the link and the reason
("No access to details", "GitHub CLI not available"). The cards of a message
read their data the first time they come into view (or within 200 px of it).
While a pull request is open with checks running, its card reads it again 60 s
after the last read, but only while the card is in view and the tab shows. The
card stops when the checks end or the pull request merges or closes. When the
request fails, the card shows "Could not load details" and reads again 60 s
later, also only while it is in view and the tab shows. A message that still
streams shows no cards.

### Modified Files Panel
GitHub PR-style diff viewer for files modified during a session. Accessible via the `[📁 N]` badge button in the chat header (appears when files have been modified).

- **File list view** — Cards for each modified file showing status badge (M/+/D), an icon for the kind of the file, filename, parent directory, and `+N -M` diff stats. Click to drill into the diff.
- **Diff detail view** — Unified diff with dual line-number gutters, colored backgrounds (green additions, red deletions), hunk headers (`@@`), and collapsed context between hunks. Powered by `difflib.unified_diff` on the backend — works without git.
- **Snapshot-based** — Original file content is captured via `PreToolUse` hook before the first modification in each session. Only first touch is stored (`INSERT OR IGNORE`). Subsequent edits accumulate in the diff.
- **Reload resilient** — Snapshots persist in SQLite (`session_file_snapshots` table). On page reload/session switch, `fetchModifiedFiles` re-fetches from the REST API.
- **Real-time badge** — `file_changed` WebSocket events increment the header badge count as the agent works.
- **Persistent tab** — The files tab in the side panel does not auto-close.

### Agents
Sub-agents and background tasks (shells, monitors, workflows) of the session; see [agents.md](agents.md) for statuses and stops.

- **Agent dock** — One line directly above the composer while the session has agents: counts (running, needing attention, done) and the latest activity. Click it, press `Cmd/Ctrl + Shift + E`, or `↓` in an empty composer to open the Agents panel.
- **Agents panel** — A side-panel tab grouped **Needs attention** (failed, interrupted, lost, a stop not confirmed, a question waiting) → **Running** (children nested under their parent; quiet agents get an amber chip) → **Done** → **Ended** (stopped, and failures you have seen). Each row shows status, name, type, activity, elapsed time, tokens and `~$` cost, with Open and Stop. The header has **Stop all…**, which lists what ends. Keyboard: `↑ ↓ Home End` move, `Enter` opens, `x x` stops, `Esc` returns to the composer.
- **Agent tabs** — One tab per opened agent (at most 8): the live transcript (rendered with the chat's own blocks), "Load earlier" for older items, and actions Stop, Copy result, Jump to spawn, Follow up… and Relaunch…. Shells and monitors show their output tail; workflows their tree; Codex sub-agents their transcript, and collab agents of an older Codex CLI only the prompt and result. Agent tabs never close on their own.
- **Reload and restarts** — The roster comes back with the session (agent records are stored); after a gateway restart, agents that were running show as interrupted, with Relaunch….
- **Sidebar** — A session whose agents still run between turns stays in the Running group with a violet "parked" dot ("N agents running"; the count shows when two or more run). A session with a nested session that runs (a session that it started, a workflow leg) is in the Running group too, also when it is collapsed. The list reads itself again on the `session_created` event.

### Side Panel
Generic tabbed panel for the Agents roster, agent transcripts, plans, workflows, modified files, the session's tasks and previews ([Preview](#preview)):

- **Tabbed interface** — Tab bar appears when multiple tabs exist. Each tab has its own labelled close button.
- **Plan actions** — While `ExitPlanMode` waits, the plan tab's footer offers the same decision as the chat card, with the same labels, feedback field and Edit: Approve resolves the interaction and closes the tab (from either surface); Request changes… denies it with the person's text and keeps the tab, so the revised plan updates in place. With no `ExitPlanMode` waiting and no turn running, the footer's Approve sends "Looks good — implement it." as a message and closes the tab; the onboarding conversation has no such fallback, because its setup proposal is decided once, on its pause.
- **Plan live updates** — Backend broadcasts `plan_update` WS events when Write/Edit targets a file in the CLI's plans directory (`~/.claude/plans/`, or `$CLAUDE_CONFIG_DIR/plans/`; also by a sub-agent), updating the panel content in real-time.
- **Plans open on demand** — In Claude sessions the plan tab no longer opens by itself, neither when the agent writes its plan file nor when `ExitPlanMode` waits: the decision card's summary is what the person sees first, and **Read the plan** or **Edit** on the card open the tab. Codex sessions, which have no decision card, still open the tab on a plan update.
- **Auto-close** — No side-panel tab closes on its own timer. Plan tabs close on approve; finished plan and old-history result tabs beyond the five newest are pruned (never the focused one).
- **Resizable** — Drag the left edge to resize (20%–65%). Width persists in localStorage.
- **Keyboard shortcut** — `Cmd/Ctrl + \` toggles panel visibility.
- **Animated** — Panel slides in/out with a 200ms width transition matching the sidebar animation.
- **Selection comments** — Select text in plan content to add/remove/improve/ask/note, same as in chat messages. The cards wait in the composer of the chat they were made in, as part of its unsent draft: another chat shows its own cards, and a reload keeps them.

### Preview
With [`artifacts.preview`](config.md#artifacts) on, the side panel has a
**Preview** tab. It shows the bundle of one workspace path, as a person would
see the page: in local mode and in external mode.

The bundle of a path (`nerve/artifacts/bundle.py`):

- a folder: all regular files below it, with its `index.html` as the entry
  (required);
- a file named `index.html`: its folder, as above;
- another `.html` file: that one file;
- an image (PNG, JPEG, GIF, WebP, AVIF, SVG): that one file;
- a Markdown file (`.md`) or a CSV file (`.csv`): a generated `index.html`
  that holds the text of the file as data, the page of the
  [artifact kit](artifact-kit.md) that draws it (a Markdown page or a table
  page), and the file itself as `source.md` or `data.csv`.

The entry page of a bundle that names a file of the kit
(`nerve-kit/deck.js` and the like, found as text in its first 1 MiB) gets
that file in the bundle, from the web build. A folder cannot have its own
`nerve-kit/` folder.

A symbolic link or a special file in the path or in the folder refuses the
bundle. Files and folders whose name starts with a dot are left out, and a
path through one is refused. The workspace root is never a bundle, and every
path stays inside the workspace. A file has at most 50 MiB, a folder at most
1000 files. The tab shows the reason of a refusal.

**Opening a preview.** The **Preview** button (a screen icon) is on an Edit
or Write call of a file that has a preview, next to a file that the agent
sent (`send_file`), and in the diff view of the Modified Files panel. On the
Files page it is in the toolbar of an open file that has a preview, and opens
the tab in the open chat. One tab for each path: a second open focuses it.

**In the chat.** Under the card of a file that the agent sent (`send_file`)
and that has a preview, the chat shows the preview itself, in the sandbox
frame of the tab. An image shows as an image, as before. A page (an HTML
file, a folder, the table of a CSV file, the page of a Markdown file) is 360
pixels high and works in place; the download button of a table or Markdown
page saves the file, as in the tab (a failed download is one line under the
frame). A page that says it is a deck shows its
first slide at 16 by 9 and takes no input: a click opens the Preview tab,
which has the slide controls and Present. The frame is made
when the card comes near the screen, and made again when a file event names
a file of the bundle; it does not poll. It takes one of the six frame places
of the chat that widgets also use (see [Widgets](widgets.md)): when frames
near the screen hold all six, the card shows **Load preview**. A card that
loses its frame place stops the reads of its build. When the
bundle cannot be shown (for example, a file outside the workspace, or a file
that is gone), one line under the card says why, with **Try again**. That
card holds no frame place, and it builds again only on **Try again**.

**The header.** The path, "Updated … ago" (the newest change of a file of
the bundle), **Reload the preview**, **Show the source** (`</>`, the text of
the entry file, or of the Markdown or CSV file; after a click in it, `Cmd/Ctrl + A`
selects only that text), **Present** (the frame fills the screen),
**Publish** (external mode with `artifacts.publish` only; see
[Published artifacts](#published-artifacts)) and the close button of the
panel. A page that says it is a deck gets slide controls
("3 / 12"). Present gives the keyboard to the slides: the arrow keys, Page
Up, Page Down, Space, Home and End move them. After a click in the page,
the keys go to the page. The footer says that the preview comes from the
agent.

The tab reads at most 4 files at the same time, each for the description
it just read (`fingerprint`). The file route never walks the bundle: it
serves a file only from a description that the gateway kept, and only
while the file on disk is the described file (same size, times, inode and
device). The gateway keeps at most 64 descriptions; one entry holds the
path, size, type, times, inode and device of each file of one bundle state.
One goes when it was not used for a minute (each file read uses it), or
when it is the one used least recently and a new one needs its place.
Otherwise the file route answers that the description is stale, and the
tab reads the description again and starts the build again, at most 3
times; for files that change all the time it says so and tries again at the
next poll. When more than 64 other bundle states are described between two
file reads of one build (many previews at the same time), that build starts
again.

Limits of one build: the files have at most 10 MiB, counted as the bytes
that arrived. The document that the tab makes of them has at most 4 times
that, in characters: each use of a file and of a stylesheet counts (a file
that the page uses many times counts each time), and the finished document
text is checked once more, since the serializer escapes characters such as
`&`. Each file is read once and each stylesheet is rewritten once; an
import that closes a cycle (of a stylesheet that imports, directly or not,
the one being rewritten) is left out, and a link of the page is always kept. A
build that takes longer than 30 seconds ends. Above a limit, the tab says
why; a state that was too large or too slow is built again when a file
changes, or with Reload, not at each poll. Present needs full screen: when
the browser does not allow it, the tab says so and the page is not told to
present.

**Live update.** The tab reads the description of the bundle again when a
`file_changed` event of the chat names a file of the bundle (for a folder:
any file below it), and each 2 seconds while the panel and the browser tab
are visible: a file that a shell command writes sends no event. The tab draws
the page again only when the fingerprint of the bundle changed (a file was
added, removed, written or replaced: the fingerprint has the size, the
modification and status change times, and the identity of each file). A check
that finds no change shows nothing: the header has a spinner only while the
tab makes the page again, after a change or with Reload. A deck goes back to
the slide it was on.

**How the page is made.** The tab reads the description of the bundle
(`GET /api/preview/bundle`), then the files that the entry page uses
(`GET /api/preview/file`), and makes one document of them in the browser.
The entry page is parsed with the browser's own parser (`DOMParser`), which
runs no script. Parsing and building load nothing: measured in Chromium for
each resource element and attribute, each kind of `<link>`, CSS `url()` and
`@import`, `<base>` and `<meta http-equiv=refresh>`. Each stylesheet,
script, image, font, and each address in CSS (`url()`, `@import`, the
strings of `image-set()`) that names a file of the bundle goes into the
document as a `data:` address, with the fragment of the address
(`icons.svg#mark`) when it has only letters, digits, `-`, `_`, `.` and `:`.
An address of an element of the page itself (`url(#clip)`, a gradient, clip
path, mask or filter) stays as it is. Another address (another host, a path from
the root of a host, a file that is not in the bundle) is removed where the
builder knows the construct. In every case it is never asked for: for any
other construct, the policy of the frame allows no request. `<base>`, `<meta http-equiv>`, and links that load
in the background (`prefetch`, `prerender`, `preconnect` and the like) are
removed. The files of one preview have at most 10 MiB together; above that
the tab says so and shows nothing. A bundle must use relative addresses for
its own files.

**Where it runs.** The document runs in the sandbox frame of
[widgets](widgets.md) and [MCP Apps](mcp-apps.md#security-model): the frame
of the sandbox document (`/mcp-app-sandbox.html`, with the policy that allows
no origin, since a preview declares none), and inside it a frame that may
only run scripts (`sandbox="allow-scripts"`: no `allow-same-origin`, no
forms, no popups, no navigation of the page around it). The document has no
origin: it reads no storage, no cookie and no DOM of the web UI. A policy
that allows no network goes first into its head (`connect-src 'none'`, no
host in any directive), on top of the policy of the sandbox document. The
frame takes the keyboard only after a click in it, and a frame that sends
messages without end is stopped, as for a widget.

In external mode a gateway in front of Nerve signs in each request to the
address with a session cookie. A request from the preview to Nerve's address
counts as one of another site (the frame has no origin), so a cookie with
`SameSite=Lax` or `Strict` does not go with it, and the policy lets the page
make no such request at all. The one load that passes every policy in
Chrome, a `<link rel="prerender">` that a script adds, is described in the
[limits of widgets](widgets.md#limits): it can reach any address with a GET,
and a GET to Nerve's address arrives signed in with the gateway's cookie.
Nerve's GET routes change nothing, and the page sees no answer. MCP App
views and widgets stay off in external mode; this switch does not turn them
on.

**Messages.** A page of the bundle can tell the tab what it is, with
`postMessage` to its parent: objects with `channel: "nerve-artifact"` and
`v: 1`. From the page: `{type: "ready", kind: "deck" | "table" | "markdown",
canPrint, slides?, slide?}` at load and as the answer to `hello`, and
`{type: "slide", slide, slides}` when the slide changes (slides count from
1), and `{type: "download"}` when the person clicks the download button of a
table or Markdown page. For `download` the tab saves the source file of the
bundle (`data.csv` of a CSV bundle, `source.md` of a Markdown bundle) under
the name of the workspace file. The kind of the bundle in its description
decides, never the kind that the page states: the tab does nothing for a
bundle of another kind or for a page that sent no `ready`. It counts only
the bundle that the document in the frame was built from, and only a
`ready` that came after the frame got that document: a newer description
does not count for the page that is still shown. A download that fails is
one line under the header ("The download failed: ..."); the page stays, and
the line goes when the frame gets the next document. Only the last download
of the page in the frame can show the line.
The frame cannot start a download itself. From the tab: `{type: "hello"}`, `{type: "slide", to: "next" | "prev" |
"first" | "last" | <number>}` and `{type: "present", on}`. The tab takes a
message only from its own frame, checks each value, and uses none as markup
or as an address. A page that sends no `ready` is a plain page. When a new
document goes to the frame, a message of the page before can still be on
its way: the tab (and the inline preview) asks the sandbox document a
question and takes no message until the answer, which comes after every
message of the page before. The sandbox document answers each question, in
order.

**Limits.** A page that loads files at run time (`fetch`, a module script
that imports another file, a link to another page of the bundle) does not
work in the preview: only what the entry page names goes into the document,
and the frame has no network. Text files are read as UTF-8. A Markdown page
shows the alt text of an image, not the image, and the address of a link as text. `window.print()`
and forms do nothing in the frame.

### Published artifacts
In external mode with [`artifacts.publish`](config.md#publishing-artifacts)
on, the agent can publish the bundle of a path to the platform with the tool
`publish_artifact`, and a person can do the same with the **Publish** button
of the Preview tab. The platform serves the artifact in its viewer, for the
members of the agent; a member can share one version with everyone in the
tenant there.

**The Publish button** opens a dialog with the path and a title (the name of
the folder or file to start with). **Publish** sends
`POST /api/artifacts/publish`, which runs the code of the tool for the person
who clicks: the person is the publisher. The dialog then shows the version
and the viewer address, with **Open** (a new tab). The next publish from the
same tab is a new version of the same artifact, at the same address. A
refusal shows its sentence, for example "Agents with restricted internet
access cannot publish artifacts.".

**Share a chat.** A person can share a whole chat, or one answer, as an
artifact. **Share chat** is in the chat header. **Share this answer** is in
the toolbar of an answer (not on a phone): it shares that answer and the
nearest user message before it. The agent cannot share a chat. The dialog shows a title, what goes
in, what is left out, and the names that people see. It warns when a text
looks like a token or a key. **Share** draws the diagrams and charts in the
browser as SVG pictures (light theme), then sends
`POST /api/sessions/{id}/shares` (see [api.md](api.md#chat-shares)). It
draws one picture at a time and shows "Drawing diagrams 3 of 12". If that
takes too long, **Share without the other pictures** makes the share at
once with the pictures drawn so far; the other diagrams show as code. The
dialog then shows the link, with **Copy link** and **Open**.

- In the share: the text of the messages, the names of the people who wrote
  them, the uploaded images and the images of `send_file`, and the diagrams
  and charts as pictures. Each tool call is one line with its name and state.
- Not in the share: the input and output of tools, thinking, widgets, the
  images inside the text of a message (their alt text shows), and files that
  are not images (their names show). A diagram that does not draw, or that
  is larger than 2 MiB, shows as code.

A share is a snapshot. After a share, the header shows "Shared · v1", a link
to the share in the viewer, and **Update share**. A shared answer shows the
same marker under it. **Update share** makes a new version at the same link.
The members see the new version at once. People in the tenant keep the
shared version until someone shares the new one in the viewer. When the
earlier share was unpublished or expired, the dialog says so, and the share
gets a new link.

**In the chat.** A `publish_artifact` call is never in a tool burst. Its card
reads the viewer address from the result text (the line
`Viewer address: <address>`):

- When the address has exactly the origin of
  [`artifacts.viewer_origin`](config.md#artifacts) (compared as origins, so
  `https://artifacts.example.test.other.test` is another origin), the card
  is the viewer in a frame, 560 px high, at the address with `embed=1` and
  `v=<version>`. The bar of the viewer (title, version, who can see it,
  Share, Open) is part of the viewer, not of the chat.
- In every other case (another origin, no `artifacts.viewer_origin`, local
  mode), a card with the title, the version and the address as text, which
  opens the address in a new tab.

A failed call shows "Could not publish `<title>`" and the reason.

The frame of the viewer has these attributes:

- `allow="fullscreen; clipboard-write"`: Present of the viewer, and Copy
  link.
- `sandbox="allow-scripts allow-same-origin allow-popups
  allow-popups-to-escape-sandbox allow-modals allow-forms"`: the viewer keeps
  its own origin, so its sign-in cookie and its requests to its own host
  work; it opens tabs (Open, a download, the sign-in of the console) that are
  not in a sandbox; the content page inside it can print. It cannot move
  the page of the chat: there is no `allow-top-navigation`.
- `referrerpolicy="no-referrer"` and `loading="lazy"`.

The chat does not listen to this frame. The viewer, and the content page
inside the viewer, can post messages to the page of the chat; no handler of
the chat takes them (each frame of the chat takes messages only from its own
window), so they are data of an unknown sender.

The sign-in of the viewer works in the frame only when the host of the chat
and the viewer host are on the same site, and the viewer lets the host of
the chat frame it (a setting of the platform). Nerve sends no policy that
limits frames (no `frame-src`); a gateway in front of Nerve must not send
one that refuses the viewer origin.

### Setup

`/setup` is two things, decided by `SetupPage`:

- **The claim form** (`steps/ClaimForm.tsx`) while `GET /api/auth/status`
  says `login: setup` in local mode: username, password with a strength meter,
  "Keep this installation passwordless" with its warning, display name, and
  the setup token in a password field. It is mounted outside the app shell
  (nobody is signed in yet). The token lives in component state only and is
  cleared on success; nothing about it reaches `localStorage`. A successful
  claim stores the session token, refreshes auth and the actor directory,
  loads the checklist and navigates to `/setup/mode` — not to chat.
- **The wizard** (`WizardShell`) for a signed-in person, in both
  authentication modes, at `/setup` (the Overview) and `/setup/:stepId`.

`App` mounts `SetupLanding` beside the banner once the app is live — behind a
front gateway, that is after the session check. The first read of the
checklist in a sign-in sends an instance that has never chosen a mode (the
Mode step still `pending`) to `/setup`, once; a deep link into the wizard is
left alone, and a partially set-up instance — Mode chosen, steps left — gets
the banner instead.

The wizard is a `PageHeader` ("Set up Nerve"), a progress rail
(`ProgressRail`: `<nav aria-label="Setup steps">` with an ordered list of the
person's own steps and Review, `aria-current="step"`, a status badge per step:
Done, To do, Skipped, After Mode, a lock on a read-only step) and the
current step. On desktop the rail is a 220 px column; on phones it lives in a
drawer opened from the header and a line under the header reads "Step 3 of 9 ·
Model". Every step is a `<form aria-label>` with an `<h1 tabIndex={-1}>` that
receives focus on navigation, so Enter in a field submits and screen readers
land on the heading. The footer is sticky inside the scroller (never fixed, so
it cannot collide with the bottom nav): Back · Skip for now (or Undo skip on a
skipped step) · Continue — which reads **Next** on a blocked or read-only
step and sends nothing — and, once a provider is configured, **Finish now**.
Back on a dirty form asks "Leave without saving?" inline (`role="alertdialog"`).

The **Overview** orients: "Signed in as alice" (in external mode: "Signed in
as Alice Example through your organisation's sign-in"), what the wizard does,
N of M steps done, the step list with badges and Change links, a notice when a
restart is pending, and Continue to the first pending step.

`stepPlace` in `navigation.ts` puts each step in one of three places, and every
list and walk of the steps uses it: the rail, the Overview list and its count,
the Review, Back/Continue and the phone's position line show only the
person's **own** steps. A done step that the server marks read-only (under
lockdown, or a step the operator provided on an instance that keeps no
credentials) is the **operator's**: the Overview lists it under "Your operator
has configured", with its title and summary and no Change link. The Mode step
and the Account (the claim) are never the operator's: the person chose them.
The Mode step is read-only once chosen, but it stays an own step. A step that
a lockdown or the policy closed and that is not done is **hidden**: the page
does not show it (also the Mode step, when a lockdown closed it before a mode
was chosen). A link to an operator's or a hidden step goes to the Overview.
The chat's empty state and the Ready screen's Telegram sync line do not link
to a step that is not one of the person's own. When no step is
left for the person (external mode under lockdown, before a mode is chosen),
the Overview and the Review say that there is nothing to set up on the page
and that the operator sets up the instance, in place of the count and the
list.

Step forms (`steps/*.tsx`) open on the server's values and are keyed by
`${viewer.id}:${step.etag}`, so another person's save — or a restart —
remounts them with fresh data, while a test result or a pairing poll (which
leave the persisted values alone) never wipes what you are typing. The server
is the source of truth: every save replaces the whole state with the
response; the client never computes a status. On a pending or skipped step
Continue always sends the step's decision (so accepting a prefilled time zone
is saved and recorded); on a done step it sends only what differs from the
server's detail. A `400` with a `field` lands under that input
(`aria-describedby`, `aria-invalid`); anything else is a `role="alert"` above
the footer; a `409` is shown as the server worded it, then the state is
reloaded. Secrets render through `SecretField`: "Configured · …ab12 — leave
blank to keep", with Replace and Remove (which sends `null`). Choice cards
are a `radiogroup`; test buttons report in a `role="status"` region.

Per-step behaviour worth knowing: Mode is read-only once chosen; the Model
step shows the "Claude Code login on this server" card only when
`GET /api/setup/provider/host-login` finds one, offers "Test connection", and
shows the model and effort picker (with one line of guidance each) once a
credential works; About you prefills the browser's time zone, shows quiet
hours as a switch above the two times (on with 22:00–07:00 when a personal
instance still has the defaults, off for a worker; off sends
`quiet_enabled: false`), and offers theme pills (client-side only); Channels
verifies a Telegram token with the test button,
shows the saved token's start error when the bot failed to boot, and embeds
the `PairingWidget` (t.me link, code, 2 s poll) when the bot is live, with a
manual user id fallback; Sources load `GET /api/setup/sources/preflight` and
warn when a toggle is on but its tool is missing; Automation renders
schedules in the chosen time zone and, for a worker, shows `task-planner` off
by default with a note that the onboarding conversation turns it on when the
worker should plan through the approval loop; a job that `jobs.yaml` replaces
shows that file's state, read-only, with a note; Agents default-checks what is
installed.

**Review** (`steps/ReviewStep.tsx`) lists the own steps as a checklist with Change links,
runs the server check-up (`GET /api/setup/environment`) with its hints — an
HTTPS warning when the page is served over plain HTTP from a non-loopback
address, a passwordless-on-LAN warning — shows what was written where from
`steps[].files`, and ends with one button: **Finish** (`POST
/api/setup/finish`, hot reload) or **Restart Nerve** when something needs a
restart, with the reasons listed. Under systemd (or an operator-declared
supervisor) the operator's command is shown before the click — it arrives as
`restart_command` in the setup state (and `command` from `/api/setup/environment`),
never parsed out of the message. Then `ReadyScreen`: "Nerve is ready" (a
worker: "Your worker is ready"), three summary lines, **Start the
conversation** into the onboarding conversation (or, after a restart is
needed first, a line that it opens after the restart; when onboarding is over,
**Say hello** with a suggested first message, or **Open chat** for a worker),
a pairing card when a live Telegram bot has nobody paired yet, and "Open the
setup page". The setup Overview shows `OnboardingPanel` while onboarding is
pending or waits: the way into the conversation (**Start the conversation**
once setup is complete) and **Skip onboarding** behind an inline
confirmation. `SetupBanner` shows the onboarding reminder first: on every
page except the onboarding chat, to every signed-in person, with **Continue**;
while the conversation runs and the agent waits for the person
(`onboarding.awaiting` in the setup state), "Your agent has a question for
you" with **Answer** (`question`) or "Your agent proposed a setup" with
**Review** (`plan`), both linking to the conversation;
when setup is complete and the conversation has not started, with **Start**,
which calls `POST /api/setup/finish` and opens the conversation; while a
worker sets itself up without a person, with **Open**, a link to that
session. Its close button hides it until the next page. While the onboarding
runs, it reads the setup state again on each page change and at the start and
the end of each turn of the session.

**RestartOverlay** covers the page while the daemon restarts and is never a
trap: "Restarting Nerve… (12 s)" with **Not now** after ten seconds; for an
`unsupported` restart, who must act and the command with Copy; after the time
box, "Nerve did not come back" with **Keep waiting** and Close. Escape maps to
the secondary action. The wait itself is owned by `setupStore`
(`waitForGeneration`): it polls `/health` once a second until `generation`
differs from the one the restart answered with, then clears the hosted
"unavailable" state, re-reads the auth descriptor and the viewer, and reloads
the checklist — closing the overlay does not stop it, so the banner and the
Review step update on their own when Nerve is back. 5xx and network errors
count as "still restarting". If `/health` is not reachable through a front
gateway (two 404 or non-JSON answers), the store reads `generation` from a raw
`GET /api/setup` instead. Neither probe goes through the normal request
helper, so no sign-in handling fires mid-restart.

**SetupBanner** is mounted next to the notification toast: "Finish setting up
Nerve — 3 steps left · Continue" (plus " · A restart is pending"), or "Restart
Nerve to apply your setup · Restart" linking to `/setup/review` when only the
restart is left. Bottom-left on desktop, top on phones. Hidden on `/setup`,
when setup is finished, while the state is unknown, during a restart, and
after Dismiss (remembered per viewer in `sessionStorage` for the tab session).
The **Setup** entry in the navigation appears as soon as the checklist has
been read, in both auth modes, and leaves the rail's list when setup is
finished. Then "Run setup again" in [Settings](#settings) opens `/setup`. On
a phone the entry stays in the **More** drawer. The
chat page's empty state reads "Connect a model to start a conversation" with a
link to `/setup/provider` while the server says no provider is configured.
When a lockdown closed the Model step, it reads "No model is connected" with
the step's reason from the server, and no link.

**External authentication.** `/setup` and `/setup/:stepId` are registered in
the hosted frontend too; only the claim form is local-only, and the switch
keys on the hosted store's `mode === 'external'`, never on `login`. In that
mode no password, passwordless or token control renders anywhere in the
wizard, About you takes the name from the gateway's sign-in and only sets what
Nerve writes in `USER.md`, the profile step never calls an account endpoint,
and the reconnect after a restart goes through the hosted adapter's own
session probe, so no login form can appear.

### Tour

A tour of the desktop layout for a person who is new to the agent: six stops
(Chat, Notifications, Tasks, Plans, Skills, Cron) and an end card. A phone has no
tour.

**The offer** (`TourOffer`) is a small card at the bottom left, in the place
of `SetupBanner`: "Take a one-minute tour?", with **Start** and **Skip
tutorial**. It shows when the onboarding is `done` or `skipped`, the person
has not seen the tour on this agent, and `SetupBanner` shows nothing. In the
onboarding chat it comes when the agent finishes. Start and Skip tutorial both
store that the person has seen the tour ([api.md](api.md#tour)), so nobody
gets the offer twice; without either, it comes back at the next visit. People
who used the agent before the tour existed count as people who have seen it.
"Take the tour again" in [Settings](#settings) starts it at any time.

**A stop** (`Tour`) opens its page, dims it except for what the stop is about,
and shows a card with **Back**, **Next** and **Skip tutorial**. The card is a
dialog, and the page takes no input (`AppShell` is inert). Escape closes the
tour and does not stop a running turn. After a skip, a message says for a few
seconds where to find the tour again. The tour also ends when the person
leaves the page with the browser's Back button, and when the window gets as
narrow as the phone layout.

The stops are one list, `components/Tour/stops.tsx`: the page, the text and
the elements to highlight. A page marks such an element with a `data-tour`
attribute. When a page does not have the element (an agent without plans), the
stop highlights the entry of the nav rail only.

**The end card**, "You can also just ask", has three example prompts. A click
puts the prompt in the message box of a new chat and sends nothing.

### Settings

`/settings/:section?`: the settings that people otherwise change in YAML.
The gear in the nav rail footer opens it (on a phone: Settings in the More
menu). A desktop shows the section list on the left and opens the first
section; a phone shows the list at `/settings` and one section at
`/settings/<id>`. "Run setup again" under the list opens `/setup`; while setup
is unfinished, Setup also stays in the rail. On a desktop, "Take the tour
again" starts the [tour](#tour).

Each control saves when it changes (a text field on Enter or when it loses
focus) through `PUT /api/settings/<section>` (see
[api.md](api.md#settings)), and the row shows the answer of the server. A
row says in small text where its changes are saved (`settings.yaml`, or
`config.yaml` on this machine when that file states the value). A field that
the environment or the control plane sets shows its reason and no control.
Under lockdown the section is read-only, with one line that says why.

**Appearance** (`AppearanceSection`), the first section: the theme of this
browser (System, Light or Dark). It saves in the browser, not through the API.

**Notifications** (`NotificationsSection`):

- **Where notifications go**: the Nerve panel (always on), This browser,
  Slack and Telegram. This browser (`ThisBrowserRow`) has the switch and the
  level of the [browser alerts](#browser-alerts), the switch of the
  [push notifications](#push-notifications) and the other devices of the
  person that get them. Slack and Telegram have a
  switch (`notifications.channels`),
  a destination (the Slack channel ID with the channel name, the Telegram
  chat ID) and "What to send": Everything or Questions and important
  (`notifications.levels`). A channel that is not connected links to the
  Channels step of Setup.
- On a hosted instance (`hosted` in the API, `slack.mode: hosted`), there is
  no Telegram row. The Slack row shows only while the control plane has a
  Slack app connected for the agent. It has the switch and "What to send",
  and in place of the destination one line: "Cards go to the notification
  channel that an admin sets in the control plane. With no channel set
  there, Slack gets none."
- **Send a test** sends one notification to each place that is on. Each row
  then shows "Test arrived" or "Test did not arrive". This browser shows it
  for push while push is on there: whether a push service took the test.
- **Quiet hours**: a switch and a start and end time (`quiet_start`,
  `quiet_end`), in the instance's time zone, which the row names. On fills in
  22:00 to 07:00; off empties both times. During them, notifications below `urgent` arrive without sound (see
  [config.md](config.md#quiet-hours)).
- **Silences** opens the silences manager (`/notifications?silences=1`).
- **Advanced**: when an unanswered question expires, and how often a
  snoozed question comes back.

**Experimental**: one switch for the experimental pages (`ui.experimental`, see
[config.md](config.md#web-ui)). It is for everybody who uses this agent. When
Nerve has no credential to write the summaries, the section says why.

The switch turns on a new chat page at the same address (`/chat`). A change
applies at once in the tab that makes it, and in another tab after a reload.
The new page has the same session list, messages, composer and side panel. Its
top bar is different:

- In the bar: the name of the chat, the review loop, a model that answers in
  place of the chat's own ("Sonnet 4.5 answers"), what the agent does now, the
  context meter, and the counts of files, tasks and agents. A count opens its
  list in the side panel, and a second click hides the panel.
- In the chat menu ("..."): share, fork, the Langfuse traces and the tracing
  switch, and the facts of the chat: who started it, model, effort, backend,
  review loop, Codex limit and the shared version.
- A bar narrower than 36rem has two rows, with the counts in the second one: on
  a phone, or next to an open side panel.

The code of these pages is in `web/src/experimental/`, in its own chunk that the
browser loads only while the switch is on. Only `App.tsx` imports from that
folder, and a test checks it. When the chunk does not load or the page fails,
the page area says so and links to this switch. The rest of the app stays.

### Browser alerts

A panel tab that is open but not in front can show a system alert for a new
notification. The choice is per browser, in localStorage
(`nerve-browser-alerts`), not on the server. It is made in Settings >
Notifications > This browser ("Alerts while a tab is open"), or with "Turn
on" in the offer on the first toast that waits for an answer ("Turn on · Not
now", shown until the person answers it). On the Notifications page, a line
above the list ("Browser alerts are on" or "off") opens the setting.

- **What alerts:** "Questions and important" (questions, approvals, `high`
  and `urgent`; the default) or "Everything". A silenced item never alerts.
- **One alert across tabs:** the tabs of a browser share a `BroadcastChannel`.
  A tab in front tells the others that the person sees the item; a tab in
  the background waits a moment, then shows the alert and tells the others.
  Before it shows the alert, a tab takes a Web Lock for the item and keeps it
  while the alert is open, so two tabs that wait the same time give one
  alert. The alert's tag is the notification id.
- **Click and close:** a click focuses the tab and opens `/notifications`.
  The alert closes when the item is answered or expires. Where the browser
  runs the panel's service worker, the worker shows the alert and handles
  the click (see [Push notifications](#push-notifications)).
- **Quiet hours:** an item that the server sends with `silent: true` gives an
  alert without sound.
- **Title and favicon:** on every panel tab, in front or not, the title
  starts with "!" while an answer from the person waits (a question in the
  turn, a pending question or approval from any session, or a review loop on
  a decision). The filters on the Notifications page do not change this.
  Otherwise it starts with "(N)", the number of pending notifications that
  the Notifications badge shows. The favicon gets a red dot for "!" and a blue dot
  for "(N)". A page that sets its own title gets the prefix again. The server
  sends no event for Dismiss All, so a tab that dismisses notifications tells
  the other tabs on the same `BroadcastChannel`, and they read the count
  again. This needs no permission and no setting.
- **Limits:** browsers show alerts only for HTTPS addresses (and
  `localhost`); on plain HTTP the row says "Needs HTTPS". A browser that
  blocks the site shows "Blocked", and a browser that has no Notification
  API, or that shows alerts only through a service worker and runs none for
  the panel, shows "Not supported". A tab must be open. The alert has no
  answer buttons.

### Push notifications

"Alerts when no tab is open", in Settings > Notifications > This browser,
turns on Web Push for the browser. The instance sends each item to
the push service of the browser, and the panel's service worker (`/sw.js`)
shows it as a system notification, also when no panel tab is open. The server
keeps one row for each browser (see [api.md](api.md#web-push)). Under "Your
other devices" the row lists the other browsers of the person, with the day
the person turned push on there and the last notification, and a button that
removes each one.

- **What arrives:** the items at the level of the row ("What to send"),
  which the browser sends with its subscription; `notifications.levels.webpush`
  applies too ([config.md](config.md#web-push)). The notification shows
  "<agent name>: <title>" and the first lines of the body, with the
  notification id as tag. During quiet hours a push below `urgent` makes no
  sound. A click focuses a panel tab, or opens one, at `/notifications`. The
  browsers of a disabled account get no push (see
  [Request identity](accounts.md#request-identity), and
  [External mode](accounts.md#external-mode) for a person who loses access
  at the gateway).
- **When it shows:** not while a panel tab has focus, because the tab shows
  the item; at all other times, also while a panel tab is open but not in
  front, because browsers require a notification for each push then. On
  WebKit (Safari, and a Home Screen app on iPhone and iPad), the worker also
  shows the push while a panel tab has focus, with `silent: true`, because
  WebKit removes the subscription after three pushes that show nothing. The
  worker also shows the browser alerts of the tabs, with the same tag, so an
  alert and a push for one item give one notification, and phone browsers
  that show alerts only through a service worker can show them.
- **Server side:** the instance signs each push with its VAPID key, made at
  first use and kept in `nerve.db` (`instance_secrets`), never in a
  configuration file. A backup without secrets has no key, so after a restore
  each browser must turn push on again. When a push service answers `404` or
  `410`, the browser dropped the subscription, and Nerve deletes it.
- **External mode:** the platform delivers Web Push, so the instance needs no
  VAPID key, no subscription routes and no access to a push service. The
  panel uses the gateway's routes below `/_nerve/push/` with the session
  cookie. The gateway keeps the browsers of each person and decides at send
  time who gets a push. It lists a browser by the SHA-256 digest of its
  endpoint, never by the endpoint, and the panel finds "this browser" by that
  digest. It does not report the last notification. Nerve hands each item
  over to the platform (see [api.md](api.md#web-push)). When the gateway
  offers no push for the agent, the row says that push notifications are
  not available.
- **Install:** the panel has a web app manifest (`/api/manifest.webmanifest`)
  with the agent's name and Nerve's app icon, so a browser can install it as an
  app. `apple-touch-icon.png` is the Home Screen icon on iPhone and iPad. Push
  notifications and browser alerts show the app icon, and Android shows a white
  N in the status bar. The worker
  has no fetch handler, so every page comes from the server.
- **Limits:** HTTPS only (and `localhost`). On iPhone and iPad, push works
  only after "Add to Home Screen" (iOS 16.4 or later), and a Safari tab says
  so. In local mode the instance must reach `fcm.googleapis.com` (Chrome and
  most Chromium browsers), `updates.push.services.mozilla.com` (Firefox),
  `*.push.apple.com` (Safari) and `*.notify.windows.com` (Edge). On Nerve
  Cloud each agent has its own address, so a device turns push on for each
  agent. With several people on one agent, each person with push on gets
  every notification. No answer buttons.

### Accounts

`/accounts` — the local accounts: username, display name, whether each is
enabled and whether it has a password. Add someone, rename, disable and
re-enable, and change your own password.

Every account can do all of that to every other account; there are no roles, so
adding a person gives them the power to disable you. Disabling is the only
destructive action here — there is no delete — and it asks before it acts, with
stronger wording for your own account, because the click that disables you is
also the click that signs you out and getting back in needs somebody else. The
only thing the server refuses outright is disabling the last enabled account. Two more refusals apply until the
first account has both a password and a username, which is what has to be true
before a second account can exist — the page shows the reason rather than
guessing at it.

A standalone instance with no password opens `/accounts` directly so its owner
can name and secure the first account.

### When a session expires

The app stays mounted and asks for the password over the top, so nothing you had
typed is lost. It unlocks **the account whose app is on screen** and no other:
the username is shown rather than asked for, because everything underneath —
unsent drafts, what has been read, the loaded session list — belongs to that
person, and a form that took any username would let somebody else unlock a
colleague's tab and inherit it. Using a different account goes through "log
out", which is what discards all of that first.

### Attribution

Messages and sessions store stable actor ids, never names. The UI resolves their
current names from `GET /api/actors`: Nerve is always labelled, while a human is
labelled only when their actor id differs from the signed-in viewer. The viewer
is the `actor` from `GET /api/auth/me`, not the account. Thus Alice
does not see repeated labels on her own history, but Bob sees Alice throughout
an Alice-only transcript and sidebar. The same rule applies to the open-session
header; on phones it keeps the name visible and hides only the "Started by"
verb visually.

Null ids in legacy or unidentified-human history render no attribution element.
Names are held only in memory. Equal rendered names get collision-safe id
suffixes in visible text. A person without a display name is labelled by their
username; `Unnamed account` appears only when they have neither. The system
principal uses `Nerve` and a bot glyph.

Optimistic and live messages carry actor ids so labels are correct before a
reload. The actor directory coalesces concurrent reads and performs one
follow-up for ids arriving while a read is in flight. Account mutations force a
refresh, so same-tab renames update immediately without rewriting messages;
renames in another tab converge on reload. Request generations prevent a stale
lookup from repopulating the map after logout or overwriting a newer refresh.

The agent gets the name of the person with each message, see
[Who wrote a message](accounts.md#who-wrote-a-message).

### Diagnostics Panel
System status dashboard (`/diagnostics`) with:
- **System** — Hostname, platform, memory (RSS), disk usage
- **Usage & Cost** — 7-day totals, daily cost, and cost breakdowns by model, by source, and by cron job (with runs and average cost per run)
- **Sources** — Per-source sync status: cursor, last run, records fetched/processed, errors
- **Tasks / FTS Index** — Active/done counts, FTS indexed vs total, in-sync status indicator (green ✓ / red ✗)
- **Memory service** — memU's status, item counts and operations; with `memory.backend: loom`, Loom's: the gateway it is reached through, the org and namespace, where the namespace came from, the last error and when it was checked, and a link to Loom's dashboard when `memory.loom.dashboard_url` is set
- **Recent Cron Logs** — Job ID, status, timestamps, errors

### Cron Page
`/cron` opens on the sheet of the first job: the **Active** switch, **Run
now**, the schedule in words (`cronstrue` for crontab expressions), the next
run with its forecast, the latest run and the 7-day success count (for a
workflow job, the number of starts). **History**
lists the runs with ✓, ✗ or −, the duration and a link to the run's session,
and hides the source runs that found nothing new until you select **Show runs
with no new items**. See [The Cron page](cron.md#the-cron-page).

### Reload Resilience
- Server buffers streaming events per session
- On reconnect/tab switch, buffered events are replayed to reconstruct streaming state
- Every bind (and every socket reconnect, which re-binds the active session) sends `session_status` with the agent snapshot; open agent tabs resubscribe and fetch what they missed
- REST `/api/sessions/{id}/status` fallback for session running state
- **Ordered blocks** — Assistant messages store an ordered `blocks` JSON column in the DB, preserving the exact interleaving of thinking/text/tool_call blocks from streaming. On page reload, `hydrateMessage` uses this column directly instead of reconstructing from separate fields. Pre-migration messages fall back to the old thinking→tools→text ordering.

## Development

```bash
cd web

# Install dependencies
npm install

# Dev server (proxies to backend on :8900)
npm run dev

# Production build (the web UI and the artifact kit)
npm run build
```

The dev server proxies `/api` and `/ws` to `localhost:8900`.

### Snapshot tests

`web/e2e/snapshots.spec.ts` screenshots a few pages at desktop and phone size
and compares them with the PNGs committed in `web/e2e/snapshots.spec.ts-snapshots/`.
The pages are served by a throwaway passwordless Nerve that
`scripts/ui_snapshot_server.py` seeds with synthetic data and fixed timestamps.
The browser clock, timezone and locale are pinned, so the pixels do not change
between runs.

The tests run in the official Playwright image, so the result is the same on
every machine, including Apple Silicon. Docker is required:

```bash
web/e2e/snapshots.sh                      # compare, as the `UI snapshots` CI job does
web/e2e/snapshots.sh --update-snapshots   # rewrite the baselines after a UI change
```

Commit the rewritten PNGs with the change. GitHub shows each one as a
before/after image diff in the pull request. When the CI job fails, its
`ui-snapshots-report` artifact holds the expected, actual and diff images.

## Build & Deploy

```bash
# Build production bundle (the web UI, then the artifact kit)
cd web && npm run build

# Output goes to web/dist/, the kit to web/dist/nerve-kit/
# FastAPI serves this directory automatically
```

`npm run build` ends with `node scripts/build-kit.mjs`, the second build:
the files of the [artifact kit](artifact-kit.md) with fixed names
(`web/src/kit/files.json`). Each script is one classic script that imports
nothing. The build fails when a kit file names an address of the network or
has a call that loads from it.

## State Management

Uses Zustand for lightweight state management:
- `authStore` — Login/logout, token management
- `setupStore` — The setup checklist exactly as the server last sent it
  (`state`), one mutation in flight at a time (`busy`), field errors, the
  restart wait (`waitForGeneration`, `retryWait`, `dismissRestartOverlay`),
  cached preflights (models, host login, sources, agents, environment) and
  the banner dismissal. Loaded once per app session in both auth modes;
  silent on an older backend without the endpoint. Selectors:
  `setupIsUnfinished`, `stepsLeft`, `providerConfigured`, `stepById`
- `actorStore` — The actor id → display name map behind attribution labels. In
  memory only; same-tab account mutations refresh it, while cross-tab renames
  converge on reload
- `chatStore` — Sessions, messages, streaming state, agent status, side panel state (tabs, visibility, width), pending interactions (mid-turn user input), sidebar collapsed state, text selection quotes (per session, with the drafts), modified files tracking. WebSocket message handling is dispatched to domain-specific handler modules under `handlers/`, with stateless helpers under `helpers/`.
- `agentStore` — The active session's agent roster (records keyed by id, newest `rev` wins), summary and capabilities, the turn queue, the steered messages that the agent has not read yet and pending sends, open agent transcripts (live items by `seq`, gaps refetched), the stop escalation and dialogs, and the seen set. Hydrated from `session_status` and `GET /api/sessions/{id}/agents`, kept current by `agent_update`, `agent_event` and `queue_update`.
- `taskStore` — Task list, search, filters, detail view with content editing
- `skillsStore` — Skills list with usage stats, detail view with SKILL.md editor, create/update/delete/toggle, filesystem sync
  - The Skills page has two sections. **This agent's skills** holds the
    workspace skills: a person can create, change, delete and turn them on or
    off. **Provided** holds the read-only skills, in one group for each
    source: first **From the platform**, then the two groups of the library
    of the MCP gateway in external mode, **From your organization** (the
    `@org/<slug>` skills) and **From the Nerve skills library** (the
    `@nerve/<slug>` skills), then the other sources by name. A provided skill has a switch to turn it on or off, except a skill
    that the organization requires (below), and no edit or delete control.
    When a provided skill is required, the text under **Provided** says that
    such a skill stays on. The page hides **Provided** when no source
    provides a skill.
  - The groups come from the `source` field of `GET /api/skills` and, for a
    library skill, the scope of its id (`providedGroup`), with the headings
    in `PROVIDED_SOURCES` (`web/src/pages/skillSources.ts`). A source that is
    not in it gets the heading "From <source>".
  - A provided skill has a badge with its group (**Platform** for a platform
    skill, **Your organization** for an `@org` library skill, **Published by
    Nerve** for an `@nerve` library skill). Its detail view is read only,
    without Save or Delete. The library browser has the badge **Your
    organization** on each `@org` result and in its detail.
  - **Suspended**, above the two sections, lists each library skill that the
    organization suspended (`library.suspended` of `GET /api/skills`): its
    name, its id and the reason of the organization as plain text, with no
    switch and no detail view. The page hides it when no skill is
    suspended. The first-use text "No skills yet" shows only when the agent
    has no skill and no suspended skill.
  - A skill with `locked` (a library skill that the organization made
    required) has a switch that is disabled, on the card and on the detail
    view, the text "Required by ‹tenant name›", and a link to the
    console page of `managed_by` (only an `http` or `https` URL). Another
    library skill has no note on its card and on its detail view. A person
    removes an install in the library browser, not on the Skills page. A
    library skill whose files Nerve could not get (`failed`)
    has the badge of its group and the badge **Failed**, no switch and no detail view; a required one
    still says "Required by ‹tenant name›" with the console link.
  - A library skill whose pin is in effect has the badge **Pinned**, and
    "Version X is available" when the library has a newer version. A pin
    that is not in effect says why: "Pin not in effect: the library
    withdrew version X" or "...: ‹tenant name› requires this skill". A
    failed pinned skill has **Update to X** and **Follow updates** on its
    card.
  - The detail view of a library skill has the panel **Library version**
    (`LibraryReleasePanel`; not on a locked instance, and for a required
    skill only while it has a pin). It says whether the skill follows
    updates or is pinned, with **Pin this version**, **Follow updates**,
    **Show changes** and **Update to X** for a newer version, **Update pin
    to X** for a withdrawn pinned version, and **Make own copy**. **Show
    changes** opens a dialog with the name and the description of both
    versions as plain text and a `DiffView` of each changed file. **Make own
    copy** opens a dialog that says what the copy is and that the library
    skill goes off; after the copy the page opens the new skill. When the
    library has another current release, the page shows the message and
    loads the skill again.
  - **Browse library** (shown when `library.offered` of `GET /api/skills` is
    true) opens `/library` (`LibraryBrowserPage`). It has a search
    field (the search runs 300 ms after the last key press), a tag filter
    with the count of results of each tag (at most 5 tags), the results with
    their tags, release and "Used by N agents", and pages of 50. A result
    shows how it is on the agent ("Required", "Installed by default",
    "Installed from the console", "Added") or has **Add** (disabled on a
    locked instance, with the reason); an install from the console or from
    this agent has **Remove** (except on a locked instance; the on or off
    choice of the skill stays), and a required or default skill has no
    **Remove**. The page shows
    the results of the current query only: while a new search runs, and
    after a failed one, no earlier result is shown. The name of a
    result opens a dialog with the files of the item in a read-only viewer,
    and **Add** or **Remove**. Each error shows the `detail.message` of
    Nerve.
