"""JSON Schemas for every registered tool — module-level constants.

Hoisting these out of decorator arguments has two benefits:
  1. They aren't reallocated on every import / module reload.
  2. Adapters can introspect them without instantiating handlers.

Schemas use the explicit JSON Schema form (``{"type": "object", ...}``) so
the Claude Agent SDK passes them through unchanged. The shorthand form
(bare ``{field: {type: ...}}``) is converted to the explicit form by
:func:`nerve.agent.tools.claude_sdk_adapter._shim_schema` at registration
time — see that function for the historical rationale.
"""

from __future__ import annotations


# ----- Task tools -----

TASK_SEARCH_SCHEMA = {
    "type": "object",
    "properties": {
        "query": {
            "type": "string",
            "description": "Search keyword(s), partial words, or task ID/slug to match against title, content, tags, and task ID",
        },
        "status": {
            "type": "string",
            "description": "Filter: 'all' (include done), specific status, or empty (open tasks only)",
            "default": "",
        },
        "tag": {
            "type": "string",
            "description": "Filter by tag name (exact match)",
            "default": "",
        },
    },
    "required": ["query"],
}

_PARENT = "ID of the task that this one is a sub-task of. There is one level of sub-tasks."
_WAITS_FOR = (
    "What the task waits for (comma-separated): IDs of tasks, and URLs of GitHub pull "
    "requests. A wait is over when the task is done or the pull request is merged."
)

TASK_CREATE_SCHEMA = {
    "type": "object",
    "properties": {
        "title": {"type": "string", "description": "Task title"},
        "content": {"type": "string", "description": "Task details and context"},
        "source": {
            "type": "string",
            "description": "Where this task came from (telegram, github, gmail, manual)",
            "default": "manual",
        },
        "source_url": {
            "type": "string",
            "description": "URL to the source (PR, email, etc.)",
            "default": "",
        },
        "deadline": {
            "type": "string",
            "description": "Deadline in YYYY-MM-DD format",
            "default": "",
        },
        "status": {
            "type": "string",
            "description": "Initial status. Must be one of the configured task statuses (see task_status_list). Defaults to 'pending' when omitted.",
            "default": "",
        },
        "tags": {
            "type": "string",
            "description": "Comma-separated tags (e.g. 'urgent,backend,bug')",
            "default": "",
        },
        "confirm_duplicate": {
            "type": "boolean",
            "description": "Create even though a task with the same source_url or a nearly identical title exists (the refusal lists them)",
            "default": False,
        },
        "parent": {"type": "string", "description": _PARENT, "default": ""},
        "waits_for": {"type": "string", "description": _WAITS_FOR, "default": ""},
    },
    "required": ["title", "content"],
}

TASK_LIST_SCHEMA = {
    "type": "object",
    "properties": {
        "status": {
            "type": "string",
            "description": "Filter by a configured status name (see task_status_list), 'open'/'' for all non-done, or 'all' for everything. Default (empty) = all non-done.",
            "default": "",
        },
        "tag": {
            "type": "string",
            "description": "Filter by tag name (exact match)",
            "default": "",
        },
        "limit": {
            "type": "number",
            "description": "Max results (default 100)",
            "default": 100,
        },
    },
    "required": [],
}

# Presence, not truthiness, like deadline/tags below: no "default".
_EXPECT_REVISION = {
    "type": "integer",
    "description": "Optional fence: apply only if the task's current revision equals this "
                   "value (from task_read). On a mismatch neither the task row nor its file "
                   "is written and the conflict is reported; re-read and retry. Omit for "
                   "last-write-wins.",
}

TASK_UPDATE_SCHEMA = {
    "type": "object",
    "properties": {
        "task_id": {"type": "string", "description": "Task ID"},
        "status": {
            "type": "string",
            "description": "New status. Must be one of the configured task statuses (see task_status_list). Invalid values are rejected with the list of valid options.",
            "default": "",
        },
        "note": {
            "type": "string",
            "description": "Update note to append to the task file",
            "default": "",
        },
        # No "default" on deadline/tags: these two use presence rather than
        # truthiness, so an omitted key and an empty string mean different
        # things. Declaring a default invites callers to send "" as a no-op.
        "deadline": {
            "type": "string",
            "description": "New deadline in YYYY-MM-DD format. Send an empty string to remove the deadline; omit the field entirely to leave it unchanged.",
        },
        "tags": {
            "type": "string",
            "description": "Replace tags (comma-separated). Use '+tag' to add, '-tag' to remove, or 'tag1,tag2' to set. Send an empty string to remove all tags; omit the field entirely to leave them unchanged.",
        },
        "title": {
            "type": "string",
            "description": "New task title. Updates the H1 heading in the markdown file and the SQLite index.",
            "default": "",
        },
        "pull_requests": {
            "type": "string",
            "description": "Correct the GitHub pull requests of the task (comma-separated). '+url': the task ends with this one. '-url': it is only related. Nerve finds the ones in your notes itself, so this is rarely needed.",
        },
        "parent": {
            "type": "string",
            "description": f"{_PARENT} Send an empty string to remove it.",
        },
        "waits_for": {
            "type": "string",
            "description": f"{_WAITS_FOR} Use '+x' to add, '-x' to remove, or 'x,y' to set. Send an empty string to remove all.",
        },
        "expect_revision": _EXPECT_REVISION,
    },
    "required": ["task_id"],
}

TASK_READ_SCHEMA = {
    "type": "object",
    "properties": {
        "task_id": {"type": "string", "description": "Task ID"},
    },
    "required": ["task_id"],
}

TASK_WRITE_SCHEMA = {
    "type": "object",
    "properties": {
        "task_id": {"type": "string", "description": "Task ID"},
        "content": {
            "type": "string",
            "description": "Full markdown content to write to the task file",
        },
    },
    "required": ["task_id", "content"],
}

TASK_DONE_SCHEMA = {
    "type": "object",
    "properties": {
        "task_id": {"type": "string", "description": "Task ID"},
        "note": {
            "type": "string",
            "description": "Completion note",
            "default": "",
        },
        "expect_revision": _EXPECT_REVISION,
    },
    "required": ["task_id"],
}

TASK_COMMENT_SCHEMA = {
    "type": "object",
    "properties": {
        "task_id": {"type": "string", "description": "Task ID"},
        "body": {
            "type": "string",
            "description": "Comment text, in markdown. At most 10000 characters.",
        },
    },
    "required": ["task_id", "body"],
}

TASK_STATUS_LIST_SCHEMA = {
    "type": "object",
    "properties": {},
    "required": [],
}

TASK_STATUS_CREATE_SCHEMA = {
    "type": "object",
    "properties": {
        "name": {
            "type": "string",
            "description": "Status identifier — lowercase letters, digits, and underscores (e.g. 'blocked', 'in_review').",
        },
        "label": {
            "type": "string",
            "description": "Human-readable label shown in the UI (e.g. 'In Review'). Defaults to a title-cased version of name.",
            "default": "",
        },
        "color": {
            "type": "string",
            "description": "Hex color like '#3b82f6'. A random color is chosen if omitted.",
            "default": "",
        },
        "description": {
            "type": "string",
            "description": "Optional explanation of what this status means.",
            "default": "",
        },
    },
    "required": ["name"],
}

# ----- Memory tools -----

MEMORY_RECALL_SCHEMA = {
    "type": "object",
    "properties": {
        "query": {"type": "string", "description": "What to search for in memory"},
        "limit": {"type": "number", "description": "Max memory items to return", "default": 10},
        "category_limit": {
            "type": "number",
            "description": "Max related-topic breadcrumbs (categories) to return",
            "default": 5,
        },
    },
    "required": ["query"],
}

MEMORY_EXPAND_CATEGORY_SCHEMA = {
    "type": "object",
    "properties": {
        "category_id": {
            "type": "string",
            "description": "Category id from a recall breadcrumb. The 'cat:' prefix is accepted and stripped.",
        },
        "query": {
            "type": "string",
            "description": "Optional keyword to filter the category's items by their text.",
            "default": "",
        },
        "limit": {
            "type": "number",
            "description": "Max items to return (most recent first). Default 20.",
            "default": 20,
        },
    },
    "required": ["category_id"],
}

SESSION_CONTEXT_SCHEMA = {
    "type": "object",
    "properties": {
        "topic": {
            "type": "string",
            "description": (
                "Short description of what you're about to work on. "
                "Used to bias the memU recall query so the priors you "
                "get back are actually relevant to the task."
            ),
        },
        "include_skills": {
            "type": "boolean",
            "description": "Include a summary of currently active skills.",
            "default": True,
        },
        "memory_limit": {
            "type": "number",
            "description": "Max number of recalled memories to return.",
            "default": 15,
        },
    },
    "required": ["topic"],
}

CONVERSATION_HISTORY_SCHEMA = {
    "type": "object",
    "properties": {
        "date": {"type": "string", "description": "Date in YYYY-MM-DD format"},
        "end_date": {
            "type": "string",
            "description": "Optional end date for range (YYYY-MM-DD)",
            "default": "",
        },
        "limit": {"type": "number", "description": "Max results", "default": 30},
    },
    "required": ["date"],
}

MEMORY_RECORDS_BY_DATE_SCHEMA = {
    "type": "object",
    "properties": {
        "date": {
            "type": "string",
            "description": "Date in YYYY-MM-DD format. Returns records created/updated on this date.",
        },
        "end_date": {
            "type": "string",
            "description": "Optional end date for range (YYYY-MM-DD). Defaults to same as date.",
            "default": "",
        },
        "limit": {"type": "number", "description": "Max results (default 100)", "default": 100},
        "updated": {
            "type": "boolean",
            "description": "If true, also include records updated (not just created) in the date range. Default: false.",
            "default": False,
        },
    },
    "required": ["date"],
}

MEMORIZE_SCHEMA = {
    "type": "object",
    "properties": {
        "content": {
            "type": "string",
            "description": "The fact or information to remember",
        },
        "memory_type": {
            "type": "string",
            "description": "profile (stable personal facts), event (specific occurrences with a date), knowledge (objective factual info), behavior (recurring patterns/routines). Default: knowledge",
            "default": "knowledge",
        },
    },
    "required": ["content"],
}

MEMORY_UPDATE_SCHEMA = {
    "type": "object",
    "properties": {
        "memory_id": {
            "type": "string",
            "description": "ID of the memory item to update",
        },
        "content": {
            "type": "string",
            "description": "New content for the memory",
            "default": "",
        },
        "memory_type": {
            "type": "string",
            "description": "profile (stable personal facts), event (specific occurrences with a date), knowledge (objective factual info), behavior (recurring patterns/routines)",
            "default": "",
        },
        "categories": {
            "type": "string",
            "description": "Comma-separated category names to reassign to (e.g. 'work,personal')",
            "default": "",
        },
    },
    "required": ["memory_id"],
}

MEMORY_DELETE_SCHEMA = {
    "type": "object",
    "properties": {
        "memory_id": {
            "type": "string",
            "description": "ID of the memory item to delete",
        },
    },
    "required": ["memory_id"],
}

CATEGORY_UPDATE_SCHEMA = {
    "type": "object",
    "properties": {
        "category_id": {
            "type": "string",
            "description": "ID of the category (without 'cat:' prefix)",
        },
        "summary": {
            "type": "string",
            "description": "New summary text for the category",
            "default": "",
        },
        "description": {
            "type": "string",
            "description": "New description for the category",
            "default": "",
        },
    },
    "required": ["category_id"],
}

# ----- Source / sync tools -----

SYNC_STATUS_SCHEMA = {
    "type": "object",
    "properties": {
        "source": {
            "type": "string",
            "description": "Specific source to check, or 'all'",
            "default": "all",
        },
    },
    "required": [],
}

LIST_SOURCES_SCHEMA = {
    "type": "object",
    "properties": {
        "consumer": {
            "type": "string",
            "description": "Show unread counts for this consumer name",
            "default": "",
        },
    },
    "required": [],
}

POLL_SOURCE_SCHEMA = {
    "type": "object",
    "properties": {
        "source": {
            "type": "string",
            "description": "Source name (e.g., 'github', 'gmail:user@example.com')",
        },
        "consumer": {
            "type": "string",
            "description": "Consumer name for persistent cursor (e.g., 'inbox')",
        },
        "limit": {
            "type": "number",
            "description": "Max messages to return",
            "default": 50,
        },
    },
    "required": ["source", "consumer"],
}

POLL_ALL_SOURCES_SCHEMA = {
    "type": "object",
    "properties": {
        "consumer": {
            "type": "string",
            "description": "Consumer name for persistent cursor (e.g., 'inbox')",
        },
        "limit": {
            "type": "number",
            "description": "Max messages per source",
            "default": 50,
        },
    },
    "required": ["consumer"],
}

READ_SOURCE_SCHEMA = {
    "type": "object",
    "properties": {
        "source": {
            "type": "string",
            "description": "Source name (e.g., 'github', 'gmail:user@example.com')",
        },
        "limit": {
            "type": "number",
            "description": "Max messages to return",
            "default": 20,
        },
        "before_seq": {
            "type": "number",
            "description": "Return messages before this seq (paginate backwards)",
            "default": 0,
        },
        "after_seq": {
            "type": "number",
            "description": "Return messages after this seq (paginate forwards)",
            "default": 0,
        },
    },
    "required": ["source"],
}

# ----- Plan tools -----

#: The plan summary, the text that the plan page shows under the title. The
#: handlers clip a longer one. The schema has no ``maxLength``: the MCP
#: endpoint checks arguments against it, and a long summary must not refuse
#: the whole plan.
PLAN_SUMMARY_MAX_CHARS = 400

PLAN_SUMMARY_PROPERTY = {
    "type": "string",
    "description": (
        f"Optional, recommended. At most {PLAN_SUMMARY_MAX_CHARS} characters, "
        "up to 3 short plain-text lines for the reviewer: "
        "what the plan changes, where (repositories, number of PRs), and what it "
        "will need from the user later. Shown under the plan title. Without it, "
        "the page shows the first lines of the plan."
    ),
    "default": "",
}

PLAN_PROPOSE_SCHEMA = {
    "type": "object",
    "properties": {
        "task_id": {"type": "string", "description": "The task ID to propose a plan for"},
        "content": {"type": "string", "description": "The plan content in markdown format"},
        "plan_type": {
            "type": "string",
            "description": "Plan type: 'generic' (default), 'skill-create', 'skill-update'. Auto-detected from task source if omitted.",
            "default": "",
        },
        "summary": PLAN_SUMMARY_PROPERTY,
    },
    "required": ["task_id", "content"],
}

PLAN_UPDATE_SCHEMA = {
    "type": "object",
    "properties": {
        "plan_id": {"type": "string", "description": "The pending plan ID to update"},
        "content": {"type": "string", "description": "The full revised plan content in markdown"},
        "feedback": {
            "type": "string",
            "description": (
                "Optional. What you changed compared with the version that this one "
                "replaces. Stored on the new version, where the reviewer sees it as "
                "'What changed'."
            ),
            "default": "",
        },
        "summary": PLAN_SUMMARY_PROPERTY,
    },
    "required": ["plan_id", "content"],
}

# The plan statuses that plan_list filters by. No tool writes ``approved``,
# but the web API can set it.
PLAN_STATUSES = (
    "pending", "implementing", "done", "failed", "declined", "superseded",
    "closed", "approved",
)
# plan_list's filter for every plan.
PLAN_LIST_ALL = "all"

PLAN_LIST_SCHEMA = {
    "type": "object",
    "properties": {
        "status": {
            "type": "string",
            "enum": ["", PLAN_LIST_ALL, *PLAN_STATUSES],
            "description": (
                "Filter by status: 'pending', 'implementing', 'done', 'failed', "
                "'declined', 'superseded', 'closed' (closed with its task, undecided) "
                "or 'approved'; 'all' for every plan; empty (default) for pending "
                "and implementing plans"
            ),
            "default": "",
        },
    },
    "required": [],
}

PLAN_READ_SCHEMA = {
    "type": "object",
    "properties": {
        "plan_id": {
            "type": "string",
            "description": "The plan ID to read (e.g. plan-abc12345)",
        },
    },
    "required": ["plan_id"],
}

PLAN_APPROVE_SCHEMA = {
    "type": "object",
    "properties": {
        "plan_id": {
            "type": "string",
            "description": "The plan ID to approve (e.g. plan-abc12345)",
        },
        "implement_here": {
            "type": "boolean",
            "description": (
                "Set true when the user approved the plan in this conversation and "
                "this session does the work. The plan is recorded as approved and "
                "linked to this session, and no new session starts. A task in "
                "plan_review goes to in_progress; any other task status does not "
                "change. It also takes a plan that was closed with its task, when "
                "the task is done. Default false: start a new implementation session."
            ),
        },
    },
    "required": ["plan_id"],
}

PLAN_DECLINE_SCHEMA = {
    "type": "object",
    "properties": {
        "plan_id": {"type": "string", "description": "The plan ID to decline"},
        "feedback": {
            "type": "string",
            "description": "Optional reason for declining",
            "default": "",
        },
    },
    "required": ["plan_id"],
}

PLAN_REVISE_SCHEMA = {
    "type": "object",
    "properties": {
        "plan_id": {
            "type": "string",
            "description": "The plan ID to request revision for",
        },
        "feedback": {
            "type": "string",
            "description": "What should be changed in the plan",
        },
    },
    "required": ["plan_id", "feedback"],
}

# ----- Skill tools -----

SKILL_LIST_SCHEMA = {
    "type": "object",
    "properties": {},
    "required": [],
}

SKILL_GET_SCHEMA = {
    "type": "object",
    "properties": {
        "name": {"type": "string", "description": "Skill ID, as in the skill list: a name such as `deploy`, or `@scope/name`"},
    },
    "required": ["name"],
}

SKILL_READ_REFERENCE_SCHEMA = {
    "type": "object",
    "properties": {
        "name": {"type": "string", "description": "Skill ID, as in the skill list: a name such as `deploy`, or `@scope/name`"},
        "path": {
            "type": "string",
            "description": (
                "The path of a file of the skill, relative to the skill folder, as skill_get lists "
                "it (for example references/guide.md or assets/logo.png). A path relative to "
                "references/ works too"
            ),
        },
    },
    "required": ["name", "path"],
}

SKILL_RUN_SCRIPT_SCHEMA = {
    "type": "object",
    "properties": {
        "name": {"type": "string", "description": "Skill ID, as in the skill list: a name such as `deploy`, or `@scope/name`"},
        "path": {
            "type": "string",
            "description": "Relative path within the skill's scripts/ directory",
        },
        "args": {
            "type": "string",
            "description": "Arguments to pass to the script",
            "default": "",
        },
    },
    "required": ["name", "path"],
}

SKILL_CREATE_SCHEMA = {
    "type": "object",
    "properties": {
        "name": {
            "type": "string",
            "description": "Human-readable skill name (e.g. 'code-review', 'deploy-app')",
        },
        "description": {
            "type": "string",
            "description": (
                "When to use the skill, in at most 500 characters: it is all that an agent sees "
                "before it loads the skill. Start with \"Use when\" or \"Use before\" and name the "
                "tasks, then say what the skill gives. Example: 'Use before you deploy the app, "
                "push to staging, or release a new version. Gives the checks, the commands and "
                "the rollback.'"
            ),
        },
        "content": {
            "type": "string",
            "description": "Markdown instructions for the skill body. Write in imperative form. Include steps, commands, gotchas, and examples.",
            "default": "",
        },
    },
    "required": ["name", "description"],
}

SKILL_UPDATE_SCHEMA = {
    "type": "object",
    "properties": {
        "name": {"type": "string", "description": "Skill ID (directory name) to update"},
        "content": {
            "type": "string",
            "description": "Full SKILL.md content (frontmatter + body)",
        },
    },
    "required": ["name", "content"],
}

# ----- Notification tools -----

ONBOARDING_DONE_SCHEMA = {"type": "object", "properties": {}, "required": []}


# What the widgets of the calling session's chat saved. No argument: a tool
# call cannot name another chat.
WIDGET_STATE_SCHEMA = {"type": "object", "properties": {}, "required": []}


NOTIFY_SCHEMA = {
    "type": "object",
    "properties": {
        "title": {
            "type": "string",
            "description": "Optional short heading. Omit or leave empty for regular notifications.",
            "default": "",
        },
        "body": {
            "type": "string",
            "description": "Notification body with details (markdown supported)",
        },
        "priority": {
            "type": "string",
            "description": "Priority level: 'low', 'normal', 'high', 'urgent'. Default: 'normal'",
            "default": "normal",
        },
        "force": {
            "type": "boolean",
            "description": (
                "Re-send a notification that was previously silenced. "
                "Set true ONLY when you believe a silence rule matched this "
                "notification incorrectly and it genuinely needs to reach the "
                "user. Bypasses silence matching and delivers normally."
            ),
            "default": False,
        },
    },
    "required": ["body"],
}

ASK_USER_SCHEMA = {
    "type": "object",
    "properties": {
        "title": {"type": "string", "description": "The question to ask"},
        "body": {
            "type": "string",
            "description": "Additional context for the question (markdown supported)",
            "default": "",
        },
        "options": {
            # A string stays valid for callers that send a JSON array as
            # text or a comma-separated list; the handler parses both.
            "anyOf": [
                {"type": "array", "items": {"type": "string"}},
                {"type": "string"},
            ],
            "description": (
                "Answer options, one button each. Send an array of strings, "
                'for example ["Yes, all of these", "No"]. End the option you '
                'recommend with "(recommended)" to show it first. Optional: '
                "the person can always type their own answer."
            ),
            "default": [],
        },
        "wait": {
            "type": "string",
            "description": "If 'true', block agent execution until user answers. Default: 'false' (async).",
            "default": "false",
        },
        "priority": {
            "type": "string",
            "description": "Priority: 'low', 'normal', 'high', 'urgent'. Default: 'normal'",
            "default": "normal",
        },
    },
    "required": ["title"],
}

# ----- Form tool (ask_form) -----
#
# The handler (``handlers/forms.py``) checks what the schema cannot say
# (unique ids and option labels, options only on choice and multi, a default
# that fits its question) with the same limits.

#: Question kinds. ``choice``, ``text`` and ``url`` answer one string; the
#: others answer a list of strings.
FORM_KINDS = ("choice", "multi", "text", "list", "repos", "url")
FORM_SINGLE_KINDS = frozenset({"choice", "text", "url"})
FORM_OPTION_KINDS = frozenset({"choice", "multi"})
FORM_MAX_QUESTIONS = 6
FORM_LABEL_MAX = 40
#: The intro, the text the card shows above the questions.
FORM_INTRO_MAX = 1500
FORM_MIN_OPTIONS = 2
FORM_MAX_OPTIONS = 8
#: A question's id: a slug, the key of its answer. Taken verbatim, never
#: rewritten: a call with an id that does not match is invalid.
FORM_ID_PATTERN = r"^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$"

ASK_FORM_SCHEMA = {
    "type": "object",
    "properties": {
        "title": {
            "type": "string",
            "description": "Optional heading shown above the questions.",
            "default": "",
        },
        "intro": {
            "type": "string",
            "maxLength": FORM_INTRO_MAX,
            "description": (
                "What the person reads before the questions, as Markdown: what you "
                "understood, what you intend to do and why you ask. The card shows it "
                "above the questions. The person does not see your thinking, so write "
                "the explanation here."
            ),
            "default": "",
        },
        "questions": {
            "type": "array",
            "minItems": 1,
            "maxItems": FORM_MAX_QUESTIONS,
            "description": (
                "One to six questions, shown together in one form; mix kinds as "
                "the answers need."
            ),
            "items": {
                "type": "object",
                "properties": {
                    "id": {
                        "type": "string",
                        "pattern": FORM_ID_PATTERN,
                        "description": (
                            "Slug, unique in the call: the key of this question's "
                            "answer (e.g. 'repos')."
                        ),
                    },
                    "kind": {
                        "type": "string",
                        "enum": list(FORM_KINDS),
                        "description": (
                            "choice: one of the options; multi: any of the options; "
                            "text: free text; list: several free-text items (channels, "
                            "topics); repos: GitHub repositories as owner/name; url: an "
                            "http(s) link."
                        ),
                    },
                    "label": {
                        "type": "string",
                        "maxLength": FORM_LABEL_MAX,
                        "description": (
                            "Short header chip, at most 40 characters (e.g. "
                            "'Repositories'); it names the answer in the result."
                        ),
                    },
                    "question": {
                        "type": "string",
                        "description": "The question sentence.",
                    },
                    "help": {
                        "type": "string",
                        "description": (
                            "Why you ask, in one clause; shown muted under the question."
                        ),
                    },
                    "placeholder": {
                        "type": "string",
                        "description": "Hint shown in an empty input.",
                    },
                    "required": {
                        "type": "boolean",
                        "description": (
                            "Default true. An optional question left empty comes back "
                            "under skipped."
                        ),
                    },
                    "options": {
                        "type": "array",
                        "minItems": FORM_MIN_OPTIONS,
                        "maxItems": FORM_MAX_OPTIONS,
                        "description": (
                            "choice and multi only: two to eight options, the "
                            "recommended one first with its label ending in "
                            "'(recommended)'."
                        ),
                        "items": {
                            "type": "object",
                            "properties": {
                                "label": {
                                    "type": "string",
                                    "description": "The option; the answer when chosen.",
                                },
                                "description": {
                                    "type": "string",
                                    "description": "What choosing it leads to.",
                                },
                            },
                            "required": ["label"],
                        },
                    },
                    "allow_other": {
                        "type": "boolean",
                        "description": (
                            "choice and multi only. Default true: an Other… field lets "
                            "the person type an answer that is not an option."
                        ),
                    },
                    "default": {
                        "anyOf": [
                            {"type": "string"},
                            {"type": "array", "items": {"type": "string"}},
                        ],
                        "description": (
                            "Prefilled answer: a string for choice, text and url; a list "
                            "of strings for multi, list and repos."
                        ),
                    },
                },
                "required": ["id", "kind", "label", "question"],
            },
        },
    },
    "required": ["questions"],
}

PROPOSE_ACTION_SCHEMA = {
    "type": "object",
    "properties": {
        "target_kind": {
            "type": "string",
            "description": (
                "Dispatcher key the user's answer routes through. "
                "Currently supported: 'mechanical-action'."
            ),
        },
        "target_id": {
            "type": "string",
            "description": (
                "Dispatcher-specific identifier the chosen decision acts "
                "on (e.g. a queued mechanical-action proposal id like "
                "'20260519T143906Z-d2e62e')."
            ),
        },
        "title": {
            "type": "string",
            "description": "Short headline shown on the notification card.",
        },
        "body": {
            "type": "string",
            "description": (
                "Markdown body with the justification and any details "
                "the user needs to decide."
            ),
            "default": "",
        },
        "options": {
            "type": "string",
            "description": (
                "JSON array of {label, value} dicts overriding the "
                "dispatcher's default options. Leave empty for the "
                "canonical Approve / Decline / Snooze 24h triplet."
            ),
            "default": "",
        },
        "priority": {
            "type": "string",
            "description": "'low', 'normal', 'high', 'urgent'. Default: 'high'.",
            "default": "high",
        },
        "expires_at": {
            "type": "string",
            "description": (
                "ISO-8601 UTC timestamp the row expires at. Omit to use "
                "the configured default expiry window."
            ),
            "default": "",
        },
    },
    "required": ["target_kind", "target_id", "title"],
}

NOTIFICATION_SILENCE_SCHEMA = {
    "type": "object",
    "properties": {
        "op": {
            "type": "string",
            "description": (
                "Operation: 'add' (create a rule), 'list' (show active "
                "rules with hit/override counts), or 'remove' (delete by id)."
            ),
        },
        "pattern": {
            "type": "string",
            "description": (
                "For op=add (required): case-insensitive regex matched "
                "against the notification's title + body. A matching "
                "'notify' is suppressed (persisted, not delivered)."
            ),
            "default": "",
        },
        "reason": {
            "type": "string",
            "description": (
                "For op=add (strongly encouraged): why this alert class is "
                "benign. Surfaced to the agent on every match and override."
            ),
            "default": "",
        },
        "ttl_hours": {
            "type": "number",
            "description": (
                "For op=add: hours until the rule auto-expires. "
                "0 (default) = permanent."
            ),
            "default": 0,
        },
        "example": {
            "type": "string",
            "description": (
                "For op=add (optional): sample notification text; the tool "
                "test-matches the pattern against it and echoes the result."
            ),
            "default": "",
        },
        "silence_id": {
            "type": "string",
            "description": "For op=remove (required): the silence id (sil-xxxx) to delete.",
            "default": "",
        },
    },
    "required": ["op"],
}

REACT_SCHEMA = {
    "type": "object",
    "properties": {
        "emoji": {
            "type": "string",
            "description": "Emoji to react with (e.g., '👍', '❤', '🔥', '😂')",
        },
    },
    "required": ["emoji"],
}

# No argument: the call itself is the mark, for the turn that runs in the
# session of the call.
NO_REPLY_SCHEMA = {"type": "object", "properties": {}, "required": []}

SEND_STICKER_SCHEMA = {
    "type": "object",
    "properties": {
        "sticker": {
            "type": "string",
            "description": "Telegram sticker file_id: the id of a file sticker note.",
        },
    },
    "required": ["sticker"],
}

SEND_FILE_SCHEMA = {
    "type": "object",
    "properties": {
        "file_path": {
            "type": "string",
            "description": "Absolute path to the file to send to the user",
        },
    },
    "required": ["file_path"],
}

PUBLISH_ARTIFACT_SCHEMA = {
    "type": "object",
    "properties": {
        "path": {
            "type": "string",
            "description": (
                "The workspace path to publish: a folder with an index.html, an index.html, "
                "another .html file, a Markdown (.md) or CSV (.csv) file, or an image"
            ),
        },
        "title": {
            "type": "string",
            "description": "The title that people see in the viewer, at most 200 characters",
        },
        "artifact_id": {
            "type": "string",
            "description": (
                "Optional. The artifact ID of an earlier result of this tool: the publish "
                "becomes a new version of that artifact, at the same address"
            ),
        },
    },
    "required": ["path", "title"],
}

LIBRARY_SEARCH_SCHEMA = {
    "type": "object",
    "properties": {
        "q": {
            "type": "string",
            "description": (
                "Optional. The search words: a skill matches when each word starts a word of its "
                "name, its slug, its description or a tag. At most 8 words and 128 bytes"
            ),
        },
        "tags": {
            "type": "array",
            "items": {"type": "string"},
            "maxItems": 5,
            "description": "Optional. Only skills that have every one of these tags, at most 5",
        },
        "page": {
            "type": "integer",
            "minimum": 1,
            "maximum": 1000,
            "description": "Optional. The page of the results, 50 on each page (default 1)",
        },
    },
    "required": [],
}

LIBRARY_PROPOSE_CHANGE_SCHEMA = {
    "type": "object",
    "properties": {
        "folder": {
            "type": "string",
            "description": (
                "The folder of the candidate, relative to the workspace, for example "
                "library-proposals/<slug>: SKILL.md, .md and .svg files, and .png, .jpg, .jpeg, .gif "
                "and .webp images, at most 5 names deep. A folder "
                "under skills/ is accepted too"
            ),
        },
        "item": {
            "type": "string",
            "description": (
                "The skill of the organization to change, @org/<slug>, or the @org/<slug> of a "
                "new skill"
            ),
        },
        "rationale": {
            "type": "string",
            "description": "Why the organization should take this change, 1 to 4000 bytes",
        },
        "inputs": {
            "type": "array",
            "items": {"type": "string"},
            "description": (
                "Optional. A short description of each request that led to the change, in your "
                "words. Do not copy what people wrote, and put no secret, credential, customer "
                "detail or personal data in it: people of the organization read it. At most 20, "
                "each 1 to 500 bytes"
            ),
        },
    },
    "required": ["folder", "item", "rationale"],
}

LIBRARY_PROPOSALS_SCHEMA = {
    "type": "object",
    "properties": {
        "limit": {
            "type": "integer",
            "minimum": 1,
            "maximum": 50,
            "description": "The most proposals to list, the newest first (default 20)",
        },
    },
    "required": [],
}

#: The most skills on one install card of ``library_offer_install``.
LIBRARY_OFFER_MAX_ITEMS = 5
#: The longest reason of ``library_offer_install``, in characters.
LIBRARY_OFFER_REASON_MAX = 300

LIBRARY_OFFER_INSTALL_SCHEMA = {
    "type": "object",
    "properties": {
        "items": {
            "type": "array",
            "items": {"type": "string"},
            "minItems": 1,
            "maxItems": LIBRARY_OFFER_MAX_ITEMS,
            "description": (
                "The IDs of the skills to offer, as library_search gives them (@org/<slug> or "
                f"@nerve/<slug>), 1 to {LIBRARY_OFFER_MAX_ITEMS}"
            ),
        },
        "reason": {
            "type": "string",
            "description": (
                "One short sentence for the person: why these skills fit their work. At most "
                f"{LIBRARY_OFFER_REASON_MAX} characters"
            ),
        },
        "wait": {
            "type": "boolean",
            "description": (
                "Optional. Leave it out: the call waits in the web chat, and does not wait in a "
                "scheduled turn. false: send the offer as a notification and go on, when your work "
                "does not need the skill now. true: show the card and wait, also in a scheduled turn "
                "of a web chat"
            ),
        },
    },
    "required": ["items", "reason"],
}

SEND_CHANNEL_MESSAGE_SCHEMA = {
    "type": "object",
    "properties": {
        "channel": {
            "type": "string",
            "description": (
                "Transport to send through, e.g. 'slack'. This is not the "
                "conversation — that is 'target'."
            ),
        },
        "target": {
            "type": "string",
            "description": (
                "Conversation to post to, in that transport's own addressing. "
                "Slack: a conversation id such as 'C0123ABCD', or "
                "'C0123ABCD:1700000000.000100' to reply inside a thread. "
                "Where list_channel_conversations is offered, also a channel "
                "name such as '#deploys', or '#deploys:1700000000.000100'; a "
                "name that matches no channel or more than one is refused. "
                "There, Slack also takes the link of a message, such as "
                "'https://example.slack.com/archives/C0123ABCD/p1700000000000100', "
                "and posts in the thread of that message. "
                "A successful send names the target of its own thread. "
                "Hosted Slack also returns the ID of each post."
            ),
        },
        "text": {
            "type": "string",
            "description": "Message body, in Markdown.",
        },
        "also_to_channel": {
            "type": "boolean",
            "default": False,
            "description": (
                "Slack only, and only with a target that names a thread: also show "
                "the reply in the channel, as 'Also send to #channel' does for a "
                "person. Everyone in the channel then sees it, so use it for a "
                "result that the channel should see, not for every reply. Of a "
                "message that is posted in several parts, only the first part is "
                "shown in the channel."
            ),
        },
    },
    "required": ["channel", "target", "text"],
}

LIST_CHANNEL_CONVERSATIONS_SCHEMA = {
    "type": "object",
    "properties": {
        "channel": {
            "type": "string",
            "description": "Transport whose channels to list, e.g. 'slack'.",
        },
    },
    "required": ["channel"],
}

#: The messages that ``read_channel_messages`` reads without a limit, and at most.
READ_MESSAGES_DEFAULT = 50
READ_MESSAGES_MAX = 100

READ_CHANNEL_MESSAGES_SCHEMA = {
    "type": "object",
    "properties": {
        "channel": {
            "type": "string",
            "description": (
                "Transport to read through, e.g. 'slack'. This is not the "
                "conversation — that is 'target'."
            ),
        },
        "target": {
            "type": "string",
            "description": (
                "Conversation or thread to read, in the addressing of "
                "send_channel_message. Slack: a conversation id such as "
                "'C0123ABCD' for the messages of the conversation, or "
                "'C0123ABCD:1700000000.000100' for the messages of a thread; "
                "where list_channel_conversations is offered, also '#deploys' "
                "or '#deploys:1700000000.000100'. Slack also takes the link of "
                "a message, such as "
                "'https://example.slack.com/archives/C0123ABCD/p1700000000000100', "
                "and reads the thread of that message."
            ),
        },
        "limit": {
            "type": "integer",
            "minimum": 1,
            "maximum": READ_MESSAGES_MAX,
            "default": READ_MESSAGES_DEFAULT,
            "description": f"The most messages to read, 1 to {READ_MESSAGES_MAX}",
        },
        "cursor": {
            "type": "string",
            "default": "",
            "description": (
                "The cursor that the result of an earlier call gave, to read the "
                "next page of the same target"
            ),
        },
    },
    "required": ["channel", "target"],
}

READ_CHANNEL_FILE_SCHEMA = {
    "type": "object",
    "properties": {
        "channel": {"type": "string", "description": "Transport used by read_channel_messages, e.g. 'slack'."},
        "target": {"type": "string", "description": "The conversation or thread target from read_channel_messages."},
        "message_id": {"type": "string", "description": "ID of the message that lists the file."},
        "file_id": {"type": "string", "description": "ID after 'File' in that message's file listing."},
    },
    "required": ["channel", "target", "message_id", "file_id"],
}

DELETE_CHANNEL_MESSAGE_SCHEMA = {
    "type": "object",
    "properties": {
        "channel": {
            "type": "string",
            "description": "Transport that posted the message. Use 'slack'.",
        },
        "target": {
            "type": "string",
            "description": (
                "Conversation containing the message. Use its ID or #name, optionally "
                "followed by :<thread>, or a link to a Slack message in the conversation."
            ),
        },
        "message_id": {
            "type": "string",
            "description": "ID of the exact post to delete, including the fractional part, e.g. '1700000001.000200'.",
        },
    },
    "required": ["channel", "target", "message_id"],
}

# ----- MCP admin tools -----

NERVE_API_SCHEMA = {
    "type": "object",
    "properties": {
        "endpoint": {
            "type": "string",
            "description": "API endpoint path, e.g. 'sessions', 'mcp-servers/nerve', 'plans?status=pending'",
        },
    },
    "required": ["endpoint"],
}

MCP_RELOAD_SCHEMA = {
    "type": "object",
    "properties": {},
    "required": [],
}

# ----- Config self-modification -----

PROPOSE_CONFIG_CHANGE_SCHEMA = {
    "type": "object",
    "properties": {
        "title": {
            "type": "string",
            "description": "PR title — a concise summary of the config change.",
        },
        "body": {
            "type": "string",
            "description": "PR description: what changed and why (Markdown).",
            "default": "",
        },
        "changes": {
            "type": "array",
            "description": (
                "Files to write in the PR, each the FULL new file content. Paths "
                "are relative to the workspace root (e.g. 'config/cron/jobs.yaml', "
                "'skills/my-skill/SKILL.md') and must be reviewed configuration: "
                "anything under 'config/' or 'skills/', or a workspace-root "
                "instruction file (SOUL.md, IDENTITY.md, USER.md, AGENTS.md, "
                "TOOLS.md). Runtime state (MEMORY.md, TASK.md, memory/) and the "
                "rest of the repository are refused, as is any executable file "
                "other than a cron gate plugin at 'config/cron/gates/<name>.py'. "
                "A single refused path rejects the whole proposal — nothing is "
                "dropped silently."
            ),
            "items": {
                "type": "object",
                "properties": {
                    "path": {
                        "type": "string",
                        "description": (
                            "Path relative to the workspace root, inside "
                            "'config/', 'skills/', or a root instruction file."
                        ),
                    },
                    "content": {"type": "string", "description": "Full new content of the file."},
                },
                "required": ["path", "content"],
            },
            "minItems": 1,
        },
    },
    "required": ["title", "changes"],
}
