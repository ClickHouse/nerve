"""V77: the proposals of the agent to the skills library of its organization.

The tool ``library_propose_change`` (``nerve/skills/library_proposals.py``)
keeps each proposal that the library took, with the session that made it,
in the table ``library_proposals`` this migration adds:

- ``id``: the proposal id of the library, a canonical lower-case UUID.
- ``session_id``: the session that made the proposal. The decision goes
  into the transcript of this session only. The row goes with the session:
  ``delete_session`` removes it, and the foreign key's cascade is the second
  line of defence.
- ``item``: the ``@org/<slug>`` id of the proposal.
- ``base_version``: the version that the candidate changes, ``NULL`` for a
  new item.
- ``review_url``: the console page of the proposal.
- ``created_at``: the time of the proposal (ISO 8601, UTC).
- ``decision``, ``decision_version``, ``decision_comment``, ``decided_at``:
  the decision of the library document, as Nerve put it into the
  transcript. ``NULL`` until then.
- ``delivered_at``: the time when the decision message went into the
  transcript, ``NULL`` until then. It is set with the decision, in the
  transaction that adds the message.
- ``seen_at``: the time when a turn of the session gave the decision to the
  model as context, ``NULL`` until then.

The checks keep a row consistent: a known decision state, the decision, its
comment, its time and the delivery time all present or all absent, a version
for an approval only, a comment that is not empty for a rejection and for a
request for changes, and no ``seen_at`` before a delivery.

``CREATE ... IF NOT EXISTS`` makes a second run do nothing.
"""

from __future__ import annotations

import logging

import aiosqlite

logger = logging.getLogger(__name__)

SQL = """
CREATE TABLE IF NOT EXISTS library_proposals (
    id               TEXT NOT NULL PRIMARY KEY,
    session_id       TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    item             TEXT NOT NULL,
    base_version     TEXT,
    review_url       TEXT NOT NULL,
    created_at       TEXT NOT NULL,
    decision         TEXT CHECK (
        decision IN ('approved', 'rejected', 'changes_requested', 'drafted')
    ),
    decision_version TEXT,
    decision_comment TEXT,
    decided_at       TEXT,
    delivered_at     TEXT,
    seen_at          TEXT,
    CHECK ((decision IS NULL) = (delivered_at IS NULL)),
    CHECK ((decision IS NULL) = (decided_at IS NULL)),
    CHECK ((decision IS NULL) = (decision_comment IS NULL)),
    CHECK ((COALESCE(decision, '') = 'approved') = (decision_version IS NOT NULL)),
    CHECK (decision NOT IN ('rejected', 'changes_requested') OR length(decision_comment) > 0),
    CHECK (seen_at IS NULL OR delivered_at IS NOT NULL)
);
CREATE INDEX IF NOT EXISTS idx_library_proposals_session ON library_proposals(session_id);
"""


async def up(db: aiosqlite.Connection) -> None:
    await db.executescript(SQL)
    logger.info("v077: library_proposals ready")
