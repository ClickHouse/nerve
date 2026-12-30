"""Who has seen the tour of the web panel (``tour_seen``, migration v084)."""

from __future__ import annotations

from datetime import datetime, timezone


class TourStore:
    """Mixin for the people who started or skipped the tour."""

    async def has_seen_tour(self, actor_id: str) -> bool:
        async with self.db.execute(
            "SELECT 1 FROM tour_seen WHERE actor_id = ?", (actor_id,),
        ) as cursor:
            return await cursor.fetchone() is not None

    async def mark_tour_seen(self, actor_id: str) -> None:
        """Record that the person has seen the tour. The first time stays."""
        await self._write(
            "INSERT INTO tour_seen (actor_id, seen_at) VALUES (?, ?) "
            "ON CONFLICT(actor_id) DO NOTHING",
            (actor_id, datetime.now(timezone.utc).isoformat()),
        )
