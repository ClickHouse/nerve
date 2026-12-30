"""V76: index dated reads of releases for rolling library usage reports."""

import aiosqlite


async def up(db: aiosqlite.Connection) -> None:
    await db.execute("""CREATE INDEX IF NOT EXISTS idx_skill_usage_release_time
        ON skill_usage(source, created_at, skill_id, digest, version)
        WHERE action = 'get' AND digest IS NOT NULL AND version IS NOT NULL""")
