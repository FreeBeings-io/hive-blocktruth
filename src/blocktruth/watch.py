"""Watch sets: stateful comment-tree following for `follow` matchers.

A matcher with follow=true seeds a per-app set of (author, permlink) keys.
During ingest, comment ops are additionally matched against the set:

- own identity watched   -> an edit of tracked content (catches metadata-
                            removal edits a stateless filter never sees)
- parent identity watched -> a reply: matched AND added to the set, so the
                             tree self-extends one hop per op
- delete_comment ops match by own identity (nothing to extend)

Because ops apply in chain order and extension happens inline, a same-block
grandchild still matches. The set is a pure function of the op stream, so a
replay from the app's start block rebuilds it identically (deterministic-
replay property preserved). Persisted in app_watch for restarts.

Known edge (accepted by design): a post created WITHOUT a seed-matching
payload and edited to gain one later is only watched from that edit on;
comments in the gap are not captured. dApps control their own posting
format, so in practice seeds match from creation.
"""

from __future__ import annotations

import logging
from typing import Iterable

import psycopg

logger = logging.getLogger(__name__)

COMMENT_OPS = ("comment_operation", "delete_comment_operation")


class WatchSet:
    def __init__(self) -> None:
        self._sets: dict[int, set[tuple[str, str]]] = {}
        self._pending: list[tuple[int, str, str]] = []  # awaiting DB flush

    async def load(self, conn: psycopg.AsyncConnection) -> None:
        cur = await conn.execute("SELECT app_id, author, permlink FROM app_watch")
        self._sets = {}
        async for row in cur:
            self._sets.setdefault(row["app_id"], set()).add(
                (row["author"], row["permlink"])
            )
        total = sum(len(s) for s in self._sets.values())
        logger.info("watch set loaded: %d entries, %d apps", total, len(self._sets))

    def _add(self, app_id: int, author: str, permlink: str) -> None:
        entries = self._sets.setdefault(app_id, set())
        key = (author, permlink)
        if key not in entries:
            entries.add(key)
            self._pending.append((app_id, author, permlink))

    def process(
        self,
        op_type: str,
        body: dict,
        seed_app_ids: Iterable[int],
    ) -> set[int]:
        """Evaluate one op against the watch sets; returns extra matching
        app_ids. Seeds (apps whose follow matcher matched this op) extend
        their sets; watched replies extend too.
        """
        seed_app_ids = set(seed_app_ids)
        matched: set[int] = set()
        if op_type == "comment_operation":
            own = (body.get("author", ""), body.get("permlink", ""))
            parent = (body.get("parent_author", ""), body.get("parent_permlink", ""))
            for app_id, entries in self._sets.items():
                if own in entries or parent in entries:
                    matched.add(app_id)
            for app_id in matched | seed_app_ids:
                self._add(app_id, *own)
        elif op_type == "delete_comment_operation":
            own = (body.get("author", ""), body.get("permlink", ""))
            for app_id, entries in self._sets.items():
                if own in entries:
                    matched.add(app_id)
        elif seed_app_ids:
            # follow on a non-comment matcher is meaningless; seed quietly
            # ignored (nothing has an author/permlink identity to watch)
            logger.debug("follow seed on non-comment op_type %s ignored", op_type)
        return matched

    async def flush(self, conn: psycopg.AsyncConnection) -> int:
        """Persist new entries; call inside the ingest transaction."""
        if not self._pending:
            return 0
        async with conn.cursor() as cur:
            await cur.executemany(
                "INSERT INTO app_watch (app_id, author, permlink) "
                "VALUES (%s, %s, %s) ON CONFLICT DO NOTHING",
                self._pending,
            )
        n = len(self._pending)
        self._pending.clear()
        return n
