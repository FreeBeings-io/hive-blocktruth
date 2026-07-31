"""Matcher engine: decides which apps an operation belongs to.

A matcher selects ops of one type and optionally tests one or more dot-paths
into the op body against an exact value or a regex. Multiple conditions on a
single matcher are ANDed (all must hold). JSON-encoded string fields that
contain JSON (custom_json's `json`, comment's `json_metadata`) are decoded
transparently when a path descends into them. A path that crosses a JSON
array fans out over its elements (any element may satisfy the condition) —
sidechains like Hive Engine batch several actions into one custom_json as an
array, and a path like `json.contractName` must see all of them.

The matcher set is loaded from the app_matchers table (registry.py) with
LISTEN/NOTIFY reloads.
"""

from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass
from typing import Any


def _load_always_keep() -> set[str]:
    """Op types stored regardless of any app match — empty by default.

    blocktruth is a general truth layer: it keeps only what registered apps
    match. Operators who want a broader baseline (e.g. to re-match future apps
    locally without a refetch, or to keep `accounts.refresh_from_ops` fed) opt
    in via BLOCKTRUTH_ALWAYS_KEEP, a comma-separated list of op type names, e.g.
    `BLOCKTRUTH_ALWAYS_KEEP=transfer_operation,account_create_operation`.
    """
    raw = os.environ.get("BLOCKTRUTH_ALWAYS_KEEP", "")
    return {t.strip() for t in raw.split(",") if t.strip()}


# Module-level so the ingest path (MatcherSet.keeps) and registry refetch logic
# share one source of truth; tests monkeypatch it.
ALWAYS_KEEP_OP_TYPES: set[str] = _load_always_keep()


# Hive *virtual* operations — chain-generated effects (rewards, fills, payouts,
# producer rewards, …) that never appear in a block's signed transactions. They
# are reachable ONLY via account_history_api.enum_virtual_ops, the heaviest and
# most rate-limited call in the pool. The follower fetches them at promotion
# only when a matcher actually targets one (MatcherSet.wants_virtual_ops); with
# the appbase `_operation` suffix to match enum_virtual_ops' op["type"].
#
# This is the stable Hive virtual-op set; a future hardfork could add one. If an
# app needs a virtual op missing here, add it (otherwise the follower would skip
# the vop fetch and the matcher would silently get nothing).
VIRTUAL_OP_TYPES: frozenset[str] = frozenset({
    "fill_convert_request_operation",
    "author_reward_operation",
    "curation_reward_operation",
    "comment_reward_operation",
    "liquidity_reward_operation",
    "interest_operation",
    "fill_vesting_withdraw_operation",
    "fill_order_operation",
    "shutdown_witness_operation",
    "fill_transfer_from_savings_operation",
    "hardfork_operation",
    "comment_payout_update_operation",
    "return_vesting_delegation_operation",
    "comment_benefactor_reward_operation",
    "producer_reward_operation",
    "clear_null_account_balance_operation",
    "proposal_pay_operation",
    "sps_fund_operation",
    "hardfork_hive_operation",
    "hardfork_hive_restore_operation",
    "delayed_voting_operation",
    "consolidate_treasury_balance_operation",
    "effective_comment_vote_operation",
    "ineffective_delete_comment_operation",
    "sps_convert_operation",
    "expired_account_notification_operation",
    "changed_recovery_account_operation",
    "transfer_to_vesting_completed_operation",
    "pow_reward_operation",
    "vesting_shares_split_operation",
    "account_created_operation",
    "fill_collateralized_convert_request_operation",
    "system_warning_operation",
    "fill_recurrent_transfer_operation",
    "failed_recurrent_transfer_operation",
    "limit_order_cancelled_operation",
    "producer_missed_operation",
    "proposal_fee_operation",
    "collateralized_convert_immediate_conversion_operation",
    "escrow_approved_operation",
    "escrow_rejected_operation",
    "proxy_cleared_operation",
    "declined_voting_rights_operation",
})


@dataclass(frozen=True)
class Matcher:
    app_id: int
    op_type: str                  # e.g. 'custom_json_operation'
    # Legacy single condition (kept for back-compat; equivalent to one entry in
    # `conditions`). json_path e.g. 'id', 'json_metadata.app', 'memo'.
    json_path: str | None = None
    match_value: str | None = None
    match_regex: str | None = None
    effective_from_block: int = 0
    retired_at_block: int | None = None
    follow: bool = False          # matches seed the app's watch set (see watch.py)
    # Extra ANDed conditions: each {"path": str, "value"?: str, "regex"?: str}.
    # A condition with neither value nor regex is a presence test (path resolves
    # non-null). The legacy single condition above and these are all ANDed.
    conditions: tuple[dict, ...] | None = None

    def __post_init__(self) -> None:
        conds: list[dict] = []
        if self.json_path is not None:
            conds.append({"path": self.json_path,
                          "value": self.match_value,
                          "regex": self.match_regex})
        for c in (self.conditions or ()):
            conds.append({"path": c["path"],
                          "value": c.get("value"),
                          "regex": c.get("regex")})
        # pre-compile to (path, value, compiled_regex_or_None)
        compiled = tuple(
            (c["path"], c.get("value"),
             re.compile(c["regex"]) if c.get("regex") else None)
            for c in conds
        )
        object.__setattr__(self, "_conds", compiled)

    def matches(self, op_type: str, body: dict, block_num: int) -> bool:
        if op_type != self.op_type:
            return False
        if block_num < self.effective_from_block:
            return False
        if self.retired_at_block is not None and block_num >= self.retired_at_block:
            return False
        # No conditions → op-type-only match. Otherwise ALL must hold (AND).
        # A path that crosses an array fans out: the condition holds if ANY
        # element satisfies it (Hive Engine batches actions as JSON arrays in
        # one custom_json, so `json.contractName` must see every element).
        for path, value, rx in self._conds:  # type: ignore[attr-defined]
            for resolved in resolve_path_candidates(body, path):
                text = resolved if isinstance(resolved, str) else json.dumps(resolved)
                if value is not None and text != value:
                    continue
                if rx is not None and not rx.search(text):
                    continue
                break  # this candidate satisfies the condition
            else:
                return False  # no candidate (or none satisfied)
        return True


def resolve_path_candidates(body: Any, path: str) -> list[Any]:
    """All values a dot path can reach, decoding embedded JSON strings.

    Like resolve_path, but a non-numeric key applied to a list descends into
    every element and collects the results — so one path matches both the
    single-object and the batched-array payload shape (routine on Hive
    Engine: ~20% of `ssc-mainnet-hive` payloads are arrays). Numeric keys
    still index. Nulls are dropped; [] means the path resolves nowhere.
    """
    keys = path.split(".")

    def walk(node: Any, depth: int) -> list[Any]:
        if node is None:
            return []
        if depth == len(keys):
            return [node]
        if isinstance(node, str):
            try:
                node = json.loads(node)
            except (ValueError, TypeError):
                return []
        key = keys[depth]
        if isinstance(node, dict):
            return walk(node.get(key), depth + 1)
        if isinstance(node, list):
            try:
                index = int(key)
            except ValueError:
                out: list[Any] = []
                for element in node:
                    out.extend(walk(element, depth))
                return out
            try:
                return walk(node[index], depth + 1)
            except IndexError:
                return []
        return []

    return walk(body, 0)


def resolve_path(body: Any, path: str) -> Any:
    """Walk a dot path; decode embedded JSON strings as needed."""
    node = body
    for key in path.split("."):
        if isinstance(node, str):
            try:
                node = json.loads(node)
            except (ValueError, TypeError):
                return None
        if isinstance(node, dict):
            node = node.get(key)
        elif isinstance(node, list):
            try:
                node = node[int(key)]
            except (ValueError, IndexError):
                return None
        else:
            return None
        if node is None:
            return None
    return node


class MatcherSet:
    """All active matchers, grouped by op_type for cheap evaluation."""

    def __init__(self, matchers: list[Matcher]):
        self._by_type: dict[str, list[Matcher]] = {}
        self.follow_app_ids: set[int] = set()
        for m in matchers:
            self._by_type.setdefault(m.op_type, []).append(m)
            if m.follow:
                self.follow_app_ids.add(m.app_id)

    def follow_match(self, op_type: str, body: dict, block_num: int) -> set[int]:
        """app_ids whose FOLLOW matchers claim this op (watch-set seeds)."""
        return {
            m.app_id
            for m in self._by_type.get(op_type, ())
            if m.follow and m.matches(op_type, body, block_num)
        }

    def match(self, op_type: str, body: dict, block_num: int) -> list[int]:
        """app_ids that claim this op (deduplicated, sorted)."""
        hits = {
            m.app_id
            for m in self._by_type.get(op_type, ())
            if m.matches(op_type, body, block_num)
        }
        return sorted(hits)

    def keeps(self, op_type: str, body: dict, block_num: int) -> tuple[bool, list[int]]:
        """(store this op?, matching app_ids)"""
        app_ids = self.match(op_type, body, block_num)
        return bool(app_ids) or op_type in ALWAYS_KEEP_OP_TYPES, app_ids

    def wants_virtual_ops(self) -> bool:
        """True if any kept op type is a Hive virtual op — i.e. whether the
        follower must fetch enum_virtual_ops at promotion. When False, every
        vop would be dropped by keeps(), so the (heavy) fetch is pure overhead
        and the follower promotes straight to LIB instead."""
        kept = set(self._by_type) | ALWAYS_KEEP_OP_TYPES
        return not kept.isdisjoint(VIRTUAL_OP_TYPES)
