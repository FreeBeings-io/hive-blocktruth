"""Canonical Hive operation catalog → stable op_type ids.

op_ids encode the op_type_id (opid.py). For op_ids to be deterministic —
identical across deployments, sources, replays, and *parallel* backfills —
the name→id mapping must be fixed, not assigned in first-encounter order.
This module is that fixed mapping: the op_type_id of a name is its index in
CANONICAL_OP_TYPES, pre-seeded into op_types at schema time.

APPEND-ONLY CONTRACT: new op types (e.g. from a future hardfork) go at the
END of the list only. Never reorder or remove — doing so would renumber
existing ops and change their op_ids. Unknown op types not in this list are
still handled: OpTypeRegistry assigns them the next free id on first
encounter (order-dependent for those, but the canonical set covers all
current real + virtual Hive ops, so it does not happen in practice).
"""

from __future__ import annotations

# Real (signed) operations — Hive appbase `*_operation` names, protocol order.
REAL_OPS = [
    "vote_operation", "comment_operation", "transfer_operation",
    "transfer_to_vesting_operation", "withdraw_vesting_operation",
    "limit_order_create_operation", "limit_order_cancel_operation",
    "feed_publish_operation", "convert_operation", "account_create_operation",
    "account_update_operation", "witness_update_operation",
    "account_witness_vote_operation", "account_witness_proxy_operation",
    "pow_operation", "custom_operation", "witness_block_approve_operation",
    "delete_comment_operation", "custom_json_operation",
    "comment_options_operation", "set_withdraw_vesting_route_operation",
    "limit_order_create2_operation", "claim_account_operation",
    "create_claimed_account_operation", "request_account_recovery_operation",
    "recover_account_operation", "change_recovery_account_operation",
    "escrow_transfer_operation", "escrow_dispute_operation",
    "escrow_release_operation", "pow2_operation", "escrow_approve_operation",
    "transfer_to_savings_operation", "transfer_from_savings_operation",
    "cancel_transfer_from_savings_operation", "custom_binary_operation",
    "decline_voting_rights_operation", "reset_account_operation",
    "set_reset_account_operation", "claim_reward_balance_operation",
    "delegate_vesting_shares_operation",
    "account_create_with_delegation_operation",
    "witness_set_properties_operation", "account_update2_operation",
    "create_proposal_operation", "update_proposal_votes_operation",
    "remove_proposal_operation", "update_proposal_operation",
    "collateralized_convert_operation", "recurrent_transfer_operation",
]

# Virtual operations — chain-emitted, via enum_virtual_ops.
VIRTUAL_OPS = [
    "fill_convert_request_operation", "author_reward_operation",
    "curation_reward_operation", "comment_reward_operation",
    "liquidity_reward_operation", "interest_operation",
    "fill_vesting_withdraw_operation", "fill_order_operation",
    "shutdown_witness_operation", "fill_transfer_from_savings_operation",
    "hardfork_operation", "comment_payout_update_operation",
    "return_vesting_delegation_operation", "comment_benefactor_reward_operation",
    "producer_reward_operation", "clear_null_account_balance_operation",
    "proposal_pay_operation", "sps_fund_operation", "hardfork_hive_operation",
    "hardfork_hive_restore_operation", "delayed_voting_operation",
    "consolidate_treasury_balance_operation", "effective_comment_vote_operation",
    "ineffective_delete_comment_operation", "sps_convert_operation",
    "expired_account_notification_operation", "changed_recovery_account_operation",
    "transfer_to_vesting_completed_operation", "pow_reward_operation",
    "vesting_shares_split_operation", "account_created_operation",
    "fill_collateralized_convert_request_operation", "system_warning_operation",
    "limit_order_cancelled_operation", "fill_recurrent_transfer_operation",
    "failed_recurrent_transfer_operation", "producer_missed_operation",
    "proposal_fee_operation",
    "collateralized_convert_immediate_conversion_operation",
    "escrow_approved_operation", "escrow_rejected_operation",
    "proxy_cleared_operation", "declined_voting_rights_operation",
]

# Fixed name→id mapping. Index in this list IS the op_type_id. Append-only.
CANONICAL_OP_TYPES: list[str] = REAL_OPS + VIRTUAL_OPS

# op_type_id is 8 bits (opid.py); guard the catalog never overflows.
assert len(CANONICAL_OP_TYPES) <= 256, "op catalog exceeds 8-bit type_id space"
assert len(set(CANONICAL_OP_TYPES)) == len(CANONICAL_OP_TYPES), "duplicate op type"

CANONICAL_IDS: list[tuple[int, str]] = list(enumerate(CANONICAL_OP_TYPES))
