"""Coverage check: every Hive operation type can be matched.

The ingest path (backfill/follower) offers EVERY op in a block — and every
virtual op — to MatcherSet with `op["type"]` as the type name. So an op is
matchable iff a Matcher can select it by that type name (and optionally test a
path into its body). These tests assert that holds for the full Hive op
catalog, real and virtual.
"""
import blocktruth.matchers as matchers_mod
from blocktruth.matchers import Matcher, MatcherSet

# Real (signed) operations — Hive appbase `*_operation` names.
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

# Virtual operations — emitted by the chain, fetched via enum_virtual_ops.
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
    "failed_recurrent_transfer_operation",
]

ALL_OPS = REAL_OPS + VIRTUAL_OPS


def test_every_op_type_is_selectable():
    """An op-type matcher selects exactly its own type, for all ~85 op types."""
    for op_type in ALL_OPS:
        m = Matcher(app_id=1, op_type=op_type)
        assert m.matches(op_type, {"any": "body"}, 100), op_type
        # and never claims a different op type
        other = "vote_operation" if op_type != "vote_operation" else "transfer_operation"
        assert not m.matches(other, {"any": "body"}, 100), op_type


def test_matcherset_routes_each_op_to_its_app():
    """One app per op type; keeps() routes every op to the right app (and
    drops unmatched ops, since always-keep is empty by default)."""
    ms = MatcherSet([Matcher(app_id=i + 1, op_type=op) for i, op in enumerate(ALL_OPS)])
    for i, op_type in enumerate(ALL_OPS):
        keep, apps = ms.keeps(op_type, {"x": 1}, 100)
        assert keep and apps == [i + 1], op_type


def test_path_conditions_work_across_body_shapes(monkeypatch):
    """Dot-paths resolve through dicts, lists, and embedded JSON strings — the
    shapes real Hive op bodies take."""
    monkeypatch.setattr(matchers_mod, "ALWAYS_KEEP_OP_TYPES", set())
    # nested dict (transfer.amount as an asset object on some APIs)
    m = Matcher(app_id=1, op_type="transfer_operation",
                json_path="to", match_value="bob")
    assert m.matches("transfer_operation", {"from": "a", "to": "bob"}, 100)
    # list index (custom_json auths)
    m = Matcher(app_id=1, op_type="custom_json_operation",
                json_path="required_auths.0", match_value="alice")
    assert m.matches("custom_json_operation", {"required_auths": ["alice"]}, 100)
    # embedded JSON string (comment json_metadata)
    m = Matcher(app_id=1, op_type="comment_operation",
                json_path="json_metadata.app", match_regex=r"^peakd")
    assert m.matches("comment_operation",
                     {"json_metadata": '{"app":"peakd/1.0"}'}, 100)


def test_canonical_catalog_covers_coverage_list():
    """The library's canonical op catalog (opcatalog, used to pre-seed stable
    op_type ids) must cover every op this coverage test knows — otherwise an
    op could get an order-dependent id and non-deterministic op_ids."""
    from blocktruth.opcatalog import CANONICAL_OP_TYPES
    canonical = set(CANONICAL_OP_TYPES)
    missing = [op for op in ALL_OPS if op not in canonical]
    assert not missing, f"op types missing from opcatalog: {missing}"
    # canonical ids are unique and 8-bit (opid.py packs type_id in 8 bits)
    assert len(canonical) == len(CANONICAL_OP_TYPES)
    assert len(CANONICAL_OP_TYPES) <= 256
