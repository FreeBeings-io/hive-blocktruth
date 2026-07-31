import blocktruth.matchers as matchers_mod
from blocktruth.matchers import Matcher, MatcherSet, resolve_path


CUSTOM_JSON = {
    "id": "mydapp_v1",
    "json": '{"action": "bet", "amount": 5}',
    "required_posting_auths": ["alice"],
}
COMMENT = {
    "author": "alice",
    "json_metadata": '{"app": "mydapp/1.0", "tags": ["fun"]}',
}
TRANSFER = {"from": "alice", "to": "mydapp", "memo": "mydapp:deposit:42"}


def test_custom_json_id_match():
    m = Matcher(app_id=1, op_type="custom_json_operation",
                json_path="id", match_value="mydapp_v1")
    assert m.matches("custom_json_operation", CUSTOM_JSON, 100)
    assert not m.matches("custom_json_operation", {**CUSTOM_JSON, "id": "other"}, 100)
    assert not m.matches("transfer_operation", TRANSFER, 100)


def test_path_descends_into_embedded_json():
    assert resolve_path(COMMENT, "json_metadata.app") == "mydapp/1.0"
    assert resolve_path(CUSTOM_JSON, "json.action") == "bet"
    assert resolve_path(COMMENT, "json_metadata.missing") is None


def test_comment_app_regex():
    m = Matcher(app_id=2, op_type="comment_operation",
                json_path="json_metadata.app", match_regex=r"^mydapp/")
    assert m.matches("comment_operation", COMMENT, 100)


def test_transfer_memo_regex():
    m = Matcher(app_id=3, op_type="transfer_operation",
                json_path="memo", match_regex=r"^mydapp:")
    assert m.matches("transfer_operation", TRANSFER, 100)
    assert not m.matches("transfer_operation", {**TRANSFER, "memo": "hi"}, 100)


def test_block_versioning():
    m = Matcher(app_id=1, op_type="custom_json_operation", json_path="id",
                match_value="mydapp_v1", effective_from_block=200,
                retired_at_block=300)
    assert not m.matches("custom_json_operation", CUSTOM_JSON, 199)
    assert m.matches("custom_json_operation", CUSTOM_JSON, 200)
    assert not m.matches("custom_json_operation", CUSTOM_JSON, 300)


def test_matcher_set_keep_default_empty_always_keep(monkeypatch):
    # Default: nothing is always-kept — only matched ops are stored.
    monkeypatch.setattr(matchers_mod, "ALWAYS_KEEP_OP_TYPES", set())
    ms = MatcherSet([
        Matcher(app_id=1, op_type="custom_json_operation",
                json_path="id", match_value="mydapp_v1"),
        Matcher(app_id=2, op_type="custom_json_operation",
                json_path="id", match_value="mydapp_v1"),
    ])
    keep, apps = ms.keeps("custom_json_operation", CUSTOM_JSON, 100)
    assert keep and apps == [1, 2]
    # an unmatched transfer is DROPPED now (no always-keep baseline)
    keep, apps = ms.keeps("transfer_operation", TRANSFER, 100)
    assert not keep and apps == []
    # unmatched custom_json is dropped
    keep, _ = ms.keeps("custom_json_operation", {"id": "noise"}, 100)
    assert not keep


def test_always_keep_is_configurable(monkeypatch):
    # Operators can opt a baseline back in via the env-backed set.
    monkeypatch.setattr(matchers_mod, "ALWAYS_KEEP_OP_TYPES", {"transfer_operation"})
    ms = MatcherSet([])
    keep, apps = ms.keeps("transfer_operation", TRANSFER, 100)
    assert keep and apps == []                       # kept, but no app claims it
    keep, _ = ms.keeps("vote_operation", {"voter": "a"}, 100)
    assert not keep                                  # not in the keep set


def test_multi_condition_matcher_ands_all():
    # A single matcher with several conditions: ALL must hold (AND).
    m = Matcher(
        app_id=7, op_type="custom_json_operation",
        conditions=(
            {"path": "id", "value": "mydapp_v1"},
            {"path": "json.action", "value": "bet"},
            {"path": "required_posting_auths.0", "regex": r"^al"},
        ),
    )
    assert m.matches("custom_json_operation", CUSTOM_JSON, 100)
    # fails if any one condition fails
    assert not m.matches("custom_json_operation", {**CUSTOM_JSON, "id": "other"}, 100)
    assert not m.matches(
        "custom_json_operation",
        {**CUSTOM_JSON, "json": '{"action": "fold"}'}, 100)


def test_legacy_single_and_extra_conditions_combine():
    # Legacy json_path + extra conditions are ANDed together.
    m = Matcher(
        app_id=8, op_type="custom_json_operation",
        json_path="id", match_value="mydapp_v1",
        conditions=({"path": "json.amount", "value": "5"},),
    )
    assert m.matches("custom_json_operation", CUSTOM_JSON, 100)        # id ok + amount 5
    assert not m.matches(
        "custom_json_operation",
        {**CUSTOM_JSON, "json": '{"action": "bet", "amount": 9}'}, 100)  # amount wrong


def test_presence_condition_no_value_or_regex():
    # A condition with neither value nor regex = presence test.
    m = Matcher(app_id=9, op_type="comment_operation",
                conditions=({"path": "json_metadata.app"},))
    assert m.matches("comment_operation", COMMENT, 100)
    assert not m.matches("comment_operation",
                         {"author": "x", "json_metadata": "{}"}, 100)


def test_wants_virtual_ops_false_for_real_op_matchers(monkeypatch):
    # The live app set: custom_json / comment / account_update2 — all real,
    # in-transaction ops. Nothing needs the enum_virtual_ops fetch.
    monkeypatch.setattr(matchers_mod, "ALWAYS_KEEP_OP_TYPES", set())
    ms = MatcherSet([
        Matcher(app_id=1, op_type="custom_json_operation", json_path="id",
                match_value="example-dapp"),
        Matcher(app_id=1, op_type="comment_operation",
                json_path="json_metadata.example-dapp"),
        Matcher(app_id=1, op_type="account_update2_operation",
                json_path="posting_json_metadata.example-dapp"),
    ])
    assert ms.wants_virtual_ops() is False


def test_wants_virtual_ops_true_with_a_reward_matcher(monkeypatch):
    monkeypatch.setattr(matchers_mod, "ALWAYS_KEEP_OP_TYPES", set())
    ms = MatcherSet([
        Matcher(app_id=1, op_type="custom_json_operation", json_path="id",
                match_value="example-dapp"),
        Matcher(app_id=2, op_type="author_reward_operation"),  # virtual
    ])
    assert ms.wants_virtual_ops() is True


def test_wants_virtual_ops_via_always_keep(monkeypatch):
    # A virtual op opted into the always-keep baseline also forces the fetch.
    monkeypatch.setattr(matchers_mod, "ALWAYS_KEEP_OP_TYPES",
                        {"producer_reward_operation"})
    assert MatcherSet([]).wants_virtual_ops() is True


def test_wants_virtual_ops_empty_set(monkeypatch):
    monkeypatch.setattr(matchers_mod, "ALWAYS_KEEP_OP_TYPES", set())
    assert MatcherSet([]).wants_virtual_ops() is False


# -- array payload fan-out (Hive Engine batches actions as JSON arrays) -------

HE_SINGLE = {
    "id": "ssc-mainnet-hive",
    "json": '{"contractName": "nft", "contractAction": "transfer",'
            ' "contractPayload": {"to": "bob"}}',
}
HE_ARRAY = {
    "id": "ssc-mainnet-hive",
    "json": '[{"contractName": "tokens", "contractAction": "stake"},'
            ' {"contractName": "nftmarket", "contractAction": "buy"}]',
}
HE_ARRAY_MISS = {
    "id": "ssc-mainnet-hive",
    "json": '[{"contractName": "tokens"}, {"contractName": "market"}]',
}


def he_matcher(**kw):
    return Matcher(
        app_id=9, op_type="custom_json_operation",
        json_path="id", match_value="ssc-mainnet-hive",
        conditions=({"path": "json.contractName", "regex": r"^(nft|nftmarket)$"},),
        **kw,
    )


def test_array_payload_any_element_matches():
    m = he_matcher()
    assert m.matches("custom_json_operation", HE_SINGLE, 100)
    assert m.matches("custom_json_operation", HE_ARRAY, 100)
    assert not m.matches("custom_json_operation", HE_ARRAY_MISS, 100)


def test_array_fanout_value_condition():
    m = Matcher(app_id=9, op_type="custom_json_operation",
                json_path="json.contractName", match_value="nftmarket")
    assert m.matches("custom_json_operation", HE_ARRAY, 100)
    assert not m.matches("custom_json_operation", HE_SINGLE, 100)


def test_numeric_key_still_indexes():
    from blocktruth.matchers import resolve_path_candidates
    assert resolve_path_candidates(HE_ARRAY, "json.0.contractName") == ["tokens"]
    assert resolve_path_candidates(HE_ARRAY, "json.5.contractName") == []
    assert resolve_path_candidates(HE_ARRAY, "json.contractName") == [
        "tokens", "nftmarket"]


def test_all_conditions_still_anded_across_arrays():
    # value found in one element, but a second condition missing everywhere
    m = Matcher(app_id=9, op_type="custom_json_operation",
                json_path="json.contractName", match_value="nftmarket",
                conditions=({"path": "json.nope"},))
    assert not m.matches("custom_json_operation", HE_ARRAY, 100)
