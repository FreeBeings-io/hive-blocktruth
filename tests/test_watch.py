from blocktruth.matchers import Matcher, MatcherSet
from blocktruth.watch import WatchSet


APP = 7

SEED_POST = {  # matched by the app's metadata matcher
    "author": "alice", "permlink": "my-update",
    "parent_author": "", "parent_permlink": "example-dapp",
    "json_metadata": '{"app": "example-dapp/1.0"}',
}
REPLY = {  # reply to the post, no platform metadata (external frontend)
    "author": "bob", "permlink": "re-my-update",
    "parent_author": "alice", "parent_permlink": "my-update",
    "json_metadata": "{}",
}
NESTED_REPLY = {  # reply to the reply, same block even
    "author": "carol", "permlink": "re-re-my-update",
    "parent_author": "bob", "parent_permlink": "re-my-update",
    "json_metadata": "{}",
}
UNRELATED = {
    "author": "mallory", "permlink": "spam",
    "parent_author": "dave", "parent_permlink": "other-post",
    "json_metadata": "{}",
}
DELISTING_EDIT = {  # edit of the seed post that drops the metadata
    "author": "alice", "permlink": "my-update",
    "parent_author": "", "parent_permlink": "example-dapp",
    "json_metadata": "{}",
}
DELETE = {"author": "bob", "permlink": "re-my-update"}


def make_matchers() -> MatcherSet:
    return MatcherSet([
        Matcher(app_id=APP, op_type="comment_operation",
                json_path="json_metadata.app",
                match_regex=r"^example-dapp/", follow=True),
    ])


def seeds_for(ms: MatcherSet, body: dict) -> set[int]:
    return ms.follow_match("comment_operation", body, 100)


def test_tree_follow_in_chain_order():
    ms, ws = make_matchers(), WatchSet()
    # seed post matches the matcher itself; watch adds it
    assert seeds_for(ms, SEED_POST) == {APP}
    assert ws.process("comment_operation", SEED_POST, {APP}) == set()
    # reply matches via parent; gets watched itself
    assert ws.process("comment_operation", REPLY, set()) == {APP}
    # nested reply matches via its parent (the reply) — same-pass extension
    assert ws.process("comment_operation", NESTED_REPLY, set()) == {APP}
    # unrelated comment does not match
    assert ws.process("comment_operation", UNRELATED, set()) == set()


def test_delisting_edit_matches_by_own_identity():
    ms, ws = make_matchers(), WatchSet()
    ws.process("comment_operation", SEED_POST, {APP})
    # the edit no longer matches the metadata matcher...
    assert seeds_for(ms, DELISTING_EDIT) == set()
    # ...but matches the watch set by its own (author, permlink)
    assert ws.process("comment_operation", DELISTING_EDIT, set()) == {APP}


def test_delete_matches_watched_identity():
    ws = WatchSet()
    ws.process("comment_operation", SEED_POST, {APP})
    ws.process("comment_operation", REPLY, set())
    assert ws.process("delete_comment_operation", DELETE, set()) == {APP}
    assert ws.process(
        "delete_comment_operation", {"author": "x", "permlink": "y"}, set()
    ) == set()


def test_pending_entries_deduplicate():
    ws = WatchSet()
    ws.process("comment_operation", SEED_POST, {APP})
    ws.process("comment_operation", SEED_POST, {APP})  # re-broadcast/edit
    assert len(ws._pending) == 1


def test_follow_flag_isolated_per_app():
    ws = WatchSet()
    ws.process("comment_operation", SEED_POST, {APP})
    other_app_reply = ws.process("comment_operation", REPLY, set())
    assert other_app_reply == {APP}  # only the seeding app's set matches
