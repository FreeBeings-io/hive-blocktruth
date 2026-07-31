"""Acceptance test: source-independence of truth (specification §5).

Import a block range via LocalHived; import the same range via
PublicNodePool; diff the resulting truth tables. They must be
byte-identical. This is both the determinism proof for the local source and
the standing CI regression test.

The chain is synthetic but structurally faithful: linked block ids, signed
transactions with Hive Engine-style custom_json (object AND array payloads —
the array fan-out is part of what must be deterministic), producer_reward
virtual ops on every block, and enum_virtual_ops pagination. Three stub
nodes back the pool (so rotation/failover paths run); one backs LocalHived.

Needs PostgreSQL: set BLOCKTRUTH_TEST_DSN (e.g.
`dbname=blocktruth_test`); the test creates and drops one schema per run.
"""

from __future__ import annotations

import hashlib
import json
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from blocktruth import db, registry
from blocktruth.backfill import run_backfill
from blocktruth.nodepool import NodeState, PublicNodePool
from blocktruth.sources import LocalHived

TEST_DSN = os.environ.get("BLOCKTRUTH_TEST_DSN")
pytestmark = pytest.mark.skipif(
    not TEST_DSN, reason="BLOCKTRUTH_TEST_DSN not set (needs PostgreSQL)"
)

START, END = 100, 349  # 250 blocks; batch_size=50 exercises batching/windows


# -- synthetic chain -----------------------------------------------------------

def _block_id(num: int) -> str:
    return hashlib.sha256(f"chain-{num}".encode()).hexdigest()[:40]


def _ts(num: int) -> str:
    minutes, seconds = divmod((num * 3) % 3600, 60)
    return f"2020-01-01T{minutes // 60:02d}:{minutes % 60:02d}:{seconds:02d}"


def make_chain() -> dict[int, dict]:
    """blocks START..END with deterministic, matcher-relevant content."""
    chain: dict[int, dict] = {}
    for num in range(START, END + 1):
        txs, tx_ids = [], []
        ops = [{
            "type": "transfer_operation",
            "value": {"from": "alice", "to": "bob",
                      "amount": {"amount": str(num), "precision": 3,
                                 "nai": "@@000000021"},
                      "memo": f"noise-{num}"},
        }]
        if num % 3 == 0:  # HE object payload, nft
            ops.append({
                "type": "custom_json_operation",
                "value": {"id": "ssc-mainnet-hive",
                          "required_auths": [], "required_posting_auths": ["alice"],
                          "json": json.dumps({"contractName": "nft",
                                              "contractAction": "transfer",
                                              "contractPayload": {"id": str(num)}})},
            })
        if num % 5 == 0:  # HE array payload, nftmarket in second element
            ops.append({
                "type": "custom_json_operation",
                "value": {"id": "ssc-mainnet-hive",
                          "required_auths": [], "required_posting_auths": ["bob"],
                          "json": json.dumps([
                              {"contractName": "tokens", "contractAction": "stake"},
                              {"contractName": "nftmarket", "contractAction": "buy",
                               "contractPayload": {"id": str(num)}}])},
            })
        if num % 7 == 0:  # HE array payload with NO nft action (must be dropped)
            ops.append({
                "type": "custom_json_operation",
                "value": {"id": "ssc-mainnet-hive",
                          "required_auths": [], "required_posting_auths": ["carol"],
                          "json": json.dumps([{"contractName": "market",
                                               "contractAction": "sell"}])},
            })
        for i, op in enumerate(ops):
            txs.append({"operations": [op], "expiration": _ts(num)})
            tx_ids.append(hashlib.sha256(f"tx-{num}-{i}".encode()).hexdigest()[:40])

        vops = [{
            "block": num, "op_in_trx": 0, "timestamp": _ts(num),
            "op": {"type": "producer_reward_operation",
                   "value": {"producer": "witness0",
                             "vesting_shares": {"amount": str(num * 10),
                                                "precision": 6,
                                                "nai": "@@000000037"}}},
        }]
        if num % 4 == 0:
            vops.append({
                "block": num, "op_in_trx": 1, "timestamp": _ts(num),
                "op": {"type": "fill_order_operation",
                       "value": {"current_owner": "alice", "open_owner": "bob",
                                 "current_orderid": num}},
            })
        chain[num] = {
            "block": {
                "block_id": _block_id(num),
                "previous": _block_id(num - 1),
                "timestamp": _ts(num),
                "witness": "witness0",
                "transactions": txs,
                "transaction_ids": tx_ids,
            },
            "vops": vops,
        }
    return chain


CHAIN = make_chain()


# -- stub hived ---------------------------------------------------------------

class StubHived(BaseHTTPRequestHandler):
    def log_message(self, *args):  # silence
        pass

    def do_POST(self):
        req = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        method, params = req["method"], req.get("params")
        if method == "condenser_api.get_dynamic_global_properties":
            result = {"head_block_number": END,
                      "last_irreversible_block_num": END}
        elif method == "block_api.get_block_range":
            start, count = params["starting_block_num"], params["count"]
            result = {"blocks": [
                CHAIN[n]["block"]
                for n in range(start, min(start + count, END + 1))
                if n in CHAIN
            ]}
        elif method == "block_api.get_block":
            n = params["block_num"]
            result = {"block": CHAIN[n]["block"]} if n in CHAIN else {}
        elif method == "account_history_api.enum_virtual_ops":
            begin, end = params["block_range_begin"], params["block_range_end"]
            ops = [v for n in range(begin, end) if n in CHAIN
                   for v in CHAIN[n]["vops"]]
            result = {"ops": ops, "next_block_range_begin": end,
                      "next_operation_begin": 0}
        else:
            self._reply({"jsonrpc": "2.0", "id": req.get("id"),
                         "error": {"message": f"unknown method {method}"}})
            return
        self._reply({"jsonrpc": "2.0", "id": req.get("id"), "result": result})

    def _reply(self, body: dict) -> None:
        data = json.dumps(body).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


@pytest.fixture(scope="module")
def stub_urls():
    servers = []
    urls = []
    for _ in range(4):
        server = ThreadingHTTPServer(("127.0.0.1", 0), StubHived)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        servers.append(server)
        urls.append(f"http://127.0.0.1:{server.server_port}")
    yield urls
    for server in servers:
        server.shutdown()


# -- the test -----------------------------------------------------------------

async def _sync_into_schema(schema: str, source, workers: int = 1) -> str:
    """Backfill the synthetic range into a fresh schema; return the canonical
    text dump of its truth tables. workers>1 uses the parallel backfill."""
    dsn = f"{TEST_DSN} options='-c search_path={schema}'"
    local_endpoint = getattr(source, "endpoint", None)
    admin = await db.connect(TEST_DSN)
    await admin.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
    await admin.execute(f"CREATE SCHEMA {schema}")
    await admin.commit()
    await admin.close()

    conn = await db.connect(dsn)
    try:
        await db.apply_schema(conn)
        app_id = await registry.register_app(conn, "he-nft", START)
        await registry.add_matcher(
            conn, app_id, "custom_json_operation",
            json_path="id", match_value="ssc-mainnet-hive",
            conditions=[{"path": "json.contractName",
                         "regex": r"^(nft|nftmarket)$"}],
        )
        vop_app = await registry.register_app(conn, "rewards", START)
        await registry.add_matcher(
            conn, vop_app, "producer_reward_operation",
        )
        matchers = await registry.load_matcher_set(conn)

        if workers > 1:
            from blocktruth.parallel_backfill import run_parallel_backfill
            # small chunk_size so the 250-block range becomes several chunks
            # that 3 workers recycle through — exercises the work queue
            await run_parallel_backfill(
                conn, dsn=dsn, source_kind="local", local_endpoint=local_endpoint,
                start_block=START, end_block=END, workers=workers,
                fetch_virtual_ops=True, batch_size=50, chunk_size=40,
            )
        else:
            async with source as src:
                await run_backfill(src, conn, matchers, START, END, batch_size=50)

        dump: list[str] = []
        for table, order in (
            ("blocks", "num"),
            ("transactions", "block_num, trx_in_block"),
            ("operations", "block_num, op_id"),
            ("op_types", "type_id"),
        ):
            cur = await conn.execute(f"SELECT * FROM {table} ORDER BY {order}")
            async for row in cur:
                dump.append(f"{table} {json.dumps(row, sort_keys=True, default=str)}")
        return "\n".join(dump)
    finally:
        await conn.close()


async def test_truth_is_byte_identical_across_sources(stub_urls):
    pool = PublicNodePool(
        nodes={url: NodeState(url=url) for url in stub_urls[:3]}
    )
    local = LocalHived(stub_urls[3])

    via_pool = await _sync_into_schema("acceptance_pool", pool)
    via_local = await _sync_into_schema("acceptance_local", local)

    # sanity before the headline assertion: content actually landed
    assert "producer_reward_operation" in via_pool
    assert "nftmarket" in via_pool
    assert f'"num": {END}' in via_pool

    assert via_pool.encode() == via_local.encode()  # byte-identical (spec §5)

    # and the matcher dropped the nft-less array payload: its "sell" action
    # appears nowhere else in the synthetic chain
    assert "sell" not in via_pool


async def test_parallel_backfill_byte_identical_to_sequential(stub_urls):
    """Sharded multi-process backfill must produce the same truth as a single
    sequential worker — op_ids stay deterministic via the canonical op-type
    catalog, so parallelism is a speed knob, not a correctness one."""
    seq = await _sync_into_schema("acc_seq", LocalHived(stub_urls[3]))
    par = await _sync_into_schema("acc_par", LocalHived(stub_urls[3]), workers=3)
    assert "nftmarket" in par and "producer_reward_operation" in par
    assert seq.encode() == par.encode()  # byte-identical regardless of workers
