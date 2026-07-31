"""Tests for JSON-RPC error classification (transient vs application errors)."""
import httpx
import pytest

from blocktruth.rpc import NodeError, RpcError, rpc_call


class _FixedTransport(httpx.MockTransport):
    def __init__(self, body: dict, status: int = 200):
        super().__init__(lambda request: httpx.Response(status, json=body))


@pytest.mark.asyncio
async def test_timeout_message_reclassified_as_node_error():
    # observed live 2026-07-17: a node answers HTTP 200 with a JSON-RPC error
    # object whose message is "Request Timeout" — a node-specific transient
    # condition, not a bad request that would repeat on every node.
    body = {"jsonrpc": "2.0", "id": 1, "error": {"message": "Request Timeout"}}
    async with httpx.AsyncClient(transport=_FixedTransport(body)) as client:
        with pytest.raises(NodeError):
            await rpc_call(client, "https://x", "block_api.get_block_range")


@pytest.mark.parametrize("message", [
    "Request Timeout", "Gateway Timeout", "upstream request timed out",
    "server too busy", "service unavailable", "temporarily overloaded",
])
@pytest.mark.asyncio
async def test_various_transient_messages_reclassified(message):
    body = {"jsonrpc": "2.0", "id": 1, "error": {"message": message}}
    async with httpx.AsyncClient(transport=_FixedTransport(body)) as client:
        with pytest.raises(NodeError):
            await rpc_call(client, "https://x", "block_api.get_block_range")


@pytest.mark.asyncio
async def test_application_error_stays_rpc_error():
    # a genuine bad-request error must NOT fail over — it would just repeat
    # on every node and waste pool capacity, per the pool's design intent.
    body = {"jsonrpc": "2.0", "id": 1,
            "error": {"message": "Unable to acquire database lock", "code": -32000}}
    async with httpx.AsyncClient(transport=_FixedTransport(body)) as client:
        with pytest.raises(RpcError):
            await rpc_call(client, "https://x", "block_api.get_block_range")


@pytest.mark.asyncio
async def test_unrecognized_error_shape_stays_rpc_error():
    # error object with no "message" key — str(error) is checked, shouldn't crash
    body = {"jsonrpc": "2.0", "id": 1, "error": {"code": -32601, "data": "bad method"}}
    async with httpx.AsyncClient(transport=_FixedTransport(body)) as client:
        with pytest.raises(RpcError):
            await rpc_call(client, "https://x", "block_api.get_block_range")
