"""Minimal JSON-RPC 2.0 client for Hive nodes.

Every request carries an explicit `id`: Hive nodes reject id-less requests
with "data did not match any variant of untagged enum APICall".
"""

from __future__ import annotations

import itertools
from typing import Any

import httpx

from .config import REQUEST_TIMEOUT_SECONDS

_request_ids = itertools.count(1)

# JSON-RPC error messages that mean "this node is having a bad moment" rather
# than "this request is bad and will fail everywhere" — observed live
# 2026-07-17: a node answered HTTP 200 with error.message == "Request Timeout"
# (its own internal processing timeout, surfaced as an RPC error instead of a
# transport failure). Treated as RpcError, that crashed the whole backfill
# process every few minutes; reclassified as NodeError below, it fails over
# to the next node like any other transient node problem. Deliberately a
# narrow, substring allowlist — an unrecognized error message stays RpcError,
# preserving the original "don't waste pool capacity retrying a bad request"
# behavior for genuine application errors (bad params, unknown method, etc).
_TRANSIENT_RPC_ERROR_SUBSTRINGS = (
    "timeout", "timed out", "too busy", "unavailable", "temporarily",
)


class RpcError(Exception):
    """The node answered, but with a JSON-RPC error object."""

    def __init__(self, node: str, method: str, error: dict):
        self.node = node
        self.method = method
        self.error = error
        super().__init__(f"{node} {method}: {error.get('message', error)}")


class NodeError(Exception):
    """Transport-level failure: timeout, HTTP error, or non-JSON body.

    `status_code` carries the HTTP status when there was one (e.g. 429 —
    the pool treats rate limiting as its own signal, not generic failure).
    """

    def __init__(self, node: str, method: str, cause: str,
                 status_code: int | None = None):
        self.node = node
        self.method = method
        self.cause = cause
        self.status_code = status_code
        super().__init__(f"{node} {method}: {cause}")


async def rpc_call(
    client: httpx.AsyncClient,
    node: str,
    method: str,
    params: dict | list | None = None,
    timeout: float = REQUEST_TIMEOUT_SECONDS,
) -> Any:
    """Single JSON-RPC call. Returns the `result`; raises RpcError/NodeError."""
    payload = {
        "jsonrpc": "2.0",
        "method": method,
        "params": params if params is not None else {},
        "id": next(_request_ids),
    }
    try:
        response = await client.post(node, json=payload, timeout=timeout)
        response.raise_for_status()
        body = response.json()
    except httpx.HTTPStatusError as exc:
        raise NodeError(node, method, repr(exc),
                        status_code=exc.response.status_code) from exc
    except httpx.HTTPError as exc:
        raise NodeError(node, method, repr(exc)) from exc
    except ValueError as exc:
        raise NodeError(node, method, "non-JSON response") from exc

    if "error" in body:
        error = body["error"]
        message = str(error.get("message", error)).lower()
        if any(s in message for s in _TRANSIENT_RPC_ERROR_SUBSTRINGS):
            raise NodeError(node, method, f"transient RPC error: {error}")
        raise RpcError(node, method, error)
    if "result" not in body:
        raise NodeError(node, method, f"malformed response: {body!r:.200}")
    return body["result"]
