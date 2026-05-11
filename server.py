"""
raftdb/server.py

HTTP server exposing the Raft KV node as a REST API.
Also implements the in-process RPC transport used for simulation/testing.

Endpoints:
  GET    /v1/keys/{key}            -> stale get
  PUT    /v1/keys/{key}            -> linearizable put
  DELETE /v1/keys/{key}            -> linearizable delete
  POST   /v1/keys/{key}/cas        -> compare-and-swap
  GET    /v1/scan?prefix=foo       -> prefix scan
  GET    /v1/status                -> node status
  POST   /v1/raft/request_vote     -> internal Raft RPC
  POST   /v1/raft/append_entries   -> internal Raft RPC
"""

import asyncio
import json
import logging
from aiohttp import web

logger = logging.getLogger("raftdb.server")


class RaftHTTPServer:
    def __init__(self, node, host: str = "0.0.0.0", port: int = 8000):
        self.node = node
        self.host = host
        self.port = port
        self._app = web.Application()
        self._setup_routes()

    def _setup_routes(self):
        self._app.router.add_get("/v1/keys/{key}", self._handle_get)
        self._app.router.add_put("/v1/keys/{key}", self._handle_put)
        self._app.router.add_delete("/v1/keys/{key}", self._handle_delete)
        self._app.router.add_post("/v1/keys/{key}/cas", self._handle_cas)
        self._app.router.add_get("/v1/scan", self._handle_scan)
        self._app.router.add_get("/v1/status", self._handle_status)
        self._app.router.add_post("/v1/raft/request_vote", self._handle_request_vote)
        self._app.router.add_post("/v1/raft/append_entries", self._handle_append_entries)

    async def start(self):
        runner = web.AppRunner(self._app)
        await runner.setup()
        site = web.TCPSite(runner, self.host, self.port)
        await site.start()
        logger.info(f"HTTP server listening on {self.host}:{self.port}")

    # ------------------------------------------------------------------ #
    #  KV handlers                                                        #
    # ------------------------------------------------------------------ #

    async def _handle_get(self, request: web.Request) -> web.Response:
        key = request.match_info["key"]
        value, version = self.node.get(key)
        if value is None:
            return web.json_response({"error": "key not found"}, status=404)
        return web.json_response({"key": key, "value": value, "version": version})

    async def _handle_put(self, request: web.Request) -> web.Response:
        key = request.match_info["key"]
        body = await request.json()
        value = body.get("value")
        try:
            result = await self.node.put(key, value)
            return web.json_response({"ok": True, "version": result.get("version")})
        except RuntimeError as e:
            return web.json_response({"error": str(e)}, status=503)

    async def _handle_delete(self, request: web.Request) -> web.Response:
        key = request.match_info["key"]
        try:
            result = await self.node.delete(key)
            return web.json_response(result)
        except RuntimeError as e:
            return web.json_response({"error": str(e)}, status=503)

    async def _handle_cas(self, request: web.Request) -> web.Response:
        key = request.match_info["key"]
        body = await request.json()
        try:
            result = await self.node.cas(key, body["expected"], body["new_value"])
            return web.json_response(result)
        except RuntimeError as e:
            return web.json_response({"error": str(e)}, status=503)

    async def _handle_scan(self, request: web.Request) -> web.Response:
        prefix = request.rel_url.query.get("prefix", "")
        results = self.node.scan(prefix)
        return web.json_response({"keys": results, "count": len(results)})

    async def _handle_status(self, request: web.Request) -> web.Response:
        return web.json_response(self.node.status())

    # ------------------------------------------------------------------ #
    #  Internal Raft RPC handlers                                         #
    # ------------------------------------------------------------------ #

    async def _handle_request_vote(self, request: web.Request) -> web.Response:
        args = await request.json()
        result = await self.node.raft.handle_request_vote(args)
        return web.json_response(result)

    async def _handle_append_entries(self, request: web.Request) -> web.Response:
        args = await request.json()
        result = await self.node.raft.handle_append_entries(args)
        return web.json_response(result)


# ------------------------------------------------------------------ #
#  In-process transport for local testing / simulation               #
# ------------------------------------------------------------------ #

class InProcessTransport:
    """
    Routes RPCs directly to node objects in the same process.
    Used by tests and the local demo cluster.
    """

    def __init__(self):
        self._nodes: dict = {}  # node_id -> RaftNode

    def register(self, node_id: str, raft_node):
        self._nodes[node_id] = raft_node

    def make_sender(self, from_id: str):
        async def send(peer_id: str, method: str, payload: dict) -> dict:
            target = self._nodes.get(peer_id)
            if target is None:
                raise ConnectionError(f"unknown peer {peer_id}")
            if method == "request_vote":
                return await target.handle_request_vote(payload)
            elif method == "append_entries":
                return await target.handle_append_entries(payload)
            raise ValueError(f"unknown method {method}")
        return send
