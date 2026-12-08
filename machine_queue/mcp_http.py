"""The MCP face over streamable HTTP, served by the aggregator itself at /mcp (gateway.py).

Agents connect straight to it (`claude mcp add --transport http machine-queue http://127.0.0.1:8790/mcp
--header "Authorization: Bearer <gateway token>"`), so no bridge process runs per session. It is the same
Bridge the stdio shim uses, over the aggregator core instead of HTTP. The gateway's own middleware checks
the token, the Host header and Origin before a request reaches it."""
import contextlib
import functools

import anyio
from mcp.server.lowlevel import NotificationOptions
from mcp.server.streamable_http_manager import StreamableHTTPSessionManager

from .mcp_server import Bridge, CoreBackend, build_server, watch_registry


class MCPFace:
    """An ASGI app for /mcp; enter running() for the life of the server."""

    def __init__(self, aggregator, watch_interval=10):
        self.bridge = Bridge(CoreBackend(aggregator))
        self.server, self.sessions = build_server(self.bridge)
        # Tell clients the tool list changes, so they listen for tools/list_changed.
        self.server.create_initialization_options = functools.partial(
            self.server.create_initialization_options, NotificationOptions(tools_changed=True))
        self.manager = StreamableHTTPSessionManager(app=self.server)
        self.watch_interval = watch_interval

    async def __call__(self, scope, receive, send):
        await self.manager.handle_request(scope, receive, send)

    @contextlib.asynccontextmanager
    async def running(self):
        async with self.manager.run(), anyio.create_task_group() as tg:
            tg.start_soon(watch_registry, self.bridge, self.sessions, self.watch_interval)
            yield
            tg.cancel_scope.cancel()
