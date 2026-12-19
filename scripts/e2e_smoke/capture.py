"""Loopback-only webhook capture for an eventual guarded smoke runner."""

from __future__ import annotations

import os
from pathlib import Path

from aiohttp import web


class AlertCapture:
    """Store webhook bodies in memory for the run's evidence summary."""

    def __init__(self, directory: Path | None = None) -> None:
        self.bodies: list[bytes] = []
        self._directory = directory
        self._runner: web.AppRunner | None = None
        self.url = ""

    async def _receive(self, request: web.Request) -> web.Response:
        body = await request.read()
        if self._directory is not None:
            path = self._directory / f"alert-{len(self.bodies):06d}.json"
            with path.open("xb") as stream:
                stream.write(body)
                stream.flush()
                os.fsync(stream.fileno())
        self.bodies.append(body)
        return web.Response(status=204)

    async def start(self) -> None:
        """Start a listener on an OS-selected IPv4 loopback port."""
        app = web.Application(client_max_size=1024 * 1024)
        app.router.add_post("/alerts", self._receive)
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, "127.0.0.1", 0)
        try:
            await site.start()
        except BaseException:
            await runner.cleanup()
            raise
        address = runner.addresses[0]
        self.url = f"http://127.0.0.1:{address[1]}/alerts"
        self._runner = runner

    async def close(self) -> None:
        """Stop the listener and release its socket."""
        if self._runner is not None:
            await self._runner.cleanup()
            self._runner = None
