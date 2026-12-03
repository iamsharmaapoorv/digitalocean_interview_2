"""Liveness endpoint of the worker process.

A worker serves no traffic, so the platform cannot tell a healthy one from one whose
event loop is stuck, for example behind a handler that blocks. This listener answers
every HTTP request with 200 for as long as the loop is turning; when it stops answering,
the platform restarts the container and the reaper recovers the jobs it held.
"""

import asyncio
from contextlib import suppress

_RESPONSE = (
    b"HTTP/1.1 200 OK\r\n"
    b"Content-Type: text/plain\r\n"
    b"Content-Length: 3\r\n"
    b"Connection: close\r\n"
    b"\r\n"
    b"ok\n"
)
_READ_TIMEOUT_SECONDS = 2.0


async def _respond(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    with suppress(Exception):
        # Read the request headers first, so the client sees a clean close.
        await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), _READ_TIMEOUT_SECONDS)
        writer.write(_RESPONSE)
        await writer.drain()
    writer.close()


async def start_health_server(port: int, host: str = "0.0.0.0") -> asyncio.Server:
    return await asyncio.start_server(_respond, host, port)
