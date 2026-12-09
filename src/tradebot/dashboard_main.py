"""Standalone web dashboard that reads from a running tradebot backend."""

from __future__ import annotations

import argparse
import asyncio
import base64
import hashlib
import json
import os
from urllib.parse import urlencode
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from .dashboard import PAGE


def parser() -> argparse.ArgumentParser:
    command = argparse.ArgumentParser(prog="tradebot-dashboard")
    command.add_argument("--backend-url", default=os.getenv("TRADEBOT_BACKEND_URL", "http://127.0.0.1:8008"),
                         help="URL for the continuously running tradebot backend")
    command.add_argument("--host", default="127.0.0.1")
    command.add_argument("--port", type=int, default=8010)
    return command


class DashboardServer:
    def __init__(self, backend_url: str) -> None:
        self.backend_url = backend_url.rstrip("/")

    def _dashboard_url(self, target: str) -> str:
        return self.backend_url + "/dashboard/api" + ("?" + target.partition("?")[2] if "?" in target else "")

    async def _proxy_dashboard(self, target: str) -> tuple[bytes, str]:
        # Preserve the browser query string while making a same-origin request
        # from the standalone UI to its data backend.
        url = self._dashboard_url(target)

        def request() -> bytes:
            with urlopen(Request(url, method="GET"), timeout=15) as response:
                return response.read()

        try:
            return await asyncio.to_thread(request), "200 OK"
        except (HTTPError, URLError, TimeoutError) as exc:
            return json.dumps({"error": f"backend unavailable: {exc}"}).encode(), "502 Bad Gateway"

    async def _control_job(self, action: str, uid: str) -> dict[str, object]:
        if action not in {"pause", "resume", "cancel"} or not uid:
            return {"type": "result", "ok": False, "error": "invalid job control request"}
        url = f"{self.backend_url}/trader/job/{action}/{uid}"

        def request() -> None:
            with urlopen(Request(url, data=b"{}", method="POST", headers={"Content-Type": "application/json"}), timeout=15):
                return None

        try:
            await asyncio.to_thread(request)
            return {"type": "result", "ok": True, "action": action, "uid": uid}
        except (HTTPError, URLError, TimeoutError) as exc:
            return {"type": "result", "ok": False, "error": f"backend rejected {action}: {exc}"}

    @staticmethod
    async def _read_frame(reader: asyncio.StreamReader) -> tuple[int, bytes]:
        first, second = await reader.readexactly(2)
        opcode, masked, length = first & 0x0F, bool(second & 0x80), second & 0x7F
        if length == 126:
            length = int.from_bytes(await reader.readexactly(2), "big")
        elif length == 127:
            length = int.from_bytes(await reader.readexactly(8), "big")
        if length > 1_000_000:
            raise ValueError("websocket frame is too large")
        if not masked:
            raise ValueError("client websocket frames must be masked")
        mask, payload = await reader.readexactly(4), await reader.readexactly(length)
        return opcode, bytes(value ^ mask[index % 4] for index, value in enumerate(payload))

    @staticmethod
    async def _write_frame(writer: asyncio.StreamWriter, payload: bytes, opcode: int = 1) -> None:
        if len(payload) < 126:
            header = bytes((0x80 | opcode, len(payload)))
        elif len(payload) < 65536:
            header = bytes((0x80 | opcode, 126)) + len(payload).to_bytes(2, "big")
        else:
            header = bytes((0x80 | opcode, 127)) + len(payload).to_bytes(8, "big")
        writer.write(header + payload)
        await writer.drain()

    async def _websocket_session(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        filters: dict[str, str] = {}
        changed = asyncio.Event()
        changed.set()
        write_lock = asyncio.Lock()

        async def send(message: dict[str, object]) -> None:
            async with write_lock:
                await self._write_frame(writer, json.dumps(message, separators=(",", ":")).encode())

        async def receive() -> None:
            nonlocal filters
            while True:
                opcode, payload = await self._read_frame(reader)
                if opcode == 8:
                    return
                if opcode == 9:
                    async with write_lock:
                        await self._write_frame(writer, payload, opcode=10)
                    continue
                if opcode != 1:
                    continue
                try:
                    message = json.loads(payload)
                except json.JSONDecodeError:
                    await send({"type": "result", "ok": False, "error": "invalid JSON message"})
                    continue
                if message.get("type") == "subscribe":
                    incoming = message.get("filters", {})
                    filters = {key: str(value) for key, value in incoming.items() if key in {"asset_class", "status", "search"} and value}
                    changed.set()
                elif message.get("type") == "job":
                    await send(await self._control_job(str(message.get("action", "")), str(message.get("uid", ""))))
                else:
                    await send({"type": "result", "ok": False, "error": "unsupported message type"})

        async def publish() -> None:
            previous: bytes | None = None
            while True:
                target = "/api/dashboard" + ("?" + urlencode(filters) if filters else "")
                raw, _ = await self._proxy_dashboard(target)
                if raw != previous or changed.is_set():
                    await send({"type": "snapshot", "data": json.loads(raw)})
                    previous = raw
                    changed.clear()
                await asyncio.sleep(0.5)

        receiver, publisher = asyncio.create_task(receive()), asyncio.create_task(publish())
        done, pending = await asyncio.wait((receiver, publisher), return_when=asyncio.FIRST_COMPLETED)
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
        for task in done:
            task.result()

    async def handler(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            request_line = (await reader.readline()).decode().strip()
            method, target, _ = request_line.split()
            headers: dict[str, str] = {}
            while line := (await reader.readline()).decode().strip():
                key, value = line.split(":", 1)
                headers[key.lower()] = value.strip()
            if target.split("?", 1)[0] == "/ws" and headers.get("upgrade", "").lower() == "websocket":
                key = headers.get("sec-websocket-key")
                if not key:
                    raise ValueError("missing websocket key")
                accept = base64.b64encode(hashlib.sha1((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()).digest()).decode()
                writer.write(f"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n".encode())
                await writer.drain()
                try:
                    await self._websocket_session(reader, writer)
                except (asyncio.IncompleteReadError, ConnectionError, ValueError):
                    pass
                finally:
                    writer.close()
                    try:
                        await writer.wait_closed()
                    except ConnectionError:
                        pass
                return
            if method != "GET":
                raw, status, content_type = b'{"error":"GET required"}', "405 Method Not Allowed", "application/json"
            elif target.split("?", 1)[0] in ("/", "/dashboard"):
                raw, status, content_type = PAGE.encode(), "200 OK", "text/html; charset=utf-8"
            elif target.split("?", 1)[0] == "/api/dashboard":
                raw, status = await self._proxy_dashboard(target)
                content_type = "application/json"
            else:
                raw, status, content_type = b'{"error":"not found"}', "404 Not Found", "application/json"
        except Exception as exc:
            raw, status, content_type = json.dumps({"error": str(exc)}).encode(), "400 Bad Request", "application/json"
        writer.write(f"HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {len(raw)}\r\nConnection: close\r\n\r\n".encode() + raw)
        await writer.drain()
        writer.close()
        await writer.wait_closed()

    async def serve(self, host: str, port: int) -> None:
        server = await asyncio.start_server(self.handler, host, port)
        async with server:
            await server.serve_forever()


def main() -> None:
    args = parser().parse_args()
    asyncio.run(DashboardServer(args.backend_url).serve(args.host, args.port))
