import asyncio
import json
import os
import re
import time
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

BASE_DIR = Path(__file__).resolve().parent
ROOM_RE = re.compile(r"^[A-Za-z0-9_-]{3,32}$")
MAX_MESSAGE_CHARS = 8192

# A room keeps its latest control state while at least one participant remains.
rooms = {}  # room_id -> {"clients": set[WebSocket], "state": dict}
rooms_lock = asyncio.Lock()
INITIAL_STATE = {"action": "pause", "currentTime": 0.0, "paused": True, "sentAt": 0}

app = FastAPI(title="پروژه میو (Mew Watch Party)")  # Local Video Watch Party -> Mew Watch Party
app.mount("/static", StaticFiles(directory=BASE_DIR / "static"), name="static")

@app.get("/")
async def home():
    return FileResponse(BASE_DIR / "static" / "index.html")

async def send_json(socket: WebSocket, data: dict):
    await socket.send_text(json.dumps(data, separators=(",", ":")))

@app.websocket("/ws/{room_id}")
async def room_socket(websocket: WebSocket, room_id: str):
    if not ROOM_RE.fullmatch(room_id):
        await websocket.close(code=1008, reason="Invalid room ID")
        return
    await websocket.accept()
    async with rooms_lock:
        room = rooms.setdefault(room_id, {"clients": set(), "state": dict(INITIAL_STATE)})
        if len(room["clients"]) >= 2:
            full = True
            state = None
        else:
            full = False
            room["clients"].add(websocket)
            state = dict(room["state"])
    if full:
        await send_json(websocket, {"type": "room_full", "message": "اتاق فقط برای دو نفر است."})
        await websocket.close(code=4001, reason="Room is full")
        return

    try:
        await send_json(websocket, {"type": "welcome", "room": room_id, "state": state})
        while True:
            raw = await websocket.receive_text()
            if len(raw) > MAX_MESSAGE_CHARS:
                await send_json(websocket, {"type": "error", "message": "پیام بیش از حد بزرگ است."})
                continue
            try:
                message = json.loads(raw)
            except (json.JSONDecodeError, TypeError):
                await send_json(websocket, {"type": "error", "message": "پیام نامعتبر است."})
                continue
            if not isinstance(message, dict):
                continue
            msg_type = message.get("type")
            action = message.get("action")

            # Chat messages are relayed to the partner only; they must not
            # touch the room playback state (currentTime / paused).
            if msg_type == "chat" or action == "chat":
                payload = message.get("payload")
                payload = payload if isinstance(payload, dict) else message
                text = payload.get("text", "")
                if not isinstance(text, str):
                    continue
                text = text.strip()
                text = text[:1000]
                if not text:
                    continue
                try:
                    stime = payload.get("time")
                    ts = int(stime) if isinstance(stime, (int, float)) else int(time.time() * 1000)
                except (TypeError, ValueError):
                    ts = int(time.time() * 1000)
                async with rooms_lock:
                    current = rooms.get(room_id)
                    if current is None or websocket not in current["clients"]:
                        break
                    peers = [peer for peer in current["clients"] if peer is not websocket]
                chat_payload = {"text": text, "sender": "partner", "time": ts}
                outgoing_chat = {"type": "chat", "action": "chat", "payload": chat_payload, **chat_payload}
                for peer in peers:
                    try:
                        await send_json(peer, outgoing_chat)
                    except Exception:
                        pass
                continue

            if msg_type != "control":
                continue
            if action not in {"play", "pause", "seek", "sync"}:
                continue
            try:
                current_time = float(message.get("currentTime", 0))
            except (TypeError, ValueError):
                continue
            if not (0 <= current_time < 1_000_000_000):
                continue
            paused = bool(message.get("paused", action == "pause"))
            outgoing = {
                "type": "control", "action": action,
                "currentTime": current_time, "paused": paused,
                "sentAt": int(time.time() * 1000)
            }
            async with rooms_lock:
                current = rooms.get(room_id)
                if current is None or websocket not in current["clients"]:
                    break
                current["state"] = outgoing
                peers = [peer for peer in current["clients"] if peer is not websocket]
            # The sender is deliberately excluded to avoid network echo loops.
            for peer in peers:
                try:
                    await send_json(peer, outgoing)
                except Exception:
                    pass
    except WebSocketDisconnect:
        pass
    except Exception:
        # A broken client must not leave a stale slot in its room.
        pass
    finally:
        async with rooms_lock:
            current = rooms.get(room_id)
            if current:
                current["clients"].discard(websocket)
                if not current["clients"]:
                    rooms.pop(room_id, None)
