from pathlib import Path
from typing import Dict, Set
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
import uvicorn

app = FastAPI()
BASE_DIR = Path(__file__).parent

# ── In-memory state ──────────────────────────────────────────
rooms: Dict[str, Set[str]]        = {}   # room_id  -> set of peer_ids
connections: Dict[str, WebSocket] = {}   # peer_id  -> websocket
peer_rooms: Dict[str, str]        = {}   # peer_id  -> room_id
peer_names: Dict[str, str]        = {}   # peer_id  -> display name
room_meta:  Dict[str, dict]       = {}   # room_id  -> {name, host}


# ── Helpers ──────────────────────────────────────────────────

async def send_to(peer_id: str, message: dict):
    """Send a JSON message to one specific peer."""
    if peer_id in connections:
        try:
            await connections[peer_id].send_json(message)
        except Exception:
            pass


async def broadcast(room_id: str, message: dict, skip_id: str = None):
    """Broadcast a JSON message to everyone in a room."""
    for pid in list(rooms.get(room_id, [])):
        if pid != skip_id:
            await send_to(pid, message)


def room_list_payload():
    """Return summary info about all active rooms (for the lobby)."""
    result = []
    for rid, peers in rooms.items():
        meta = room_meta.get(rid, {})
        result.append({
            "id":    rid,
            "name":  meta.get("name", rid),
            "count": len(peers),
            "host":  meta.get("host", ""),
        })
    return result


# ── HTTP Routes ──────────────────────────────────────────────

@app.get("/")
async def home():
    return FileResponse(BASE_DIR / "templates" / "index.html")

@app.get("/room/{room_id}")
async def room_page(room_id: str):
    return FileResponse(BASE_DIR / "templates" / "index.html")


# ── WebSocket ────────────────────────────────────────────────

@app.websocket("/ws/{room_id}/{peer_id}")
async def websocket_handler(websocket: WebSocket, room_id: str, peer_id: str):
    await websocket.accept()
    connections[peer_id] = websocket

    if room_id not in rooms:
        rooms[room_id] = set()

    # Tell the joining peer who is already here
    existing_peers = list(rooms[room_id])
    existing_names = {pid: peer_names.get(pid, "Guest") for pid in existing_peers}
    await send_to(peer_id, {
        "type":  "room-info",
        "peers": existing_peers,
        "names": existing_names,
        "meta":  room_meta.get(room_id, {}),
    })

    # Notify everyone else someone joined
    await broadcast(room_id, {
        "type":   "peer-joined",
        "peerId": peer_id,
    }, skip_id=peer_id)

    rooms[room_id].add(peer_id)
    peer_rooms[peer_id] = room_id

    print(f"[+] {peer_id} joined '{room_id}'  ({len(rooms[room_id])} in room)")

    try:
        while True:
            data = await websocket.receive_json()
            msg_type = data.get("type")

            # WebRTC signalling
            if msg_type == "offer":
                await send_to(data["target"], {
                    "type": "offer", "from": peer_id, "offer": data["offer"],
                })

            elif msg_type == "answer":
                await send_to(data["target"], {
                    "type": "answer", "from": peer_id, "answer": data["answer"],
                })

            elif msg_type == "ice-candidate":
                await send_to(data["target"], {
                    "type": "ice-candidate", "from": peer_id, "candidate": data["candidate"],
                })

            # Peer announces its name
            elif msg_type == "set-name":
                name = data.get("name", "Guest")[:30]
                peer_names[peer_id] = name
                if room_id not in room_meta:
                    room_meta[room_id] = {
                        "name": data.get("roomName", room_id)[:40],
                        "host": name,
                    }
                await broadcast(room_id, {
                    "type": "peer-name", "peerId": peer_id, "name": name,
                }, skip_id=peer_id)

            # Chat
            elif msg_type == "chat":
                await broadcast(room_id, {
                    "type":    "chat",
                    "from":    peer_id,
                    "name":    peer_names.get(peer_id, "Guest"),
                    "message": data.get("message", ""),
                })

            # Mute / camera state
            elif msg_type == "media-state":
                await broadcast(room_id, {
                    "type":  "media-state",
                    "from":  peer_id,
                    "audio": data.get("audio"),
                    "video": data.get("video"),
                }, skip_id=peer_id)

            # Raise / lower hand
            elif msg_type == "hand":
                await broadcast(room_id, {
                    "type":   "hand",
                    "from":   peer_id,
                    "name":   peer_names.get(peer_id, "Guest"),
                    "raised": data.get("raised", False),
                })

            # Lobby requests current room list
            elif msg_type == "get-rooms":
                await send_to(peer_id, {
                    "type":  "room-list",
                    "rooms": room_list_payload(),
                })

            elif msg_type == "leave":
                break

    except WebSocketDisconnect:
        pass

    finally:
        rooms.get(room_id, set()).discard(peer_id)
        if room_id in rooms and not rooms[room_id]:
            del rooms[room_id]
            room_meta.pop(room_id, None)

        connections.pop(peer_id, None)
        peer_rooms.pop(peer_id, None)
        peer_names.pop(peer_id, None)

        await broadcast(room_id, {"type": "peer-left", "peerId": peer_id})
        print(f"[-] {peer_id} left '{room_id}'")


if __name__ == "__main__":
    print("=" * 45)
    print("  VideoCall  →  http://localhost:8000")
    print("=" * 45)
    uvicorn.run("server:app", host="0.0.0.0", port=8000, reload=True)
