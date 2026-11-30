"""
Planning Poker - FastAPI + WebSockets
Run locally:  uvicorn app:app --reload --port 8000
"""
import random
import re
import statistics
import time
from pathlib import Path

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

BASE_DIR = Path(__file__).parent
SIZES = ["XS", "S", "M", "L", "XL", "XXL"]
DECK = SIZES + ["?", "☕"]
CODE_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"  # no look-alike chars
ROOM_TTL_SECONDS = 6 * 60 * 60  # drop empty rooms after 6 hours

app = FastAPI(title="Planning Poker")


class Player:
    def __init__(self, pid: str, name: str):
        self.id = pid
        self.name = name
        self.vote = None
        self.spectator = False
        self.ws: WebSocket | None = None

    @property
    def online(self) -> bool:
        return self.ws is not None


class Room:
    def __init__(self, code: str):
        self.code = code
        self.players: dict[str, Player] = {}
        self.revealed = False
        self.story = ""
        self.host_id: str | None = None
        self.last_active = time.time()

    def online_players(self):
        return [p for p in self.players.values() if p.online]

    def ensure_host(self):
        host = self.players.get(self.host_id)
        if host is None or not host.online:
            online = self.online_players()
            self.host_id = online[0].id if online else self.host_id

    def stats(self):
        votes = [p.vote for p in self.online_players() if p.vote is not None]
        idx = [SIZES.index(v) for v in votes if v in SIZES]
        result = {
            "counts": {c: votes.count(c) for c in DECK if c in votes},
            "total": len(votes),
            "consensus": len(votes) > 1 and len(set(votes)) == 1,
        }
        if idx:
            result.update(
                median=SIZES[statistics.median_high(idx)],
                low=SIZES[min(idx)],
                high=SIZES[max(idx)],
            )
        return result

    def view_for(self, me: Player) -> dict:
        players = []
        for p in self.online_players():
            players.append(
                {
                    "id": p.id,
                    "name": p.name,
                    "spectator": p.spectator,
                    "voted": p.vote is not None,
                    # other people's votes are only sent after the reveal
                    "vote": p.vote if self.revealed else None,
                }
            )
        return {
            "type": "state",
            "room": self.code,
            "story": self.story,
            "revealed": self.revealed,
            "host_id": self.host_id,
            "me": me.id,
            "my_vote": me.vote,
            "deck": DECK,
            "players": players,
            "stats": self.stats() if self.revealed else None,
        }


rooms: dict[str, Room] = {}


def purge_old_rooms():
    now = time.time()
    for code in [
        c
        for c, r in rooms.items()
        if not r.online_players() and now - r.last_active > ROOM_TTL_SECONDS
    ]:
        del rooms[code]


def new_code() -> str:
    while True:
        code = "".join(random.choices(CODE_ALPHABET, k=5))
        if code not in rooms:
            return code


async def broadcast(room: Room):
    room.last_active = time.time()
    room.ensure_host()
    for p in list(room.players.values()):
        if p.ws:
            try:
                await p.ws.send_json(room.view_for(p))
            except Exception:
                p.ws = None


@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept()
    room: Room | None = None
    player: Player | None = None
    try:
        while True:
            msg = await ws.receive_json()
            kind = msg.get("type")

            if kind == "ping":
                continue

            if kind == "join":
                name = str(msg.get("name", "")).strip()[:24]
                pid = str(msg.get("id", ""))[:64]
                if not name or not pid:
                    await ws.send_json({"type": "error", "message": "Enter your name to join."})
                    continue
                purge_old_rooms()
                code = re.sub(r"[^A-Z0-9]", "", str(msg.get("room", "")).upper())[:8]
                if msg.get("create") or not code:
                    code = new_code()
                    rooms[code] = Room(code)
                if code not in rooms:
                    await ws.send_json(
                        {"type": "error", "message": f"Room {code} doesn't exist. Check the code or create a new room."}
                    )
                    continue
                room = rooms[code]
                player = room.players.get(pid)
                if player is None:
                    player = Player(pid, name)
                    room.players[pid] = player
                else:
                    player.name = name
                    if player.ws is not None and player.ws is not ws:
                        try:
                            await player.ws.close()
                        except Exception:
                            pass
                player.ws = ws
                if room.host_id is None:
                    room.host_id = pid
                await broadcast(room)
                continue

            if room is None or player is None:
                continue

            if kind == "vote" and not room.revealed and not player.spectator:
                value = msg.get("value")
                player.vote = value if value in DECK and value != player.vote else None
            elif kind == "reveal" and player.id == room.host_id:
                room.revealed = True
            elif kind == "reset" and player.id == room.host_id:
                room.revealed = False
                for p in room.players.values():
                    p.vote = None
            elif kind == "story" and player.id == room.host_id:
                room.story = str(msg.get("value", ""))[:200]
            elif kind == "spectator":
                player.spectator = bool(msg.get("value"))
                if player.spectator:
                    player.vote = None
            elif kind == "host" and player.id == room.host_id:
                target = room.players.get(str(msg.get("value", "")))
                if target and target.online:
                    room.host_id = target.id
            await broadcast(room)

    except WebSocketDisconnect:
        pass
    except Exception:
        pass
    finally:
        if room and player and player.ws is ws:
            player.ws = None
            await broadcast(room)


@app.get("/healthz")
def healthz():
    return {"ok": True, "rooms": len(rooms)}


@app.get("/")
def index():
    return FileResponse(BASE_DIR / "static" / "index.html")


app.mount("/static", StaticFiles(directory=BASE_DIR / "static"), name="static")

if __name__ == "__main__":
    import os
    import uvicorn
    uvicorn.run("app:app", host="0.0.0.0", port=int(os.environ.get("PORT", 8000)), reload=True)