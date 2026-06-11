import asyncio
import json
import websockets
from collections import deque
from contextlib import asynccontextmanager
from typing import Set

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
import uvicorn

ticks: deque = deque(maxlen=1000)
latest_book: dict = {"bid": None, "ask": None}
clients: Set[WebSocket] = set()

_vwap_pv: float = 0.0
_vwap_v: float = 0.0


async def broadcast(payload: dict) -> None:
    dead: Set[WebSocket] = set()
    for client in clients:
        try:
            await client.send_json(payload)
        except Exception:
            dead.add(client)
    clients.difference_update(dead)


async def consume_book() -> None:
    url = "wss://stream.binance.com:9443/ws/btcusdt@bookTicker"
    print("[book] starting...")
    while True:
        try:
            async with websockets.connect(url) as ws:
                print("[book] connected to Binance")
                while True:
                    data = json.loads(await ws.recv())
                    latest_book["bid"] = float(data["b"])
                    latest_book["ask"] = float(data["a"])
        except Exception as exc:
            print(f"[book] error: {exc}  — retrying in 2s")
            await asyncio.sleep(2)


async def consume_trade() -> None:
    global _vwap_pv, _vwap_v

    url = "wss://stream.binance.com:9443/ws/btcusdt@trade"
    print("[trade] starting...")
    while True:
        try:
            async with websockets.connect(url) as ws:
                print("[trade] connected to Binance")
                while True:
                    data = json.loads(await ws.recv())

                    if latest_book["bid"] is None:
                        continue

                    price = float(data["p"])
                    qty = float(data["q"])
                    ts = data["T"]
                    bid = latest_book["bid"]
                    ask = latest_book["ask"]
                    mid = (bid + ask) / 2.0

                    tick = {
                        "price": price,
                        "qty": qty,
                        "ts": ts,
                        "bid": bid,
                        "ask": ask,
                        "mid": mid,
                    }
                    ticks.append(tick)

                    _vwap_pv += price * qty
                    _vwap_v += qty
                    vwap = _vwap_pv / _vwap_v

                    spread = ask - bid
                    spread_bps = (spread / mid) * 10_000

                    spread_trend = "N/A"
                    if len(ticks) >= 100:
                        recent = (
                            sum(t["ask"] - t["bid"] for t in list(ticks)[-50:]) / 50
                        )
                        old = (
                            sum(t["ask"] - t["bid"] for t in list(ticks)[-100:-50]) / 50
                        )
                        spread_trend = "Widening" if recent > old else "Tightening"

                    velocity = 0.0
                    if len(ticks) >= 10:
                        n2, o2 = ticks[-1], ticks[-10]
                        dt = (n2["ts"] - o2["ts"]) / 1_000
                        if dt > 0:
                            velocity = (n2["mid"] - o2["mid"]) / dt

                    mid_change = 0.0
                    if len(ticks) >= 2:
                        mid_change = ticks[-1]["mid"] - ticks[-2]["mid"]

                    payload = {
                        "price": price,
                        "qty": qty,
                        "bid": bid,
                        "ask": ask,
                        "mid": mid,
                        "spread": spread,
                        "spread_bps": spread_bps,
                        "vwap": vwap,
                        "velocity": velocity,
                        "mid_change": mid_change,
                        "spread_trend": spread_trend,
                        "ts": ts,
                    }

                    if clients:
                        await broadcast(payload)

        except Exception as exc:
            print(f"[trade] error: {exc}  — retrying in 2s")
            await asyncio.sleep(2)


@asynccontextmanager
async def lifespan(app: FastAPI):
    print("[server] starting background tasks")
    t1 = asyncio.create_task(consume_book())
    t2 = asyncio.create_task(consume_trade())
    yield
    t1.cancel()
    t2.cancel()


app = FastAPI(lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/health")
async def health():
    return {
        "status": "ok",
        "clients": len(clients),
        "ticks": len(ticks),
        "book": latest_book,
    }


@app.websocket("/ws")
async def ws_endpoint(websocket: WebSocket) -> None:
    await websocket.accept()
    clients.add(websocket)
    print(f"[ws] client connected  (total: {len(clients)})")
    try:

        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        clients.discard(websocket)
        print(f"[ws] client disconnected  (total: {len(clients)})")


if __name__ == "__main__":
    uvicorn.run("main:app", host="0.0.0.0", port=8000, log_level="info")
