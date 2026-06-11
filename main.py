import asyncio
import websockets
import json
from collections import deque
from typing import Set

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
import uvicorn

app = FastAPI()
app.add_middleware(
    CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"]
)


ticks: deque = deque(maxlen=1000)

latest_book: dict = {"bid": None, "ask": None}

clients: Set[WebSocket] = set()

_vwap_pv: float = 0.0
_vwap_v: float = 0.0


async def broadcast(payload: dict) -> None:
    dead: set[WebSocket] = set()
    for client in clients:
        try:
            await client.send_json(payload)
        except:
            dead.add(client)

    clients.difference_update(dead)


@app.websocket("/ws")
async def ws_endpoint(websocket: WebSocket) -> None:
    await websocket.accept()
    client.add(websocket)

    try:
        while True:
            await asyncio.sleep(10)
    except WebSocketDisconnect:
        pass
    finally:
        clients.discard(websocket)


async def consume_book() -> None:
    url = "wss://stream.binance.com:9443/ws/btcusdt@bookTicker"

    while True:
        try:
            async with websockets.connect(url) as ws:
                while True:
                    data = json.loads(await ws.recv())
                    latest_book["bid"] = float(data["b"])
                    latest_book["ask"] = float(data["a"])
        except Exception as exc:
            print(f"[BOOK] Reconnecting after error: {exc}")
            await asyncio.sleep(1)


async def consume_trade() -> None:
    global _vwap_pv, _vwap_v
    url = "wss://stream.binance.com:9443/ws/btcusdt@trade"

    while True:
        try:
            async with websockets.connect(url) as ws:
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
                    recent = sum(t["ask"] - t["bid"] for t in list(ticks)[-50:]) / 50
                    old = sum(t["ask"] - t["bid"] for t in list(ticks)[-100:-50]) / 50
                    spread_trend = "Widening" if recent > old else "Tightening"

                # ── Mid-price velocity ($/s over last 10 ticks) ───────
                velocity = 0.0
                if len(ticks) >= 10:
                    newest = ticks[-1]
                    oldest = ticks[-10]
                    dt = (newest["ts"] - oldest["ts"]) / 1_000
                    if dt > 0:
                        velocity = (newest["mid"] - oldest["mid"]) / dt

                # ── Tick-over-tick mid change ─────────────────────────
                mid_change = 0.0
                if len(ticks) >= 2:
                    mid_change = ticks[-1]["mid"] - ticks[-2]["mid"]

                await broadcast(
                    {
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
                )

        except Exception as exc:
            print(f"[trade] reconnecting after error: {exc}")
            await asyncio.sleep(1)


@app.on_event("startup")
async def startup() -> None:
    asyncio.create_task(consume_book())
    asyncio.create_task(consume_trade())


if __name__ == "__main__":
    uvicorn.run("server:app", host="0.0.0.0", port=8000, log_level="warning")
