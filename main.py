import asyncio
import websockets
import json
from collections import deque

ticks = deque(maxlen=1000)

latest_book = {"bid": None, "ask": None}


async def consume_book():
    url = "wss://stream.binance.com:9443/ws/btcusdt@bookTicker"

    async with websockets.connect(url) as ws:
        while True:
            data = json.loads(await ws.recv())

            latest_book["bid"] = float(data["b"])
            latest_book["ask"] = float(data["a"])


async def consume_trade():
    url = "wss://stream.binance.com:9443/ws/btcusdt@trade"

    async with websockets.connect(url) as ws:
        while True:
            data = json.loads(await ws.recv())

            if latest_book["bid"] is None:
                continue

            tick = {
                "price": float(data["p"]),
                "qty": float(data["q"]),
                "timestamp": data["T"],
                "bid": latest_book["bid"],
                "ask": latest_book["ask"],
                "mid": (latest_book["bid"] + latest_book["ask"]) / 2,
            }

            ticks.append(tick)

            if len(ticks) > 0:
                total_price_volume = sum(t["price"] * t["qty"] for t in ticks)
                total_volume = sum(t["qty"] for t in ticks)

                vwap = total_price_volume / total_volume if total_volume > 0 else 0
            spread = tick["ask"] - tick["bid"]

            spread_trend = "N/A"

            if len(ticks) >= 100:

                recent_avg = sum(t["ask"] - t["bid"] for t in list(ticks)[-50:]) / 50

                old_avg = sum(t["ask"] - t["bid"] for t in list(ticks)[-100:-50]) / 50

                spread_trend = "Widening" if recent_avg > old_avg else "Tightening"

            velocity = 0

            if len(ticks) >= 100:

                newest = ticks[-1]
                oldest = ticks[-100]

                dt = (newest["timestamp"] - oldest["timestamp"]) / 1000

                if dt > 0:
                    velocity = (newest["mid"] - oldest["mid"]) / dt

            mid_change = 0

            if len(ticks) >= 2:
                mid_change = ticks[-1]["mid"] - ticks[-2]["mid"]

            print(
                f"Price={tick['price']:.2f} | "
                f"VWAP={vwap:.2f} | "
                f"Spread={spread:.4f} | "
                f"Mid={tick['mid']:.2f} | "
                f"Velocity={velocity:.4f} | "
                f"SpreadTrend={spread_trend}"
            )


async def main():
    await asyncio.gather(consume_book(), consume_trade())


asyncio.run(main())
