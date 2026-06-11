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

                print(
                    f"Price={tick['price']:.2f} | "
                    f"Time={tick["timestamp"]} |"
                    f"Qty={tick['qty']:.6f} | "
                    f"Bid={tick['bid']:.2f} | "
                    f"Ask={tick['ask']:.2f} | "
                    f"Mid={tick['mid']:.2f}"
                )


    async def main():
        await asyncio.gather(consume_book(), consume_trade())


    asyncio.run(main())
