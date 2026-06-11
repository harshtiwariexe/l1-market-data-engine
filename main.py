import asyncio
import websockets  
import json

async def main():
    url = "wss://stream.binance.com:9443/ws/btcusdt@bookTicker"

    async with websockets.connect(url) as ws:
        while True:
            message = await ws.recv()
            data = json.loads(message)

            print(
    f"Symbol: {data['s']} | "
    f"Bid: {data['b']} ({data['B']}) | "
    f"Ask: {data['a']} ({data['A']}) | "
    f"Update ID: {data['u']}"
)

asyncio.run(main())