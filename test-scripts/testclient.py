#!/usr/bin/env python3
"""
Test client for the Binance WS Scraper server.

Usage:
  pip install websockets
  python3 test_client.py
  python3 test_client.py --symbols BTCUSDT ETHUSDT SOLUSDT
"""

import asyncio
import json
import argparse
import websockets
from datetime import datetime

WS_URL = "ws://localhost:8080/ws"


async def connect(symbols: list[str]):
    print(f"Connecting to {WS_URL}...")
    async with websockets.connect(WS_URL) as ws:
        print("Connected!\n")

        # Optionally subscribe to specific symbols
        if symbols:
            sub_msg = {"type": "subscribe", "symbols": symbols}
            await ws.send(json.dumps(sub_msg))
            print(f"Subscribed to: {symbols}\n")

        # Receive messages
        async for raw in ws:
            msg = json.loads(raw)
            msg_type = msg.get("type")

            if msg_type == "snapshot":
                pairs = msg.get("pairs", [])
                print(f"[SNAPSHOT] Received {len(pairs)} pairs")
                if pairs:
                    top = sorted(pairs, key=lambda x: float(x.get("quote_volume_24h", "0")), reverse=True)[:5]
                    print("  Top 5 by 24h volume:")
                    for p in top:
                        print(f"    {p['symbol']:12} ${p['price']:>15} | vol: ${float(p['quote_volume_24h']):>20,.0f}")
                print()

            elif msg_type == "tick":
                ts = datetime.fromtimestamp(msg["timestamp"] / 1000).strftime("%H:%M:%S.%f")[:-3]
                chg = float(msg.get("price_change_pct", "0"))
                arrow = "▲" if chg >= 0 else "▼"
                color = "\033[92m" if chg >= 0 else "\033[91m"
                reset = "\033[0m"
                print(
                    f"[{ts}] {msg['symbol']:12} "
                    f"${float(msg['price']):>14.6f}  "
                    f"{color}{arrow} {chg:+.2f}%{reset}  "
                    f"bid={msg['best_bid']}  ask={msg['best_ask']}"
                )

            elif msg_type == "subscribed":
                print(f"[ACK] Subscribed to {msg['symbol']}")

            elif msg_type == "error":
                print(f"[ERROR] {msg['message']}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--symbols", nargs="*", default=[], help="Filter to specific symbols")
    args = parser.parse_args()
    asyncio.run(connect([s.upper() for s in args.symbols]))