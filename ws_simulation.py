#!/usr/bin/env python3
"""Simulated LTP WebSocket feed for TARS testing.

This script opens a WebSocket server on ws://0.0.0.0:9000/ws and sends
symbol-price dictionaries at a steady cadence. It is compatible with
TARS service worker and frontend tick handling.

Usage:
  python3 simulated_ws.py
  python3 simulated_ws.py --interval 1.0 --symbols NIFTY,BANKNIFTY
"""

import argparse
import asyncio
import json
import math
import random
import re
from pathlib import Path
from datetime import datetime

import websockets

DEFAULT_SYMBOLS = ["NIFTY", "BANKNIFTY"]
OPTION_RE = re.compile(r"^NIFTY(\d+)(CE|PE)$")
TOKENDATA_FILE = Path("tokendata.json")


def load_symbols(symbols):
    if symbols:
        return [s.strip().upper() for s in symbols.split(",") if s.strip()]

    if TOKENDATA_FILE.exists():
        try:
            with TOKENDATA_FILE.open() as f:
                data = json.load(f)
            keys = [k.upper() for k in data.keys() if isinstance(k, str)]
            if "NIFTY" not in keys:
                keys.append("NIFTY")
            if "BANKNIFTY" not in keys:
                keys.append("BANKNIFTY")
            return keys
        except Exception:
            pass

    return DEFAULT_SYMBOLS.copy()


def parse_option_price(symbol, underlying_price):
    m = OPTION_RE.match(symbol)
    if not m:
        return max(1.0, underlying_price * 0.01)
    strike = float(m.group(1))
    kind = m.group(2)
    intrinsic = max(0.0, (underlying_price - strike) if kind == "CE" else (strike - underlying_price))
    moneyness = abs(underlying_price - strike) / max(strike, 1)
    time_value = 20 + underlying_price * 0.008 * math.sqrt(30 / 365)
    extrinsic = time_value * (1 + moneyness * 0.8)
    return max(1.0, intrinsic * 0.9 + extrinsic * 0.7)


class TickSimulator:
    def __init__(self, symbols, interval=1.0):
        self.interval = interval
        self.symbols = symbols
        self.prices = {}
        self.clients = set()
        random.seed(1)

        self._init_prices()

    def _init_prices(self):
        base = {"NIFTY": 26000.0, "BANKNIFTY": 60500.0}
        for symbol in self.symbols:
            if symbol == "NIFTY":
                self.prices[symbol] = base["NIFTY"]
            elif symbol == "BANKNIFTY":
                self.prices[symbol] = base["BANKNIFTY"]
            else:
                if symbol.startswith("NIFTY"):
                    self.prices[symbol] = parse_option_price(symbol, base["NIFTY"])
                else:
                    self.prices[symbol] = max(1.0, base["NIFTY"] * 0.01)

    def _drift(self, value, scale):
        factor = random.normalvariate(0, scale)
        return max(0.01, value * (1 + factor))

    def step(self):
        self.prices["NIFTY"] = self._drift(self.prices["NIFTY"], 0.0007)
        self.prices["BANKNIFTY"] = self._drift(self.prices["BANKNIFTY"], 0.0009)
        for symbol in self.symbols:
            if symbol in ("NIFTY", "BANKNIFTY"):
                continue
            if OPTION_RE.match(symbol):
                underlying = self.prices["NIFTY"]
                target = parse_option_price(symbol, underlying)
                self.prices[symbol] = self.prices[symbol] + (target - self.prices[symbol]) * 0.05
                self.prices[symbol] = self._drift(self.prices[symbol], 0.0025)
            else:
                self.prices[symbol] = self._drift(self.prices[symbol], 0.001)

    def snapshot(self):
        return {symbol: round(price, 2) for symbol, price in self.prices.items()}

    async def broadcast_loop(self):
        while True:
            await asyncio.sleep(self.interval)
            self.step()
            if not self.clients:
                continue
            payload = json.dumps(self.snapshot())
            dead = set()
            for ws in list(self.clients):
                try:
                    await ws.send(payload)
                except Exception:
                    dead.add(ws)
            self.clients -= dead

    async def handler(self, websocket):
        self.clients.add(websocket)
        await websocket.send(json.dumps(self.snapshot()))
        try:
            async for _ in websocket:
                pass
        finally:
            self.clients.discard(websocket)


async def main():
    parser = argparse.ArgumentParser(description="Simulated LTP WebSocket feed for TARS.")
    parser.add_argument("--interval", type=float, default=1.0, help="Seconds between tick broadcasts")
    parser.add_argument("--symbols", type=str, default=None, help="Comma-separated symbols to simulate")
    parser.add_argument("--port", type=int, default=9000, help="WebSocket port")
    parser.add_argument("--host", type=str, default="0.0.0.0", help="WebSocket host")
    args = parser.parse_args()

    symbols = load_symbols(args.symbols)
    print(f"[simulated_ws] starting on ws://{args.host}:{args.port}/ws")
    print(f"[simulated_ws] symbols: {', '.join(symbols)}")

    simulator = TickSimulator(symbols, interval=args.interval)
    async with websockets.serve(simulator.handler, args.host, args.port):
        await simulator.broadcast_loop()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("[simulated_ws] stopped")
