#!/usr/bin/env python3
"""
binance_scalp_bot.py  --  LIVE SIGNALS PLATFORM (signals only, no trading)
==========================================================================

A small website that watches every Binance USDⓈ-M perpetual futures coin in
real time and shows, on one screen, which coins to SHORT and which to LONG.

THIS PROGRAM CANNOT TRADE. It needs NO API keys, never places an order, and
never touches an account -- it only reads Binance's PUBLIC market data. (The
earlier trading version of this file, v4.1, was kept separately as
binance_scalp_bot_v4.1_trading_backup.py.) Balance, open positions, trade
history and leverage no longer exist anywhere in this program.

--------------------------------------------------------------------------
QUICK START (on your own PC, to try it)
--------------------------------------------------------------------------
    pip install starlette uvicorn openpyxl
    python binance_scalp_bot.py
    -> open http://localhost:8080   (the owner password is printed at start
       unless you set PLATFORM_ADMIN_PASSWORD)

To run it 24/7 in the cloud, see DEPLOY.md (Docker + automatic HTTPS).

--------------------------------------------------------------------------
HOW IT STAYS LIVE (no refreshing, no 20-coin limit)
--------------------------------------------------------------------------
  * Binance PUSHES a 1-minute-candle update for every coin over WebSocket
    (wss://fstream.binance.com/market/stream -- the new routed address; the
    old wss://fstream.binance.com/ws and /stream addresses were switched off on
    2026-04-23). ~500 coins are watched at once at no extra request cost.
  * The server pushes changes to your browser over a live connection
    (Server-Sent Events) -- the page updates in place, the moment a signal
    changes. There is no 3-second reload.
  * If the WebSocket is unreachable, it falls back to polling the 40 hottest
    coins every 3 seconds and says so on the page.
  * 5m/15m/30m "higher timeframe" reads are fetched only for coins that are
    already close to a signal (cached 30s), to stay far below Binance's limits.

--------------------------------------------------------------------------
THE SIGNALS  (same idea both ways; LONG is the mirror image)
--------------------------------------------------------------------------
  SHORT  = price rose >= pump threshold (default 8%) over the last 15 minutes
           AND the current 1-minute candle is red (the pump is stalling).
           This is the strategy that was reverse-engineered from your trades.
  LONG   = price fell >= dump threshold (default 8%) over the last 15 minutes
           AND the current 1-minute candle is green (the dump is bouncing).
           EXPERIMENTAL: it was NOT in the original trades and has never been
           tested. Dumps can keep falling ("catching a falling knife"), so the
           page labels it experimental and the bot logs every LONG signal with
           what happened next, so it can be judged on real data before anyone
           trusts it.
  CLOSENESS %: how near a coin is to a signal. min(move / threshold, 1) x 100
           when the candle already agrees, x 85 when it doesn't yet. 100% only
           when BOTH conditions are met = a live signal.

--------------------------------------------------------------------------
WHO CAN SEE THE SITE
--------------------------------------------------------------------------
  * You (owner): password in env PLATFORM_ADMIN_PASSWORD -> /login, /admin.
  * Closed group of friends: they request access on the sign-up form (email),
    you approve them at /admin, and each gets a personal private link
    (https://your-site/?key=...). You can revoke any link at any time. The
    number of friends is capped (--max-users, default 10). If you set SMTP_*
    environment variables the link is e-mailed automatically; otherwise you
    copy it from /admin and send it yourself.

--------------------------------------------------------------------------
FILES IT WRITES (all in --data-dir, default: next to this script)
--------------------------------------------------------------------------
  signals_log.csv            every near-signal/signal (SHORT and LONG) + what the
                             price did over the next 60 minutes (1/5/15/30/60m
                             change, max up/down, and whether the take-profit or
                             stop-loss distance was hit FIRST), from historical
                             candles, so outages leave no holes
  market_snapshots_DATE.csv  the 30 nearest-to-signal coins every 10 seconds
  bot_events.csv             start / stop / feed lost / feed back / gaps
  signals_pending.json       unfinished events, resumed after a restart
  platform_users.json        friend list and access links (keep this private!)

Not financial advice. Automated pattern alerts from a small, unvalidated
sample (90 historical trades, 8 losses). Crypto futures can lose money fast.
"""

from __future__ import annotations

import argparse
import asyncio
import base64
import csv
import hashlib
import heapq
import hmac
import html as htmllib
import json
import os
import random
import re
import secrets
import smtplib
import ssl
import struct
import sys
import time
import urllib.error
import urllib.request
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from email.message import EmailMessage
from urllib.parse import parse_qs, quote, urlencode, urlsplit

def _import_deps():
    global uvicorn, Starlette, MutableHeaders, Middleware, HTMLResponse, JSONResponse
    global PlainTextResponse, RedirectResponse, StreamingResponse, Route
    import uvicorn
    from starlette.applications import Starlette
    from starlette.datastructures import MutableHeaders
    from starlette.middleware import Middleware
    from starlette.responses import HTMLResponse, JSONResponse, PlainTextResponse, RedirectResponse, StreamingResponse
    from starlette.routing import Route


try:
    _import_deps()
except ImportError:
    # First run on a PC: install the three small helper packages automatically, then continue.
    import subprocess
    print("First run: installing the helper packages (starlette, uvicorn, openpyxl) - about a minute...")
    r = subprocess.run([sys.executable, "-m", "pip", "install", "--quiet", "starlette", "uvicorn", "openpyxl"])
    try:
        if r.returncode != 0:
            raise ImportError
        _import_deps()
        print("Installed.\n")
    except ImportError:
        sys.exit("Could not install the helper packages automatically. Run this once, then start again:\n"
                 "    python -m pip install starlette uvicorn openpyxl")

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))

NETWORKS = {
    # kline streams live on the /market route since the 2026 WebSocket split
    "live": {"rest": "https://fapi.binance.com",
             "ws": "wss://fstream.binance.com/market/stream"},
}

MAJORS = ("BTCUSDT", "ETHUSDT", "BNBUSDT", "SOLUSDT", "XRPUSDT", "ADAUSDT", "DOGEUSDT",
          "TRXUSDT", "DOTUSDT", "MATICUSDT", "LTCUSDT", "AVAXUSDT", "LINKUSDT", "ATOMUSDT")


@dataclass
class Config:
    network: str = "live"
    host: str = "0.0.0.0"
    port: int = 8080
    rest_base: str = ""               # override (tests); default from NETWORKS
    ws_base: str = ""
    # ---- signal rules ----
    direction: str = "both"           # "short", "long" or "both"
    pump_threshold_pct: float = 8.0   # SHORT: rise needed over the lookback window
    dump_threshold_pct: float = 8.0   # LONG: fall needed over the lookback window
    lookback_min: int = 15
    min_24h_quote_volume: float = 5_000_000.0
    exclude: tuple = MAJORS
    include_only: tuple = ()
    # ---- display ----
    display_per_side: int = 8         # nearest-to-signal coins shown in each of the SHORT / LONG panels
    push_interval_sec: float = 0.02   # only a safety gap (20 ms) between pushes; updates are driven by each Binance tick, not by a timer
    # ---- higher-timeframe context ----
    mtf_enabled: bool = True
    mtf_timeframes: tuple = ("5m", "15m", "30m")
    mtf_lookback_candles: int = 4
    mtf_min_closeness: float = 50.0
    mtf_cache_sec: float = 30.0
    mtf_max_coins: int = 40
    # ---- analysis reference distances (price %, NOT leveraged): where a take-profit /
    #      stop-loss would sit. Used only to label outcomes in signals_log.csv. ----
    tp_price_pct: float = 2.0
    sl_price_pct: float = 3.0
    # ---- trade-plan rules (derived from 362 real positions, Aug-Oct 2026; see README) ----
    # The ONE lever the data supports is SIZE. Everything below is guidance shown on the page;
    # the bot never trades. risk_pct is the share of the account you accept to lose if price
    # runs disaster_pct against the first entry.
    context_min: int = 60             # candles of history kept per coin (pump over the last hour)
    risk_pct: float = 2.0             # % of account at risk at the disaster level
    disaster_pct: float = 15.0        # catastrophe-insurance stop distance (price %, adverse)
    hot_pump60_pct: float = 20.0      # 60-min pump at/above this = PARABOLIC (quarter size)
    elev_pump60_pct: float = 12.0     # 60-min pump at/above this = ELEVATED (half size)
    elev_chg24_pct: float = 60.0      # 24h change at/above this = ELEVATED (half size)
    tp_zone_low_pct: float = 1.0      # target zone, price %
    tp_zone_high_pct: float = 2.0
    review_min: int = 15              # plan clock: fast trades (<=15 min) made +$3.3k of the +$3.3k
    slow_min: int = 60                # beyond this the real record was -$5.5k (63 trades)
    early_adverse_pct: float = 3.0    # adverse move within 10 min = danger population
    max_open: int = 2                 # open positions at once
    leverage_rec: int = 5             # isolated, <= this leverage
    funding_warn_pct: float = 0.05    # warn when a short would PAY at least this much funding
    funding_refresh_sec: float = 60.0
    # ---- data collection ----
    log_min_closeness: float = 70.0
    signals_log_path: str = "signals_log.csv"
    pending_state_path: str = "signals_pending.json"
    events_log_path: str = "bot_events.csv"
    snapshot_path: str = "market_snapshots.csv"
    snapshot_interval_sec: float = 10.0
    snapshot_top_n: int = 30
    # ---- Excel history workbook: every signal + outcome, rebuilt from the CSV logs every few minutes ----
    history_xlsx_path: str = "signals_data.xlsx"   # "" turns it off
    history_xlsx_interval_sec: float = 20.0
    journal_path: str = "signal_journal.csv"
    # ---- optional local Excel mirror (for use on your own PC; not for the cloud) ----
    excel_mode: str = "off"           # off | auto | xlwings | file
    excel_path: str = "signals_dashboard.xlsx"
    excel_interval_sec: float = 3.0
    # ---- engine plumbing ----
    universe_refresh_sec: float = 60.0
    ws_chunk_size: int = 100
    rest_weight_per_min: int = 1500   # self-imposed budget (Binance allows 2400)
    poll_top_n: int = 40              # fallback polling set when WebSocket is down
    feed_timeout_sec: float = 20.0    # no WebSocket data for this long -> fallback polling
    # ---- platform / access ----
    users_path: str = "platform_users.json"
    max_users: int = 10
    trust_proxy: bool = False         # honour X-Forwarded-* (set behind Caddy/nginx)
    public_url: str = ""              # used in e-mailed links, e.g. https://signals.example.com
    open_access: bool = False         # --no-login: no password, localhost only (your own PC)


# ==========================================================================
# Small utilities
# ==========================================================================
def utc_str(ts: float | None = None) -> str:
    return datetime.fromtimestamp(ts if ts is not None else time.time(),
                                  tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def atomic_write_text(path: str, text: str):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(text)
    os.replace(tmp, path)


def _csv_append(path: str, columns, rows: list[dict]):
    """Append rows to a CSV (header written for a new file). A file with a DIFFERENT header
    (older bot version) is renamed to <name>_old_<timestamp>.csv first -- never overwritten."""
    columns = list(columns)
    new = (not os.path.exists(path)) or os.path.getsize(path) == 0
    if not new:
        with open(path, newline="", encoding="utf-8") as f:
            first = next(csv.reader(f), [])
        if first != columns:
            base, ext = os.path.splitext(path)
            old = f"{base}_old_{datetime.now().strftime('%Y%m%d_%H%M%S')}{ext}"
            os.replace(path, old)
            print(f"[log] {os.path.basename(path)} had an older column layout -> kept as {os.path.basename(old)}")
            new = True
    with open(path, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if new:
            w.writerow(columns)
        for row in rows:
            w.writerow([row.get(c, "") for c in columns])


OUTCOME_HORIZONS_MIN = (1, 5, 15, 30, 60)
OUTCOME_WINDOW_SEC = 60 * 60
SIGNAL_LOG_COLUMNS = (
    ["time_utc", "symbol", "event", "direction", "price", "move_pct", "candle_confirms",
     "closeness_pct", "mtf_5m", "mtf_15m", "mtf_30m"]
    + [f"chg_after_{h}m_pct" for h in OUTCOME_HORIZONS_MIN]
    + ["max_up_pct", "max_down_pct", "tp_level_touched", "sl_level_touched",
       "first_hit", "minutes_to_first_hit"]
    # v6 plan fields: market context at the signal + more target/stop levels, so the rules in the
    # plan can be re-tested on the bot's own data (all % are price moves in the trade's favour)
    + ["pump60_pct", "chg24_pct", "regime", "size_pct_acct", "funding_pct",
       "tp1_touched", "tp15_touched", "tp3_touched", "disaster_touched", "minutes_to_tp1",
       "adverse3_in_10m", "adv_at_10m_pct", "fav_at_15m_pct"]
)
EVENT_COLUMNS = ["time_utc", "event", "detail"]
# One row the instant a SIGNAL fires ("the bot said SHORT X at this price"); outcomes are added
# to the Excel sheet later from signals_log.csv.
JOURNAL_COLUMNS = ["time_utc", "time_utc_plus5", "symbol", "direction", "bot_said", "signal_price",
                   "move_15m_pct", "regime", "pump60_pct", "chg24_pct", "funding_pct",
                   "plan_size_pct_of_account", "target_zone_a", "target_zone_b", "disaster_stop"]
JOURNAL_OUTCOME_COLUMNS = ["chg_after_5m_pct", "chg_after_15m_pct", "chg_after_60m_pct", "max_up_pct", "max_down_pct",
                           "tp1_touched", "tp_level_touched", "sl_level_touched", "first_hit", "minutes_to_first_hit"]


def snapshot_columns(tfs: tuple) -> list[str]:
    cols = ["time_utc", "symbol", "rank", "direction", "price", "move_pct", "candle_confirms",
            "closeness_pct", "signal"]
    for tf in tfs:
        cols += [f"move_{tf}_pct", f"state_{tf}"]
    return cols + ["market_up_pct"]


# ==========================================================================
# Minimal WebSocket client (RFC 6455) -- standard library only, so the platform needs
# no WebSocket package. Handles text frames, fragmentation, ping/pong and close.
# ==========================================================================
class MiniWebSocket:
    GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

    def __init__(self, url: str, timeout: float = 180.0):
        self.url, self.timeout = url, timeout
        self.reader: asyncio.StreamReader | None = None
        self.writer: asyncio.StreamWriter | None = None

    async def connect(self) -> None:
        u = urlsplit(self.url)
        tls = u.scheme == "wss"
        port = u.port or (443 if tls else 80)
        ctx = ssl.create_default_context() if tls else None
        self.reader, self.writer = await asyncio.wait_for(asyncio.open_connection(
            u.hostname, port, ssl=ctx, server_hostname=u.hostname if tls else None, limit=2 ** 20), 15)
        path = (u.path or "/") + (("?" + u.query) if u.query else "")
        key = base64.b64encode(os.urandom(16)).decode()
        self.writer.write((f"GET {path} HTTP/1.1\r\nHost: {u.netloc}\r\nUpgrade: websocket\r\n"
                           f"Connection: Upgrade\r\nSec-WebSocket-Key: {key}\r\n"
                           f"Sec-WebSocket-Version: 13\r\nUser-Agent: signals-platform/1.0\r\n\r\n").encode())
        await self.writer.drain()
        head = await asyncio.wait_for(self.reader.readuntil(b"\r\n\r\n"), 15)
        lines = head.decode("latin-1").split("\r\n")
        parts = lines[0].split()
        if len(parts) < 2 or parts[1] != "101":
            raise ConnectionError(f"WebSocket handshake refused: {lines[0]}")
        hdrs = {l.split(":", 1)[0].strip().lower(): l.split(":", 1)[1].strip() for l in lines[1:] if ":" in l}
        expect = base64.b64encode(hashlib.sha1((key + self.GUID).encode()).digest()).decode()
        if hdrs.get("sec-websocket-accept") != expect:
            raise ConnectionError("WebSocket handshake: bad Sec-WebSocket-Accept")

    async def _send(self, opcode: int, payload: bytes = b"") -> None:
        n = len(payload)
        head = bytes([0x80 | opcode])
        if n < 126:
            head += bytes([0x80 | n])
        elif n < 65536:
            head += bytes([0x80 | 126]) + struct.pack(">H", n)
        else:
            head += bytes([0x80 | 127]) + struct.pack(">Q", n)
        mask = os.urandom(4)
        body = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
        self.writer.write(head + mask + body)
        await self.writer.drain()

    async def recv(self) -> str | None:
        """Next text message, or None when the server closed the connection."""
        frags: list[bytes] = []
        while True:
            b0, b1 = await asyncio.wait_for(self.reader.readexactly(2), self.timeout)
            fin, op, masked, ln = b0 & 0x80, b0 & 0x0F, b1 & 0x80, b1 & 0x7F
            if ln == 126:
                ln = struct.unpack(">H", await self.reader.readexactly(2))[0]
            elif ln == 127:
                ln = struct.unpack(">Q", await self.reader.readexactly(8))[0]
            if ln > 32 * 1024 * 1024:
                raise ConnectionError("WebSocket frame too large")
            mask = await self.reader.readexactly(4) if masked else None
            data = await self.reader.readexactly(ln) if ln else b""
            if mask:
                data = bytes(b ^ mask[i % 4] for i, b in enumerate(data))
            if op == 8:                                   # close
                try:
                    await self._send(8, data[:2])
                except Exception:
                    pass
                return None
            if op == 9:                                   # ping -> pong
                await self._send(10, data)
                continue
            if op == 10:                                  # pong
                continue
            if op in (1, 2):
                frags = [data]
            elif op == 0:
                frags.append(data)
            else:
                raise ConnectionError(f"unknown WebSocket opcode {op}")
            if fin:
                return b"".join(frags).decode("utf-8", "replace")

    def abort(self) -> None:
        try:
            if self.writer:
                self.writer.close()
        except Exception:
            pass


class RateLimiter:
    """Sliding-window request-weight budget so the platform never gets near Binance's limits."""

    def __init__(self, max_weight_per_min: int):
        self.max = max_weight_per_min
        self.win: deque = deque()

    async def acquire(self, weight: int = 1):
        while True:
            now = time.monotonic()
            while self.win and now - self.win[0][0] > 60:
                self.win.popleft()
            if sum(w for _, w in self.win) + weight <= self.max:
                self.win.append((now, weight))
                return
            await asyncio.sleep(0.25)


# ==========================================================================
# Signal maths (pure functions -- easy to test)
# ==========================================================================
def closeness_pct(move_toward: float, candle_ok: bool, thr: float) -> float:
    """0-100 'how close to a signal'. move_toward = the move in the signal's direction
    (rise for SHORT, fall for LONG), as a positive number when it is going the right way."""
    move_part = 1.0 if thr <= 0 else max(0.0, min(move_toward / thr, 1.0))
    if move_toward >= thr and candle_ok:
        return 100.0
    return round(move_part * (100.0 if candle_ok else 85.0), 1)


def need_text(direction: str, move_toward: float, candle_ok: bool, thr: float) -> str:
    colour = "red" if direction == "short" else "green"
    more = "pump" if direction == "short" else "drop"
    gap = thr - move_toward
    if move_toward >= thr and candle_ok:
        return "Signal active"
    if move_toward >= thr:
        return f"Move is big enough -- waiting for a {colour} 1m candle"
    if candle_ok:
        return f"Needs {gap:.1f}% more {more} (candle already {colour})"
    return f"Needs {gap:.1f}% more {more} and a {colour} 1m candle"


def context_move(candles, minutes: int):
    """% change of price over the last `minutes` 1m candles, or None if history is short/gappy."""
    if len(candles) < minutes + 1:
        return None
    ref, last = candles[-(minutes + 1)], candles[-1]
    if int(last[0]) - int(ref[0]) != minutes * 60000 or ref[4] <= 0:
        return None
    return (last[4] - ref[4]) / ref[4] * 100.0


def evaluate_candles(candles, cfg: Config):
    """candles: sequence of [open_time_ms, o, h, l, c], oldest -> newest (last one may be in progress).
    Returns a row dict or None if there isn't enough contiguous data."""
    n = cfg.lookback_min
    if len(candles) < n + 1:
        return None
    last = candles[-1]
    ref = candles[-(n + 1)]
    if int(last[0]) - int(ref[0]) != n * 60000:        # gap in the data -> not trustworthy
        return None
    price, ref_close = last[4], ref[4]
    if ref_close <= 0:
        return None
    move = (price - ref_close) / ref_close * 100.0
    red, green = price < last[1], price > last[1]
    cands = []
    if cfg.direction in ("short", "both"):
        cands.append(("short", closeness_pct(move, red, cfg.pump_threshold_pct), red, move, cfg.pump_threshold_pct))
    if cfg.direction in ("long", "both"):
        cands.append(("long", closeness_pct(-move, green, cfg.dump_threshold_pct), green, -move, cfg.dump_threshold_pct))
    direction, cl, ok, toward, thr = max(cands, key=lambda c: (c[1], c[3]))
    return {
        "price": price, "move": move, "red": red, "green": green, "direction": direction,
        "closeness": cl, "confirms": ok, "signal": cl >= 100.0,
        "need": need_text(direction, toward, ok, thr), "toward": toward, "thr": thr,
        "last_open_ms": int(last[0]),
        "ctx60": context_move(candles, cfg.context_min),   # None until an hour of candles is loaded
    }


def mtf_confirm_count(mtf: dict | None, direction: str, tfs: tuple):
    """How many higher timeframes agree with the signal (red for SHORT, green for LONG)."""
    if not mtf:
        return None
    want = "R" if direction == "short" else "G"
    return sum(1 for tf in tfs if mtf.get(tf, {}).get("s") == want)


def suggestion_for(row: dict, mtf: dict | None, cfg: Config) -> tuple[str, str, str]:
    """(action label, plain-language suggestion, tone)."""
    d = row["direction"]
    word, WORD = ("Short", "SHORT") if d == "short" else ("Long", "LONG")
    n_tf = len(cfg.mtf_timeframes) or 1
    cc = mtf_confirm_count(mtf, d, cfg.mtf_timeframes)
    if row["signal"]:
        if cc is None:
            return f"{WORD} NOW", f"{word} instantly", "signal"
        if cc >= (n_tf + 1) // 2:
            return f"{WORD} NOW", f"{word} instantly - confirmed on {cc}/{n_tf} higher timeframes", "signal"
        if cc == 0:
            why = ("1m stalling but 5/15/30m still pumping" if d == "short"
                   else "1m bouncing but 5/15/30m still dumping")
            return f"{WORD}? CAUTION", f"Caution - {why}, consider waiting", "caution"
        return f"{WORD} NOW", f"{word}, mixed confirmation ({cc}/{n_tf} higher timeframes) - consider smaller size", "signal"
    if row["toward"] >= row["thr"] and not row["confirms"]:
        colour = "red" if d == "short" else "green"
        still = "still pumping" if d == "short" else "still dumping"
        return "ALMOST", f"Wait - {still}, watch for a {colour} 1m candle", "hot"
    if row["closeness"] >= 70:
        t = row["need"]
        return "NEAR", "Wait - " + t[0].lower() + t[1:], "hot"
    if row["closeness"] >= 40:
        return "BUILDING", "Wait - building, not there yet", "warm"
    return "WAIT", "Wait - no setup", "cold"


# ==========================================================================
# Excel mirror (optional, local use). Excel never reloads an open file that changed on
# disk, so TRUE live needs xlwings (pip install xlwings + desktop Excel); otherwise the
# .xlsx is rewritten and must be re-opened.
# ==========================================================================
def build_excel_tables(view: dict, size: int, tfs: tuple) -> dict:
    rows = []
    for side in ("short", "long"):
        for t in view.get(side, []):
            by_tf = {m["tf"]: m["s"] for m in t["mtf"]}
            rows.append([t["rank"], t["symbol"], side.upper(), t["closeness"], t["action"],
                         t["pct_move"], t["candle"].upper()] + [by_tf.get(tf, "-") for tf in tfs]
                        + [t["price"], t["need"], t["suggestion"]])
    width = 7 + len(tfs) + 3
    rows += [[""] * width for _ in range(max(size - len(rows), 0))]
    s = view["stats"]
    summary = [
        ["Last update (UTC)", utc_str(view["generated_ts"])],
        ["Network", s["network"]], ["Direction mode", s["direction"]],
        ["Coins watched live", s["watching"]],
        ["SHORT signals now", s["signals_short"]], ["LONG signals now (experimental)", s["signals_long"]],
        ["Coins up in 24h (%)", "" if s["market_up_pct"] is None else round(s["market_up_pct"], 1)],
        ["Feed", view["feed"]["mode"]],
        ["Rule", f'rise >= {s["pump_threshold_pct"]}% (SHORT) / fall >= {s["dump_threshold_pct"]}% (LONG) '
                 f'in {s["lookback_min"]}m + confirming 1m candle'],
        ["Warnings", "; ".join(w["text"] for w in view["warnings"]) or "none"],
    ]
    return {"headers": ["Rank", "Symbol", "Direction", "Closeness %", "Action", "Move %", "1m candle"]
                       + list(tfs) + ["Last price", "Needs", "Suggestion"],
            "signals": rows, "summary": summary}


def build_workbook(tables: dict):
    from openpyxl import Workbook
    from openpyxl.formatting.rule import CellIsRule, DataBarRule, FormulaRule
    from openpyxl.styles import Alignment, Font, PatternFill
    from openpyxl.utils import get_column_letter

    wb = Workbook()
    ws = wb.active
    ws.title = "Live Signals"
    head_fill, head_font = PatternFill("solid", fgColor="1F2937"), Font(bold=True, color="FFFFFF")

    def header(sheet, names):
        for i, n in enumerate(names, 1):
            c = sheet.cell(row=1, column=i, value=n)
            c.fill, c.font = head_fill, head_font
            c.alignment = Alignment(horizontal="center", vertical="center")
        sheet.freeze_panes = "A2"

    header(ws, tables["headers"])
    for r, row in enumerate(tables["signals"], 2):
        for c, v in enumerate(row, 1):
            ws.cell(row=r, column=c, value=v)
    last, ncols = len(tables["signals"]) + 1, len(tables["headers"])
    n_tf = ncols - 10
    for i, w in enumerate([6, 14, 11, 13, 18, 11, 11] + [7] * n_tf + [14, 40, 62], 1):
        ws.column_dimensions[get_column_letter(i)].width = w
    for r in range(2, last + 1):
        ws.cell(row=r, column=4).number_format = '0.0"%"'
        ws.cell(row=r, column=6).number_format = '+0.00"%";-0.00"%";0.00"%"'
        for c in range(1, 8 + n_tf):
            ws.cell(row=r, column=c).alignment = Alignment(horizontal="center")
    rng = f"A2:{get_column_letter(ncols)}{last}"
    ws.conditional_formatting.add(f"D2:D{last}", DataBarRule(
        start_type="num", start_value=0, end_type="num", end_value=100, color="D03B3B"))
    ws.conditional_formatting.add(rng, FormulaRule(
        formula=['OR($E2="SHORT NOW",$E2="LONG NOW")'],
        fill=PatternFill("solid", bgColor="FBD5D5", fgColor="FBD5D5")))
    ws.conditional_formatting.add(rng, FormulaRule(
        formula=['AND(ISNUMBER($D2),$D2>=70,$E2<>"SHORT NOW",$E2<>"LONG NOW")'],
        fill=PatternFill("solid", bgColor="FDF2DC", fgColor="FDF2DC")))
    ws.conditional_formatting.add(f"F2:F{last}", CellIsRule(
        operator="greaterThan", formula=["0"], font=Font(color="0B8F0B", bold=True)))
    ws.conditional_formatting.add(f"F2:F{last}", CellIsRule(
        operator="lessThan", formula=["0"], font=Font(color="D03B3B", bold=True)))
    tf_rng = f"H2:{get_column_letter(7 + n_tf)}{last}"
    ws.conditional_formatting.add(tf_rng, CellIsRule(
        operator="equal", formula=['"R"'], font=Font(color="D03B3B", bold=True)))
    ws.conditional_formatting.add(tf_rng, CellIsRule(
        operator="equal", formula=['"G"'], font=Font(color="0B8F0B", bold=True)))
    wsu = wb.create_sheet("Summary")
    header(wsu, ["Item", "Value"])
    for r, (k, v) in enumerate(tables["summary"], 2):
        wsu.cell(row=r, column=1, value=k).font = Font(bold=True)
        wsu.cell(row=r, column=2, value=v)
    wsu.column_dimensions["A"].width = 32
    wsu.column_dimensions["B"].width = 70
    return wb


def _com_init():
    try:
        import pythoncom
        pythoncom.CoInitialize()
    except Exception:
        pass


class ExcelLive:
    def __init__(self, path: str, mode: str, size: int, tfs: tuple, interval_sec: float = 3.0):
        self.path, self.mode, self.size, self.tfs, self.interval = path, mode, size, tfs, interval_sec
        self._last = 0.0
        self._xw = self._app = self._book = None
        self._xw_failures = 0
        self._last_save = 0.0
        self._warned = False

    def update(self, view: dict):          # runs in a dedicated single thread (COM needs one)
        if self.mode == "off" or not self.path:
            return
        now = time.time()
        if now - self._last < self.interval:
            return
        self._last = now
        tables = build_excel_tables(view, self.size, self.tfs)
        if self.mode in ("auto", "xlwings") and self._xw_failures < 3 and self._update_xlwings(tables):
            return
        self._write_file(tables)

    def _update_xlwings(self, tables: dict) -> bool:
        try:
            if self._xw is None:
                import xlwings as xw
                self._xw = xw
            if self._book is None:
                self._write_file(tables, quiet=True)
                self._app = self._xw.App(visible=True, add_book=False)
                self._book = self._app.books.open(os.path.abspath(self.path))
                print(f"[excel] LIVE mode: updating the open workbook {os.path.abspath(self.path)}")
            self._app.screen_updating = False
            try:
                self._book.sheets["Live Signals"].range("A2").value = tables["signals"]
                self._book.sheets["Summary"].range("A2").value = tables["summary"]
            finally:
                self._app.screen_updating = True
            if time.time() - self._last_save > 60:
                self._last_save = time.time()
                try:
                    self._book.save()
                except Exception:
                    pass
            self._xw_failures = 0
            return True
        except ImportError:
            self._xw_failures = 99
            print("[excel] xlwings not installed -> file mode (for TRUE live Excel: pip install xlwings)")
        except Exception as e:
            self._book = None
            self._xw_failures += 1
            print(f"[excel] xlwings update failed ({e})")
        return False

    def _write_file(self, tables: dict, quiet: bool = False):
        try:
            wb = build_workbook(tables)
        except ImportError:
            if not self._warned:
                print("[excel] openpyxl missing -> Excel output disabled (pip install openpyxl)")
                self._warned = True
            self.mode = "off"
            return
        tmp = self.path + ".tmp"
        try:
            wb.save(tmp)
            os.replace(tmp, self.path)
        except PermissionError:
            if not self._warned and not quiet:
                print(f"[excel] {self.path} is open/locked in Excel; use xlwings for live updates")
                self._warned = True
        except Exception as e:
            if not quiet:
                print(f"[excel] write failed: {e}")


# ==========================================================================
# The live engine: WebSocket candles -> signal rows -> pushed views + logs
# ==========================================================================
class SignalEngine:
    def __init__(self, cfg: Config):
        self.cfg = cfg
        net = NETWORKS[cfg.network]
        self.rest_base = cfg.rest_base or net["rest"]
        self.ws_base = cfg.ws_base or net["ws"]
        self.http_pool = ThreadPoolExecutor(max_workers=16)
        self.limiter = RateLimiter(cfg.rest_weight_per_min)
        # universe
        self.subscribed: set[str] = set()
        self.eligible: set[str] = set()
        self.chg24: dict[str, float] = {}
        self.market_up_pct: float | None = None
        self._info_ts = 0.0
        # candle store / rows
        self.candles: dict[str, deque] = {}
        self.seeded: set[str] = set()
        self.needs_reseed: set[str] = set()
        self.dirty: set[str] = set()
        self.rows: dict[str, dict] = {}
        self.mtf_cache: dict[str, tuple] = {}
        self.funding: dict[str, tuple] = {}     # symbol -> (last funding rate %, next funding time ms)
        # feed state
        self.last_msg = 0.0
        self.chunks_connected = 0
        self.covered: set[str] = set()
        self.feed_mode = "starting"           # starting | websocket | polling
        self._feed_lost_logged = False
        self.started = time.time()
        # live views
        self.clients: set[asyncio.Queue] = set()
        self.view: dict | None = None
        self._view_sig = ""
        self._last_push = 0.0
        self._wake = asyncio.Event()          # set by every incoming tick -> compute_loop pushes immediately
        self.signal_count = 0
        self.last_signal_text = ""
        self._xlsx_wake = asyncio.Event()     # a new signal was journaled -> refresh the Excel workbook now
        # logging state
        self._sig_cooldown: dict = {}
        self._pending: list[dict] = []
        self._pending_saved = 0.0
        self._snap_last = 0.0
        self._snap_buffer: list[dict] = []
        self._warned: set[str] = set()
        self.tasks: list[asyncio.Task] = []
        self.excel: ExcelLive | None = None
        self.excel_exec: ThreadPoolExecutor | None = None

    # ---------------- helpers ----------------
    def log_event(self, kind: str, detail: str = "") -> None:
        print(f"[event] {kind}: {detail}")
        if not self.cfg.events_log_path:
            return
        try:
            _csv_append(self.cfg.events_log_path, EVENT_COLUMNS,
                        [{"time_utc": utc_str(), "event": kind, "detail": detail}])
        except Exception:
            pass

    def warn_once(self, key: str, msg: str) -> None:
        if key not in self._warned:
            self._warned.add(key)
            print(msg)

    def _spawn(self, coro) -> asyncio.Task:
        t = asyncio.create_task(coro)
        self.tasks.append(t)
        return t

    # ---------------- REST (standard library, run in worker threads) ----------------
    @staticmethod
    def _http_get(url: str):
        req = urllib.request.Request(url, headers={"User-Agent": "signals-platform/1.0"})
        try:
            with urllib.request.urlopen(req, timeout=15) as r:
                return r.status, {k.lower(): v for k, v in r.headers.items()}, r.read()
        except urllib.error.HTTPError as e:
            return e.code, {k.lower(): v for k, v in (e.headers or {}).items()}, e.read()[:300]

    async def rest(self, path: str, params: dict | None = None, weight: int = 1):
        await self.limiter.acquire(weight)
        url = self.rest_base + path + (("?" + urlencode(params)) if params else "")
        loop = asyncio.get_running_loop()
        last: Exception | None = None
        for attempt in range(3):
            try:
                status, hdrs, body = await loop.run_in_executor(self.http_pool, self._http_get, url)
            except (urllib.error.URLError, TimeoutError, OSError) as e:
                last = e
                await asyncio.sleep(1 + attempt)
                continue
            if status in (418, 429):
                try:
                    wait = min(int(hdrs.get("retry-after", "5")), 120)
                except ValueError:
                    wait = 5
                self.log_event("rate_limited", f"HTTP {status} on {path}; pausing {wait}s")
                last = RuntimeError(f"HTTP {status}")
                await asyncio.sleep(wait)
                continue
            if status == 451:
                raise RuntimeError("HTTP 451: Binance refuses this server's country/region. "
                                   "Host the platform in Europe or Asia (not the US).")
            if status != 200:
                raise RuntimeError(f"HTTP {status}: {body[:200]!r}")
            return json.loads(body)
        raise RuntimeError(f"REST {path} failed: {last}")

    async def klines(self, symbol: str, interval: str, limit: int, start_time: int | None = None):
        p = {"symbol": symbol, "interval": interval, "limit": limit}
        if start_time is not None:
            p["startTime"] = int(start_time)
        return await self.rest("/fapi/v1/klines", p)

    # ---------------- universe ----------------
    async def refresh_universe(self) -> None:
        cfg = self.cfg
        now = time.time()
        if not self.subscribed or now - self._info_ts > 6 * 3600:
            info = await self.rest("/fapi/v1/exchangeInfo")
            syms = {s["symbol"] for s in info.get("symbols", [])
                    if s.get("quoteAsset") == "USDT" and s.get("status") == "TRADING"
                    and s.get("contractType") == "PERPETUAL"}
            syms = (syms & set(cfg.include_only)) if cfg.include_only else (syms - set(cfg.exclude))
            self.subscribed = syms
            self._info_ts = now
        tickers = await self.rest("/fapi/v1/ticker/24hr", weight=40)
        vol_ok, chg = set(), {}
        for t in tickers:
            s = t.get("symbol")
            if s in self.subscribed:
                try:
                    if float(t.get("quoteVolume", 0)) >= cfg.min_24h_quote_volume:
                        vol_ok.add(s)
                    chg[s] = float(t.get("priceChangePercent", 0.0))
                except ValueError:
                    pass
        self.eligible = vol_ok
        self.chg24 = chg
        ups = [chg[s] for s in vol_ok if s in chg]
        self.market_up_pct = (100.0 * sum(1 for c in ups if c > 0) / len(ups)) if ups else None
        self._ensure_ws_chunks()

    async def universe_loop(self):
        while True:
            try:
                await self.refresh_universe()
                delay = self.cfg.universe_refresh_sec
            except asyncio.CancelledError:
                raise
            except Exception as e:
                self.warn_once("universe", f"[universe] refresh failed: {e}")
                delay = 10 if not self.subscribed else self.cfg.universe_refresh_sec
            await asyncio.sleep(delay)

    # ---------------- seeding (REST history for each coin) ----------------
    async def seed(self, sym: str) -> bool:
        try:
            kl = await self.klines(sym, "1m", max(self.cfg.lookback_min, self.cfg.context_min) + 2)
        except Exception as e:
            self.warn_once("seed", f"[seed] {sym}: {e} (further seed errors are not repeated)")
            return False
        dq = deque(([int(k[0]), float(k[1]), float(k[2]), float(k[3]), float(k[4])] for k in kl),
                   maxlen=max(self.cfg.lookback_min, self.cfg.context_min) + 4)
        self.candles[sym] = dq
        self.seeded.add(sym)
        self.needs_reseed.discard(sym)
        self.dirty.add(sym)
        self._wake.set()
        return True

    async def seed_worker(self):
        sem = asyncio.Semaphore(8)

        async def one(s):
            async with sem:
                await self.seed(s)
        while True:
            todo = [s for s in self.eligible if s not in self.seeded or s in self.needs_reseed]
            if self.feed_mode == "polling":
                todo = [s for s in todo if s not in self.seeded]      # polling loop handles refreshes
            if todo:
                await asyncio.gather(*(one(s) for s in todo[:24]))
                await asyncio.sleep(0.05)
            else:
                await asyncio.sleep(0.5)

    # ---------------- WebSocket feed ----------------
    def _ensure_ws_chunks(self) -> None:
        new = sorted(self.subscribed - self.covered)
        size = self.cfg.ws_chunk_size
        for i in range(0, len(new), size):
            chunk = new[i:i + size]
            self.covered.update(chunk)
            self._spawn(self.ws_chunk(chunk))

    async def ws_chunk(self, symbols: list[str]):
        streams = "/".join(f"{s.lower()}@kline_1m" for s in symbols)
        url = f"{self.ws_base}?streams={streams}"
        backoff, first = 1.0, True
        while True:
            ws = MiniWebSocket(url, timeout=180)
            connected = False
            try:
                await ws.connect()
                connected = True
                self.chunks_connected += 1
                backoff = 1.0
                if not first:
                    for s in symbols:                   # we may have missed candles while away
                        if s in self.seeded:
                            self.needs_reseed.add(s)
                first = False
                while True:
                    msg = await ws.recv()
                    if msg is None:
                        break
                    self.last_msg = time.time()
                    self.handle_message(msg)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                self.warn_once("ws_err", f"[ws] connection problem: {e!r} (retrying; repeats are not printed)")
                if time.time() - getattr(self, "_ws_err_ts", 0) > 60:
                    self._ws_err_ts = time.time()
                    self.log_event("ws_problem", f"{type(e).__name__}: {str(e)[:150]} (reconnecting automatically)")
            finally:
                if connected:
                    self.chunks_connected -= 1
                ws.abort()
            await asyncio.sleep(backoff + random.random())
            backoff = min(backoff * 2, 30.0)

    def handle_message(self, raw: str) -> None:
        try:
            d = json.loads(raw)
        except ValueError:
            return
        d = d.get("data", d)
        if not isinstance(d, dict) or d.get("e") != "kline":
            return
        k = d.get("k") or {}
        sym = d.get("s")
        dq = self.candles.get(sym)
        if dq is None or sym not in self.seeded or k.get("i") != "1m":
            return
        try:
            ot = int(k["t"])
            c = [ot, float(k["o"]), float(k["h"]), float(k["l"]), float(k["c"])]
        except (KeyError, ValueError):
            return
        last = dq[-1]
        if ot == last[0]:
            dq[-1] = c
        elif ot > last[0]:
            if ot - last[0] > 60000:
                self.needs_reseed.add(sym)
            dq.append(c)
        else:
            return
        self.dirty.add(sym)
        self._wake.set()                                  # a tick arrived -> push to browsers right now

    async def poll_loop(self):
        """Fallback + feed-state tracker. If no WebSocket data arrives, poll the hottest coins."""
        while True:
            await asyncio.sleep(3)
            now = time.time()
            grace = self.cfg.feed_timeout_sec if self.last_msg else max(self.cfg.feed_timeout_sec, 75.0)   # first connect of ~500 streams can take a while
            ws_dead = (now - (self.last_msg or self.started)) > grace
            if not ws_dead:
                if self._feed_lost_logged:
                    self.log_event("feed_back", "WebSocket data flowing again")
                    self._feed_lost_logged = False
                self.feed_mode = "websocket" if self.last_msg else "starting"
                continue
            if not self._feed_lost_logged and now - self.started > grace:
                self.log_event("feed_lost", f"no WebSocket data for {self.cfg.feed_timeout_sec:g}s -> polling the hottest coins")
                self._feed_lost_logged = True
            self.feed_mode = "polling"
            order = sorted(self.eligible, key=lambda s: -(self.rows.get(s, {}).get("closeness", 0) * 10
                                                          + abs(self.chg24.get(s, 0.0))))
            order = order[: self.cfg.poll_top_n]
            sem = asyncio.Semaphore(8)

            async def one(s):
                async with sem:
                    await self.seed(s)
            await asyncio.gather(*(one(s) for s in order))

    # ---------------- funding (public premiumIndex: one call covers every symbol) ----------------
    async def funding_loop(self):
        while True:
            try:
                data = await self.rest("/fapi/v1/premiumIndex", weight=10)
                out = {}
                for x in data if isinstance(data, list) else []:
                    try:
                        out[x["symbol"]] = (float(x["lastFundingRate"]) * 100.0, int(x["nextFundingTime"]))
                    except (KeyError, ValueError, TypeError):
                        continue
                if out:
                    self.funding = out
            except asyncio.CancelledError:
                raise
            except Exception as e:
                self.warn_once("funding", f"[funding] fetch failed: {e} (funding hints off until it works)")
            await asyncio.sleep(self.cfg.funding_refresh_sec)

    # ---------------- trade plan (pure function of the row; no I/O) ----------------
    def trade_plan(self, sym: str, r: dict, now: float) -> dict:
        """Rules distilled from the 362 real positions. Percentages are of the ACCOUNT (the page
        converts them to dollars once the visitor types their account size)."""
        cfg = self.cfg
        d = r["direction"]
        sgn = 1.0 if d == "short" else -1.0           # +1: a rise is adverse
        ctx = r.get("ctx60")
        adverse60 = None if ctx is None else sgn * ctx
        c24 = self.chg24.get(sym)
        adverse24 = None if c24 is None else sgn * c24
        regime, mult, why = "normal", 1.0, []
        if adverse60 is not None and adverse60 >= cfg.hot_pump60_pct:
            regime, mult = "hot", 0.25
            why.append(f"{adverse60:.0f}% {'pump' if d == 'short' else 'drop'} in the last hour (parabolic)")
        elif adverse60 is not None and adverse60 >= cfg.elev_pump60_pct:
            regime, mult = "elevated", 0.5
            why.append(f"{adverse60:.0f}% {'pump' if d == 'short' else 'drop'} in the last hour")
        if adverse24 is not None and adverse24 >= cfg.elev_chg24_pct:
            why.append(f"{c24:+.0f}% over 24h")
            if regime == "normal":
                regime, mult = "elevated", 0.5
        if adverse60 is None:
            why.append("last-hour history still loading")
        base = cfg.risk_pct / cfg.disaster_pct * 100.0         # % of account as notional
        px = r["price"]
        dis = cfg.disaster_pct / 100.0
        tl, th = cfg.tp_zone_low_pct / 100.0, cfg.tp_zone_high_pct / 100.0
        if d == "short":
            stop, tp_a, tp_b = px * (1 + dis), px * (1 - tl), px * (1 - th)
        else:
            stop, tp_a, tp_b = px * (1 - dis), px * (1 + tl), px * (1 + th)
        plan = {
            "regime": regime, "why": "; ".join(why),
            "size_pct": round(base * mult, 2),            # notional as % of account
            "margin_pct": round(base * mult / cfg.leverage_rec, 2),
            "lev": cfg.leverage_rec, "max_open": cfg.max_open,
            "stop": stop, "tp_a": tp_a, "tp_b": tp_b, "disaster_pct": cfg.disaster_pct,
            "review_min": cfg.review_min, "slow_min": cfg.slow_min,
            "early_pct": cfg.early_adverse_pct, "no_add": True,
            "risk_pct": round(cfg.risk_pct * mult, 2),
            "pump60": None if ctx is None else round(ctx, 2),
        }
        f = self.funding.get(sym)
        if f:
            rate, nxt = f
            mins = max((nxt - now * 1000) / 60000.0, 0.0)
            plan["funding_pct"] = round(rate, 4)
            plan["funding_in_min"] = round(mins)
            # positive rate: longs pay shorts. A SHORT pays when the rate is negative.
            pays = (-rate if d == "short" else rate)
            if pays >= cfg.funding_warn_pct and mins <= 90:
                plan["funding_warn"] = (f"Funding {rate:+.3f}% settles in {mins:.0f} min and a {d} would PAY it - "
                                        f"close before, or expect the cost")
        return plan

    # ---------------- higher timeframes (cached, only for coins near a signal) ----------------
    def mtf_state(self, sym: str) -> dict | None:
        c = self.mtf_cache.get(sym)
        if not c or time.time() - c[0] > self.cfg.mtf_cache_sec * 4:
            return None
        return c[1]

    async def fetch_mtf(self, sym: str):
        n = self.cfg.mtf_lookback_candles
        out = {}
        for tf in self.cfg.mtf_timeframes:
            try:
                kl = await self.klines(sym, tf, n + 1)
            except Exception:
                continue
            if len(kl) < n + 1:
                continue
            first_c, last_c, last_o = float(kl[0][4]), float(kl[-1][4]), float(kl[-1][1])
            out[tf] = {"s": "R" if last_c < last_o else "G",
                       "pct": round((last_c - first_c) / first_c * 100.0, 3) if first_c else 0.0}
        now = time.time()
        # on total failure retry in ~10s instead of hammering
        self.mtf_cache[sym] = (now if out else now - self.cfg.mtf_cache_sec + 10, out or None)

    async def mtf_loop(self):
        while True:
            await asyncio.sleep(1.0)
            if not self.cfg.mtf_enabled:
                continue
            now = time.time()
            cands = sorted(((r["closeness"], s) for s, r in self.rows.items()
                            if r["closeness"] >= self.cfg.mtf_min_closeness), reverse=True)
            todo = [s for _, s in cands[: self.cfg.mtf_max_coins]
                    if now - self.mtf_cache.get(s, (0,))[0] >= self.cfg.mtf_cache_sec][:10]
            if todo:
                await asyncio.gather(*(self.fetch_mtf(s) for s in todo))

    # ---------------- compute + push ----------------
    def build_view(self, now: float) -> dict:
        cfg = self.cfg
        fresh = [(s, r) for s, r in self.rows.items() if now * 1000 - r["last_open_ms"] <= 150_000]
        by_side: dict[str, list] = {"short": [], "long": []}
        for s, r in fresh:
            by_side[r["direction"]].append((s, r))
        out: dict = {}
        for side in ("short", "long"):
            if cfg.direction not in (side, "both"):
                out[side] = []
                continue
            top = heapq.nlargest(cfg.display_per_side, by_side[side],
                                 key=lambda x: (x[1]["closeness"], abs(x[1]["move"])))
            tiles = []
            for rank, (s, r) in enumerate(top, 1):
                mtf = self.mtf_state(s)
                action, text, tone = suggestion_for(r, mtf, cfg)
                tiles.append({
                    "rank": rank, "symbol": s, "base": s[:-4] if s.endswith("USDT") else s,
                    "closeness": r["closeness"], "pct_move": round(r["move"], 3), "price": r["price"],
                    "candle": "red" if r["red"] else "green" if r["green"] else "flat",
                    "signal": bool(r["signal"]), "action": action, "suggestion": text,
                    "tone": tone, "need": r["need"],
                    "plan": self.trade_plan(s, r, now),
                    "mtf": [{"tf": tf, "s": (mtf or {}).get(tf, {}).get("s", "-")} for tf in cfg.mtf_timeframes],
                })
            out[side] = tiles
        n_short = sum(1 for _, r in fresh if r["signal"] and r["direction"] == "short")
        n_long = sum(1 for _, r in fresh if r["signal"] and r["direction"] == "long")
        warnings = []
        if not fresh:
            warnings.append({"level": "crit", "text": "Waiting for market data from Binance..."})
        if self.feed_mode == "polling":
            warnings.append({"level": "crit", "text": f"Live feed unavailable - polling the {cfg.poll_top_n} hottest coins every 3s"})
        elif self.feed_mode == "websocket" and now - self.last_msg > 15:
            warnings.append({"level": "crit", "text": "Live feed delayed"})
        if n_short >= 3:
            warnings.append({"level": "warn", "text": f"{n_short} SHORT signals at once - alts move together, these are correlated"})
        if n_long >= 3:
            warnings.append({"level": "warn", "text": f"{n_long} LONG signals at once - alts move together, these are correlated"})
        hot = [t["base"] for side in ("short", "long") for t in out[side]
               if t["signal"] and t["plan"]["regime"] == "hot"]
        if hot:
            warnings.append({"level": "crit", "text": f"PARABOLIC: {', '.join(hot[:4])} moved >{cfg.hot_pump60_pct:g}% "
                                                      f"in an hour - this is where the big losses came from: quarter size, never add"})
        if n_short + n_long >= 2:
            warnings.append({"level": "warn", "text": f"Plan limit: max {cfg.max_open} positions open at once "
                                                      f"(the biggest past losses came when several were open together)"})
        up = self.market_up_pct
        if up is not None and up >= 75 and n_short:
            warnings.append({"level": "warn", "text": f"Broad rally: {up:.0f}% of coins up in 24h - fading pumps is riskier"})
        if up is not None and up <= 25 and n_long:
            warnings.append({"level": "warn", "text": f"Broad sell-off: only {up:.0f}% of coins up in 24h - buying dumps is riskier"})
        return {
            "stats": {"watching": len(fresh), "universe": len(self.subscribed),
                      "signals_short": n_short, "signals_long": n_long, "market_up_pct": up,
                      "network": cfg.network.upper(), "direction": cfg.direction,
                      "pump_threshold_pct": cfg.pump_threshold_pct, "dump_threshold_pct": cfg.dump_threshold_pct,
                      "lookback_min": cfg.lookback_min, "per_side": cfg.display_per_side},
            "short": out["short"], "long": out["long"], "warnings": warnings,
            "feed": {"mode": self.feed_mode, "chunks": self.chunks_connected},
        }

    def recompute(self) -> None:
        if self.dirty:
            dirty, self.dirty = self.dirty, set()
            for s in dirty:
                dq = self.candles.get(s)
                if s not in self.eligible or not dq:
                    self.rows.pop(s, None)
                    continue
                r = evaluate_candles(list(dq), self.cfg)
                if r is None:
                    self.rows.pop(s, None)
                    if len(dq) >= self.cfg.lookback_min + 1:
                        self.needs_reseed.add(s)             # contiguous data was broken
                else:
                    self.rows[s] = r
        for s in [s for s in self.rows if s not in self.eligible]:
            self.rows.pop(s, None)
        now = time.time()
        view = self.build_view(now)
        sig = json.dumps(view, separators=(",", ":"))
        changed = sig != self._view_sig
        if changed or now - self._last_push >= 1.0:
            self._view_sig = sig
            self._last_push = now
            view["generated_ts"] = now
            view["feed"]["last_msg_age"] = round(now - self.last_msg, 1) if self.last_msg else None
            self.view = view
            payload = json.dumps(view, separators=(",", ":"))
            for q in list(self.clients):
                if q.full():
                    try:
                        q.get_nowait()
                    except asyncio.QueueEmpty:
                        pass
                q.put_nowait(payload)

    async def compute_loop(self):
        """Event-driven: wakes the instant a Binance tick (or REST poll) marks a coin dirty,
        recomputes, and pushes to every browser. No fixed refresh timer. If nothing arrives
        for 1 s it still runs once so the 'feed age' / warnings stay current."""
        while True:
            try:
                await asyncio.wait_for(self._wake.wait(), timeout=1.0)
            except asyncio.TimeoutError:
                pass
            self._wake.clear()
            try:
                self.recompute()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                self.warn_once("compute", f"[compute] error: {e!r}")
            await asyncio.sleep(self.cfg.push_interval_sec)   # 20 ms safety gap; ticks arriving meanwhile are batched into the next push

    # ---------------- signal / outcome logger ----------------
    def _save_pending(self, force: bool = False) -> None:
        path = self.cfg.pending_state_path
        if not path:
            return
        now = time.time()
        if not force and now - self._pending_saved < 30:
            return
        self._pending_saved = now
        try:
            atomic_write_text(path, json.dumps({
                "events": self._pending,
                "cooldown": {f"{k[0]}|{k[1]}": v for k, v in self._sig_cooldown.items()}}))
        except Exception as e:
            self.warn_once("pending_save", f"[signal-log] could not save {path}: {e}")

    def load_pending(self) -> None:
        path = self.cfg.pending_state_path
        if not path or not os.path.exists(path):
            return
        try:
            with open(path, encoding="utf-8") as f:
                state = json.load(f)
            self._pending = list(state.get("events", []))
            for k, v in state.get("cooldown", {}).items():
                sym, _, ev = k.partition("|")
                self._sig_cooldown[(sym, ev)] = v
            for ev in self._pending:                         # make sure every signal is in the journal
                self._journal_signal(ev)
            if self._pending:
                print(f"[signal-log] resumed {len(self._pending)} unfinished signal event(s) from {path}")
        except Exception as e:
            print(f"[signal-log] could not read {path} ({e}); starting with none pending")

    async def track_signals(self) -> None:
        if not self.cfg.signals_log_path:
            return
        now = time.time()
        changed = False
        for s, r in list(self.rows.items()):
            if r["closeness"] < self.cfg.log_min_closeness:
                continue
            ev_type = "signal" if r["signal"] else "near"
            key = (s, f"{r['direction']}:{ev_type}")
            if now - self._sig_cooldown.get(key, 0) < (900 if ev_type == "signal" else 300):   # one record per setup, not one every 5 min
                continue
            self._sig_cooldown[key] = now
            mtf = self.mtf_state(s) or {}
            self._pending.append({
                "ts": now, "symbol": s, "event": ev_type, "direction": r["direction"],
                "price": r["price"], "move_pct": r["move"], "confirms": bool(r["confirms"]),
                "closeness": r["closeness"],
                "mtf": {tf: mtf.get(tf, {}).get("s", "") for tf in ("5m", "15m", "30m")},
                "ctx": self._ctx_for_log(s, r, now),
                "hi": r["price"], "lo": r["price"]})
            if ev_type == "signal":
                try:
                    self._journal_signal(self._pending[-1], self.trade_plan(s, r, now))
                except Exception as e:
                    self.warn_once("journal2", f"[journal] error: {e!r}")
            changed = True
        keep = []
        for ev in self._pending:
            row = self.rows.get(ev["symbol"])
            if row:
                ev["hi"], ev["lo"] = max(ev["hi"], row["price"]), min(ev["lo"], row["price"])
            if now - ev["ts"] >= OUTCOME_WINDOW_SEC + 90 and now >= ev.get("retry_at", 0):
                if await self._finalize_event(ev, now):
                    changed = True
                    continue
            keep.append(ev)
        self._pending = keep
        self._save_pending(force=changed)

    def _journal_signal(self, ev: dict, plan: dict | None = None) -> None:
        """Write the 'bot said SHORT/LONG X at price P' row immediately (CSV), and wake the Excel refresh."""
        path = self.cfg.journal_path
        if not path or ev.get("event") != "signal":
            return
        t = utc_str(ev["ts"])
        try:
            for row in self._read_csv_rows(path)[1:]:
                if len(row) > 2 and row[0] == t and row[2] == ev["symbol"]:
                    return                                   # already journaled (e.g. resumed after restart)
        except Exception:
            pass
        ctx = ev.get("ctx") or {}
        if not plan:                                          # older pending events: derive from the price
            px, dis = ev["price"], self.cfg.disaster_pct / 100.0
            tl, th = self.cfg.tp_zone_low_pct / 100.0, self.cfg.tp_zone_high_pct / 100.0
            sg = 1.0 if ev["direction"] == "short" else -1.0
            plan = {"stop": px * (1 + sg * dis), "tp_a": px * (1 - sg * tl), "tp_b": px * (1 - sg * th)}
        word = "SHORT" if ev["direction"] == "short" else "LONG"
        row = {"time_utc": t, "time_utc_plus5": utc_str(ev["ts"] + 5 * 3600),
               "symbol": ev["symbol"], "direction": ev["direction"],
               "bot_said": f"{word} {ev['symbol']} at {ev['price']:g}", "signal_price": ev["price"],
               "move_15m_pct": round(ev["move_pct"], 3), "regime": ctx.get("regime", ""),
               "pump60_pct": "" if ctx.get("pump60") is None else ctx["pump60"],
               "chg24_pct": "" if ctx.get("chg24") is None else round(ctx["chg24"], 2),
               "funding_pct": "" if ctx.get("funding") is None else ctx["funding"],
               "plan_size_pct_of_account": ctx.get("size", ""),
               "target_zone_a": plan.get("tp_a", ""), "target_zone_b": plan.get("tp_b", ""),
               "disaster_stop": plan.get("stop", "")}
        try:
            _csv_append(path, JOURNAL_COLUMNS, [row])
            self._xlsx_wake.set()
            self.signal_count += 1
            self.last_signal_text = f"{row['bot_said']} ({row['time_utc_plus5'][11:16]} UTC+5)"
            print(f"\n  >>> SIGNAL: {row['bot_said']}   [{row['time_utc_plus5']} UTC+5, danger level: {row['regime'] or 'n/a'}]"
                  f"\n      noted in {os.path.basename(path)} and signals_data.xlsx\n", flush=True)
        except Exception as e:
            self.warn_once("journal", f"[journal] cannot write {path}: {e} -- close it in Excel")

    def _ctx_for_log(self, s: str, r: dict, now: float) -> dict:
        try:
            p = self.trade_plan(s, r, now)
            return {"pump60": p["pump60"], "chg24": self.chg24.get(s), "regime": p["regime"],
                    "size": p["size_pct"], "funding": p.get("funding_pct")}
        except Exception:
            return {}

    async def _finalize_event(self, ev: dict, now: float) -> bool:
        t0 = int(ev["ts"] // 60 * 60)
        try:
            candles = await self.klines(ev["symbol"], "1m", 75, start_time=t0 * 1000)
        except Exception:
            candles = None
        if not candles:
            if now - ev["ts"] > 6 * 3600:
                candles = []
            else:
                ev["retry_at"] = now + 60
                return False
        row = self._outcome_row(ev, candles)
        try:
            _csv_append(self.cfg.signals_log_path, SIGNAL_LOG_COLUMNS, [row])
            return True
        except Exception as e:
            self.warn_once("siglog_write", f"[signal-log] cannot write {self.cfg.signals_log_path} ({e}) "
                                           f"-- open in Excel? will retry")
            ev["retry_at"] = now + 30
            return False

    def _outcome_row(self, ev: dict, candles: list) -> dict:
        p0, t0 = ev["price"], int(ev["ts"] // 60 * 60)
        end = ev["ts"] + OUTCOME_WINDOW_SEC
        by_start = {int(c[0]) // 1000: c for c in candles}
        row = {"time_utc": utc_str(ev["ts"]), "symbol": ev["symbol"], "event": ev["event"],
               "direction": ev["direction"], "price": p0, "move_pct": round(ev["move_pct"], 3),
               "candle_confirms": int(ev["confirms"]), "closeness_pct": ev["closeness"],
               "mtf_5m": ev["mtf"].get("5m", ""), "mtf_15m": ev["mtf"].get("15m", ""),
               "mtf_30m": ev["mtf"].get("30m", "")}
        for h in OUTCOME_HORIZONS_MIN:
            c = by_start.get(int((ev["ts"] + h * 60) // 60 * 60))
            row[f"chg_after_{h}m_pct"] = "" if c is None else round((float(c[4]) - p0) / p0 * 100.0, 3)
        tp, sl = self.cfg.tp_price_pct / 100.0, self.cfg.sl_price_pct / 100.0
        if ev["direction"] == "short":
            tp_px, sl_px = p0 * (1 - tp), p0 * (1 + sl)
        else:
            tp_px, sl_px = p0 * (1 + tp), p0 * (1 - sl)

        def hits(hi_, lo_):
            if ev["direction"] == "short":
                return lo_ <= tp_px, hi_ >= sl_px
            return hi_ >= tp_px, lo_ <= sl_px
        hi, lo = ev["hi"], ev["lo"]
        first, first_min = "none", ""
        for st in sorted(by_start):
            if st < t0 + 60 or st >= end:
                continue
            c = by_start[st]
            ch, cl = float(c[2]), float(c[3])
            hi, lo = max(hi, ch), min(lo, cl)
            h_tp, h_sl = hits(ch, cl)
            if first == "none" and (h_tp or h_sl):
                first = "both_same_candle" if (h_tp and h_sl) else "tp" if h_tp else "sl"
                first_min = max(1, int((st - t0) // 60))
        # ---- v6 plan fields ----
        sg = 1.0 if ev["direction"] == "short" else -1.0     # +1: price rising is adverse
        ctx = ev.get("ctx") or {}
        fund = ctx.get("funding")
        row.update({"pump60_pct": "" if ctx.get("pump60") is None else ctx["pump60"],
                    "chg24_pct": "" if ctx.get("chg24") is None else round(ctx["chg24"], 2),
                    "regime": ctx.get("regime", ""), "size_pct_acct": ctx.get("size", ""),
                    "funding_pct": "" if fund is None else fund})
        fav_max = adv_max = 0.0
        tp_t = {1.0: 0, 1.5: 0, 3.0: 0}
        min_tp1, adv3_10 = "", 0
        for st in sorted(by_start):
            if st < t0 + 60 or st >= end:
                continue
            c = by_start[st]
            ch, cl = float(c[2]), float(c[3])
            adv_c = (ch - p0) / p0 * 100.0 * sg if sg > 0 else (p0 - cl) / p0 * 100.0
            fav_c = (p0 - cl) / p0 * 100.0 if sg > 0 else (ch - p0) / p0 * 100.0
            fav_max, adv_max = max(fav_max, fav_c), max(adv_max, adv_c)
            for lv in tp_t:
                if fav_c >= lv:
                    tp_t[lv] = 1
            if fav_c >= 1.0 and min_tp1 == "":
                min_tp1 = max(1, int((st - t0) // 60))
            if st < t0 + 600 and adv_c >= self.cfg.early_adverse_pct:
                adv3_10 = 1
        row["tp1_touched"], row["tp15_touched"], row["tp3_touched"] = tp_t[1.0], tp_t[1.5], tp_t[3.0]
        row["disaster_touched"] = int(adv_max >= self.cfg.disaster_pct)
        row["minutes_to_tp1"], row["adverse3_in_10m"] = min_tp1, adv3_10
        c10 = by_start.get(int((ev["ts"] + 600) // 60 * 60))
        row["adv_at_10m_pct"] = "" if c10 is None else round(sg * (float(c10[4]) - p0) / p0 * 100.0, 3)
        c15 = by_start.get(int((ev["ts"] + 900) // 60 * 60))
        row["fav_at_15m_pct"] = "" if c15 is None else round(-sg * (float(c15[4]) - p0) / p0 * 100.0, 3)
        row["max_up_pct"] = round((hi - p0) / p0 * 100.0, 3)
        row["max_down_pct"] = round((lo - p0) / p0 * 100.0, 3)
        h_tp, h_sl = hits(hi, lo)
        row["tp_level_touched"], row["sl_level_touched"] = int(h_tp), int(h_sl)
        row["first_hit"], row["minutes_to_first_hit"] = first, first_min
        return row

    async def track_loop(self):
        while True:
            await asyncio.sleep(1.0)
            try:
                await self.track_signals()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                self.warn_once("track", f"[signal-log] error: {e!r}")

    # ---------------- Excel history workbook (signals + outcomes + events + summary) ----------------
    @staticmethod
    def _read_csv_rows(path: str) -> list:
        if not path or not os.path.exists(path):
            return []
        with open(path, newline="", encoding="utf-8") as f:
            return list(csv.reader(f))

    def build_history_xlsx(self) -> str:
        """Rebuild signals_data.xlsx from signals_log.csv + bot_events.csv. Returns a status text.
        Raises PermissionError if Excel has the file open (the loop just retries later)."""
        try:
            from openpyxl import Workbook
            from openpyxl.styles import Font, PatternFill
            from openpyxl.utils import get_column_letter
        except ImportError:
            return "openpyxl not installed (pip install openpyxl)"
        cfg = self.cfg
        sig = self._read_csv_rows(cfg.signals_log_path)
        evs = self._read_csv_rows(cfg.events_log_path)
        wb = Workbook()
        head_fill = PatternFill("solid", fgColor="DDDDDD")

        def sheet(ws, rows):
            for r in rows:
                out = []
                for v in r:
                    try:
                        out.append(float(v) if v not in ("",) and any(ch.isdigit() for ch in v) and v.replace(".", "", 1).replace("-", "", 1).isdigit() else v)
                    except ValueError:
                        out.append(v)
                ws.append(out)
            if rows:
                for c in ws[1]:
                    c.font = Font(bold=True)
                    c.fill = head_fill
                ws.freeze_panes = "A2"
                for i, h in enumerate(rows[0], 1):
                    ws.column_dimensions[get_column_letter(i)].width = max(10, min(len(str(h)) + 2, 26))
        ws_sum = wb.active
        ws_sum.title = "Summary"
        ws_jr = wb.create_sheet("Signal journal")
        ws_all = wb.create_sheet("All logged events")
        ws_sig = wb.create_sheet("Signals only")
        ws_ev = wb.create_sheet("Bot events")
        sheet(ws_all, sig)
        # ---- signal journal: what the bot said, at what price, plus the outcome once it is known ----
        jr = self._read_csv_rows(cfg.journal_path)
        if jr:
            sh = sig[0] if sig else []
            outs = {}
            for r in sig[1:]:
                d = dict(zip(sh, r))
                if d.get("event") == "signal":
                    outs[(d.get("time_utc"), d.get("symbol"))] = d
            jrows = [jr[0] + JOURNAL_OUTCOME_COLUMNS + ["outcome_status"]]
            for r in jr[1:]:
                d = dict(zip(jr[0], r))
                o = outs.get((d.get("time_utc"), d.get("symbol")))
                jrows.append(r + [(o or {}).get(c, "") for c in JOURNAL_OUTCOME_COLUMNS]
                             + ["measured (60 min)" if o else "still measuring (needs 60 min)"])
            sheet(ws_jr, jrows)
            for c in ws_jr[1]:
                pass
            ws_jr.column_dimensions["E"].width = 34
            ws_jr.column_dimensions["A"].width = 20
            ws_jr.column_dimensions["B"].width = 20
        hdr = sig[0] if sig else []
        sheet(ws_sig, ([hdr] + [r for r in sig[1:] if len(r) > 2 and r[2] == "signal"]) if sig else [])
        sheet(ws_ev, evs)
        # ---- summary ----
        rows = [dict(zip(hdr, r)) for r in sig[1:]] if sig else []
        ws_sum.append(["Signals-only bot: summary (rebuilt " + utc_str() + " UTC)"])
        ws_sum["A1"].font = Font(bold=True, size=13)
        ws_sum.append([])

        def f(v):
            try:
                return float(v)
            except (TypeError, ValueError):
                return None

        def block(title, sel):
            n = len(sel)
            ws_sum.append([title, n])
            if not n:
                return
            def rate(col):
                vals = [r.get(col) for r in sel if r.get(col) not in (None, "")]
                return (sum(1 for v in vals if str(v) in ("1", "1.0")) / len(vals)) if vals else None
            first = [r.get("first_hit", "") for r in sel]
            vals = lambda col: [x for x in (f(r.get(col)) for r in sel) if x is not None]
            def avg(col):
                v = vals(col)
                return round(sum(v) / len(v), 3) if v else None
            ws_sum.append(["", "reached +1% in the trade's favour (60 min)", rate("tp1_touched")])
            ws_sum.append(["", "reached +1.5% in favour", rate("tp15_touched")])
            ws_sum.append(["", "reached +2% in favour", rate("tp_level_touched")])
            ws_sum.append(["", "reached +3% in favour", rate("tp3_touched")])
            ws_sum.append(["", "went 3% against within 10 min", rate("adverse3_in_10m")])
            ws_sum.append(["", "reached 3% against (stop level)", rate("sl_level_touched")])
            ws_sum.append(["", "went 15% against (disaster)", rate("disaster_touched")])
            ws_sum.append(["", "first hit = tp / sl / none", f"{first.count('tp')} / {first.count('sl')} / {first.count('none')}"])
            ws_sum.append(["", "average move after 15 min (price %)", avg("chg_after_15m_pct")])
            ws_sum.append(["", "average move after 60 min (price %)", avg("chg_after_60m_pct")])
            ws_sum.append([])
        sg = [r for r in rows if r.get("event") == "signal"]
        block("ALL SIGNALS", sg)
        for d in ("short", "long"):
            block(f"{d.upper()} signals", [r for r in sg if r.get("direction") == d])
        for rg in ("normal", "elevated", "hot"):
            block(f"SHORT signals, regime {rg}", [r for r in sg if r.get("direction") == "short" and r.get("regime") == rg])
        block("NEAR-signal events (>=70% closeness, no signal)", [r for r in rows if r.get("event") == "near"])
        ws_sum.append(["Notes", "'In favour' = price fell for a SHORT, rose for a LONG. Average moves are plain price change (negative = price fell). "
                                "Outcomes are measured on 1-minute candles for 60 minutes after the signal."])
        ws_sum.column_dimensions["A"].width = 40
        ws_sum.column_dimensions["B"].width = 38
        ws_sum.column_dimensions["C"].width = 18
        tmp = cfg.history_xlsx_path + ".tmp"
        wb.save(tmp)
        os.replace(tmp, cfg.history_xlsx_path)
        return f"{len(rows)} logged events written"

    async def history_xlsx_loop(self):
        cfg = self.cfg
        if not cfg.history_xlsx_path or cfg.history_xlsx_interval_sec <= 0:
            return
        loop = asyncio.get_running_loop()
        await asyncio.sleep(20)
        while True:
            try:
                msg = await loop.run_in_executor(None, self.build_history_xlsx)
                if msg.startswith("openpyxl"):
                    self.warn_once("xlsx", f"[excel] {msg}; the CSV files are still being written")
            except asyncio.CancelledError:
                raise
            except PermissionError:
                self.warn_once("xlsx_lock", f"[excel] {cfg.history_xlsx_path} is open in Excel -- close it to refresh (CSV logs unaffected)")
            except Exception as e:
                self.warn_once("xlsx_err", f"[excel] could not build {cfg.history_xlsx_path}: {e!r}")
            try:
                await asyncio.wait_for(self._xlsx_wake.wait(), timeout=cfg.history_xlsx_interval_sec)
                await asyncio.sleep(1.0)                      # let a burst of signals land together
            except asyncio.TimeoutError:
                pass
            self._xlsx_wake.clear()

    # ---------------- snapshots (the 30 nearest-to-signal coins every 10s) ----------------
    async def snapshot_loop(self):
        cfg = self.cfg
        if not cfg.snapshot_path or cfg.snapshot_interval_sec <= 0:
            return
        while True:
            await asyncio.sleep(cfg.snapshot_interval_sec)
            if not self.rows:
                continue
            now = time.time()
            stamp = utc_str(now)
            top = heapq.nlargest(cfg.snapshot_top_n, self.rows.items(),
                                 key=lambda x: (x[1]["closeness"], abs(x[1]["move"])))
            for rank, (s, r) in enumerate(top, 1):
                mtf = self.mtf_state(s) or {}
                row = {"time_utc": stamp, "symbol": s, "rank": rank, "direction": r["direction"],
                       "price": r["price"], "move_pct": round(r["move"], 3),
                       "candle_confirms": int(r["confirms"]), "closeness_pct": r["closeness"],
                       "signal": int(r["signal"]),
                       "market_up_pct": "" if self.market_up_pct is None else round(self.market_up_pct, 1)}
                for tf in cfg.mtf_timeframes:
                    v = mtf.get(tf)
                    row[f"move_{tf}_pct"] = "" if v is None else v["pct"]
                    row[f"state_{tf}"] = "" if v is None else v["s"]
                self._snap_buffer.append(row)
            base, ext = os.path.splitext(cfg.snapshot_path)
            path = f"{base}_{datetime.fromtimestamp(now, tz=timezone.utc).strftime('%Y%m%d')}{ext}"
            try:
                _csv_append(path, snapshot_columns(cfg.mtf_timeframes), self._snap_buffer)
                self._snap_buffer = []
            except Exception as e:
                self.warn_once("snap", f"[snapshot] cannot write {path} ({e}); buffering")
                del self._snap_buffer[:-20000]

    # ---------------- Excel mirror + sleep/gap detector ----------------
    async def excel_loop(self):
        if self.cfg.excel_mode == "off" or not self.cfg.excel_path:
            return
        self.excel = ExcelLive(self.cfg.excel_path, self.cfg.excel_mode,
                               self.cfg.display_per_side * 2, self.cfg.mtf_timeframes,
                               self.cfg.excel_interval_sec)
        self.excel_exec = ThreadPoolExecutor(max_workers=1, initializer=_com_init)
        loop = asyncio.get_running_loop()
        while True:
            await asyncio.sleep(self.cfg.excel_interval_sec)
            if self.view:
                try:
                    await loop.run_in_executor(self.excel_exec, self.excel.update, self.view)
                except Exception as e:
                    self.warn_once("excel", f"[excel] update failed: {e}")

    async def status_loop(self):
        """One friendly line every 30 s so the console shows the bot is alive and what it sees."""
        await asyncio.sleep(25)
        while True:
            try:
                v = self.view or {}
                st = v.get("stats", {})
                feed = {"websocket": "LIVE", "polling": "LIVE (backup mode)"}.get(self.feed_mode, "connecting...")
                near = ""
                best = [t for side in ("short", "long") for t in v.get(side, [])[:1]]
                if best:
                    t = max(best, key=lambda x: x["closeness"])
                    near = f" | closest to a signal: {t['base']} {t['closeness']:.0f}%"
                last = f" | last signal: {self.last_signal_text}" if self.last_signal_text else " | no signal yet"
                print(f"[{datetime.now().strftime('%H:%M:%S')}] {feed} | watching {st.get('watching', 0)} coins | "
                      f"signals now: {st.get('signals_short', 0)} short, {st.get('signals_long', 0)} long"
                      f" | recorded since start: {self.signal_count}{near}{last}", flush=True)
            except Exception:
                pass
            await asyncio.sleep(30)

    async def heartbeat_loop(self):
        last = time.time()
        while True:
            await asyncio.sleep(5)
            now = time.time()
            if now - last > 30:
                self.log_event("gap", f"process was paused for {now - last:.0f}s (PC asleep / host paused)")
            last = now

    # ---------------- lifecycle ----------------
    async def start(self):
        self.load_pending()
        self.log_event("start", f"network={self.cfg.network} direction={self.cfg.direction} "
                                f"lookback={self.cfg.lookback_min}m")
        for coro in (self.universe_loop(), self.seed_worker(), self.compute_loop(), self.mtf_loop(),
                     self.poll_loop(), self.track_loop(), self.snapshot_loop(), self.excel_loop(),
                     self.heartbeat_loop(), self.funding_loop(), self.history_xlsx_loop(), self.status_loop()):
            self._spawn(coro)

    async def stop(self):
        for t in self.tasks:
            t.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        self._save_pending(force=True)
        self.log_event("stop", "shut down")
        self.http_pool.shutdown(wait=False, cancel_futures=True)


# ==========================================================================
# Access control: owner password + invite-only friend list
# ==========================================================================
COOKIE = "sig_session"
EMAIL_RE = re.compile(r"^[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}$")


class UserStore:
    """Tiny JSON-backed friend list. status: pending -> approved (gets a private token) -> revoked."""

    def __init__(self, path: str, max_users: int):
        self.path, self.max_users = path, max_users
        self.users: list[dict] = []
        if path and os.path.exists(path):
            try:
                with open(path, encoding="utf-8") as f:
                    self.users = list(json.load(f).get("users", []))
            except Exception as e:
                print(f"[users] could not read {path}: {e}")

    def _save(self):
        if self.path:
            try:
                atomic_write_text(self.path, json.dumps({"users": self.users}, indent=1))
            except Exception as e:
                print(f"[users] could not save {self.path}: {e}")

    def find(self, email: str) -> dict | None:
        email = email.strip().lower()
        return next((u for u in self.users if u["email"] == email), None)

    def approved_count(self) -> int:
        return sum(1 for u in self.users if u["status"] == "approved")

    def request(self, email: str) -> str:
        email = email.strip().lower()
        if not EMAIL_RE.match(email) or len(email) > 120:
            return "invalid"
        u = self.find(email)
        if u:
            return "exists"
        if sum(1 for x in self.users if x["status"] == "pending") >= 50:
            return "full"
        self.users.append({"email": email, "status": "pending", "token": "", "requested": utc_str(),
                           "approved": "", "last_seen": ""})
        self._save()
        return "ok"

    def approve(self, email: str) -> str:
        u = self.find(email)
        if not u:
            return "missing"
        if u["status"] != "approved" and self.approved_count() >= self.max_users:
            return "limit"
        if u["status"] != "approved" or not u["token"]:
            u["token"] = secrets.token_urlsafe(24)
            u["approved"] = utc_str()
        u["status"] = "approved"
        self._save()
        return "ok"

    def revoke(self, email: str) -> bool:
        u = self.find(email)
        if not u:
            return False
        u["status"], u["token"] = "revoked", ""
        self._save()
        return True

    def delete(self, email: str) -> bool:
        n = len(self.users)
        self.users = [u for u in self.users if u["email"] != email.strip().lower()]
        if len(self.users) != n:
            self._save()
        return len(self.users) != n

    def by_token(self, token: str) -> dict | None:
        if not token:
            return None
        for u in self.users:
            if u["status"] == "approved" and u["token"] and hmac.compare_digest(u["token"], token):
                return u
        return None

    def touch(self, token: str):
        u = self.by_token(token)
        if u:
            u["last_seen"] = utc_str()
            self._save()


def send_access_email(to: str, link: str) -> bool:
    """E-mails the private link if SMTP_* env vars are set. Returns True if sent."""
    host = os.environ.get("SMTP_HOST")
    if not host:
        return False
    try:
        user, pw = os.environ.get("SMTP_USER", ""), os.environ.get("SMTP_PASSWORD", "")
        msg = EmailMessage()
        msg["Subject"] = "Your private access link"
        msg["From"] = os.environ.get("SMTP_FROM", user or "signals@localhost")
        msg["To"] = to
        msg.set_content("You have been approved for the private signals dashboard.\n\n"
                        f"Your personal link (do not share it):\n{link}\n\n"
                        "Signals are automated pattern alerts, not financial advice.")
        port = int(os.environ.get("SMTP_PORT", "587"))
        if port == 465:
            with smtplib.SMTP_SSL(host, port, timeout=15) as s:
                if user:
                    s.login(user, pw)
                s.send_message(msg)
        else:
            with smtplib.SMTP(host, port, timeout=15) as s:
                s.starttls()
                if user:
                    s.login(user, pw)
                s.send_message(msg)
        return True
    except Exception as e:
        print(f"[email] could not send to {to}: {e}")
        return False


# ==========================================================================
# Pages
# ==========================================================================
BASE_CSS = """
:root{color-scheme:light;--page:#f4f4f1;--surface:#fcfcfb;--ink:#0b0b0b;--ink-2:#52514e;--ink-muted:#898781;
--border:rgba(11,11,11,.10);--track:#e6e4dc;--blue:#2a78d6;--blue-tint:#eaf2fc;--good:#0b8f0b;--good-tint:#e8f7e8;
--crit:#d03b3b;--crit-tint:#fbeaea;--amber:#b06a00;--amber-tint:#fdf2dc;--muted-tint:#eceae4;}
@media (prefers-color-scheme:dark){:root{color-scheme:dark;--page:#0d0d0d;--surface:#1a1a19;--ink:#fff;--ink-2:#c3c2b7;
--ink-muted:#898781;--border:rgba(255,255,255,.10);--track:#2c2c2a;--blue:#3987e5;--blue-tint:#162436;--good:#2fbf2f;
--good-tint:#122414;--crit:#ef6b6b;--crit-tint:#2e1414;--amber:#e8a73a;--amber-tint:#2f2410;--muted-tint:#242420;}}
*{box-sizing:border-box}html,body{height:100%}
body{margin:0;background:var(--page);color:var(--ink);font-family:system-ui,-apple-system,"Segoe UI",Roboto,sans-serif}
"""

PAGE_CSS = BASE_CSS + """
.box{max-width:560px;margin:0 auto;padding:28px 18px}
.card{background:var(--surface);border:1px solid var(--border);border-radius:14px;padding:20px 22px;margin-bottom:16px}
h1{font-size:22px;margin:6px 0 4px;letter-spacing:-.01em}h2{font-size:15px;margin:0 0 8px}
p{color:var(--ink-2);font-size:14px;line-height:1.5;margin:6px 0}
input[type=email],input[type=password],input[type=text]{width:100%;padding:10px 12px;border-radius:9px;
border:1px solid var(--border);background:var(--page);color:var(--ink);font-size:14px;margin:6px 0 10px}
button,.btn{background:var(--ink);color:var(--surface);border:0;border-radius:9px;padding:9px 16px;font-size:14px;
font-weight:700;cursor:pointer;text-decoration:none;display:inline-block}
button.ghost{background:var(--muted-tint);color:var(--ink)}button.bad{background:var(--crit-tint);color:var(--crit)}
.msg{padding:10px 12px;border-radius:9px;font-size:14px;margin-bottom:14px}
.msg.ok{background:var(--good-tint);color:var(--good)}.msg.err{background:var(--crit-tint);color:var(--crit)}
table{border-collapse:collapse;width:100%;font-size:13px}th,td{text-align:left;padding:8px 6px;border-bottom:1px solid var(--border);vertical-align:top}
th{color:var(--ink-muted);font-size:11px;text-transform:uppercase;letter-spacing:.04em}
small{color:var(--ink-muted)}form{display:inline}
"""


def page(title: str, body: str, wide: bool = False, status: int = 200) -> HTMLResponse:
    style = PAGE_CSS + (".box{max-width:980px}" if wide else "")
    return HTMLResponse(f"""<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><meta name="robots" content="noindex">
<title>{htmllib.escape(title)}</title><style>{style}</style></head><body><div class="box">{body}</div></body></html>""",
                        status_code=status)


def landing_page(message: str = "", ok: bool = False) -> HTMLResponse:
    msg = f'<div class="msg {"ok" if ok else "err"}">{htmllib.escape(message)}</div>' if message else ""
    return page("Private signals", f"""
<h1>Private live signals</h1>
<p>A closed-group dashboard showing, in real time, which Binance futures coins look like a SHORT or a LONG setup.</p>
{msg}
<div class="card"><h2>Already approved?</h2>
<p>Open your personal link (it looks like <code>https://this-site/?key=...</code>). It signs you in on this device.</p></div>
<div class="card"><h2>Request access</h2>
<p>This is a small invite-only group. Enter your e-mail; the owner will approve you and send your personal link.</p>
<form method="post" action="/signup"><input type="email" name="email" placeholder="you@example.com" required maxlength="120">
<button type="submit">Request access</button></form></div>
<p><a href="/login">Owner login</a></p>
<p><small>Automated pattern alerts - not financial advice. Crypto futures can lose money fast.</small></p>""")


DASH_HTML = r"""<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1"><meta name="robots" content="noindex">
<title>Signals Live</title>
<style>
__BASE_CSS__
body{display:flex;flex-direction:column;height:100vh;overflow:hidden}
header{flex:none;display:flex;align-items:center;gap:8px 14px;flex-wrap:wrap;padding:8px 14px;background:var(--surface);border-bottom:1px solid var(--border)}
header h1{font-size:16px;margin:0;font-weight:800}
.chips{display:flex;gap:8px;flex-wrap:wrap;margin-left:auto;align-items:center}
.chip{display:flex;flex-direction:column;padding:3px 10px;border-radius:10px;background:var(--muted-tint);min-width:70px}
.chip small{font-size:9.5px;text-transform:uppercase;letter-spacing:.05em;color:var(--ink-muted);font-weight:700}
.chip b{font-size:14px;font-variant-numeric:tabular-nums}
.pill{display:inline-flex;align-items:center;gap:6px;padding:3px 10px;border-radius:999px;font-size:11.5px;font-weight:700;white-space:nowrap}
.pill.info{background:var(--blue-tint);color:var(--blue)}.pill.live{background:var(--good-tint);color:var(--good)}
.pill.stale{background:var(--crit-tint);color:var(--crit)}.pill.exp{background:var(--amber-tint);color:var(--amber)}
.dot{width:7px;height:7px;border-radius:50%;background:currentColor;display:inline-block}
.pill.live .dot{animation:blink 1.2s infinite}@keyframes blink{50%{opacity:.25}}
.panels{flex:1;min-height:0;display:grid;grid-template-columns:repeat(var(--np,2),minmax(0,1fr));gap:12px;padding:10px 14px 6px}
.panel{min-height:0;min-width:0;display:flex;flex-direction:column;background:var(--surface);border:1px solid var(--border);border-radius:16px;overflow:hidden}
.phead{flex:none;display:flex;align-items:center;gap:8px;flex-wrap:wrap;padding:9px 12px;border-bottom:1px solid var(--border)}
.phead h2{margin:0;font-size:15px;font-weight:800;letter-spacing:.02em}
.phead.short h2{color:var(--crit)}.phead.long h2{color:var(--good)}
.phead p{margin:0;font-size:11.5px;color:var(--ink-2);flex:1;min-width:140px}
.count{font-size:11.5px;font-weight:800;padding:3px 10px;border-radius:999px;background:var(--muted-tint);color:var(--ink-muted)}
.count.on.short{background:var(--crit);color:#fff}.count.on.long{background:var(--good);color:#fff}
.pgrid{flex:1;min-height:0;display:grid;gap:8px;padding:8px;grid-template-columns:repeat(var(--cols,3),minmax(0,1fr));grid-template-rows:repeat(var(--rows,3),minmax(0,1fr))}
.empty{grid-column:1/-1;grid-row:1/-1;align-self:center;text-align:center;color:var(--ink-muted);font-size:14px}
.tile{container-type:size;position:relative;overflow:hidden;background:var(--page);border:2px solid var(--border);border-radius:16px;--c:var(--ink-muted)}
.tile.hot{--c:var(--amber);border-color:var(--amber)}.tile.warm{--c:var(--blue)}
.tile.signal.short{--c:var(--crit);border-color:var(--crit);background:var(--crit-tint);animation:pulseS 1.6s infinite}
.tile.signal.long{--c:var(--good);border-color:var(--good);background:var(--good-tint);animation:pulseL 1.6s infinite}
.tile.caution{--c:var(--amber);border-color:var(--amber);background:var(--amber-tint)}
@keyframes pulseS{50%{box-shadow:0 0 0 3px var(--crit-tint),0 0 12px var(--crit)}}
@keyframes pulseL{50%{box-shadow:0 0 0 3px var(--good-tint),0 0 12px var(--good)}}
@media (prefers-reduced-motion:reduce){.tile.signal,.pill.live .dot{animation:none}}
.in{height:100%;display:flex;flex-direction:column;align-items:center;justify-content:center;gap:1.5cqh;padding:3cqh 4cqw;text-align:center}
.gauge{flex:none;width:min(42cqh,58cqw);aspect-ratio:1;border-radius:50%;position:relative;display:grid;place-items:center;
font-size:min(10cqh,13cqw);background:conic-gradient(var(--c) calc(var(--p)*1%),var(--track) 0)}
.gauge::before{content:"";position:absolute;inset:10%;border-radius:50%;background:var(--page)}
.tile.signal.short .gauge::before{background:var(--crit-tint)}.tile.signal.long .gauge::before{background:var(--good-tint)}
.tile.caution .gauge::before{background:var(--amber-tint)}
.gauge b{position:relative;font-weight:800;font-variant-numeric:tabular-nums;letter-spacing:-.03em}
.info{display:flex;flex-direction:column;align-items:center;gap:1cqh;min-width:0;max-width:100%}
.sym{font-weight:800;font-size:clamp(12px,7cqh,20px);overflow:hidden;text-overflow:ellipsis;white-space:nowrap;max-width:100%}
.rank{font-size:.6em;color:var(--ink-muted);font-weight:700;margin-left:4px}
.act{font-size:clamp(9px,5cqh,12px);font-weight:800;padding:.15em .6em;border-radius:999px;background:var(--muted-tint);color:var(--ink-muted);white-space:nowrap}
.tile.signal.short .act{background:var(--crit);color:#fff}.tile.signal.long .act{background:var(--good);color:#fff}
.tile.caution .act{background:var(--amber);color:#fff}.tile.hot .act{background:var(--amber-tint);color:var(--amber)}
.tile.warm .act{background:var(--blue-tint);color:var(--blue)}
.mv{white-space:nowrap;font-size:clamp(10px,5.2cqh,14px);font-weight:700;font-variant-numeric:tabular-nums}
.mv.up{color:var(--good)}.mv.down{color:var(--crit)}.mv span{color:var(--ink-muted);font-weight:600}
.tfs{display:flex;gap:3px;white-space:nowrap}
.tf{font-size:clamp(8px,4.4cqh,11px);font-weight:700;padding:1px 4px;border-radius:5px;background:var(--muted-tint);color:var(--ink-muted)}
.tf.R{background:var(--crit-tint);color:var(--crit)}.tf.G{background:var(--good-tint);color:var(--good)}
.sug{font-size:clamp(8.5px,4.6cqh,12px);color:var(--ink-2);line-height:1.25;display:-webkit-box;-webkit-line-clamp:2;-webkit-box-orient:vertical;overflow:hidden}
@container (min-aspect-ratio:27/20){
 .in{flex-direction:row;gap:3cqw;text-align:left}.gauge{width:min(68cqh,34cqw);font-size:min(14cqh,6.6cqw)}
 .info{align-items:flex-start;flex:1}.sym{font-size:clamp(12px,11cqh,21px)}.act{font-size:clamp(9px,7.2cqh,12px)}
 .mv{font-size:clamp(10px,8.6cqh,15px)}.tf{font-size:clamp(8px,6.2cqh,11px)}.sug{font-size:clamp(8.5px,6.8cqh,12px)}}
@container (max-height:170px) and (max-aspect-ratio:27/20){.sug{display:none}}
.tile{cursor:pointer}
.reg{font-size:clamp(8px,4.2cqh,10.5px);font-weight:800;padding:.1em .5em;border-radius:6px;white-space:nowrap}
.reg.elevated{background:var(--amber-tint);color:var(--amber)}.reg.hot{background:var(--crit);color:#fff}
.hbtn{background:var(--muted-tint);color:var(--ink);border:0;border-radius:9px;padding:5px 11px;font-size:12px;font-weight:700;cursor:pointer}
.hbtn.on{background:var(--crit-tint);color:var(--crit)}
#drawer{position:fixed;top:0;right:0;bottom:0;width:min(400px,100vw);background:var(--surface);border-left:1px solid var(--border);
box-shadow:-8px 0 24px rgba(0,0,0,.18);z-index:20;overflow:auto;padding:16px 16px 28px;display:none}
#drawer.open{display:block}
#drawer h3{margin:0 0 2px;font-size:18px}#drawer h4{margin:14px 0 4px;font-size:12px;text-transform:uppercase;letter-spacing:.05em;color:var(--ink-muted)}
#drawer p,#drawer li{font-size:13px;line-height:1.45;color:var(--ink-2);margin:3px 0}
#drawer ul{padding-left:18px;margin:4px 0}#drawer .big{font-size:20px;font-weight:800;color:var(--ink)}
#drawer .row{display:flex;justify-content:space-between;gap:10px;padding:4px 0;border-bottom:1px solid var(--border);font-size:13px}
#drawer .row b{font-variant-numeric:tabular-nums}
#drawer .x{position:absolute;top:10px;right:12px;background:none;border:0;font-size:22px;color:var(--ink-muted);cursor:pointer}
#drawer input{width:100%;padding:8px 10px;border-radius:8px;border:1px solid var(--border);background:var(--page);color:var(--ink);font-size:15px;margin:4px 0 8px}
#drawer .note{font-size:11.5px;color:var(--ink-muted)}
.strip{flex:none;display:flex;gap:8px;align-items:center;flex-wrap:wrap;padding:6px 14px 8px;font-size:12px;color:var(--ink-2);border-top:1px solid var(--border);background:var(--surface)}
.warn{background:var(--amber-tint);color:var(--amber);padding:2px 9px;border-radius:999px;font-weight:700}
.warn.crit{background:var(--crit-tint);color:var(--crit)}.spacer{flex:1}
@media (max-width:760px){body{height:auto;overflow:auto}.panels{grid-template-columns:1fr}.panel{height:78vh}.chips{margin-left:0}}
</style></head>
<body>
<header><h1>Signals &middot; Live</h1><span id="badges"></span><button class="hbtn" id="btnAcct">My account</button><button class="hbtn" id="btnTilt">Log big loss</button><div class="chips" id="chips"></div></header>
<div id="drawer"><button class="x" id="dx" aria-label="Close">&times;</button><div id="dbody"></div></div>
<div class="strip" id="tilt" style="display:none;background:var(--crit-tint);color:var(--crit);font-weight:700"></div>
<div class="panels" id="panels"><div class="empty">Connecting&hellip;</div></div>
<div class="strip" id="strip"></div>
<script>
var DATA=null,lastRecv=0;
function esc(s){return String(s).replace(/[&<>"]/g,function(c){return{"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;"}[c]})}
function layout(el,n){var W=el.clientWidth,H=el.clientHeight,best=1,bs=1e9;
 for(var c=1;c<=Math.max(n,1);c++){var r=Math.ceil(n/c),a=(W/c)/(H/r),sc=Math.abs(Math.log(a/1.3))+(c*r-n)*0.06;if(sc<bs){bs=sc;best=c}}
 el.style.setProperty("--cols",best);el.style.setProperty("--rows",Math.max(Math.ceil(n/best),1))}
function tile(t,side){
 var tfs=t.mtf.map(function(m){return '<span class="tf '+(m.s==="-"?"":m.s)+'">'+esc(m.tf)+" "+esc(m.s)+"</span>"}).join("");
 var mv=(t.pct_move>=0?"+":"")+t.pct_move.toFixed(2)+"%";
 var p=t.plan||{},reg=(p.regime&&p.regime!=="normal"?'<span class="reg '+p.regime+'">'+(p.regime==="hot"?"PARABOLIC":"ELEVATED")+'</span>':"")+(p.funding_warn?'<span class="reg elevated">FUNDING</span>':"");
 return '<div class="tile '+t.tone+" "+side+'" data-sym="'+esc(t.symbol)+'" data-side="'+side+'" title="'+esc(t.symbol+" - "+t.need+" (click for the trade plan)")+'"><div class="in">'+
 '<div class="gauge" style="--p:'+t.closeness+'"><b>'+Math.round(t.closeness)+'%</b></div>'+
 '<div class="info"><div class="sym">'+esc(t.base)+'<span class="rank">#'+t.rank+'</span></div><span class="act">'+esc(t.action)+'</span>'+reg+
 '<div class="mv '+(t.pct_move>=0?"up":"down")+'">'+mv+' <span>1m '+t.candle+'</span></div><div class="tfs">'+tfs+'</div>'+
 '<div class="sug">'+esc(t.suggestion)+'</div></div></div></div>'}
function panel(side,tiles,stats){
 var short=side==="short",n=short?stats.signals_short:stats.signals_long;
 var sub=short?("Pumped &ge;"+stats.pump_threshold_pct+"% in "+stats.lookback_min+"m, now stalling (red 1m candle)")
              :("Dumped &ge;"+stats.dump_threshold_pct+"% in "+stats.lookback_min+"m, now bouncing (green 1m candle)");
 return '<section class="panel"><div class="phead '+side+'"><h2>'+(short?"SHORT":"LONG")+'</h2>'+
 (short?"":'<span class="pill exp">EXPERIMENTAL</span>')+'<p>'+sub+'</p><span class="count '+(n?"on ":"")+side+'">'+n+' live signal'+(n===1?"":"s")+'</span></div>'+
 '<div class="pgrid" data-side="'+side+'">'+(tiles.length?tiles.map(function(t){return tile(t,side)}).join(""):'<div class="empty">No coins to show yet</div>')+'</div></section>'}
var lastStruct="",tileCache={},rafPending=false;
function render(d){
 if(!d)return;var s=d.stats;
 var struct=JSON.stringify([d.short.map(function(t){return t.symbol}),d.long.map(function(t){return t.symbol}),d.stats,d.warnings,d.feed.mode]);
 if(struct!==lastStruct){lastStruct=struct;tileCache={};
  var both=s.direction==="both",html="";
  if(s.direction!=="long")html+=panel("short",d.short,s);
  if(s.direction!=="short")html+=panel("long",d.long,s);
  var p=document.getElementById("panels");p.style.setProperty("--np",both?2:1);p.innerHTML=html;
  [].forEach.call(p.querySelectorAll(".pgrid"),function(g){layout(g,Math.min(Math.max(d[g.dataset.side].length,1),s.per_side))});
  function chip(l,v){return '<div class="chip"><small>'+l+'</small><b>'+v+'</b></div>'}
  document.getElementById("chips").innerHTML=chip("Coins watched live",s.watching)+chip("Market up (24h)",s.market_up_pct===null?"-":s.market_up_pct.toFixed(0)+"%")+
   chip("Short signals",s.signals_short)+chip("Long signals",s.signals_long);
  var wr=d.warnings.map(function(w){return '<span class="warn '+(w.level==="crit"?"crit":"")+'">'+esc(w.text)+"</span>"}).join("");
  document.getElementById("strip").innerHTML='<span>Not financial advice &middot; automated pattern alerts from a small unvalidated sample &middot; LONG is experimental &middot; % ring = how close to a signal</span><span class="spacer"></span>'+wr;
  ["short","long"].forEach(function(side){d[side].forEach(function(t){tileCache[side+t.symbol]=tile(t,side)})});
 }else{
  /* same coins in same order: update only the tiles whose numbers changed, in place */
  ["short","long"].forEach(function(side){var g=document.querySelector('.pgrid[data-side="'+side+'"]');if(!g)return;
   d[side].forEach(function(t,i){var h=tile(t,side),k=side+t.symbol;
    if(tileCache[k]!==h){tileCache[k]=h;var el=g.children[i];if(el){var tmp=document.createElement("div");tmp.innerHTML=h;el.replaceWith(tmp.firstChild)}}})})
 }
 updateAge();drawPlan();tiltBanner()}
function schedule(){if(rafPending)return;rafPending=true;requestAnimationFrame(function(){rafPending=false;render(DATA)})}
function updateAge(){
 var el=document.getElementById("badges");if(!el)return;
 var age=lastRecv?(Date.now()-lastRecv)/1000:null,ok=age!==null&&age<6;
 var mode=DATA&&DATA.feed?DATA.feed.mode:"";
 el.innerHTML=ok?'<span class="pill live"><i class="dot"></i>LIVE'+(mode==="polling"?" &middot; polling":"")+'</span>'
              :'<span class="pill stale"><i class="dot"></i>Reconnecting&hellip;</span>'}
function connect(){
 var es=new EventSource("/events");
 es.onmessage=function(e){try{DATA=JSON.parse(e.data)}catch(x){return}lastRecv=Date.now();schedule()};
 es.onerror=function(){updateAge()}}
/* ---- trade-plan drawer, account size and cool-down (all stored only in this browser) ---- */
var LS={get:function(k){try{return localStorage.getItem(k)}catch(e){return null}},set:function(k,v){try{localStorage.setItem(k,v)}catch(e){}},del:function(k){try{localStorage.removeItem(k)}catch(e){}}};
var sel=null,dmode="";
function equity(){var v=parseFloat(LS.get("acct"));return v>0?v:null}
function usd(x){return "$"+Math.round(x).toLocaleString("en-US")}
function pxs(x){var a=Math.abs(x);return a>=100?x.toFixed(2):a>=1?x.toFixed(4):a>=0.01?x.toFixed(5):x.toPrecision(4)}
function row(l,v){return '<div class="row"><span>'+l+'</span><b>'+v+'</b></div>'}
function openDrawer(m){dmode=m;document.getElementById("drawer").className="open";drawPlan()}
function closeDrawer(){dmode="";sel=null;document.getElementById("drawer").className=""}
function drawPlan(){
 var dr=document.getElementById("drawer");if(!dmode){dr.className="";return}
 var b=document.getElementById("dbody"),E=equity();
 if(dmode==="acct"){
  if(document.activeElement&&document.activeElement.id==="acctIn")return;
  b.innerHTML='<h3>My account</h3><p>Used only to turn the plan\'s percentages into dollars. It is kept in this browser and never sent anywhere.</p>'+
   '<h4>Account size (USDT, total equity)</h4><input id="acctIn" type="number" min="0" step="any" placeholder="e.g. 8000" value="'+(E||"")+'">'+
   '<button class="hbtn" id="acctSave">Save</button> <button class="hbtn" id="acctClear">Clear</button>'+
   '<h4>Why a percentage?</h4><p>Your records show size, not entry timing, decided the result: capping each position at about $1,000 notional would have turned the real &minus;$2.1k into roughly +$0.3k (an estimate from rescaling) with the worst trade near &minus;$376 instead of &minus;$866. The plan sizes every trade as a share of your account so the same discipline holds as the balance changes.</p>'+
   '<p class="note">Guidance from past data, not advice. The bot never trades or touches your Binance account.</p>';return}
 var f=null,s=DATA&&sel?DATA[sel.side]:null;
 if(s)for(var i=0;i<s.length;i++)if(s[i].symbol===sel.sym){f=s[i];break}
 if(!f){b.innerHTML='<h3>'+esc(sel?sel.sym:"")+'</h3><p>This coin has left the list. Close this panel or click another tile.</p>';return}
 var p=f.plan,short=sel.side==="short",rg=p.regime,
  rcol=rg==="hot"?"var(--crit)":rg==="elevated"?"var(--amber)":"var(--good)",
  rname=rg==="hot"?"PARABOLIC - quarter size":rg==="elevated"?"ELEVATED - half size":"NORMAL";
 var h='<h3>'+esc(f.base)+' &middot; '+(short?"SHORT":"LONG")+' plan</h3><p><b style="color:'+rcol+'">'+rname+'</b>'+(p.why?' &middot; '+esc(p.why):"")+'</p>';
 h+='<h4>1 &middot; Size (the rule that mattered)</h4>';
 if(E){h+=row("Position size (notional)","&le; "+usd(E*p.size_pct/100))+row("Margin to post ("+p.lev+"x isolated)","&asymp; "+usd(E*p.margin_pct/100))+row("Loss if the stop below is hit","&asymp; "+usd(E*p.risk_pct/100))}
 else{h+=row("Position size (notional)","&le; "+p.size_pct+"% of account")+row("Margin ("+p.lev+"x isolated)","&asymp; "+p.margin_pct+"% of account")+row("Loss if the stop is hit","&asymp; "+p.risk_pct+"% of account")+'<p class="note">Enter your account size (My account) to see dollars.</p>'}
 h+='<p>Max '+p.max_open+' positions open at once. The biggest past losses came from large positions, often several at once.</p>';
 h+='<h4>2 &middot; Margin &amp; leverage</h4><p>Isolated, '+p.lev+'x or lower. Cross mode lets one runaway coin eat the whole account; isolated caps it to the margin you posted. Note: in past data isolated did not improve P&amp;L by itself (a liquidation turns a dip that later recovered into a total margin loss), so it is account protection, and the size rule above is what limits the loss. At '+p.lev+'x, liquidation sits near +'+(100/p.lev-1).toFixed(0)+'% against you, beyond the stop below.</p>';
 h+='<h4>3 &middot; Prices (from the signal price '+pxs(f.price)+')</h4>'+row("Target zone",pxs(p.tp_a)+" &ndash; "+pxs(p.tp_b))+row("Disaster stop (resting stop-market, "+p.disaster_pct+"% against)",pxs(p.stop))+
  '<p>The stop is catastrophe insurance, not a tight stop. Tight stops (2&ndash;10%) lost money in the tested trades because most dips recovered; a '+p.disaster_pct+'% stop cost under $100 in the replay while cutting the worst loss from &minus;$866 to about &minus;$300.</p>';
 h+='<h4>4 &middot; Plan clock</h4><ul><li>Winning trades took a median of about 6.5 minutes. Trades closed within '+p.review_min+' min earned +$3.3k (207 positions).</li>'+
  '<li>If '+p.early_pct+'% or more against you inside 10 minutes: this is the danger group (23 past trades, &minus;$2.5k). Do not add. Stay with the stop or leave on purpose.</li>'+
  '<li>At '+p.slow_min+' minutes still open: stop and review. Past that point the record was &minus;$5.5k over 63 trades. It is a review, not an automatic exit: replays showed forced time exits did worse, because most slow trades did recover.</li></ul>';
 h+='<h4>5 &middot; Adding to the position</h4><p>Never add while it is against you (record of adds made only while underwater: &minus;$4.1k, though partly because they made positions bigger). Adding only while in profit was +$0.5k, 23 trades, no losers.</p>';
 if(p.funding_pct!==undefined){h+='<h4>6 &middot; Funding</h4><p>Last rate '+p.funding_pct.toFixed(3)+'%, next settlement in '+p.funding_in_min+' min (00:00/08:00/16:00 UTC). Positive: longs pay shorts.</p>'+(p.funding_warn?'<p style="color:var(--crit);font-weight:700">'+esc(p.funding_warn)+'</p>':"")}
 h+='<p class="note" style="margin-top:14px">Evidence: 362 real positions, Aug&ndash;Oct 2026, one trader. Size findings are the strongest; hour-of-day and weekday were tested and are NOT reliable, so the plan ignores them. The "hour pump" levels rest on a small number of cases. Guidance, not advice.</p>';
 b.innerHTML=h}
function tiltBanner(){var el=document.getElementById("tilt"),u=parseFloat(LS.get("tilt")||"0"),left=u-Date.now();
 var btn=document.getElementById("btnTilt");
 if(left>0){var h=Math.floor(left/3600000),m=Math.floor(left%3600000/60000);
  el.style.display="flex";el.textContent="COOL-DOWN after a big loss: "+h+"h "+m+"m left. After past losses of $200+ the next 5 positions averaged &minus;$147 (16 cases); skipping 12 hours would have avoided about $700. Take no new positions, or trade at a quarter of the plan size.".replace(/&minus;/g,"-");
  btn.className="hbtn on";btn.textContent="Cancel cool-down"}
 else{el.style.display="none";btn.className="hbtn";btn.textContent="Log big loss"}}
document.getElementById("btnTilt").onclick=function(){var u=parseFloat(LS.get("tilt")||"0");if(u>Date.now())LS.del("tilt");else LS.set("tilt",String(Date.now()+12*3600000));tiltBanner()};
document.getElementById("btnAcct").onclick=function(){sel=null;openDrawer("acct")};
document.getElementById("dx").onclick=closeDrawer;
document.getElementById("drawer").addEventListener("click",function(e){var t=e.target;
 if(t.id==="acctSave"){var v=parseFloat(document.getElementById("acctIn").value);if(v>0)LS.set("acct",String(v));else LS.del("acct");document.getElementById("acctIn").blur();drawPlan()}
 if(t.id==="acctClear"){LS.del("acct");document.getElementById("acctIn").blur();drawPlan()}});
document.getElementById("panels").addEventListener("click",function(e){var t=e.target.closest?e.target.closest(".tile"):null;
 if(!t)return;sel={sym:t.dataset.sym,side:t.dataset.side};openDrawer("plan")});
setInterval(tiltBanner,30000);
window.addEventListener("resize",function(){lastStruct="";render(DATA)});
connect();setInterval(updateAge,1000);
</script></body></html>
""".replace("__BASE_CSS__", BASE_CSS)


# ==========================================================================
# Web application (Starlette + uvicorn)
# ==========================================================================
def is_https(request) -> bool:
    return request.url.scheme == "https"


def base_url(request) -> str:
    cfg = request.app.state.cfg
    return cfg.public_url.rstrip("/") if cfg.public_url else str(request.base_url).rstrip("/")


def client_ip(request) -> str:
    return request.client.host if request.client else "?"


def admin_cookie_value(password: str) -> str:
    return "a." + hmac.new(password.encode(), b"admin-session", hashlib.sha256).hexdigest()


def role_for(request) -> str | None:
    if request.app.state.cfg.open_access:
        return "admin"            # --no-login mode: bound to localhost, nobody else can reach it
    ck = request.cookies.get(COOKIE, "")
    if ck.startswith("a."):
        return "admin" if hmac.compare_digest(ck, admin_cookie_value(request.app.state.admin_password)) else None
    if ck.startswith("u."):
        return "friend" if request.app.state.users.by_token(ck[2:]) else None
    return None


def set_session(resp, value: str, request, strict: bool):
    resp.set_cookie(COOKIE, value, max_age=60 * 86400, httponly=True, path="/",
                    samesite="strict" if strict else "lax", secure=is_https(request))


class SecurityHeaders:
    """Pure-ASGI middleware (does not interfere with the live event stream)."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        async def send2(message):
            if message["type"] == "http.response.start":
                h = MutableHeaders(scope=message)
                h.setdefault("X-Content-Type-Options", "nosniff")
                h.setdefault("Referrer-Policy", "same-origin")
                h.setdefault("X-Robots-Tag", "noindex, nofollow")
                h.setdefault("X-Frame-Options", "DENY")
                h.setdefault("Cache-Control", "no-store")
            await send(message)
        await self.app(scope, receive, send2)


async def read_form(request) -> dict[str, str]:
    if int(request.headers.get("content-length", "0") or 0) > 4096:
        return {}
    body = (await request.body())[:4096].decode("utf-8", "replace")
    return {k: v[0] for k, v in parse_qs(body, keep_blank_values=True).items()}


def same_origin(request) -> bool:
    origin = request.headers.get("origin")
    if not origin:
        return True
    host = request.headers.get("host", "").lower()
    if origin == "null":
        # Browsers send "Origin: null" on form posts when the page's Referrer-Policy is strict
        # (this site used no-referrer, which made every login/signup show "forbidden").
        # Accept it only when the browser itself says the request came from this same site.
        return request.headers.get("sec-fetch-site", "") in ("same-origin", "none")
    return origin.split("://", 1)[-1].rstrip("/").lower() == host


def _rate_ok(store: dict, ip: str, limit: int, window: int) -> bool:
    now = time.time()
    dq = store.setdefault(ip, deque())
    while dq and now - dq[0] > window:
        dq.popleft()
    if len(dq) >= limit:
        return False
    dq.append(now)
    return True


async def h_index(request):
    users: UserStore = request.app.state.users
    key = request.query_params.get("key")
    if key:
        if users.by_token(key):
            users.touch(key)
            resp = RedirectResponse("/", status_code=303)       # drop ?key= from the address bar
            set_session(resp, "u." + key, request, strict=False)
            return resp
        return landing_page("That link is not valid (it may have been revoked). Ask the owner for a new one.")
    if role_for(request):
        return HTMLResponse(DASH_HTML)
    return landing_page()


async def h_events(request):
    if not role_for(request):
        return PlainTextResponse("unauthorized", status_code=401)
    eng: SignalEngine = request.app.state.engine

    async def gen():
        q: asyncio.Queue = asyncio.Queue(maxsize=1)
        eng.clients.add(q)
        try:
            if eng.view:
                yield b"data: " + json.dumps(eng.view, separators=(",", ":")).encode() + b"\n\n"
            while True:
                try:
                    payload = await asyncio.wait_for(q.get(), 15)
                except asyncio.TimeoutError:
                    yield b": ping\n\n"
                    continue
                yield b"data: " + payload.encode() + b"\n\n"
        finally:
            eng.clients.discard(q)
    return StreamingResponse(gen(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


async def h_state(request):
    if not role_for(request):
        return PlainTextResponse("unauthorized", status_code=401)
    return JSONResponse(request.app.state.engine.view or {})


async def h_health(request):
    eng: SignalEngine = request.app.state.engine
    return JSONResponse({"ok": True, "feed": eng.feed_mode, "watching": len(eng.rows),
                         "uptime_s": int(time.time() - eng.started)})


async def h_signup(request):
    if not same_origin(request):
        return PlainTextResponse("forbidden", status_code=403)
    if not _rate_ok(request.app.state.signup_hits, client_ip(request), 5, 3600):
        return landing_page("Too many requests from your network. Please try again later.")
    form = await read_form(request)
    res = request.app.state.users.request(form.get("email", ""))
    ok, text = {"ok": (True, "Request received. The owner will approve you and send your personal link."),
                "exists": (True, "This e-mail has already asked for access. Please wait for the owner's reply."),
                "invalid": (False, "That does not look like a valid e-mail address."),
                "full": (False, "The waiting list is full right now.")}[res]
    return landing_page(text, ok=ok)


LOGIN_FORM = """<h1>Owner login</h1>{msg}<div class="card">
<form method="post" action="/login"><input type="password" name="password" placeholder="Owner password" autofocus required>
<button type="submit">Log in</button></form></div><p><a href="/">Back</a></p>"""


async def h_login_get(request):
    if role_for(request) == "admin":
        return RedirectResponse("/admin", status_code=303)
    return page("Owner login", LOGIN_FORM.format(msg=""))


async def h_login_post(request):
    if not same_origin(request):
        return PlainTextResponse("forbidden", status_code=403)
    if not _rate_ok(request.app.state.login_hits, client_ip(request), 8, 900):
        return page("Owner login", '<div class="msg err">Too many attempts. Wait 15 minutes.</div>', status=429)
    form = await read_form(request)
    pw = form.get("password", "")
    if hmac.compare_digest(pw.encode(), request.app.state.admin_password.encode()):
        resp = RedirectResponse("/admin", status_code=303)
        set_session(resp, admin_cookie_value(request.app.state.admin_password), request, strict=True)
        return resp
    await asyncio.sleep(1.0)
    return page("Owner login", LOGIN_FORM.format(msg='<div class="msg err">Wrong password.</div>'), status=401)


async def h_logout(request):
    resp = RedirectResponse("/", status_code=303)
    resp.delete_cookie(COOKIE, path="/")
    return resp


def admin_view(request, flash: str = "", flash_ok: bool = True) -> HTMLResponse:
    store: UserStore = request.app.state.users
    rows = []
    order = {"pending": 0, "approved": 1, "revoked": 2}
    for u in sorted(store.users, key=lambda x: (order.get(x["status"], 3), x["email"])):
        e = htmllib.escape(u["email"])
        link = f"{base_url(request)}/?key={quote(u['token'])}" if u["status"] == "approved" and u["token"] else ""
        acts = []
        if u["status"] in ("pending", "revoked"):
            acts.append(f'<form method="post" action="/admin/approve"><input type="hidden" name="email" value="{e}"><button>Approve</button></form>')
        if u["status"] == "approved":
            acts.append(f'<form method="post" action="/admin/revoke"><input type="hidden" name="email" value="{e}"><button class="ghost">Revoke</button></form>')
        acts.append(f'<form method="post" action="/admin/delete"><input type="hidden" name="email" value="{e}"><button class="bad">Delete</button></form>')
        link_html = f'<input type="text" readonly value="{htmllib.escape(link)}" onclick="this.select()">' if link else ""
        rows.append(f"<tr><td>{e}<br><small>{u['status']}</small></td><td><small>asked {u['requested']}<br>"
                    f"seen {u['last_seen'] or '-'}</small></td><td>{link_html}</td><td>{' '.join(acts)}</td></tr>")
    flash_html = f'<div class="msg {"ok" if flash_ok else "err"}">{htmllib.escape(flash)}</div>' if flash else ""
    eng: SignalEngine = request.app.state.engine
    body = f"""<h1>Owner admin</h1>{flash_html}
<div class="card"><h2>Status</h2><p>Feed: <b>{eng.feed_mode}</b> &middot; coins watched live: <b>{len(eng.rows)}</b> &middot;
approved friends: <b>{store.approved_count()}/{store.max_users}</b> &middot; <a href="/">Open dashboard</a> &middot;
<a href="/logout">Log out</a></p></div>
<div class="card"><h2>Friends</h2><p>Approve a request, then send that person their private link (it is e-mailed automatically only if SMTP is configured).
Revoking a link signs that person out immediately.</p>
<table><tr><th>E-mail</th><th>When</th><th>Private link</th><th></th></tr>{''.join(rows) or '<tr><td colspan="4"><small>No requests yet.</small></td></tr>'}</table></div>"""
    return page("Admin", body, wide=True)


async def h_admin(request):
    if role_for(request) != "admin":
        return RedirectResponse("/login", status_code=303)
    return admin_view(request)


async def h_admin_action(request):
    if role_for(request) != "admin":
        return RedirectResponse("/login", status_code=303)
    if not same_origin(request):
        return PlainTextResponse("forbidden", status_code=403)
    action = request.path_params["action"]
    email = (await read_form(request)).get("email", "")
    store: UserStore = request.app.state.users
    if action == "approve":
        res = store.approve(email)
        if res == "limit":
            return admin_view(request, f"Friend limit ({store.max_users}) reached. Revoke someone first or raise --max-users.", False)
        if res != "ok":
            return admin_view(request, "Unknown e-mail.", False)
        u = store.find(email)
        link = f"{base_url(request)}/?key={quote(u['token'])}"
        sent = await asyncio.to_thread(send_access_email, u["email"], link)
        return admin_view(request, f"Approved {u['email']}. " + (
            "The link was e-mailed to them." if sent else "Copy their private link from the table and send it to them."))
    if action == "revoke":
        store.revoke(email)
        return admin_view(request, f"Revoked {email}.")
    if action == "delete":
        store.delete(email)
        return admin_view(request, f"Deleted {email}.")
    return PlainTextResponse("not found", status_code=404)


async def h_robots(request):
    return PlainTextResponse("User-agent: *\nDisallow: /\n")


def make_app(cfg: Config, engine: SignalEngine, admin_password: str) -> Starlette:
    @asynccontextmanager
    async def lifespan(app):
        await engine.start()
        try:
            yield
        finally:
            await engine.stop()

    app = Starlette(
        lifespan=lifespan, middleware=[Middleware(SecurityHeaders)],
        routes=[Route("/", h_index), Route("/events", h_events), Route("/api/state", h_state),
                Route("/healthz", h_health), Route("/signup", h_signup, methods=["POST"]),
                Route("/login", h_login_get), Route("/login", h_login_post, methods=["POST"]),
                Route("/logout", h_logout), Route("/admin", h_admin),
                Route("/admin/{action}", h_admin_action, methods=["POST"]),
                Route("/robots.txt", h_robots)])
    app.state.cfg, app.state.engine, app.state.admin_password = cfg, engine, admin_password
    app.state.users = UserStore(cfg.users_path, cfg.max_users)
    app.state.signup_hits, app.state.login_hits = {}, {}
    return app


def main():
    ap = argparse.ArgumentParser(description="Live Binance futures signals website (signals only, no trading).")
    ap.add_argument("--host", default="0.0.0.0")
    ap.add_argument("--port", type=int, default=int(os.environ.get("PORT", "8080")))
    ap.add_argument("--direction", choices=["short", "long", "both"], default="both",
                    help="Which signals to show. LONG is experimental (never validated).")
    ap.add_argument("--pump-threshold-pct", type=float, default=8.0, help="SHORT: rise needed over the lookback window")
    ap.add_argument("--dump-threshold-pct", type=float, default=8.0, help="LONG: fall needed over the lookback window")
    ap.add_argument("--lookback-min", type=int, default=15)
    ap.add_argument("--min-24h-volume", type=float, default=5_000_000.0)
    ap.add_argument("--exclude", default="", help="Comma-separated symbols to ADD to the default exclude list (the 14 majors)")
    ap.add_argument("--include-only", default="", help="Comma-separated symbols to restrict the universe to")
    ap.add_argument("--display-per-side", type=int, default=8)
    ap.add_argument("--no-mtf", action="store_true", help="Disable the 5m/15m/30m higher-timeframe context")
    ap.add_argument("--tp-price-pct", type=float, default=2.0, help="Analysis only: take-profit distance (price %%) used to label outcomes")
    ap.add_argument("--sl-price-pct", type=float, default=3.0, help="Analysis only: stop-loss distance (price %%) used to label outcomes")
    ap.add_argument("--data-dir", default=os.environ.get("DATA_DIR", ""),
                    help="Folder for all files written (default: next to this script; env DATA_DIR)")
    ap.add_argument("--snapshot-interval-sec", type=float, default=10.0)
    ap.add_argument("--log-min-closeness", type=float, default=70.0)
    ap.add_argument("--excel", choices=["off", "auto", "xlwings", "file"], default="off",
                    help="Optional local Excel mirror (own PC only). auto = live via xlwings if installed, else file.")
    ap.add_argument("--no-login", action="store_true",
                    help="No password: open the dashboard straight away. Forces localhost-only (127.0.0.1) so only this PC can see it")
    ap.add_argument("--max-users", type=int, default=10, help="Max approved friends")
    ap.add_argument("--trust-proxy", action="store_true", help="Trust X-Forwarded-* headers (use behind Caddy/nginx)")
    ap.add_argument("--public-url", default=os.environ.get("PUBLIC_URL", ""), help="e.g. https://signals.example.com (used in e-mailed links)")
    args = ap.parse_args()

    # Double-click / "python signals_bot.py" with no options = personal mode on this PC:
    # no password, reachable only from this computer, records saved in the Records folder.
    local_mode = args.no_login or (len(sys.argv) == 1 and not os.environ.get("PLATFORM_ADMIN_PASSWORD")
                                   and not os.environ.get("PORT") and not os.environ.get("DATA_DIR"))
    args.no_login = local_mode
    data_dir = os.path.abspath(args.data_dir) if args.data_dir else os.path.join(SCRIPT_DIR, "Records")
    os.makedirs(data_dir, exist_ok=True)

    def p(name: str) -> str:
        return os.path.join(data_dir, name)

    cfg = Config(
        host="127.0.0.1" if args.no_login else args.host, port=args.port, direction=args.direction,
        open_access=args.no_login,
        pump_threshold_pct=args.pump_threshold_pct, dump_threshold_pct=args.dump_threshold_pct,
        lookback_min=args.lookback_min, min_24h_quote_volume=args.min_24h_volume,
        exclude=tuple(set(MAJORS) | {s.strip().upper() for s in args.exclude.split(",") if s.strip()}),
        include_only=tuple(s.strip().upper() for s in args.include_only.split(",") if s.strip()),
        display_per_side=args.display_per_side, mtf_enabled=not args.no_mtf,
        tp_price_pct=args.tp_price_pct, sl_price_pct=args.sl_price_pct,
        log_min_closeness=args.log_min_closeness, snapshot_interval_sec=args.snapshot_interval_sec,
        signals_log_path=p("signals_log.csv"), pending_state_path=p("signals_pending.json"),
        events_log_path=p("bot_events.csv"), snapshot_path=p("market_snapshots.csv"),
        excel_mode=args.excel, excel_path=p("signals_dashboard.xlsx"), history_xlsx_path=p("signals_data.xlsx"), journal_path=p("signal_journal.csv"),
        users_path=p("platform_users.json"), max_users=args.max_users,
        trust_proxy=args.trust_proxy, public_url=args.public_url)

    admin_password = os.environ.get("PLATFORM_ADMIN_PASSWORD", "")
    generated = not admin_password
    if generated:
        admin_password = secrets.token_urlsafe(9)
    if cfg.open_access:
        url = f"http://localhost:{cfg.port}"
        print("=" * 66)
        print("  SIGNALS BOT  -  signals only (no trading, no API keys, no login)")
        print("=" * 66)
        print(f"  Dashboard : {url}   (opens in your browser automatically)")
        print(f"  Records   : {data_dir}")
        print("              signals_data.xlsx  <- open this in Excel (sheet 'Signal journal')")
        print("              signal_journal.csv <- same list, one line per signal")
        print("  Stop      : press Ctrl+C in this window (records are kept)")
        print("  The bot only records while this window is open.")
        print("=" * 66)
        print("  Starting... a status line prints every 30 seconds; signals print the moment they fire.\n")
        import threading, webbrowser
        threading.Timer(4.0, lambda: webbrowser.open(url)).start()
    else:
        print("=" * 74)
        print(" SIGNALS PLATFORM - signals only: no API keys, no orders, no trading.")
        print(f" Data source: REAL Binance USDT-M Futures (public data, no keys)   Direction: {cfg.direction}   Data folder: {data_dir}")
        if generated:
            print(f" OWNER PASSWORD (generated this run): {admin_password}")
            print(" Set the environment variable PLATFORM_ADMIN_PASSWORD to choose your own and keep it stable.")
        print(f" Owner login: http://localhost:{cfg.port}/login   (friends request access on the home page)")
        print("=" * 74)
    engine = SignalEngine(cfg)
    app = make_app(cfg, engine, admin_password)
    try:
        uvicorn.run(app, host=cfg.host, port=cfg.port, log_level="warning",
                    proxy_headers=cfg.trust_proxy, forwarded_allow_ips="*" if cfg.trust_proxy else "127.0.0.1",
                    timeout_graceful_shutdown=3)
    except KeyboardInterrupt:
        print("\n[stop] interrupted by user")


class _Tee:
    """Copy everything printed in the window into Records/console_log.txt, so a problem can be
    diagnosed afterwards even if the window was closed."""

    def __init__(self, stream, path):
        self.stream, self.f = stream, open(path, "a", encoding="utf-8", buffering=1)

    def write(self, t):
        try:
            self.stream.write(t)
        except Exception:
            pass
        try:
            self.f.write(t)
        except Exception:
            pass
        return len(t)

    def flush(self):
        try:
            self.stream.flush()
            self.f.flush()
        except Exception:
            pass

    def __getattr__(self, name):
        return getattr(self.stream, name)


if __name__ == "__main__":
    import traceback
    try:
        _recs = os.path.join(SCRIPT_DIR, "Records")
        if len(sys.argv) == 1:
            os.makedirs(_recs, exist_ok=True)
            _log = os.path.join(_recs, "console_log.txt")
            sys.stdout = _Tee(sys.stdout, _log)
            sys.stderr = _Tee(sys.stderr, _log)
            print(f"\n----- started {datetime.now().strftime('%Y-%m-%d %H:%M:%S')} -----")
    except Exception:
        pass
    try:
        main()
    except KeyboardInterrupt:
        print("\nStopped. Your records are saved in the Records folder.")
    except SystemExit:
        raise
    except BaseException:
        print("\n*** The bot stopped because of an error (details below). Nothing is lost. ***")
        traceback.print_exc()
        if len(sys.argv) == 1 and sys.stdin and sys.stdin.isatty():
            input("\nPress Enter to close this window...")
