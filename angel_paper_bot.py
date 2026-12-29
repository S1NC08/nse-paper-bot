"""
Angel One SmartAPI Dual-Strategy Intraday Paper-Trading Bot
Strategies:
1. ORB            (15-min Opening Range Breakout — Momentum)
2. VWAP_REVERSION (Intraday Overextension Fade back to Live VWAP — Mean Reversion)

Strictly PAPER TRADING ONLY — zero live order placement calls.
Single SmartAPI login + single Mode 2 WebSocket feeding two isolated paper books.
"""

from __future__ import annotations

import csv
from dataclasses import dataclass
from datetime import datetime, time as dtime, timedelta, timezone
import json
import math
import os
import queue
import signal
import statistics
import sys
import tempfile
import threading
import time
from typing import Any, Dict, List, Optional, Tuple
import urllib.error
import urllib.request

import pandas as pd
import pyotp
from SmartApi import SmartConnect
from SmartApi.smartWebSocketV2 import SmartWebSocketV2
import yfinance as yf

# =============================================================================
# STRATEGY & EXECUTION CONFIGURATION
# =============================================================================
CONFIG: Dict[str, Any] = {
    # --- Capital, Compounding & Position Sizing (Per Strategy) ---
    "INITIAL_CAPITAL": 100_000.0,
    "RISK_PER_TRADE_PCT": 0.01,            # 1.0% of current strategy balance risked per trade
    "MAX_NOTIONAL_PCT_PER_STOCK": 0.33,    # Max 33% of current balance per slot (~₹33k at ₹1L)
    "MAX_TOTAL_NOTIONAL_PCT": 0.99,        # 3 equal 33% slots (avoids starving Slot #3 into stubs)
    "MIN_NOTIONAL_PER_TRADE": 18_000.0,    # Skip small leftover slots where flat brokerage hurts
    "USE_MIS_LEVERAGE": False,             # Set True to enable intraday MIS margin multiplier
    "MIS_LEVERAGE_MULTIPLIER": 5.0,
    "MAX_OPEN_POSITIONS": 3,               # 3 concurrent slots per strategy
    "MAX_POSITIONS_PER_SECTOR": 1,         # Max 1 open trade per sector per strategy

    # --- Per-Strategy Trade Limits ---
    "ORB_MAX_TRADES_PER_SYMBOL": 1,
    "REV_MAX_TRADES_PER_SYMBOL": 2,        # Allow up to 2 fades per stock/day for mean reversion
    "REV_SYMBOL_COOLDOWN_SEC": 900,        # 15-min cooldown before re-entering same stock in REV

    # --- Watchlist (23 Liquid Large-Cap & F&O Midcap NSE Equities) ---
    "WATCHLIST_SYMBOLS": [
        # Original 15 Large / High-Beta Names
        "TMPV",
        "ADANIENT",
        "TRENT",
        "BAJFINANCE",
        "SBIN",
        "DLF",
        "M&M",
        "INDIGO",
        "JSWSTEEL",
        "ETERNAL",      # Automatically falls back to ZOMATO on SmartAPI if needed
        "AXISBANK",
        "TATASTEEL",
        "HINDALCO",
        "BEL",
        "TMCV",
        # 8 Liquid F&O Midcaps across distinct sectors
        "BHEL",
        "DIXON",
        "VOLTAS",
        "POLYCAB",
        "PERSISTENT",
        "INDHOTEL",
        "ASHOKLEY",
        "FEDERALBNK",
    ],
    "SYMBOL_ALIASES": {
        "ETERNAL": ["ETERNAL", "ZOMATO"],
    },
    "SECTOR_MAP": {
        "TMPV": "AUTO",
        "TMCV": "AUTO",
        "M&M": "AUTO",
        "ASHOKLEY": "AUTO",
        "SBIN": "BANKING",
        "AXISBANK": "BANKING",
        "FEDERALBNK": "BANKING",
        "BAJFINANCE": "NBFC",
        "JSWSTEEL": "METALS",
        "TATASTEEL": "METALS",
        "HINDALCO": "METALS",
        "ADANIENT": "CONGLOMERATE",
        "TRENT": "RETAIL",
        "DLF": "REALTY",
        "INDIGO": "AVIATION",
        "ETERNAL": "NEW_AGE",
        "ZOMATO": "NEW_AGE",
        "BEL": "DEFENCE",
        "BHEL": "CAPITAL_GOODS",
        "DIXON": "CONSUMER_TECH",
        "VOLTAS": "CONSUMER_DURABLES",
        "POLYCAB": "ELECTRICALS",
        "PERSISTENT": "IT",
        "INDHOTEL": "HOSPITALITY",
    },
    "ENABLE_IN_PLAY_RANKING": True,
    "TOP_N_IN_PLAY": 10,                   # ORB focuses on top 10 ranked stocks; REV scans all 23
    "RVOL_LOOKBACK_DAYS": 5,               # Prior trading days for 09:15-09:30 median volume
    "RVOL_CACHE_TTL_DAYS": 1,              # Refresh median RVOL baselines once per trading day

    # --- Session Timings & Market Holidays (IST) ---
    "NSE_HOLIDAYS": {
        "2026-12-25",  # Christmas
        "2027-01-26",  # Republic Day
    },
    "MARKET_OPEN_TIME": dtime(9, 15),
    "ORB_END_TIME": dtime(9, 30),
    "ORB_BACKFILL_DELAY_SEC": 5,           # Wait until 09:30:05 before locking ORB
    "ORB_ENTRY_CUTOFF_TIME": dtime(13, 0), # Block new ORB entries after 13:00 IST
    "REV_START_TIME": dtime(9, 35),        # Let VWAP & RSI(14) stabilize before fading
    "REV_ENTRY_CUTOFF_TIME": dtime(14, 15),# Block new REV entries after 14:15 IST
    "SQUARE_OFF_TIME": dtime(15, 0),       # 15:00 IST keeps 09:13 -> 15:00 inside GitHub's 360-min cap

    # --- Cross-Strategy Execution Guard ---
    "PREVENT_CROSS_STRATEGY_CONFLICT": True,  # Prevents opposing positions like BHEL short + long

    # --- Strategy A: ORB Confirmation & Exit Rules ---
    "ORB_MIN_RANGE_PCT": 0.0035,           # Skip dead chop (< 0.35% 15-min range)
    "ORB_MAX_RANGE_PCT": 0.0180,           # Skip exhausted moves (> 1.80% 15-min range)
    "ORB_MIN_RVOL": 1.0,                   # Require >= 1.0x opening volume for ORB entries
    "BREAKOUT_BUFFER_PCT": 0.0010,         # 0.10% buffer beyond ORB High/Low
    "REQUIRE_VWAP_ALIGNMENT": True,        # Price > VWAP for longs, Price < VWAP for shorts
    "REQUIRE_CANDLE_CLOSE": True,          # Confirm breakout on closed synthetic candle
    "CONFIRMATION_CANDLE_MINUTES": 1,      # 1-min synthetic candle confirmation
    "TIGHT_ORB_FULL_SL_THRESHOLD_PCT": 0.0080,
    "SL_MIN_PCT": 0.0050,                  # Clamp initial ORB SL distance >= 0.50%
    "SL_MAX_PCT": 0.0120,                  # Clamp initial ORB SL distance <= 1.20%
    "BREAKEVEN_TRIGGER_R": 1.0,            # Move ORB SL to breakeven (+ buffer) at +1.0R
    "BREAKEVEN_SLIPPAGE_MULTIPLIER": 1.5,  # Cushion breakeven SL for tick-gap + exit slippage
    "TRAIL_TRIGGER_R": 1.5,                # Start dynamic trailing stop above +1.5R
    "TRAIL_PCT": 0.0065,                   # Trail 0.65% behind running high/low
    "TRAIL_EXIT_ON_VWAP_CROSS": True,      # While trailing, exit on confirmed candle cross of VWAP

    # --- Strategy B: VWAP Mean Reversion Rules (Tuned to clear MIS friction) ---
    "REV_RSI_PERIOD": 14,                  # 1-minute Wilder RSI period
    "REV_MIN_VWAP_DIST_PCT": 0.0110,       # Require >= 1.10% stretch away from live VWAP
    "REV_RSI_OVERBOUGHT": 72.0,            # Short fade requires RSI >= 72
    "REV_RSI_OVERSOLD": 28.0,              # Long fade requires RSI <= 28
    "REV_NIFTY_MAX_TREND_PCT": 0.0075,     # Skip counter-trend fades if Nifty > 0.75% from VWAP/TWAP
    "REV_SL_EXTREME_BUFFER_PCT": 0.0010,   # Place SL 0.10% beyond reversal candle extreme
    "REV_SL_MIN_PCT": 0.0075,              # Clamp REV SL >= 0.75% (~₹250+ 1R on ₹33k slot)
    "REV_SL_MAX_PCT": 0.0120,              # Clamp REV SL <= 1.20%
    "REV_MIN_REWARD_TO_FRICTION": 2.5,     # Skip fades where VWAP target profit < 2.5x friction
    "REV_BE_PROGRESS_PCT": 0.60,           # Move SL to breakeven once 60% back toward VWAP

    # --- Nifty 50 Index Regime Filter ---
    "USE_NIFTY_REGIME_FILTER": True,
    "NIFTY_TOKEN": "99926000",
    "NIFTY_STRICT_ORB": False,

    # --- Daily Circuit Breaker (Independent Per Strategy) ---
    "DAILY_MAX_DRAWDOWN_PCT": 0.025,       # -2.5% of strategy starting-day balance
    "MAX_CONSECUTIVE_LOSSES": 3,           # Halt new entries after 3 consecutive stop-outs
    "CIRCUIT_BREAKER_HARD_SQUARE_OFF": True,

    # --- Realistic NSE Intraday Costs & Slippage (Angel One) ---
    "SLIPPAGE_PCT": 0.0005,                # 0.05% per side on market fills
    "BROKERAGE_PER_ORDER": 20.0,           # Cap ₹20 per executed order (or 0.1%, min ₹5)
    "BROKERAGE_PCT": 0.001,                # 0.1% per executed order
    "BROKERAGE_MIN_PER_ORDER": 5.0,        # ₹5 minimum brokerage per order
    "STT_SELL_PCT": 0.00025,               # 0.025% on sell-side turnover
    "NSE_TXN_CHARGE_PCT": 0.0000307,       # 0.00307% on total turnover (NSE cash equity + IPFT)
    "SEBI_FEE_PCT": 0.000001,              # ₹10 per crore (0.0001%) on total turnover
    "STAMP_DUTY_BUY_PCT": 0.00003,         # 0.003% on buy-side turnover
    "GST_PCT": 0.18,                       # 18% GST on brokerage + exchange txn + SEBI fees

    # --- Persistence, Reports & Notifications ---
    "STATE_FILE": "paper_state.json",
    "MASTER_LEDGER_CSV": "master_ledger.csv",
    "TRADE_REPORT_CSV": "angel_intraday_report.csv",
    "SKIPPED_SIGNALS_CSV": "skipped_signals.csv",
    "DISCORD_NOTIFY_ON_EXIT": True,        # Ping Discord on every closed trade (not entries)
    "DISCORD_NOTIFY_ON_EOD": True,         # Send EOD head-to-head summary embed
    "DISCORD_NOTIFY_ON_CIRCUIT_BREAKER": True,

    # --- Operational Settings ---
    "SCRIP_MASTER_URL": "https://margincalculator.angelbroking.com/OpenAPI_File/files/OpenAPIScripMaster.json",
    "HIST_API_SLEEP_SEC": 2.5,             # Last-resort spacing for SmartAPI getCandleData
    "HIST_API_MAX_CONSECUTIVE_403": 2,     # Abort SmartAPI historical loop after N rate-limit hits
    "WS_ORB_MIN_TICKS": 5,                 # Min pre-09:30 live ticks required to skip backfill
    "WS_RECONNECT_BASE_DELAY_SEC": 3,
    "WS_RECONNECT_MAX_DELAY_SEC": 30,
    "WATCHDOG_POLL_SEC": 2,
    "SKIP_LOG_COOLDOWN_SEC": 300,
}

IST = timezone(timedelta(hours=5, minutes=30))
STRATEGIES = ("ORB", "VWAP_REVERSION")
RVOL_CACHE_METHOD = "median"

TRADE_CSV_FIELDS = [
    "session_date",
    "strategy",
    "entry_time",
    "exit_time",
    "symbol",
    "sector",
    "side",
    "qty",
    "raw_entry",
    "entry_fill",
    "raw_exit",
    "exit_fill",
    "initial_sl",
    "final_sl",
    "r_multiple",
    "raw_gross_pnl",
    "slippage_cost",
    "brokerage",
    "stt",
    "exchange_sebi_gst",
    "stamp_duty",
    "total_charges",
    "net_pnl",
    "reason",
]

SKIPPED_CSV_FIELDS = [
    "timestamp",
    "strategy",
    "symbol",
    "side",
    "ltp",
    "vwap",
    "orb_high",
    "orb_low",
    "orb_range_pct",
    "nifty_ltp",
    "filter_reason",
    "details",
]


def now_ist() -> datetime:
    return datetime.now(IST)


def log(msg: str) -> None:
    print(f"[{now_ist().strftime('%H:%M:%S IST')}] {msg}", flush=True)


def init_yfinance_cache() -> None:
    """Use an isolated timezone cache directory to prevent SQLite lock contention."""
    try:
        cache_dir = os.path.join(tempfile.gettempdir(), f"yf_tz_cache_{os.getpid()}")
        os.makedirs(cache_dir, exist_ok=True)
        if hasattr(yf, "set_tz_cache_location"):
            yf.set_tz_cache_location(cache_dir)
    except Exception:
        pass


# =============================================================================
# DISCORD WEBHOOK NOTIFIER (FIFO-ORDERED, ZERO EXTRA DEPENDENCIES)
# =============================================================================
class DiscordNotifier:
    """Sequential FIFO webhook dispatcher so simultaneous exits always post in order."""

    def __init__(self, webhook_url: str) -> None:
        self.webhook_url = webhook_url.strip()
        self._queue: "queue.Queue[Dict[str, Any]]" = queue.Queue()
        self._worker: Optional[threading.Thread] = None
        if self.enabled:
            self._worker = threading.Thread(
                target=self._worker_loop,
                name="DiscordWebhookWorker",
                daemon=True,
            )
            self._worker.start()

    @property
    def enabled(self) -> bool:
        return bool(self.webhook_url)

    def _post(self, payload: Dict[str, Any]) -> None:
        if not self.enabled:
            return
        data = json.dumps(payload).encode("utf-8")
        for attempt in range(2):
            try:
                req = urllib.request.Request(
                    self.webhook_url,
                    data=data,
                    headers={
                        "Content-Type": "application/json",
                        "User-Agent": "AngelPaperBot/2.5",
                    },
                    method="POST",
                )
                with urllib.request.urlopen(req, timeout=8) as resp:
                    resp.read()
                return
            except urllib.error.HTTPError as exc:
                if exc.code == 429 and attempt == 0:
                    retry_after = 1.0
                    try:
                        body = json.loads(exc.read().decode("utf-8"))
                        retry_after = float(body.get("retry_after", 1.0))
                    except Exception:
                        pass
                    time.sleep(min(max(retry_after, 0.25), 5.0))
                    continue
                log(f"Discord webhook HTTP warning ({exc.code}): {exc.reason}")
                return
            except Exception as exc:
                log(f"Discord webhook warning: {exc}")
                return

    def _worker_loop(self) -> None:
        while True:
            payload = self._queue.get()
            try:
                self._post(payload)
                time.sleep(0.25)  # Preserve display order & avoid webhook burst limits
            finally:
                self._queue.task_done()

    def send_async(self, payload: Dict[str, Any]) -> None:
        if not self.enabled:
            return
        self._queue.put(payload)

    def flush(self, timeout: float = 15.0) -> None:
        """Wait for all queued embeds (e.g., 15:00 exits) to finish in FIFO order."""
        if not self.enabled:
            return
        deadline = time.monotonic() + timeout
        while self._queue.unfinished_tasks > 0 and time.monotonic() < deadline:
            time.sleep(0.05)

    def send_sync(self, payload: Dict[str, Any]) -> None:
        if not self.enabled:
            return
        self.flush(timeout=15.0)
        self._post(payload)

    def notify_trade_exit(self, rec: Dict[str, Any], running_balance: float) -> None:
        if not self.enabled or not CONFIG["DISCORD_NOTIFY_ON_EXIT"]:
            return
        net = rec["net_pnl"]
        color = 0x2ECC71 if net > 0 else (0xE74C3C if net < 0 else 0x95A5A6)
        sign_emoji = "🟢" if net > 0 else ("🔴" if net < 0 else "⚪")
        embed = {
            "title": f"{sign_emoji} [{rec['strategy']}] EXIT {rec['side']} — {rec['symbol']}",
            "color": color,
            "fields": [
                {"name": "Net P&L", "value": f"**₹{net:+,.2f}** ({rec['r_multiple']:+.2f}R)", "inline": True},
                {"name": "Reason", "value": rec["reason"], "inline": True},
                {"name": "Qty / Sector", "value": f"{rec['qty']} ({rec['sector']})", "inline": True},
                {"name": "Entry -> Exit Fill", "value": f"₹{rec['entry_fill']:.2f} → ₹{rec['exit_fill']:.2f}", "inline": True},
                {"name": "Friction (Chg + Slip)", "value": f"₹{rec['total_charges']:.2f} + ₹{rec['slippage_cost']:.2f}", "inline": True},
                {"name": f"{rec['strategy']} Balance", "value": f"₹{running_balance:,.2f}", "inline": True},
            ],
            "footer": {"text": f"Closed at {rec['exit_time']} IST"},
        }
        self.send_async({"embeds": [embed]})

    def notify_circuit_breaker(self, strategy: str, reason: str, hard_sq: bool) -> None:
        if not self.enabled or not CONFIG["DISCORD_NOTIFY_ON_CIRCUIT_BREAKER"]:
            return
        action = "Open positions squared off & new entries halted." if hard_sq else "New entries halted for today."
        embed = {
            "title": f"⚠️ [{strategy}] CIRCUIT BREAKER TRIGGERED",
            "description": f"{reason}\n**Action:** {action}",
            "color": 0xF39C12,
            "footer": {"text": now_ist().strftime("%Y-%m-%d %H:%M:%S IST")},
        }
        self.send_async({"embeds": [embed]})

    def notify_eod_summary(
        self,
        session_date: str,
        summaries: Dict[str, Dict[str, Any]],
        state: Dict[str, Any],
    ) -> None:
        if not self.enabled or not CONFIG["DISCORD_NOTIFY_ON_EOD"]:
            return
        orb = summaries["ORB"]
        rev = summaries["VWAP_REVERSION"]
        orb_st = state["strategies"]["ORB"]
        rev_st = state["strategies"]["VWAP_REVERSION"]

        combined_today = orb["net_pnl"] + rev["net_pnl"]
        color = 0x2ECC71 if combined_today >= 0 else 0xE74C3C

        def fmt_strat(s: Dict[str, Any], st: Dict[str, Any]) -> str:
            cum_roi = ((st["current_balance"] / st["starting_capital"]) - 1.0) * 100.0
            return (
                f"Today: **₹{s['net_pnl']:+,.2f}** ({s['roi_pct']:+.2f}%)\n"
                f"Trades: {s['total']} ({s['wins']}W / {s['losses']}L | WR {s['win_rate']:.1f}%)\n"
                f"Raw Gross: ₹{s['raw_gross']:+,.2f} | Friction: ₹{s['friction']:,.2f}\n"
                f"PF: {s['pf_str']} | Max DD: {s['dd_pct']:.2f}%\n"
                f"**Balance (Day {st['sessions_completed']}): ₹{st['current_balance']:,.2f} ({cum_roi:+.2f}%)**"
            )

        leader = "TIE"
        if orb_st["current_balance"] > rev_st["current_balance"]:
            diff = orb_st["current_balance"] - rev_st["current_balance"]
            leader = f"ORB ahead by ₹{diff:,.2f}"
        elif rev_st["current_balance"] > orb_st["current_balance"]:
            diff = rev_st["current_balance"] - orb_st["current_balance"]
            leader = f"VWAP_REVERSION ahead by ₹{diff:,.2f}"

        sq_lbl = CONFIG["SQUARE_OFF_TIME"].strftime("%H:%M")
        embed = {
            "title": f"📊 EOD Paper Trading Scoreboard — {session_date}",
            "description": f"**20-Day A/B Standings:** {leader}",
            "color": color,
            "fields": [
                {"name": "🚀 ORB (Momentum)", "value": fmt_strat(orb, orb_st), "inline": False},
                {"name": "🧲 VWAP_REVERSION (Mean Reversion)", "value": fmt_strat(rev, rev_st), "inline": False},
            ],
            "footer": {"text": f"Angel One SmartAPI Paper Bot • {sq_lbl} IST Square-Off"},
        }
        self.send_sync({"embeds": [embed]})


# =============================================================================
# PERSISTENT 20-DAY STATE MANAGER (paper_state.json)
# =============================================================================
def default_state() -> Dict[str, Any]:
    init_cap = float(CONFIG["INITIAL_CAPITAL"])
    return {
        "last_session_date": "",
        "rvol_cache": {
            "updated_date": "",
            "method": "",
            "baselines": {},
        },
        "orb_cache": {
            "date": "",
            "nifty": {},
            "stocks": {},
        },
        "strategies": {
            strat: {
                "starting_capital": init_cap,
                "current_balance": init_cap,
                "sessions_completed": 0,
                "cumulative_trades": 0,
                "cumulative_wins": 0,
                "cumulative_losses": 0,
                "cumulative_net_pnl": 0.0,
                "cumulative_charges": 0.0,
                "cumulative_slippage": 0.0,
            }
            for strat in STRATEGIES
        },
    }


def load_paper_state(path: str) -> Dict[str, Any]:
    base = default_state()
    if not os.path.exists(path):
        return base
    try:
        with open(path, "r", encoding="utf-8") as fh:
            loaded = json.load(fh)
        if not isinstance(loaded, dict):
            return base
        base["last_session_date"] = str(loaded.get("last_session_date", ""))
        if isinstance(loaded.get("rvol_cache"), dict):
            base["rvol_cache"]["updated_date"] = str(loaded["rvol_cache"].get("updated_date", ""))
            base["rvol_cache"]["method"] = str(loaded["rvol_cache"].get("method", ""))
            if isinstance(loaded["rvol_cache"].get("baselines"), dict):
                base["rvol_cache"]["baselines"] = loaded["rvol_cache"]["baselines"]
        if isinstance(loaded.get("orb_cache"), dict):
            base["orb_cache"]["date"] = str(loaded["orb_cache"].get("date", ""))
            if isinstance(loaded["orb_cache"].get("nifty"), dict):
                base["orb_cache"]["nifty"] = loaded["orb_cache"]["nifty"]
            if isinstance(loaded["orb_cache"].get("stocks"), dict):
                base["orb_cache"]["stocks"] = loaded["orb_cache"]["stocks"]
        loaded_strats = loaded.get("strategies", {})
        for strat in STRATEGIES:
            if strat in loaded_strats and isinstance(loaded_strats[strat], dict):
                base["strategies"][strat].update(loaded_strats[strat])
        return base
    except Exception as exc:
        log(f"WARNING: Could not read {path} ({exc}); starting with fresh state.")
        return base


def save_paper_state(path: str, state: Dict[str, Any]) -> None:
    tmp_path = f"{path}.tmp"
    with open(tmp_path, "w", encoding="utf-8") as fh:
        json.dump(state, fh, indent=2)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp_path, path)


# =============================================================================
# REALISTIC NSE INTRADAY COST & SLIPPAGE ENGINE
# =============================================================================
def apply_slippage(raw_price: float, action: str) -> float:
    slip = CONFIG["SLIPPAGE_PCT"]
    if action == "BUY":
        return round(raw_price * (1.0 + slip), 2)
    return round(raw_price * (1.0 - slip), 2)


def _order_brokerage(order_value: float) -> float:
    cap = float(CONFIG["BROKERAGE_PER_ORDER"])
    pct_fee = order_value * float(CONFIG["BROKERAGE_PCT"])
    floor = float(CONFIG["BROKERAGE_MIN_PER_ORDER"])
    return min(cap, max(floor, pct_fee))


def calculate_intraday_charges(
    side: str,
    entry_fill: float,
    exit_fill: float,
    qty: int,
) -> Dict[str, float]:
    if side == "LONG":
        buy_val = entry_fill * qty
        sell_val = exit_fill * qty
    else:
        sell_val = entry_fill * qty
        buy_val = exit_fill * qty

    turnover = buy_val + sell_val
    brokerage = _order_brokerage(buy_val) + _order_brokerage(sell_val)
    stt = sell_val * CONFIG["STT_SELL_PCT"]
    nse_txn = turnover * CONFIG["NSE_TXN_CHARGE_PCT"]
    sebi_fee = turnover * CONFIG["SEBI_FEE_PCT"]
    stamp_duty = buy_val * CONFIG["STAMP_DUTY_BUY_PCT"]
    gst = (brokerage + nse_txn + sebi_fee) * CONFIG["GST_PCT"]
    total_charges = brokerage + stt + nse_txn + sebi_fee + stamp_duty + gst

    return {
        "brokerage": round(brokerage, 2),
        "stt": round(stt, 2),
        "exchange_sebi_gst": round(nse_txn + sebi_fee + gst, 2),
        "stamp_duty": round(stamp_duty, 2),
        "total_charges": round(total_charges, 2),
    }


# =============================================================================
# TECHNICAL INDICATORS & DATA STRUCTURES
# =============================================================================
class WilderRSI:
    """Streaming 1-minute Wilder RSI(14) tracker updated on each closed candle."""

    def __init__(self, period: int = 14) -> None:
        self.period = period
        self.prev_close: Optional[float] = None
        self.gains: List[float] = []
        self.losses: List[float] = []
        self.avg_gain: Optional[float] = None
        self.avg_loss: Optional[float] = None
        self.value: Optional[float] = None

    def update(self, close: float) -> Optional[float]:
        if self.prev_close is None:
            self.prev_close = close
            return None

        delta = close - self.prev_close
        self.prev_close = close
        gain = max(delta, 0.0)
        loss = max(-delta, 0.0)

        if self.avg_gain is None or self.avg_loss is None:
            self.gains.append(gain)
            self.losses.append(loss)
            if len(self.gains) < self.period:
                return None
            self.avg_gain = sum(self.gains) / self.period
            self.avg_loss = sum(self.losses) / self.period
        else:
            self.avg_gain = ((self.avg_gain * (self.period - 1)) + gain) / self.period
            self.avg_loss = ((self.avg_loss * (self.period - 1)) + loss) / self.period

        if self.avg_loss == 0.0:
            self.value = 100.0 if self.avg_gain > 0.0 else 50.0
        else:
            rs = self.avg_gain / self.avg_loss
            self.value = 100.0 - (100.0 / (1.0 + rs))
        return self.value


@dataclass
class ORBState:
    symbol: str
    open_price: float = 0.0
    high: float = -1.0
    low: float = float("inf")
    close_price: float = 0.0
    orb_volume: int = 0
    avg_hist_orb_volume: float = 0.0
    rvol: float = 1.0
    range_pct: float = 0.0
    in_play_score: float = 0.0
    eligible: bool = True
    ineligible_reason: str = ""
    locked: bool = False
    tick_count: int = 0
    first_tick_time: Optional[dtime] = None


@dataclass
class SyntheticCandle:
    bucket: Tuple[int, int]
    open: float
    high: float
    low: float
    close: float
    vwap: float
    volume: int
    close_time: datetime


@dataclass
class Position:
    strategy: str
    token: str
    symbol: str
    sector: str
    side: str               # "LONG" or "SHORT"
    qty: int
    raw_entry: float
    entry_fill: float
    initial_sl: float
    sl: float
    initial_risk: float     # 1R per share
    best_price: float       # Running favorable extreme since entry
    entry_time: str
    entry_vwap: float = 0.0
    stage: str = "INITIAL"  # "INITIAL" -> "BREAKEVEN" -> "TRAILING"


# =============================================================================
# ANGEL ONE SESSION & SCRIP MASTER TOKEN RESOLVER
# =============================================================================
class AngelSessionManager:
    def __init__(self, api_key: str, client_id: str, mpin: str, totp_secret: str) -> None:
        self.api_key = api_key
        self.client_id = client_id
        self.mpin = mpin
        self.totp_secret = totp_secret
        self.smart_api = SmartConnect(api_key)
        self.auth_token: str = ""
        self.feed_token: str = ""
        self.login()

    def login(self) -> None:
        totp = pyotp.TOTP(self.totp_secret).now()
        session = self.smart_api.generateSession(self.client_id, self.mpin, totp)
        if not session or not session.get("status"):
            raise RuntimeError(f"Angel One login failed: {session}")
        self.auth_token = session["data"]["jwtToken"]
        self.feed_token = self.smart_api.getfeedToken()
        log("Logged into Angel One SmartAPI successfully.")


def resolve_watchlist_tokens(
    smart_api: SmartConnect,
    symbols: List[str],
    aliases: Dict[str, List[str]],
) -> Dict[str, str]:
    master_lookup: Dict[str, str] = {}
    try:
        req = urllib.request.Request(
            CONFIG["SCRIP_MASTER_URL"],
            headers={"User-Agent": "Mozilla/5.0"},
        )
        with urllib.request.urlopen(req, timeout=25) as resp:
            scrips = json.loads(resp.read().decode("utf-8"))
        for item in scrips:
            if item.get("exch_seg") == "NSE":
                tsym = str(item.get("symbol", "")).upper()
                if tsym.endswith("-EQ"):
                    master_lookup[tsym] = str(item["token"])
        log(f"Loaded {len(master_lookup)} NSE-EQ tokens from Angel One Scrip Master.")
    except Exception as exc:
        log(f"Scrip Master fetch warning ({exc}); falling back to searchScrip API.")

    resolved: Dict[str, str] = {}
    for sym in symbols:
        candidates = aliases.get(sym, [sym])
        found_token: Optional[str] = None
        matched_name = sym

        for cand in candidates:
            key = f"{cand.upper()}-EQ"
            if key in master_lookup:
                found_token = master_lookup[key]
                matched_name = cand.upper()
                break

        if not found_token:
            for cand in candidates:
                try:
                    res = smart_api.searchScrip("NSE", f"{cand}-EQ")
                    for row in (res or {}).get("data") or []:
                        if str(row.get("tradingsymbol", "")).upper() == f"{cand.upper()}-EQ":
                            found_token = str(row["symboltoken"])
                            matched_name = cand.upper()
                            break
                    time.sleep(CONFIG["HIST_API_SLEEP_SEC"])
                except Exception as exc:
                    log(f"searchScrip error for {cand}: {exc}")
                if found_token:
                    break

        if found_token:
            resolved[found_token] = matched_name
        else:
            log(f"WARNING: Could not resolve NSE-EQ token for {sym}; skipping.")

    if not resolved:
        raise RuntimeError("No watchlist symbols could be resolved from Angel One.")

    log(f"Resolved {len(resolved)}/{len(symbols)} watchlist stocks: {list(resolved.values())}")
    return resolved


# =============================================================================
# ISOLATED PER-STRATEGY PORTFOLIO BOOK
# =============================================================================
class StrategyBook:
    """
    Isolated virtual portfolio for one strategy (ORB or VWAP_REVERSION).
    Handles compounding sizing, sector caps, circuit breakers, and trade logging.
    """

    def __init__(
        self,
        name: str,
        starting_day_balance: float,
        max_trades_per_symbol: int,
        watchlist: Dict[str, str],
        engine: "DualStrategyEngine",
    ) -> None:
        self.name = name
        self.starting_day_balance = max(10_000.0, float(starting_day_balance))
        self.max_trades_per_symbol = max_trades_per_symbol
        self.engine = engine

        self.positions: Dict[str, Position] = {}
        self.trades_per_symbol: Dict[str, int] = {sym: 0 for sym in watchlist.values()}
        self.last_exit_ts: Dict[str, float] = {}
        self.trade_log: List[Dict[str, Any]] = []

        self.realized_pnl = 0.0
        self.peak_intraday_pnl = 0.0
        self.max_intraday_drawdown = 0.0
        self.consecutive_stop_outs = 0
        self.circuit_breaker_triggered = False
        self.circuit_breaker_reason = ""

    @property
    def current_equity(self) -> float:
        return self.starting_day_balance + self.realized_pnl

    def compute_unrealized_pnl(self) -> float:
        unrealized = 0.0
        for tok, pos in self.positions.items():
            ltp = self.engine.latest_ticks.get(tok, {}).get("ltp", pos.entry_fill)
            if pos.side == "LONG":
                unrealized += (ltp - pos.entry_fill) * pos.qty
            else:
                unrealized += (pos.entry_fill - ltp) * pos.qty
        return unrealized

    def open_sector_count(self, sector: str) -> int:
        return sum(1 for p in self.positions.values() if p.sector == sector)

    def compute_position_qty(self, entry_fill: float, sl: float) -> int:
        sl_dist = abs(entry_fill - sl)
        if sl_dist <= 0 or entry_fill <= 0:
            return 0

        # Compound dynamically off current realized equity (floored safely at ₹10k)
        active_capital = max(10_000.0, self.current_equity)
        risk_rupees = active_capital * CONFIG["RISK_PER_TRADE_PCT"]
        qty_by_risk = math.floor(risk_rupees / sl_dist)

        leverage = CONFIG["MIS_LEVERAGE_MULTIPLIER"] if CONFIG["USE_MIS_LEVERAGE"] else 1.0
        max_total_cap = active_capital * float(CONFIG.get("MAX_TOTAL_NOTIONAL_PCT", 0.99)) * leverage
        used_notional = sum(p.entry_fill * p.qty for p in self.positions.values())
        free_buying_power = max(0.0, max_total_cap - used_notional)

        per_stock_cap = active_capital * CONFIG["MAX_NOTIONAL_PCT_PER_STOCK"] * leverage
        usable_notional = min(per_stock_cap, free_buying_power)
        qty_by_notional = math.floor(usable_notional / entry_fill)

        qty = max(0, min(qty_by_risk, qty_by_notional))
        min_notional = float(CONFIG.get("MIN_NOTIONAL_PER_TRADE", 0.0))
        if qty > 0 and (qty * entry_fill) < min_notional:
            return 0
        return qty

    def check_common_entry_guards(
        self,
        tok: str,
        sym: str,
        sector: str,
        side: str,
        raw_price: float,
        vwap: float,
        orb: ORBState,
        cutoff_time: dtime,
    ) -> bool:
        t_now = now_ist().time()
        if t_now >= cutoff_time:
            self.engine.log_skipped_signal(
                self.name, sym, side, raw_price, vwap, orb,
                "AFTER_ENTRY_CUTOFF", f"time={t_now.strftime('%H:%M')}", True,
            )
            return False

        if self.circuit_breaker_triggered:
            self.engine.log_skipped_signal(
                self.name, sym, side, raw_price, vwap, orb,
                "CIRCUIT_BREAKER_ACTIVE", self.circuit_breaker_reason, True,
            )
            return False

        if tok in self.positions:
            return False

        if CONFIG.get("PREVENT_CROSS_STRATEGY_CONFLICT", True):
            for other_name, other_book in self.engine.books.items():
                if other_name != self.name and tok in other_book.positions:
                    other_side = other_book.positions[tok].side
                    self.engine.log_skipped_signal(
                        self.name, sym, side, raw_price, vwap, orb,
                        "CROSS_STRATEGY_CONFLICT", f"{other_name} already {other_side} {sym}",
                    )
                    return False

        if self.trades_per_symbol.get(sym, 0) >= self.max_trades_per_symbol:
            return False

        if self.name == "VWAP_REVERSION":
            last_ex = self.last_exit_ts.get(sym)
            if last_ex is not None and (time.monotonic() - last_ex) < CONFIG["REV_SYMBOL_COOLDOWN_SEC"]:
                return False

        if len(self.positions) >= CONFIG["MAX_OPEN_POSITIONS"]:
            self.engine.log_skipped_signal(
                self.name, sym, side, raw_price, vwap, orb,
                "MAX_OPEN_POSITIONS", f"open={len(self.positions)}",
            )
            return False

        if self.open_sector_count(sector) >= CONFIG["MAX_POSITIONS_PER_SECTOR"]:
            self.engine.log_skipped_signal(
                self.name, sym, side, raw_price, vwap, orb,
                "MAX_SECTOR_EXPOSURE", f"sector={sector} already active",
            )
            return False

        return True

    def open_position(
        self,
        tok: str,
        sym: str,
        sector: str,
        side: str,
        raw_price: float,
        sl: float,
        vwap: float,
        trigger_source: str,
        orb: ORBState,
    ) -> None:
        entry_action = "BUY" if side == "LONG" else "SELL"
        entry_fill = apply_slippage(raw_price, entry_action)
        qty = self.compute_position_qty(entry_fill, sl)
        if qty <= 0:
            self.engine.log_skipped_signal(
                self.name, sym, side, raw_price, vwap, orb,
                "INSUFFICIENT_BUYING_POWER_OR_MIN_NOTIONAL",
                f"entry={entry_fill}, sl={sl}, min_notional={CONFIG.get('MIN_NOTIONAL_PER_TRADE', 0):.0f}",
            )
            return

        initial_risk = abs(entry_fill - sl)
        if initial_risk <= 0:
            return

        pos = Position(
            strategy=self.name,
            token=tok,
            symbol=sym,
            sector=sector,
            side=side,
            qty=qty,
            raw_entry=raw_price,
            entry_fill=entry_fill,
            initial_sl=sl,
            sl=sl,
            initial_risk=initial_risk,
            best_price=entry_fill,
            entry_time=now_ist().strftime("%Y-%m-%d %H:%M:%S"),
            entry_vwap=vwap,
        )
        self.positions[tok] = pos
        self.trades_per_symbol[sym] = self.trades_per_symbol.get(sym, 0) + 1

        notional = entry_fill * qty
        risk_rs = initial_risk * qty
        log(
            f"[{self.name} | ENTRY {side} | {trigger_source}] {sym} ({sector}) | Qty: {qty} | "
            f"Raw: ₹{raw_price:.2f} -> Fill: ₹{entry_fill:.2f} | "
            f"SL: ₹{sl:.2f} (1R=₹{risk_rs:.0f}) | Notional: ₹{notional:,.0f} | VWAP: ₹{vwap:.2f}"
        )

    def close_position(self, tok: str, raw_exit: float, reason: str) -> None:
        pos = self.positions.pop(tok, None)
        if not pos:
            return

        exit_action = "SELL" if pos.side == "LONG" else "BUY"
        exit_fill = apply_slippage(raw_exit, exit_action)

        if pos.side == "LONG":
            raw_gross_pnl = (raw_exit - pos.raw_entry) * pos.qty
            fill_gross_pnl = (exit_fill - pos.entry_fill) * pos.qty
            r_realized = (exit_fill - pos.entry_fill) / pos.initial_risk
        else:
            raw_gross_pnl = (pos.raw_entry - raw_exit) * pos.qty
            fill_gross_pnl = (pos.entry_fill - exit_fill) * pos.qty
            r_realized = (pos.entry_fill - exit_fill) / pos.initial_risk

        slippage_cost = raw_gross_pnl - fill_gross_pnl
        charges = calculate_intraday_charges(pos.side, pos.entry_fill, exit_fill, pos.qty)
        net_pnl = round(fill_gross_pnl - charges["total_charges"], 2)

        self.realized_pnl += net_pnl
        self.last_exit_ts[pos.symbol] = time.monotonic()

        if net_pnl < 0 and reason == "STOP_LOSS":
            self.consecutive_stop_outs += 1
        elif net_pnl > 0:
            self.consecutive_stop_outs = 0

        record = {
            "session_date": now_ist().strftime("%Y-%m-%d"),
            "strategy": self.name,
            "entry_time": pos.entry_time,
            "exit_time": now_ist().strftime("%Y-%m-%d %H:%M:%S"),
            "symbol": pos.symbol,
            "sector": pos.sector,
            "side": pos.side,
            "qty": pos.qty,
            "raw_entry": round(pos.raw_entry, 2),
            "entry_fill": round(pos.entry_fill, 2),
            "raw_exit": round(raw_exit, 2),
            "exit_fill": round(exit_fill, 2),
            "initial_sl": round(pos.initial_sl, 2),
            "final_sl": round(pos.sl, 2),
            "r_multiple": round(r_realized, 2),
            "raw_gross_pnl": round(raw_gross_pnl, 2),
            "slippage_cost": round(slippage_cost, 2),
            "brokerage": charges["brokerage"],
            "stt": charges["stt"],
            "exchange_sebi_gst": charges["exchange_sebi_gst"],
            "stamp_duty": charges["stamp_duty"],
            "total_charges": charges["total_charges"],
            "net_pnl": net_pnl,
            "reason": reason,
        }
        self.trade_log.append(record)
        self.engine.record_closed_trade(record, self.current_equity)

        log(
            f"[{self.name} | EXIT {pos.side} - {reason}] {pos.symbol} | "
            f"Raw: ₹{raw_exit:.2f} -> Fill: ₹{exit_fill:.2f} | "
            f"R: {r_realized:+.2f}R | Charges: ₹{charges['total_charges']:.2f} | "
            f"Slip: ₹{slippage_cost:.2f} | Net P&L: ₹{net_pnl:+.2f} | Bal: ₹{self.current_equity:,.2f}"
        )
        self.update_drawdown_and_circuit_breaker()

    def square_off_all(self, reason: str) -> None:
        for open_tok in list(self.positions.keys()):
            pos = self.positions[open_tok]
            sq_px = self.engine.latest_ticks.get(open_tok, {}).get("ltp", pos.raw_entry)
            self.close_position(open_tok, sq_px, reason)

    def update_drawdown_and_circuit_breaker(self) -> None:
        total_pnl = self.realized_pnl + self.compute_unrealized_pnl()
        if total_pnl > self.peak_intraday_pnl:
            self.peak_intraday_pnl = total_pnl
        dd = self.peak_intraday_pnl - total_pnl
        if dd > self.max_intraday_drawdown:
            self.max_intraday_drawdown = dd

        if self.circuit_breaker_triggered:
            return

        max_loss_rupees = self.starting_day_balance * CONFIG["DAILY_MAX_DRAWDOWN_PCT"]
        if total_pnl <= -max_loss_rupees:
            self.circuit_breaker_triggered = True
            self.circuit_breaker_reason = (
                f"Daily drawdown limit hit (P&L ₹{total_pnl:.2f} <= -₹{max_loss_rupees:.2f})"
            )
            log(f"[{self.name}] CIRCUIT BREAKER TRIGGERED: {self.circuit_breaker_reason}")
            hard_sq = bool(CONFIG["CIRCUIT_BREAKER_HARD_SQUARE_OFF"])
            self.engine.notifier.notify_circuit_breaker(self.name, self.circuit_breaker_reason, hard_sq)
            if hard_sq and self.positions:
                self.square_off_all("CIRCUIT_BREAKER_SQUARE_OFF")
        elif self.consecutive_stop_outs >= CONFIG["MAX_CONSECUTIVE_LOSSES"]:
            self.circuit_breaker_triggered = True
            self.circuit_breaker_reason = (
                f"{self.consecutive_stop_outs} consecutive stop-outs reached"
            )
            log(f"[{self.name}] CIRCUIT BREAKER TRIGGERED: {self.circuit_breaker_reason}")
            self.engine.notifier.notify_circuit_breaker(self.name, self.circuit_breaker_reason, False)

    def compute_daily_metrics(self) -> Dict[str, Any]:
        total = len(self.trade_log)
        wins = [t for t in self.trade_log if t["net_pnl"] > 0]
        losses = [t for t in self.trade_log if t["net_pnl"] < 0]
        win_rate = (len(wins) / total * 100.0) if total else 0.0

        raw_gross = sum(t["raw_gross_pnl"] for t in self.trade_log)
        total_slip = sum(t["slippage_cost"] for t in self.trade_log)
        total_charges = sum(t["total_charges"] for t in self.trade_log)
        net_pnl = sum(t["net_pnl"] for t in self.trade_log)

        gross_win = sum(t["net_pnl"] for t in wins)
        gross_loss = abs(sum(t["net_pnl"] for t in losses))
        if gross_loss > 0:
            pf_str = f"{gross_win / gross_loss:.2f}"
        elif gross_win > 0:
            pf_str = "INF"
        else:
            pf_str = "0.00"

        dd_pct = (self.max_intraday_drawdown / self.starting_day_balance) * 100.0
        roi_pct = (net_pnl / self.starting_day_balance) * 100.0

        return {
            "total": total,
            "wins": len(wins),
            "losses": len(losses),
            "win_rate": win_rate,
            "raw_gross": raw_gross,
            "slippage": total_slip,
            "charges": total_charges,
            "friction": total_slip + total_charges,
            "net_pnl": net_pnl,
            "pf_str": pf_str,
            "max_dd": self.max_intraday_drawdown,
            "dd_pct": dd_pct,
            "roi_pct": roi_pct,
            "cb": self.circuit_breaker_triggered,
            "cb_reason": self.circuit_breaker_reason,
        }


# =============================================================================
# DUAL-STRATEGY THREAD-SAFE MARKET DATA & PAPER ENGINE
# =============================================================================
class DualStrategyEngine:
    def __init__(
        self,
        session_mgr: AngelSessionManager,
        watchlist: Dict[str, str],
        notifier: DiscordNotifier,
    ) -> None:
        self.session_mgr = session_mgr
        self.watchlist = watchlist  # {token: symbol}
        self.notifier = notifier
        self.nifty_token = CONFIG["NIFTY_TOKEN"]
        self.lock = threading.RLock()
        self.shutdown_event = threading.Event()
        self._shutdown_done = False

        # Load persistent 20-day state
        self.paper_state = load_paper_state(CONFIG["STATE_FILE"])
        orb_start = self.paper_state["strategies"]["ORB"]["current_balance"]
        rev_start = self.paper_state["strategies"]["VWAP_REVERSION"]["current_balance"]
        log(
            f"Loaded paper_state.json | ORB Balance: ₹{orb_start:,.2f} "
            f"(Day {self.paper_state['strategies']['ORB']['sessions_completed'] + 1}) | "
            f"VWAP_REVERSION Balance: ₹{rev_start:,.2f} "
            f"(Day {self.paper_state['strategies']['VWAP_REVERSION']['sessions_completed'] + 1})"
        )

        # Shared Market, ORB, Candle & RSI State
        self.orb_data: Dict[str, ORBState] = {
            tok: ORBState(symbol=sym) for tok, sym in watchlist.items()
        }
        self.nifty_orb = ORBState(symbol="NIFTY50")
        self.orb_finalized = False

        self.latest_ticks: Dict[str, Dict[str, float]] = {}
        self.nifty_twap_sum = 0.0
        self.nifty_twap_count = 0

        self.active_candles: Dict[str, SyntheticCandle] = {}
        self.rsi_trackers: Dict[str, WilderRSI] = {
            tok: WilderRSI(period=int(CONFIG["REV_RSI_PERIOD"])) for tok in watchlist
        }

        # Two Isolated Strategy Books
        self.books: Dict[str, StrategyBook] = {
            "ORB": StrategyBook(
                name="ORB",
                starting_day_balance=orb_start,
                max_trades_per_symbol=int(CONFIG["ORB_MAX_TRADES_PER_SYMBOL"]),
                watchlist=watchlist,
                engine=self,
            ),
            "VWAP_REVERSION": StrategyBook(
                name="VWAP_REVERSION",
                starting_day_balance=rev_start,
                max_trades_per_symbol=int(CONFIG["REV_MAX_TRADES_PER_SYMBOL"]),
                watchlist=watchlist,
                engine=self,
            ),
        }

        self.skipped_count = 0
        self._skip_dedup: Dict[Tuple[str, str, str, str], float] = {}

        # Daily CSVs overwritten per run; master_ledger.csv appends across all 20 days
        self._init_csv(CONFIG["TRADE_REPORT_CSV"], TRADE_CSV_FIELDS, overwrite=True)
        self._init_csv(CONFIG["SKIPPED_SIGNALS_CSV"], SKIPPED_CSV_FIELDS, overwrite=True)
        self._init_csv(CONFIG["MASTER_LEDGER_CSV"], TRADE_CSV_FIELDS, overwrite=False)

    # -------------------------------------------------------------------------
    # Crash-Safe CSV & Trade Recording
    # -------------------------------------------------------------------------
    @staticmethod
    def _init_csv(path: str, fieldnames: List[str], overwrite: bool) -> None:
        if not overwrite and os.path.exists(path) and os.path.getsize(path) > 0:
            return
        with open(path, "w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=fieldnames)
            writer.writeheader()
            fh.flush()
            os.fsync(fh.fileno())

    @staticmethod
    def _append_csv_row(path: str, fieldnames: List[str], row: Dict[str, Any]) -> None:
        with open(path, "a", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=fieldnames)
            writer.writerow(row)
            fh.flush()
            os.fsync(fh.fileno())

    def record_closed_trade(self, record: Dict[str, Any], running_balance: float) -> None:
        self._append_csv_row(CONFIG["TRADE_REPORT_CSV"], TRADE_CSV_FIELDS, record)
        self._append_csv_row(CONFIG["MASTER_LEDGER_CSV"], TRADE_CSV_FIELDS, record)
        self.notifier.notify_trade_exit(record, running_balance)

    def log_skipped_signal(
        self,
        strategy: str,
        symbol: str,
        side: str,
        ltp: float,
        vwap: float,
        orb: ORBState,
        filter_reason: str,
        details: str,
        once_per_session: bool = False,
    ) -> None:
        now_ts = time.monotonic()
        dedup_key = (strategy, symbol, side, filter_reason)
        last_ts = self._skip_dedup.get(dedup_key)
        if last_ts is not None:
            if once_per_session or (now_ts - last_ts) < CONFIG["SKIP_LOG_COOLDOWN_SEC"]:
                return
        self._skip_dedup[dedup_key] = now_ts

        nifty_tick = self.latest_ticks.get(self.nifty_token, {})
        row = {
            "timestamp": now_ist().strftime("%Y-%m-%d %H:%M:%S"),
            "strategy": strategy,
            "symbol": symbol,
            "side": side,
            "ltp": round(ltp, 2),
            "vwap": round(vwap, 2),
            "orb_high": round(orb.high, 2) if orb.high > 0 else 0.0,
            "orb_low": round(orb.low, 2) if orb.low < float("inf") else 0.0,
            "orb_range_pct": round(orb.range_pct * 100.0, 3),
            "nifty_ltp": round(nifty_tick.get("ltp", 0.0), 2),
            "filter_reason": filter_reason,
            "details": details,
        }
        self._append_csv_row(CONFIG["SKIPPED_SIGNALS_CSV"], SKIPPED_CSV_FIELDS, row)
        self.skipped_count += 1

    @staticmethod
    def get_sector(symbol: str) -> str:
        return CONFIG["SECTOR_MAP"].get(symbol.upper(), "OTHER")

    # -------------------------------------------------------------------------
    # Zero-SmartAPI Median RVOL Fetcher & WS -> Cache -> yfinance -> SmartAPI ORB
    # -------------------------------------------------------------------------
    def _parse_candle_time_ist(self, ts_str: str) -> datetime:
        dt = datetime.fromisoformat(ts_str)
        if dt.tzinfo is None:
            return dt.replace(tzinfo=IST)
        return dt.astimezone(IST)

    @staticmethod
    def _is_rate_limit_error(text: str) -> bool:
        low = text.lower()
        return "access rate" in low or "403" in low or "too many" in low or "ab1021" in low

    @staticmethod
    def _normalize_yf_index_ist(df: pd.DataFrame) -> pd.DataFrame:
        idx = df.index
        if idx.tz is None:
            idx = idx.tz_localize("UTC").tz_convert(IST)
        else:
            idx = idx.tz_convert(IST)
        out = df.copy()
        out.index = idx
        return out

    def _fetch_rvol_via_yfinance(self, symbols: List[str], today_date: Any, lookback: int) -> Dict[str, float]:
        """Serialized yfinance 5m batch fetch using median 09:15-09:30 volume (outlier-safe)."""
        results: Dict[str, float] = {}
        yf_map: Dict[str, str] = {f"{sym}.NS": sym for sym in symbols}
        if not yf_map:
            return results

        try:
            df = yf.download(
                tickers=list(yf_map.keys()),
                period="10d",
                interval="5m",
                group_by="ticker",
                progress=False,
                auto_adjust=False,
                threads=False,
                multi_level_index=True,
            )
            if df is None or df.empty:
                return results

            df = self._normalize_yf_index_ist(df)
            is_multi = isinstance(df.columns, pd.MultiIndex)
            top_cols = set(df.columns.get_level_values(0)) if is_multi else set()

            for yf_sym, orig_sym in yf_map.items():
                try:
                    if is_multi:
                        if yf_sym not in top_cols:
                            continue
                        sub = df[yf_sym]
                    else:
                        sub = df

                    if "Volume" not in sub.columns:
                        continue
                    vols = sub["Volume"].dropna()
                    daily_orb_vols: Dict[Any, int] = {}
                    for ts, v in vols.items():
                        if ts.date() < today_date and dtime(9, 15) <= ts.time() < dtime(9, 30):
                            daily_orb_vols[ts.date()] = daily_orb_vols.get(ts.date(), 0) + int(v)
                    recent_dates = sorted(daily_orb_vols.keys())[-lookback:]
                    if recent_dates:
                        med_v = float(statistics.median(daily_orb_vols[d] for d in recent_dates))
                        if med_v > 0:
                            results[orig_sym] = round(med_v, 2)
                except Exception:
                    continue
        except Exception as exc:
            log(f"yfinance RVOL batch warning: {exc}")
        return results

    def _fetch_today_orb_via_yfinance(
        self,
        symbols: List[str],
        today_date: Any,
        include_nifty: bool = False,
    ) -> Dict[str, Dict[str, float]]:
        """
        Single serialized yfinance 5m batch fetch for today's 09:15-09:30 ORB bars.
        Avoids Angel One getCandleData 403 rate-limit errors on late/manual starts.
        """
        results: Dict[str, Dict[str, float]] = {}
        yf_map: Dict[str, str] = {f"{sym}.NS": sym for sym in symbols}
        if include_nifty:
            yf_map["^NSEI"] = "NIFTY50"
        if not yf_map:
            return results

        try:
            df = yf.download(
                tickers=list(yf_map.keys()),
                period="2d",
                interval="5m",
                group_by="ticker",
                progress=False,
                auto_adjust=False,
                threads=False,
                multi_level_index=True,
            )
            if df is None or df.empty:
                return results

            df = self._normalize_yf_index_ist(df)
            is_multi = isinstance(df.columns, pd.MultiIndex)
            top_cols = set(df.columns.get_level_values(0)) if is_multi else set()

            for yf_sym, key_name in yf_map.items():
                try:
                    if is_multi:
                        if yf_sym not in top_cols:
                            continue
                        sub = df[yf_sym]
                    else:
                        sub = df

                    needed = {"Open", "High", "Low", "Close"}
                    if not needed.issubset(set(sub.columns)):
                        continue
                    sub = sub.dropna(subset=["Open", "High", "Low", "Close"])
                    mask = [
                        (ts.date() == today_date and dtime(9, 15) <= ts.time() < dtime(9, 30))
                        for ts in sub.index
                    ]
                    orb_bars = sub.loc[mask]
                    if orb_bars.empty:
                        continue

                    vol_sum = int(orb_bars["Volume"].fillna(0).sum()) if "Volume" in orb_bars.columns else 0
                    high_v = float(orb_bars["High"].max())
                    low_v = float(orb_bars["Low"].min())
                    if high_v <= 0 or low_v <= 0:
                        continue

                    results[key_name] = {
                        "open": float(orb_bars["Open"].iloc[0]),
                        "high": high_v,
                        "low": low_v,
                        "close": float(orb_bars["Close"].iloc[-1]),
                        "volume": vol_sum,
                    }
                except Exception:
                    continue
        except Exception as exc:
            log(f"yfinance ORB batch warning: {exc}")
        return results

    def fetch_historical_rvol_baselines(self) -> None:
        if not CONFIG["ENABLE_IN_PLAY_RANKING"]:
            return

        today_date = now_ist().date()
        cache = self.paper_state.get("rvol_cache", {})
        cached_date_str = cache.get("updated_date", "")
        cached_method = cache.get("method", "")
        cached_baselines = dict(cache.get("baselines", {})) if cached_method == RVOL_CACHE_METHOD else {}
        ttl_days = max(1, int(CONFIG.get("RVOL_CACHE_TTL_DAYS", 1)))
        cache_fresh = False

        if cached_date_str and cached_method == RVOL_CACHE_METHOD:
            try:
                cached_dt = datetime.strptime(cached_date_str, "%Y-%m-%d").date()
                cache_fresh = (today_date - cached_dt).days < ttl_days
            except ValueError:
                pass

        missing_tokens: Dict[str, str] = {}
        for tok, sym in self.watchlist.items():
            if cache_fresh and sym in cached_baselines and float(cached_baselines[sym]) > 0:
                with self.lock:
                    self.orb_data[tok].avg_hist_orb_volume = float(cached_baselines[sym])
            else:
                missing_tokens[tok] = sym

        if not missing_tokens:
            log(
                f"Loaded all {len(self.watchlist)} cached {CONFIG['RVOL_LOOKBACK_DAYS']}-day "
                f"median RVOL baselines (updated {cached_date_str})."
            )
            return

        lookback = CONFIG["RVOL_LOOKBACK_DAYS"]
        log(f"Fetching {lookback}-day median RVOL baselines for {len(missing_tokens)} stocks via yfinance...")
        yf_results = self._fetch_rvol_via_yfinance(list(missing_tokens.values()), today_date, lookback)
        refreshed_count = len(yf_results)

        still_missing: Dict[str, str] = {}
        for tok, sym in missing_tokens.items():
            if sym in yf_results:
                with self.lock:
                    self.orb_data[tok].avg_hist_orb_volume = yf_results[sym]
                cached_baselines[sym] = yf_results[sym]
            else:
                still_missing[tok] = sym

        log(f"yfinance resolved {len(yf_results)}/{len(missing_tokens)} median RVOL baselines.")

        if still_missing:
            from_date = (today_date - timedelta(days=14)).strftime("%Y-%m-%d")
            to_date = (today_date - timedelta(days=1)).strftime("%Y-%m-%d")
            log(f"SmartAPI fallback for {len(still_missing)} missing RVOL symbols: {list(still_missing.values())}")
            for tok, sym in still_missing.items():
                try:
                    params = {
                        "exchange": "NSE",
                        "symboltoken": tok,
                        "interval": "FIVE_MINUTE",
                        "fromdate": f"{from_date} 09:15",
                        "todate": f"{to_date} 09:30",
                    }
                    res = self.session_mgr.smart_api.getCandleData(params)
                    msg = str((res or {}).get("message", ""))
                    if self._is_rate_limit_error(msg):
                        log(f"SmartAPI rate-limited on {sym}; skipping remaining fallbacks.")
                        break
                    candles = (res or {}).get("data") or []
                    daily_orb_vols: Dict[Any, int] = {}
                    for c in candles:
                        cdt = self._parse_candle_time_ist(c[0])
                        if cdt.date() < today_date and dtime(9, 15) <= cdt.time() < dtime(9, 30):
                            daily_orb_vols[cdt.date()] = daily_orb_vols.get(cdt.date(), 0) + int(c[5])
                    recent_dates = sorted(daily_orb_vols.keys())[-lookback:]
                    if recent_dates:
                        med_vol = float(statistics.median(daily_orb_vols[d] for d in recent_dates))
                        with self.lock:
                            self.orb_data[tok].avg_hist_orb_volume = med_vol
                        cached_baselines[sym] = round(med_vol, 2)
                        refreshed_count += 1
                except Exception as exc:
                    log(f"SmartAPI RVOL fallback skipped for {sym}: {exc}")
                    if self._is_rate_limit_error(str(exc)):
                        break
                time.sleep(CONFIG["HIST_API_SLEEP_SEC"])

            # Preserve prior cached baseline if both yfinance and SmartAPI missed a symbol
            for tok, sym in still_missing.items():
                with self.lock:
                    if self.orb_data[tok].avg_hist_orb_volume <= 0 and sym in cached_baselines:
                        prev_val = float(cached_baselines[sym])
                        if prev_val > 0:
                            self.orb_data[tok].avg_hist_orb_volume = prev_val

        if cached_baselines and refreshed_count > 0:
            self.paper_state["rvol_cache"] = {
                "updated_date": today_date.strftime("%Y-%m-%d"),
                "method": RVOL_CACHE_METHOD,
                "baselines": cached_baselines,
            }
            save_paper_state(CONFIG["STATE_FILE"], self.paper_state)

    def _can_lock_orb_from_ws(self, orb: ORBState) -> bool:
        return (
            orb.first_tick_time is not None
            and orb.first_tick_time <= dtime(9, 16)
            and orb.tick_count >= int(CONFIG["WS_ORB_MIN_TICKS"])
            and orb.high > 0
            and orb.low < float("inf")
        )

    @staticmethod
    def _apply_orb_dict(orb: ORBState, data: Dict[str, Any]) -> bool:
        high_v = float(data.get("high", -1.0))
        low_v = float(data.get("low", float("inf")))
        if high_v <= 0 or low_v <= 0 or low_v == float("inf"):
            return False
        orb.open_price = float(data.get("open", high_v))
        orb.high = high_v
        orb.low = low_v
        orb.close_price = float(data.get("close", high_v))
        orb.orb_volume = int(data.get("volume", 0))
        orb.locked = True
        return True

    @staticmethod
    def _serialize_orb(orb: ORBState) -> Dict[str, Any]:
        return {
            "open": round(orb.open_price, 2),
            "high": round(orb.high, 2),
            "low": round(orb.low, 2),
            "close": round(orb.close_price, 2),
            "volume": int(orb.orb_volume),
        }

    def _backfill_single_orb_smartapi(self, tok: str, orb: ORBState) -> Tuple[str, bool]:
        """Last-resort SmartAPI historical call. Returns (source_label, was_rate_limited)."""
        today_dt = now_ist().date()
        today_str = today_dt.strftime("%Y-%m-%d")
        try:
            params = {
                "exchange": "NSE",
                "symboltoken": tok,
                "interval": "FIVE_MINUTE",
                "fromdate": f"{today_str} 09:15",
                "todate": f"{today_str} 09:30",
            }
            res = self.session_mgr.smart_api.getCandleData(params)
            msg = str((res or {}).get("message", ""))
            if self._is_rate_limit_error(msg):
                return "FAILED", True

            candles = (res or {}).get("data") or []
            valid_candles = []
            for c in candles:
                cdt = self._parse_candle_time_ist(c[0])
                if cdt.date() == today_dt and dtime(9, 15) <= cdt.time() < dtime(9, 30):
                    valid_candles.append((cdt, c))
            valid_candles.sort(key=lambda x: x[0])

            if valid_candles:
                with self.lock:
                    orb.open_price = float(valid_candles[0][1][1])
                    orb.high = max(float(c[2]) for _, c in valid_candles)
                    orb.low = min(float(c[3]) for _, c in valid_candles)
                    orb.close_price = float(valid_candles[-1][1][4])
                    orb.orb_volume = sum(int(c[5]) for _, c in valid_candles)
                    orb.locked = True
                time.sleep(CONFIG["HIST_API_SLEEP_SEC"])
                return "API", False
        except Exception as exc:
            if self._is_rate_limit_error(str(exc)):
                log(f"SmartAPI ORB fallback rate-limited on {orb.symbol}.")
                return "FAILED", True
            log(f"SmartAPI ORB fallback failed for {orb.symbol}: {exc}")
        return "FAILED", False

    def finalize_orb_and_rank_watchlist(self) -> None:
        with self.lock:
            if self.orb_finalized:
                return

        log("Finalizing 15-min ORB (WS -> Same-Day Cache -> yfinance 5m -> SmartAPI last-resort)...")
        today_dt = now_ist().date()
        today_str = today_dt.strftime("%Y-%m-%d")

        orb_cache = self.paper_state.get("orb_cache", {})
        use_today_cache = orb_cache.get("date") == today_str
        cached_stocks = orb_cache.get("stocks", {}) if use_today_cache else {}
        cached_nifty = orb_cache.get("nifty", {}) if use_today_cache else {}

        lock_counts = {"WS": 0, "CACHE": 0, "YF": 0, "API": 0, "PARTIAL_WS": 0, "FAILED": 0}
        nifty_src = "FAILED"

        # Step 1 & 2: Lock Nifty & stocks from Live WS or Same-Day Cache
        if CONFIG["USE_NIFTY_REGIME_FILTER"]:
            with self.lock:
                if self._can_lock_orb_from_ws(self.nifty_orb):
                    self.nifty_orb.locked = True
                    nifty_src = "WS"
                elif cached_nifty and self._apply_orb_dict(self.nifty_orb, cached_nifty):
                    nifty_src = "CACHE"

        missing_for_yf: Dict[str, ORBState] = {}
        for tok, orb in self.orb_data.items():
            with self.lock:
                if self._can_lock_orb_from_ws(orb):
                    orb.locked = True
                    lock_counts["WS"] += 1
                elif orb.symbol in cached_stocks and self._apply_orb_dict(orb, cached_stocks[orb.symbol]):
                    lock_counts["CACHE"] += 1
                else:
                    missing_for_yf[tok] = orb

        # Step 3: Single batch yfinance 5m backfill for anything missing WS + Cache
        need_nifty_yf = CONFIG["USE_NIFTY_REGIME_FILTER"] and not self.nifty_orb.locked
        if missing_for_yf or need_nifty_yf:
            yf_syms = [orb.symbol for orb in missing_for_yf.values()]
            log(f"Backfilling {len(yf_syms)} stock ORBs (+Nifty={need_nifty_yf}) via single yfinance 5m batch...")
            yf_orbs = self._fetch_today_orb_via_yfinance(yf_syms, today_dt, include_nifty=need_nifty_yf)

            if need_nifty_yf and "NIFTY50" in yf_orbs:
                with self.lock:
                    if self._apply_orb_dict(self.nifty_orb, yf_orbs["NIFTY50"]):
                        nifty_src = "YF"

            still_missing: Dict[str, ORBState] = {}
            for tok, orb in missing_for_yf.items():
                if orb.symbol in yf_orbs:
                    with self.lock:
                        if self._apply_orb_dict(orb, yf_orbs[orb.symbol]):
                            lock_counts["YF"] += 1
                            continue
                still_missing[tok] = orb
        else:
            still_missing = {}

        # Step 4: Last-resort SmartAPI getCandleData (abort immediately if 403 storm hits)
        consec_403 = 0
        max_403 = int(CONFIG.get("HIST_API_MAX_CONSECUTIVE_403", 2))

        if CONFIG["USE_NIFTY_REGIME_FILTER"] and not self.nifty_orb.locked:
            src, rate_limited = self._backfill_single_orb_smartapi(self.nifty_token, self.nifty_orb)
            if src == "API":
                nifty_src = "API"
            elif rate_limited:
                consec_403 += 1

        if still_missing:
            log(f"SmartAPI last-resort ORB fallback for {len(still_missing)} symbols: {[o.symbol for o in still_missing.values()]}")
            for tok, orb in still_missing.items():
                if consec_403 < max_403:
                    src, rate_limited = self._backfill_single_orb_smartapi(tok, orb)
                    if src == "API":
                        lock_counts["API"] += 1
                        consec_403 = 0
                        continue
                    if rate_limited:
                        consec_403 += 1
                        if consec_403 >= max_403:
                            log("SmartAPI historical API rate-limited; skipping remaining API fallbacks.")

                with self.lock:
                    if orb.high > 0 and orb.low < float("inf"):
                        orb.locked = True
                        lock_counts["PARTIAL_WS"] += 1
                    else:
                        lock_counts["FAILED"] += 1

        if CONFIG["USE_NIFTY_REGIME_FILTER"]:
            if self.nifty_orb.locked:
                n_mid = (self.nifty_orb.high + self.nifty_orb.low) / 2.0
                log(
                    f"NIFTY50 ORB Locked [{nifty_src}] | High: {self.nifty_orb.high:.2f} | "
                    f"Mid: {n_mid:.2f} | Low: {self.nifty_orb.low:.2f}"
                )
            else:
                log("WARNING: NIFTY50 ORB could not be locked; regime filter will fail-open.")

        log(
            f"ORB Lock Summary | WS: {lock_counts['WS']} | Cache: {lock_counts['CACHE']} | "
            f"yfinance: {lock_counts['YF']} | SmartAPI: {lock_counts['API']} | "
            f"Partial WS: {lock_counts['PARTIAL_WS']} | Failed: {lock_counts['FAILED']}"
        )

        # Save today's locked ORBs to paper_state.json so mid-day restarts use 0 API calls
        new_cached_stocks = dict(cached_stocks)
        for orb in self.orb_data.values():
            if orb.locked and orb.high > 0 and orb.low < float("inf"):
                new_cached_stocks[orb.symbol] = self._serialize_orb(orb)
        if new_cached_stocks or self.nifty_orb.locked:
            self.paper_state["orb_cache"] = {
                "date": today_str,
                "nifty": self._serialize_orb(self.nifty_orb) if self.nifty_orb.locked else cached_nifty,
                "stocks": new_cached_stocks,
            }
            save_paper_state(CONFIG["STATE_FILE"], self.paper_state)

        with self.lock:
            candidates: List[Tuple[str, ORBState]] = []
            min_rvol = float(CONFIG.get("ORB_MIN_RVOL", 1.0))

            for tok, orb in self.orb_data.items():
                if not orb.locked or orb.low <= 0 or orb.low == float("inf"):
                    orb.eligible = False
                    orb.ineligible_reason = "ORB_DATA_MISSING"
                    continue

                orb.range_pct = (orb.high - orb.low) / orb.low
                if orb.avg_hist_orb_volume > 0 and orb.orb_volume > 0:
                    orb.rvol = orb.orb_volume / orb.avg_hist_orb_volume
                else:
                    orb.rvol = 1.0

                live_vwap = self.latest_ticks.get(tok, {}).get("vwap", 0.0)

                if orb.range_pct < CONFIG["ORB_MIN_RANGE_PCT"]:
                    orb.eligible = False
                    orb.ineligible_reason = "ORB_RANGE_TOO_NARROW"
                    self.log_skipped_signal(
                        "ORB", orb.symbol, "NONE", orb.close_price, live_vwap, orb,
                        "ORB_RANGE_TOO_NARROW",
                        f"range={orb.range_pct*100:.2f}% < {CONFIG['ORB_MIN_RANGE_PCT']*100:.2f}%",
                        once_per_session=True,
                    )
                    continue

                if orb.range_pct > CONFIG["ORB_MAX_RANGE_PCT"]:
                    orb.eligible = False
                    orb.ineligible_reason = "ORB_RANGE_TOO_WIDE"
                    self.log_skipped_signal(
                        "ORB", orb.symbol, "NONE", orb.close_price, live_vwap, orb,
                        "ORB_RANGE_TOO_WIDE",
                        f"range={orb.range_pct*100:.2f}% > {CONFIG['ORB_MAX_RANGE_PCT']*100:.2f}%",
                        once_per_session=True,
                    )
                    continue

                if orb.rvol < min_rvol:
                    orb.eligible = False
                    orb.ineligible_reason = "ORB_LOW_RVOL"
                    self.log_skipped_signal(
                        "ORB", orb.symbol, "NONE", orb.close_price, live_vwap, orb,
                        "ORB_LOW_RVOL",
                        f"rvol={orb.rvol:.2f}x < {min_rvol:.2f}x",
                        once_per_session=True,
                    )
                    continue

                orb.in_play_score = (orb.range_pct * 100.0) * max(orb.rvol, 0.5)
                candidates.append((tok, orb))

            candidates.sort(key=lambda item: item[1].in_play_score, reverse=True)

            if CONFIG["ENABLE_IN_PLAY_RANKING"] and CONFIG["TOP_N_IN_PLAY"]:
                top_n = int(CONFIG["TOP_N_IN_PLAY"])
                for idx, (tok, orb) in enumerate(candidates):
                    if idx >= top_n:
                        orb.eligible = False
                        orb.ineligible_reason = "NOT_IN_PLAY_TOP_N"
                        live_vwap = self.latest_ticks.get(tok, {}).get("vwap", 0.0)
                        self.log_skipped_signal(
                            "ORB", orb.symbol, "NONE", orb.close_price, live_vwap, orb,
                            "NOT_IN_PLAY_TOP_N",
                            f"rank={idx+1}/{len(candidates)}, score={orb.in_play_score:.2f}, rvol={orb.rvol:.2f}x",
                            once_per_session=True,
                        )

            self.orb_finalized = True

            active = [o for o in self.orb_data.values() if o.eligible and o.locked]
            active.sort(key=lambda o: o.in_play_score, reverse=True)
            log(f"ORB 'Stocks in Play' ({len(active)} selected) | VWAP_REVERSION scanning all {len(self.watchlist)} stocks:")
            for o in active:
                log(
                    f"  {o.symbol:<12} ({self.get_sector(o.symbol):<13}) | H: ₹{o.high:<8.2f} | "
                    f"L: ₹{o.low:<8.2f} | Range: {o.range_pct*100:.2f}% | RVOL: {o.rvol:.2f}x | Score: {o.in_play_score:.2f}"
                )

    # -------------------------------------------------------------------------
    # Nifty Regime Helpers
    # -------------------------------------------------------------------------
    def _get_nifty_ltp_and_ref(self) -> Tuple[float, float]:
        ntick = self.latest_ticks.get(self.nifty_token)
        if not ntick or ntick.get("ltp", 0.0) <= 0:
            return 0.0, 0.0
        n_ltp = ntick["ltp"]
        n_vwap = ntick.get("vwap", 0.0)
        n_ref = n_vwap if n_vwap > 0 else (
            self.nifty_twap_sum / self.nifty_twap_count if self.nifty_twap_count > 0 else n_ltp
        )
        return n_ltp, n_ref

    def _check_nifty_regime_orb(self, side: str) -> Tuple[bool, str]:
        if not CONFIG["USE_NIFTY_REGIME_FILTER"] or not self.nifty_orb.locked:
            return True, "OK"

        n_ltp, n_ref = self._get_nifty_ltp_and_ref()
        if n_ltp <= 0:
            return True, "NO_NIFTY_TICK_FAIL_OPEN"

        n_mid = (self.nifty_orb.high + self.nifty_orb.low) / 2.0
        if side == "LONG":
            orb_ok = (n_ltp > self.nifty_orb.high) if CONFIG["NIFTY_STRICT_ORB"] else (n_ltp >= n_mid)
            if n_ltp >= n_ref and orb_ok:
                return True, "BULLISH_NIFTY"
            return False, f"nifty={n_ltp:.1f}, ref={n_ref:.1f}, orb_mid={n_mid:.1f}"
        else:
            orb_ok = (n_ltp < self.nifty_orb.low) if CONFIG["NIFTY_STRICT_ORB"] else (n_ltp <= n_mid)
            if n_ltp <= n_ref and orb_ok:
                return True, "BEARISH_NIFTY"
            return False, f"nifty={n_ltp:.1f}, ref={n_ref:.1f}, orb_mid={n_mid:.1f}"

    def _check_nifty_guard_reversion(self, side: str) -> Tuple[bool, str]:
        """Block fading against a runaway Nifty trend day (> 0.75% away from Nifty VWAP/TWAP)."""
        if not CONFIG["USE_NIFTY_REGIME_FILTER"]:
            return True, "OK"
        n_ltp, n_ref = self._get_nifty_ltp_and_ref()
        if n_ltp <= 0 or n_ref <= 0:
            return True, "NO_NIFTY_TICK_FAIL_OPEN"

        nifty_dev = (n_ltp - n_ref) / n_ref
        max_trend = CONFIG["REV_NIFTY_MAX_TREND_PCT"]
        if side == "SHORT" and nifty_dev >= max_trend:
            return False, f"nifty_runaway_up=+{nifty_dev*100:.2f}% >= +{max_trend*100:.2f}%"
        if side == "LONG" and nifty_dev <= -max_trend:
            return False, f"nifty_runaway_down={nifty_dev*100:.2f}% <= -{max_trend*100:.2f}%"
        return True, "OK"

    # -------------------------------------------------------------------------
    # STRATEGY A: ORB ENTRY & TICK MANAGEMENT
    # -------------------------------------------------------------------------
    def _compute_orb_sl(self, side: str, entry_fill: float, orb: ORBState) -> float:
        orb_mid = (orb.high + orb.low) / 2.0
        tight_thresh = CONFIG["TIGHT_ORB_FULL_SL_THRESHOLD_PCT"]

        if side == "LONG":
            full_dist = (entry_fill - orb.low) / entry_fill
            raw_sl = orb.low if full_dist <= tight_thresh else orb_mid
            dist_pct = (entry_fill - raw_sl) / entry_fill
            clamped = min(max(dist_pct, CONFIG["SL_MIN_PCT"]), CONFIG["SL_MAX_PCT"])
            return round(entry_fill * (1.0 - clamped), 2)
        else:
            full_dist = (orb.high - entry_fill) / entry_fill
            raw_sl = orb.high if full_dist <= tight_thresh else orb_mid
            dist_pct = (raw_sl - entry_fill) / entry_fill
            clamped = min(max(dist_pct, CONFIG["SL_MIN_PCT"]), CONFIG["SL_MAX_PCT"])
            return round(entry_fill * (1.0 + clamped), 2)

    def _try_enter_orb(
        self,
        tok: str,
        side: str,
        raw_price: float,
        vwap: float,
        trigger_source: str,
    ) -> None:
        book = self.books["ORB"]
        orb = self.orb_data[tok]
        sym = orb.symbol
        sector = self.get_sector(sym)

        if CONFIG["REQUIRE_VWAP_ALIGNMENT"] and vwap <= 0:
            return

        if not book.check_common_entry_guards(
            tok, sym, sector, side, raw_price, vwap, orb, CONFIG["ORB_ENTRY_CUTOFF_TIME"]
        ):
            return

        if CONFIG["REQUIRE_VWAP_ALIGNMENT"] and vwap > 0:
            if side == "LONG" and raw_price <= vwap:
                self.log_skipped_signal(
                    "ORB", sym, side, raw_price, vwap, orb,
                    "VWAP_FILTER_FAILED", f"ltp={raw_price:.2f} <= vwap={vwap:.2f}",
                )
                return
            if side == "SHORT" and raw_price >= vwap:
                self.log_skipped_signal(
                    "ORB", sym, side, raw_price, vwap, orb,
                    "VWAP_FILTER_FAILED", f"ltp={raw_price:.2f} >= vwap={vwap:.2f}",
                )
                return

        nifty_ok, nifty_details = self._check_nifty_regime_orb(side)
        if not nifty_ok:
            self.log_skipped_signal(
                "ORB", sym, side, raw_price, vwap, orb, "NIFTY_REGIME_MISMATCH", nifty_details
            )
            return

        entry_action = "BUY" if side == "LONG" else "SELL"
        est_fill = apply_slippage(raw_price, entry_action)
        sl = self._compute_orb_sl(side, est_fill, orb)
        book.open_position(tok, sym, sector, side, raw_price, sl, vwap, trigger_source, orb)

    def _manage_orb_tick(self, tok: str, ltp: float) -> None:
        book = self.books["ORB"]
        pos = book.positions.get(tok)
        if not pos:
            return

        if (pos.side == "LONG" and ltp <= pos.sl) or (pos.side == "SHORT" and ltp >= pos.sl):
            reason_map = {
                "INITIAL": "STOP_LOSS",
                "BREAKEVEN": "BREAKEVEN_STOP",
                "TRAILING": "TRAILING_STOP",
            }
            book.close_position(tok, ltp, reason_map.get(pos.stage, "STOP_LOSS"))
            return

        if pos.side == "LONG":
            if ltp > pos.best_price:
                pos.best_price = ltp
            r_mult = (pos.best_price - pos.entry_fill) / pos.initial_risk
        else:
            if ltp < pos.best_price:
                pos.best_price = ltp
            r_mult = (pos.entry_fill - pos.best_price) / pos.initial_risk

        if r_mult >= CONFIG["BREAKEVEN_TRIGGER_R"] and pos.stage == "INITIAL":
            est = calculate_intraday_charges(pos.side, pos.entry_fill, pos.entry_fill, pos.qty)
            slip_mult = float(CONFIG.get("BREAKEVEN_SLIPPAGE_MULTIPLIER", 1.5))
            buffer_per_share = (est["total_charges"] / pos.qty) + (
                pos.entry_fill * CONFIG["SLIPPAGE_PCT"] * slip_mult
            )
            if pos.side == "LONG":
                be_sl = round(min(pos.entry_fill + buffer_per_share, ltp - 0.05), 2)
                if be_sl > pos.sl:
                    pos.sl = be_sl
            else:
                be_sl = round(max(pos.entry_fill - buffer_per_share, ltp + 0.05), 2)
                if be_sl < pos.sl:
                    pos.sl = be_sl
            pos.stage = "BREAKEVEN"
            log(f"[ORB | SL -> BREAKEVEN] {pos.symbol} ({pos.side}) reached +{r_mult:.2f}R | New SL: ₹{pos.sl:.2f}")

        if r_mult >= CONFIG["TRAIL_TRIGGER_R"]:
            trail_pct = CONFIG["TRAIL_PCT"]
            old_sl = pos.sl
            if pos.side == "LONG":
                trail_sl = round(pos.best_price * (1.0 - trail_pct), 2)
                if trail_sl > pos.sl:
                    pos.sl = trail_sl
            else:
                trail_sl = round(pos.best_price * (1.0 + trail_pct), 2)
                if trail_sl < pos.sl:
                    pos.sl = trail_sl

            if pos.stage != "TRAILING":
                pos.stage = "TRAILING"
                log(
                    f"[ORB | TRAIL ACTIVE] {pos.symbol} ({pos.side}) at +{r_mult:.2f}R | "
                    f"Best: ₹{pos.best_price:.2f} | Trailing SL: ₹{pos.sl:.2f}"
                )
            elif pos.sl != old_sl:
                log(
                    f"[ORB | TRAIL RATCHET] {pos.symbol} ({pos.side}) | "
                    f"Best: ₹{pos.best_price:.2f} | SL: ₹{old_sl:.2f} -> ₹{pos.sl:.2f}"
                )

    # -------------------------------------------------------------------------
    # STRATEGY B: VWAP MEAN REVERSION ENTRY & TICK MANAGEMENT
    # -------------------------------------------------------------------------
    def _compute_reversion_sl(self, side: str, entry_fill: float, bar: SyntheticCandle) -> float:
        buf = CONFIG["REV_SL_EXTREME_BUFFER_PCT"]
        if side == "LONG":
            raw_sl = bar.low * (1.0 - buf)
            dist_pct = (entry_fill - raw_sl) / entry_fill
            clamped = min(max(dist_pct, CONFIG["REV_SL_MIN_PCT"]), CONFIG["REV_SL_MAX_PCT"])
            return round(entry_fill * (1.0 - clamped), 2)
        else:
            raw_sl = bar.high * (1.0 + buf)
            dist_pct = (raw_sl - entry_fill) / entry_fill
            clamped = min(max(dist_pct, CONFIG["REV_SL_MIN_PCT"]), CONFIG["REV_SL_MAX_PCT"])
            return round(entry_fill * (1.0 + clamped), 2)

    def _evaluate_reversion_candle(
        self,
        tok: str,
        closed_bar: SyntheticCandle,
        live_ltp: float,
        live_vwap: float,
        rsi_val: Optional[float],
    ) -> None:
        t_now = now_ist().time()
        if t_now < CONFIG["REV_START_TIME"] or t_now >= CONFIG["SQUARE_OFF_TIME"]:
            return
        if rsi_val is None or live_vwap <= 0 or closed_bar.vwap <= 0:
            return

        dist_from_vwap = (closed_bar.close - closed_bar.vwap) / closed_bar.vwap
        min_dist = CONFIG["REV_MIN_VWAP_DIST_PCT"]

        side: Optional[str] = None
        if (
            dist_from_vwap >= min_dist
            and rsi_val >= CONFIG["REV_RSI_OVERBOUGHT"]
            and closed_bar.close < closed_bar.open
            and live_ltp > live_vwap
        ):
            side = "SHORT"
        elif (
            dist_from_vwap <= -min_dist
            and rsi_val <= CONFIG["REV_RSI_OVERSOLD"]
            and closed_bar.close > closed_bar.open
            and live_ltp < live_vwap
        ):
            side = "LONG"

        if side is None:
            return

        book = self.books["VWAP_REVERSION"]
        orb = self.orb_data[tok]
        sym = orb.symbol
        sector = self.get_sector(sym)

        if not book.check_common_entry_guards(
            tok, sym, sector, side, live_ltp, live_vwap, orb, CONFIG["REV_ENTRY_CUTOFF_TIME"]
        ):
            return

        nifty_ok, nifty_details = self._check_nifty_guard_reversion(side)
        if not nifty_ok:
            self.log_skipped_signal(
                "VWAP_REVERSION", sym, side, live_ltp, live_vwap, orb,
                "NIFTY_RUNAWAY_TREND", f"{nifty_details}, rsi={rsi_val:.1f}, dist={dist_from_vwap*100:+.2f}%",
            )
            return

        entry_action = "BUY" if side == "LONG" else "SELL"
        est_fill = apply_slippage(live_ltp, entry_action)
        sl = self._compute_reversion_sl(side, est_fill, closed_bar)

        est_qty = book.compute_position_qty(est_fill, sl)
        if est_qty <= 0:
            self.log_skipped_signal(
                "VWAP_REVERSION", sym, side, live_ltp, live_vwap, orb,
                "INSUFFICIENT_BUYING_POWER_OR_MIN_NOTIONAL",
                f"entry={est_fill}, sl={sl}, min_notional={CONFIG.get('MIN_NOTIONAL_PER_TRADE', 0):.0f}",
            )
            return
        est_chg = calculate_intraday_charges(side, est_fill, live_vwap, est_qty)["total_charges"]
        est_slip = (est_fill + live_vwap) * CONFIG["SLIPPAGE_PCT"] * est_qty
        est_friction = est_chg + est_slip
        expected_gross = abs(live_vwap - est_fill) * est_qty
        if expected_gross < est_friction * CONFIG["REV_MIN_REWARD_TO_FRICTION"]:
            self.log_skipped_signal(
                "VWAP_REVERSION", sym, side, live_ltp, live_vwap, orb,
                "FRICTION_HURDLE_TOO_HIGH",
                f"target_gross=₹{expected_gross:.0f} < {CONFIG['REV_MIN_REWARD_TO_FRICTION']}x friction=₹{est_friction:.0f}",
            )
            return

        trigger = f"VWAP_{dist_from_vwap*100:+.2f}%_RSI_{rsi_val:.0f}"
        book.open_position(tok, sym, sector, side, live_ltp, sl, live_vwap, trigger, orb)

    def _manage_reversion_tick(self, tok: str, ltp: float, vwap: float) -> None:
        book = self.books["VWAP_REVERSION"]
        pos = book.positions.get(tok)
        if not pos:
            return

        if (pos.side == "LONG" and ltp <= pos.sl) or (pos.side == "SHORT" and ltp >= pos.sl):
            reason = "BREAKEVEN_STOP" if pos.stage == "BREAKEVEN" else "STOP_LOSS"
            book.close_position(tok, ltp, reason)
            return

        if vwap > 0:
            if (pos.side == "LONG" and ltp >= vwap) or (pos.side == "SHORT" and ltp <= vwap):
                book.close_position(tok, ltp, "VWAP_TARGET_HIT")
                return

        if pos.stage == "INITIAL" and pos.entry_vwap > 0:
            init_gap = abs(pos.entry_vwap - pos.entry_fill)
            if init_gap > 0:
                progress = (
                    (ltp - pos.entry_fill) / init_gap
                    if pos.side == "LONG"
                    else (pos.entry_fill - ltp) / init_gap
                )
                if progress >= CONFIG["REV_BE_PROGRESS_PCT"]:
                    est = calculate_intraday_charges(pos.side, pos.entry_fill, pos.entry_fill, pos.qty)
                    slip_mult = float(CONFIG.get("BREAKEVEN_SLIPPAGE_MULTIPLIER", 1.5))
                    buffer_per_share = (est["total_charges"] / pos.qty) + (
                        pos.entry_fill * CONFIG["SLIPPAGE_PCT"] * slip_mult
                    )
                    if pos.side == "LONG":
                        be_sl = round(min(pos.entry_fill + buffer_per_share, ltp - 0.05), 2)
                        if be_sl > pos.sl:
                            pos.sl = be_sl
                    else:
                        be_sl = round(max(pos.entry_fill - buffer_per_share, ltp + 0.05), 2)
                        if be_sl < pos.sl:
                            pos.sl = be_sl
                    pos.stage = "BREAKEVEN"
                    log(
                        f"[VWAP_REVERSION | SL -> BREAKEVEN] {pos.symbol} ({pos.side}) "
                        f"covered {progress*100:.0f}% to VWAP | New SL: ₹{pos.sl:.2f}"
                    )

    # -------------------------------------------------------------------------
    # Shared Synthetic Candle Aggregator & Tick Processing
    # -------------------------------------------------------------------------
    def _update_candle_and_handle_close(
        self,
        tok: str,
        ltp: float,
        vwap: float,
        volume: int,
        tick_dt: datetime,
    ) -> None:
        tf = max(1, int(CONFIG["CONFIRMATION_CANDLE_MINUTES"]))
        bucket = (tick_dt.hour, (tick_dt.minute // tf) * tf)
        current = self.active_candles.get(tok)

        if current is None:
            self.active_candles[tok] = SyntheticCandle(
                bucket=bucket, open=ltp, high=ltp, low=ltp, close=ltp,
                vwap=vwap, volume=volume, close_time=tick_dt,
            )
            return

        if bucket == current.bucket:
            current.high = max(current.high, ltp)
            current.low = min(current.low, ltp)
            current.close = ltp
            current.vwap = vwap
            current.volume = volume
            current.close_time = tick_dt
            return

        closed_bar = current
        self.active_candles[tok] = SyntheticCandle(
            bucket=bucket, open=ltp, high=ltp, low=ltp, close=ltp,
            vwap=vwap, volume=volume, close_time=tick_dt,
        )

        rsi_val = self.rsi_trackers[tok].update(closed_bar.close)

        t_now = tick_dt.time()
        if t_now < CONFIG["ORB_END_TIME"] or t_now >= CONFIG["SQUARE_OFF_TIME"]:
            return

        orb_book = self.books["ORB"]
        orb_pos = orb_book.positions.get(tok)
        if (
            orb_pos
            and orb_pos.stage == "TRAILING"
            and CONFIG["TRAIL_EXIT_ON_VWAP_CROSS"]
            and closed_bar.vwap > 0
        ):
            if orb_pos.side == "LONG" and closed_bar.close < closed_bar.vwap:
                orb_book.close_position(tok, ltp, "VWAP_TRAIL_EXIT")
                orb_pos = None
            elif orb_pos.side == "SHORT" and closed_bar.close > closed_bar.vwap:
                orb_book.close_position(tok, ltp, "VWAP_TRAIL_EXIT")
                orb_pos = None

        if CONFIG["REQUIRE_CANDLE_CLOSE"] and self.orb_finalized and orb_pos is None:
            orb = self.orb_data.get(tok)
            if orb and orb.locked and orb.eligible:
                buf = CONFIG["BREAKOUT_BUFFER_PCT"]
                if closed_bar.close >= orb.high * (1.0 + buf):
                    self._try_enter_orb(tok, "LONG", ltp, vwap, f"{tf}M_CLOSE")
                elif closed_bar.close <= orb.low * (1.0 - buf):
                    self._try_enter_orb(tok, "SHORT", ltp, vwap, f"{tf}M_CLOSE")

        self._evaluate_reversion_candle(tok, closed_bar, ltp, vwap, rsi_val)

    def on_tick(self, message: Dict[str, Any]) -> None:
        if self.shutdown_event.is_set():
            return
        if not isinstance(message, dict) or "token" not in message or "last_traded_price" not in message:
            return

        tok = str(message["token"])
        ltp = float(message["last_traded_price"]) / 100.0
        if ltp <= 0:
            return

        raw_atp = message.get("average_traded_price") or 0
        vwap = float(raw_atp) / 100.0 if raw_atp else 0.0
        vol = int(message.get("volume_trade_for_the_day") or 0)

        tick_dt = now_ist()
        t_now = tick_dt.time()

        with self.lock:
            self.latest_ticks[tok] = {"ltp": ltp, "vwap": vwap, "volume": float(vol)}

            if tok == self.nifty_token:
                if t_now >= CONFIG["MARKET_OPEN_TIME"]:
                    self.nifty_twap_sum += ltp
                    self.nifty_twap_count += 1
                if CONFIG["MARKET_OPEN_TIME"] <= t_now < CONFIG["ORB_END_TIME"] and not self.nifty_orb.locked:
                    if self.nifty_orb.open_price == 0.0:
                        self.nifty_orb.open_price = ltp
                        self.nifty_orb.first_tick_time = t_now
                    self.nifty_orb.high = max(self.nifty_orb.high, ltp)
                    self.nifty_orb.low = min(self.nifty_orb.low, ltp)
                    self.nifty_orb.close_price = ltp
                    self.nifty_orb.tick_count += 1
                return

            if tok not in self.watchlist:
                return

            if t_now < CONFIG["MARKET_OPEN_TIME"] or t_now >= CONFIG["SQUARE_OFF_TIME"]:
                return

            if t_now < CONFIG["ORB_END_TIME"]:
                orb = self.orb_data[tok]
                if not orb.locked:
                    if orb.open_price == 0.0:
                        orb.open_price = ltp
                        orb.first_tick_time = t_now
                    orb.high = max(orb.high, ltp)
                    orb.low = min(orb.low, ltp)
                    orb.close_price = ltp
                    orb.orb_volume = max(orb.orb_volume, vol)
                    orb.tick_count += 1
                self._update_candle_and_handle_close(tok, ltp, vwap, vol, tick_dt)
                return

            if tok in self.books["ORB"].positions:
                self._manage_orb_tick(tok, ltp)
            if tok in self.books["VWAP_REVERSION"].positions:
                self._manage_reversion_tick(tok, ltp, vwap)

            self._update_candle_and_handle_close(tok, ltp, vwap, vol, tick_dt)

            if not CONFIG["REQUIRE_CANDLE_CLOSE"] and self.orb_finalized and tok not in self.books["ORB"].positions:
                orb = self.orb_data[tok]
                if orb.locked and orb.eligible:
                    buf = CONFIG["BREAKOUT_BUFFER_PCT"]
                    if ltp >= orb.high * (1.0 + buf):
                        self._try_enter_orb(tok, "LONG", ltp, vwap, "TICK_BUF")
                    elif ltp <= orb.low * (1.0 - buf):
                        self._try_enter_orb(tok, "SHORT", ltp, vwap, "TICK_BUF")

            for book in self.books.values():
                book.update_drawdown_and_circuit_breaker()

    # -------------------------------------------------------------------------
    # Square-Off, Persistent State Commit, Scoreboard & Shutdown
    # -------------------------------------------------------------------------
    def square_off_all(self, reason: str) -> None:
        with self.lock:
            for book in self.books.values():
                book.square_off_all(reason)

    def _update_and_persist_state(self, reason: str) -> Tuple[Dict[str, Dict[str, Any]], bool]:
        today_str = now_ist().strftime("%Y-%m-%d")
        summaries: Dict[str, Dict[str, Any]] = {}
        had_live_session = bool(self.latest_ticks)
        is_new_session = (
            had_live_session
            and self.paper_state.get("last_session_date") != today_str
            and reason != "STARTED_AFTER_SQUARE_OFF"
        )

        for name, book in self.books.items():
            metrics = book.compute_daily_metrics()
            summaries[name] = metrics
            if had_live_session and reason != "STARTED_AFTER_SQUARE_OFF":
                st = self.paper_state["strategies"][name]
                st["current_balance"] = round(book.current_equity, 2)
                st["cumulative_trades"] += metrics["total"]
                st["cumulative_wins"] += metrics["wins"]
                st["cumulative_losses"] += metrics["losses"]
                st["cumulative_net_pnl"] = round(st["cumulative_net_pnl"] + metrics["net_pnl"], 2)
                st["cumulative_charges"] = round(st["cumulative_charges"] + metrics["charges"], 2)
                st["cumulative_slippage"] = round(st["cumulative_slippage"] + metrics["slippage"], 2)
                if is_new_session:
                    st["sessions_completed"] += 1

        if had_live_session and reason != "STARTED_AFTER_SQUARE_OFF":
            self.paper_state["last_session_date"] = today_str
            save_paper_state(CONFIG["STATE_FILE"], self.paper_state)

        return summaries, had_live_session

    def print_daily_scoreboard(self, summaries: Dict[str, Dict[str, Any]]) -> None:
        orb = summaries["ORB"]
        rev = summaries["VWAP_REVERSION"]
        orb_st = self.paper_state["strategies"]["ORB"]
        rev_st = self.paper_state["strategies"]["VWAP_REVERSION"]

        orb_cum_roi = ((orb_st["current_balance"] / orb_st["starting_capital"]) - 1.0) * 100.0
        rev_cum_roi = ((rev_st["current_balance"] / rev_st["starting_capital"]) - 1.0) * 100.0

        rows = [
            ("Session Date", now_ist().strftime("%Y-%m-%d"), f"Day {orb_st['sessions_completed']}"),
            ("Starting Day Balance", f"₹{self.books['ORB'].starting_day_balance:,.2f}", f"₹{self.books['VWAP_REVERSION'].starting_day_balance:,.2f}"),
            ("Trades (W / L)", f"{orb['total']} ({orb['wins']}W / {orb['losses']}L)", f"{rev['total']} ({rev['wins']}W / {rev['losses']}L)"),
            ("Win Rate", f"{orb['win_rate']:.1f}%", f"{rev['win_rate']:.1f}%"),
            ("Raw Gross P&L", f"₹{orb['raw_gross']:+,.2f}", f"₹{rev['raw_gross']:+,.2f}"),
            ("Friction (Chg + Slip)", f"₹{orb['friction']:,.2f}", f"₹{rev['friction']:,.2f}"),
            ("Today Net P&L", f"₹{orb['net_pnl']:+,.2f} ({orb['roi_pct']:+.2f}%)", f"₹{rev['net_pnl']:+,.2f} ({rev['roi_pct']:+.2f}%)"),
            ("Profit Factor", orb["pf_str"], rev["pf_str"]),
            ("Max Intraday DD", f"₹{orb['max_dd']:,.2f} ({orb['dd_pct']:.2f}%)", f"₹{rev['max_dd']:,.2f} ({rev['dd_pct']:.2f}%)"),
            ("Circuit Breaker", "YES" if orb["cb"] else "NO", "YES" if rev["cb"] else "NO"),
            ("Cumulative Balance", f"₹{orb_st['current_balance']:,.2f} ({orb_cum_roi:+.2f}%)", f"₹{rev_st['current_balance']:,.2f} ({rev_cum_roi:+.2f}%)"),
            ("Cumulative Trades", str(orb_st["cumulative_trades"]), str(rev_st["cumulative_trades"])),
        ]

        sep = "+" + "-" * 24 + "+" + "-" * 28 + "+" + "-" * 28 + "+"
        print("\n" + sep, flush=True)
        print(f"| {'METRIC':<22} | {'ORB (MOMENTUM)':<26} | {'VWAP_REVERSION (FADE)':<26} |", flush=True)
        print(sep, flush=True)
        for k, v1, v2 in rows:
            print(f"| {k:<22} | {v1:<26} | {v2:<26} |", flush=True)
        print(sep, flush=True)
        print(f"Filtered / Skipped Setups Logged Today: {self.skipped_count}\n", flush=True)

    def graceful_shutdown(self, reason: str, ws_holder: Optional[Dict[str, Any]] = None) -> None:
        with self.lock:
            if self._shutdown_done:
                return
            self._shutdown_done = True
            self.shutdown_event.set()

        log(f"Initiating graceful shutdown ({reason})...")
        self.square_off_all(reason)

        with self.lock:
            summaries, had_live_session = self._update_and_persist_state(reason)
            self.print_daily_scoreboard(summaries)

        if had_live_session and reason != "STARTED_AFTER_SQUARE_OFF":
            self.notifier.flush(timeout=15.0)
            self.notifier.notify_eod_summary(
                now_ist().strftime("%Y-%m-%d"),
                summaries,
                self.paper_state,
            )
        elif not had_live_session and reason != "STARTED_AFTER_SQUARE_OFF":
            log("No live market ticks received (likely NSE holiday); skipped session increment & EOD Discord summary.")

        if ws_holder and ws_holder.get("sws") is not None:
            try:
                ws_holder["sws"].close_connection()
            except Exception as exc:
                log(f"WebSocket close warning: {exc}")

        log(
            f"Saved: {CONFIG['STATE_FILE']}, {CONFIG['MASTER_LEDGER_CSV']}, "
            f"{CONFIG['TRADE_REPORT_CSV']}, {CONFIG['SKIPPED_SIGNALS_CSV']}"
        )


# =============================================================================
# BACKGROUND SCHEDULER / WATCHDOG & AUTO-RECONNECTING WEBSOCKET RUNNER
# =============================================================================
def start_background_threads(
    engine: DualStrategyEngine,
    ws_holder: Dict[str, Any],
) -> None:
    def orb_scheduler_worker() -> None:
        while not engine.shutdown_event.is_set() and not engine.orb_finalized:
            now = now_ist()
            target = now.replace(
                hour=CONFIG["ORB_END_TIME"].hour,
                minute=CONFIG["ORB_END_TIME"].minute,
                second=CONFIG["ORB_BACKFILL_DELAY_SEC"],
                microsecond=0,
            )
            if now >= target:
                engine.finalize_orb_and_rank_watchlist()
                return
            time.sleep(1.0)

    def watchdog_worker() -> None:
        while not engine.shutdown_event.is_set():
            if now_ist().time() >= CONFIG["SQUARE_OFF_TIME"]:
                sq_lbl = CONFIG["SQUARE_OFF_TIME"].strftime("%H:%M")
                engine.graceful_shutdown(f"{sq_lbl}_WATCHDOG_SQUARE_OFF", ws_holder)
                time.sleep(5)
                os._exit(0)
            time.sleep(CONFIG["WATCHDOG_POLL_SEC"])

    threading.Thread(target=orb_scheduler_worker, name="ORBFinalizer", daemon=True).start()
    threading.Thread(target=watchdog_worker, name="SquareOffWatchdog", daemon=True).start()


def run_websocket_with_reconnect(
    session_mgr: AngelSessionManager,
    engine: DualStrategyEngine,
    ws_holder: Dict[str, Any],
) -> None:
    sub_tokens = list(engine.watchlist.keys())
    if CONFIG["USE_NIFTY_REGIME_FILTER"] and engine.nifty_token not in sub_tokens:
        sub_tokens.append(engine.nifty_token)

    token_list = [{"exchangeType": 1, "tokens": sub_tokens}]
    backoff = CONFIG["WS_RECONNECT_BASE_DELAY_SEC"]

    while not engine.shutdown_event.is_set():
        if now_ist().time() >= CONFIG["SQUARE_OFF_TIME"]:
            sq_lbl = CONFIG["SQUARE_OFF_TIME"].strftime("%H:%M")
            engine.graceful_shutdown(f"{sq_lbl}_AUTO_SQUARE_OFF", ws_holder)
            break

        try:
            sws = SmartWebSocketV2(
                session_mgr.auth_token,
                session_mgr.api_key,
                session_mgr.client_id,
                session_mgr.feed_token,
                max_retry_attempt=2,
                retry_strategy=0,
                retry_delay=3,
            )
            ws_holder["sws"] = sws

            def on_open(wsapp: Any) -> None:
                nonlocal backoff
                backoff = CONFIG["WS_RECONNECT_BASE_DELAY_SEC"]
                log(f"Connected to NSE Live Stream (Mode 2 Quote) | Subscribing to {len(sub_tokens)} tokens...")
                sws.subscribe("paper_bot_quote", 2, token_list)

            def on_data(wsapp: Any, message: Dict[str, Any]) -> None:
                try:
                    engine.on_tick(message)
                except Exception as exc:
                    log(f"Tick processing error: {exc}")

            def on_error(wsapp: Any, error: Any) -> None:
                log(f"WebSocket error: {error}")

            def on_close(wsapp: Any) -> None:
                if not engine.shutdown_event.is_set():
                    log("WebSocket closed unexpectedly; state preserved for reconnect.")

            sws.on_open = on_open
            sws.on_data = on_data
            sws.on_error = on_error
            sws.on_close = on_close

            sws.connect()
        except Exception as exc:
            log(f"WebSocket runner exception: {exc}")

        if engine.shutdown_event.is_set():
            break

        log(f"Reconnecting in {backoff}s (refreshing session tokens)...")
        time.sleep(backoff)
        backoff = min(backoff * 2, CONFIG["WS_RECONNECT_MAX_DELAY_SEC"])
        try:
            session_mgr.login()
        except Exception as exc:
            log(f"Session refresh failed (will retry): {exc}")


# =============================================================================
# ENTRYPOINT
# =============================================================================
def main() -> None:
    now = now_ist()
    today_str = now.strftime("%Y-%m-%d")
    if today_str in CONFIG.get("NSE_HOLIDAYS", set()) or now.weekday() >= 5:
        log(f"NSE closed on {today_str} (holiday/weekend). Exiting cleanly.")
        return

    init_yfinance_cache()

    api_key = os.environ["API_KEY"]
    client_id = os.environ["CLIENT_ID"]
    mpin = os.environ["MPIN"]
    totp_secret = os.environ["TOTP_SECRET"]
    discord_webhook = os.environ.get("DISCORD_WEBHOOK_URL", "")

    notifier = DiscordNotifier(discord_webhook)
    sq_lbl = CONFIG["SQUARE_OFF_TIME"].strftime("%H:%M")
    if notifier.enabled:
        log(f"Discord webhook alerts ENABLED (trade exits + circuit breakers + {sq_lbl} EOD summary).")
    else:
        log("DISCORD_WEBHOOK_URL not set; running with CSV + GitHub logs only.")

    session_mgr = AngelSessionManager(api_key, client_id, mpin, totp_secret)
    watchlist = resolve_watchlist_tokens(
        session_mgr.smart_api,
        CONFIG["WATCHLIST_SYMBOLS"],
        CONFIG["SYMBOL_ALIASES"],
    )

    engine = DualStrategyEngine(session_mgr, watchlist, notifier)
    ws_holder: Dict[str, Any] = {"sws": None}

    def handle_signal(signum: int, frame: Any) -> None:
        sig_name = signal.Signals(signum).name
        engine.graceful_shutdown(f"SIGNAL_{sig_name}", ws_holder)
        sys.exit(0)

    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)

    if now_ist().time() >= CONFIG["SQUARE_OFF_TIME"]:
        engine.graceful_shutdown("STARTED_AFTER_SQUARE_OFF", ws_holder)
        return

    engine.fetch_historical_rvol_baselines()

    if now_ist().time() >= CONFIG["ORB_END_TIME"]:
        engine.finalize_orb_and_rank_watchlist()

    start_background_threads(engine, ws_holder)
    run_websocket_with_reconnect(session_mgr, engine, ws_holder)

    engine.graceful_shutdown("SESSION_COMPLETE", ws_holder)


if __name__ == "__main__":
    main()
