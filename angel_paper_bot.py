"""
Angel One SmartAPI Intraday ORB Paper-Trading Bot (NSE Cash / F&O Liquid Equities)
Strictly PAPER TRADING ONLY — zero live order placement calls.
"""

from __future__ import annotations

import csv
from dataclasses import dataclass, field
from datetime import datetime, time as dtime, timedelta, timezone
import json
import math
import os
import signal
import sys
import threading
import time
from typing import Any, Dict, List, Optional, Tuple
import urllib.request

import pyotp
from SmartApi import SmartConnect
from SmartApi.smartWebSocketV2 import SmartWebSocketV2

# =============================================================================
# STRATEGY & EXECUTION CONFIGURATION
# =============================================================================
CONFIG: Dict[str, Any] = {
    # --- Capital & Position Sizing ---
    "CAPITAL": 100_000.0,
    "RISK_PER_TRADE_PCT": 0.01,            # 1.0% capital risked per trade
    "MAX_NOTIONAL_PCT_PER_STOCK": 0.25,    # Max 25% of capital per position (before MIS multiplier)
    "USE_MIS_LEVERAGE": False,             # Set True to enable 5x intraday MIS margin sizing
    "MIS_LEVERAGE_MULTIPLIER": 5.0,
    "MAX_OPEN_POSITIONS": 4,
    "MAX_TRADES_PER_SYMBOL": 1,

    # --- Watchlist & 09:30 AM "Stocks in Play" Ranking ---
    "WATCHLIST_SYMBOLS": [
        "TATAMOTORS",
        "ADANIENT",
        "TRENT",
        "BAJFINANCE",
        "SBIN",
        "DLF",
        "M&M",
        "INDIGO",
        "JSWSTEEL",
        "ETERNAL",      # Automatically falls back to ZOMATO if needed
        "AXISBANK",
        "TATASTEEL",
        "HINDALCO",
        "BEL",
    ],
    "SYMBOL_ALIASES": {
        "ETERNAL": ["ETERNAL", "ZOMATO"],
    },
    "ENABLE_IN_PLAY_RANKING": True,
    "TOP_N_IN_PLAY": 8,                    # Focus capital on top N ranked stocks at 09:30 AM
    "RVOL_LOOKBACK_DAYS": 5,               # Prior trading days for 09:15-09:30 average volume

    # --- Session Timings (IST) ---
    "MARKET_OPEN_TIME": dtime(9, 15),
    "ORB_END_TIME": dtime(9, 30),
    "ORB_BACKFILL_DELAY_SEC": 5,           # Wait until 09:30:05 so 09:25 bar finalizes on server
    "ENTRY_CUTOFF_TIME": dtime(13, 0),     # Block new entries after 13:00 IST
    "SQUARE_OFF_TIME": dtime(15, 10),      # Forced square-off & clean exit at 15:10 IST

    # --- Confirmation Filters ---
    "ORB_MIN_RANGE_PCT": 0.0035,           # Skip dead chop (< 0.35% 15-min range)
    "ORB_MAX_RANGE_PCT": 0.0180,           # Skip exhausted moves (> 1.80% 15-min range)
    "BREAKOUT_BUFFER_PCT": 0.0010,         # 0.10% buffer beyond ORB High/Low
    "REQUIRE_VWAP_ALIGNMENT": True,        # Price > VWAP for longs, Price < VWAP for shorts
    "REQUIRE_CANDLE_CLOSE": True,          # Confirm breakout on closed synthetic candle
    "CONFIRMATION_CANDLE_MINUTES": 1,      # 1-min (or 5-min) synthetic candle confirmation

    # --- Nifty 50 Index Regime Filter ---
    "USE_NIFTY_REGIME_FILTER": True,
    "NIFTY_TOKEN": "99926000",
    "NIFTY_STRICT_ORB": False,             # False: > ORB Mid & VWAP/TWAP | True: > ORB High / < ORB Low

    # --- Structure-Based Stop-Loss & Dynamic Trailing ---
    "TIGHT_ORB_FULL_SL_THRESHOLD_PCT": 0.0080,  # Use opposite ORB boundary if <= 0.8% away, else ORB midpoint
    "SL_MIN_PCT": 0.0050,                  # Clamp initial SL distance >= 0.50%
    "SL_MAX_PCT": 0.0120,                  # Clamp initial SL distance <= 1.20%
    "BREAKEVEN_TRIGGER_R": 1.0,            # Move SL to breakeven (+ charges/slippage buffer) at +1R
    "TRAIL_TRIGGER_R": 1.5,                # Start dynamic trailing stop above +1.5R
    "TRAIL_PCT": 0.0065,                   # Trail 0.65% behind running high/low
    "TRAIL_EXIT_ON_VWAP_CROSS": True,      # While in trailing mode, exit on confirmed candle close across VWAP

    # --- Daily Circuit Breaker ---
    "DAILY_MAX_DRAWDOWN_PCT": 0.025,       # Halt new entries if realized + unrealized P&L <= -2.5%
    "MAX_CONSECUTIVE_LOSSES": 3,           # Halt new entries after 3 consecutive stop-outs

    # --- Realistic NSE Intraday Costs & Slippage (Angel One) ---
    "SLIPPAGE_PCT": 0.0005,                # 0.05% per side on market fills
    "BROKERAGE_PER_ORDER": 20.0,           # ₹20 flat per executed order (₹40 round-trip)
    "STT_SELL_PCT": 0.00025,               # 0.025% on sell-side turnover
    "NSE_TXN_CHARGE_PCT": 0.0000297,       # 0.00297% on total turnover (NSE cash equity)
    "SEBI_FEE_PCT": 0.000001,              # ₹10 per crore (0.0001%) on total turnover
    "STAMP_DUTY_BUY_PCT": 0.00003,         # 0.003% on buy-side turnover
    "GST_PCT": 0.18,                       # 18% GST on brokerage + exchange txn + SEBI fees

    # --- Output & Operational Settings ---
    "TRADE_REPORT_CSV": "angel_intraday_report.csv",
    "SKIPPED_SIGNALS_CSV": "skipped_signals.csv",
    "SCRIP_MASTER_URL": "https://margincalculator.angelbroking.com/OpenAPI_File/files/OpenAPIScripMaster.json",
    "HIST_API_SLEEP_SEC": 0.35,
    "WS_RECONNECT_BASE_DELAY_SEC": 3,
    "WS_RECONNECT_MAX_DELAY_SEC": 30,
    "WATCHDOG_POLL_SEC": 2,
    "SKIP_LOG_COOLDOWN_SEC": 300,          # Deduplicate repeated dynamic skip logs per 5 min
}

IST = timezone(timedelta(hours=5, minutes=30))

TRADE_CSV_FIELDS = [
    "entry_time",
    "exit_time",
    "symbol",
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


# =============================================================================
# REALISTIC NSE INTRADAY COST & SLIPPAGE ENGINE
# =============================================================================
def apply_slippage(raw_price: float, action: str) -> float:
    """Apply market-order slippage. BUY fills worse (higher), SELL fills worse (lower)."""
    slip = CONFIG["SLIPPAGE_PCT"]
    if action == "BUY":
        return round(raw_price * (1.0 + slip), 2)
    return round(raw_price * (1.0 - slip), 2)


def calculate_intraday_charges(
    side: str,
    entry_fill: float,
    exit_fill: float,
    qty: int,
) -> Dict[str, float]:
    """Model Angel One NSE equity intraday statutory charges and brokerage."""
    if side == "LONG":
        buy_val = entry_fill * qty
        sell_val = exit_fill * qty
    else:
        sell_val = entry_fill * qty
        buy_val = exit_fill * qty

    turnover = buy_val + sell_val
    brokerage = CONFIG["BROKERAGE_PER_ORDER"] * 2.0  # Entry + Exit orders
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
# DATA STRUCTURES
# =============================================================================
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


@dataclass
class SyntheticCandle:
    bucket: Tuple[int, int]  # (hour, bucket_start_minute)
    open: float
    high: float
    low: float
    close: float
    vwap: float
    volume: int
    close_time: datetime


@dataclass
class Position:
    token: str
    symbol: str
    side: str               # "LONG" or "SHORT"
    qty: int
    raw_entry: float
    entry_fill: float
    initial_sl: float
    sl: float
    initial_risk: float     # 1R per share
    best_price: float       # Running favorable extreme since entry
    entry_time: str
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
    """
    Resolve NSE cash (-EQ) symbol tokens from Angel One OpenAPIScripMaster.json,
    falling back to smartApi.searchScrip() for any unresolved symbol.
    Returns {token_str: display_symbol}.
    """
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
# THREAD-SAFE PAPER TRADING ENGINE
# =============================================================================
class PaperTradingEngine:
    def __init__(
        self,
        session_mgr: AngelSessionManager,
        watchlist: Dict[str, str],
    ) -> None:
        self.session_mgr = session_mgr
        self.watchlist = watchlist  # {token: symbol}
        self.nifty_token = CONFIG["NIFTY_TOKEN"]
        self.lock = threading.RLock()
        self.shutdown_event = threading.Event()
        self._shutdown_done = False

        # Market & ORB State (persists across WebSocket reconnects)
        self.orb_data: Dict[str, ORBState] = {
            tok: ORBState(symbol=sym) for tok, sym in watchlist.items()
        }
        self.nifty_orb = ORBState(symbol="NIFTY50")
        self.orb_finalized = False

        self.latest_ticks: Dict[str, Dict[str, float]] = {}
        self.nifty_twap_sum = 0.0
        self.nifty_twap_count = 0

        # Synthetic candle state per token
        self.active_candles: Dict[str, SyntheticCandle] = {}

        # Portfolio, Risk & Logging State
        self.positions: Dict[str, Position] = {}
        self.trades_per_symbol: Dict[str, int] = {sym: 0 for sym in watchlist.values()}
        self.trade_log: List[Dict[str, Any]] = []
        self.skipped_count = 0
        self._skip_dedup: Dict[Tuple[str, str, str], float] = {}

        self.realized_pnl = 0.0
        self.peak_intraday_pnl = 0.0
        self.max_intraday_drawdown = 0.0
        self.consecutive_stop_outs = 0
        self.circuit_breaker_triggered = False
        self.circuit_breaker_reason = ""

        # Initialize crash-safe CSV files with headers immediately
        self._init_csv(CONFIG["TRADE_REPORT_CSV"], TRADE_CSV_FIELDS)
        self._init_csv(CONFIG["SKIPPED_SIGNALS_CSV"], SKIPPED_CSV_FIELDS)

    # -------------------------------------------------------------------------
    # Crash-Safe CSV I/O
    # -------------------------------------------------------------------------
    @staticmethod
    def _init_csv(path: str, fieldnames: List[str]) -> None:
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

    def _log_skipped_signal(
        self,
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
        dedup_key = (symbol, side, filter_reason)
        last_ts = self._skip_dedup.get(dedup_key)
        if last_ts is not None:
            if once_per_session or (now_ts - last_ts) < CONFIG["SKIP_LOG_COOLDOWN_SEC"]:
                return
        self._skip_dedup[dedup_key] = now_ts

        nifty_tick = self.latest_ticks.get(self.nifty_token, {})
        row = {
            "timestamp": now_ist().strftime("%Y-%m-%d %H:%M:%S"),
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

    # -------------------------------------------------------------------------
    # Historical Baseline Volume & Strict < 09:30 ORB Backfill
    # -------------------------------------------------------------------------
    def _parse_candle_time_ist(self, ts_str: str) -> datetime:
        dt = datetime.fromisoformat(ts_str)
        if dt.tzinfo is None:
            return dt.replace(tzinfo=IST)
        return dt.astimezone(IST)

    def fetch_historical_rvol_baselines(self) -> None:
        """Fetch prior N trading days' 09:15-09:30 cumulative volume for each watchlist stock."""
        if not CONFIG["ENABLE_IN_PLAY_RANKING"]:
            return

        today_date = now_ist().date()
        from_date = (today_date - timedelta(days=14)).strftime("%Y-%m-%d")
        to_date = (today_date - timedelta(days=1)).strftime("%Y-%m-%d")
        lookback = CONFIG["RVOL_LOOKBACK_DAYS"]

        log(f"Fetching {lookback}-day 09:15-09:30 volume baselines for RVOL ranking...")
        for tok, sym in self.watchlist.items():
            try:
                params = {
                    "exchange": "NSE",
                    "symboltoken": tok,
                    "interval": "FIVE_MINUTE",
                    "fromdate": f"{from_date} 09:15",
                    "todate": f"{to_date} 09:30",
                }
                res = self.session_mgr.smart_api.getCandleData(params)
                candles = (res or {}).get("data") or []

                daily_orb_vols: Dict[Any, int] = {}
                for c in candles:
                    cdt = self._parse_candle_time_ist(c[0])
                    if cdt.date() < today_date and dtime(9, 15) <= cdt.time() < dtime(9, 30):
                        daily_orb_vols[cdt.date()] = daily_orb_vols.get(cdt.date(), 0) + int(c[5])

                recent_dates = sorted(daily_orb_vols.keys())[-lookback:]
                if recent_dates:
                    avg_vol = sum(daily_orb_vols[d] for d in recent_dates) / len(recent_dates)
                    with self.lock:
                        self.orb_data[tok].avg_hist_orb_volume = avg_vol
                time.sleep(CONFIG["HIST_API_SLEEP_SEC"])
            except Exception as exc:
                log(f"RVOL baseline fetch warning for {sym}: {exc}")

    def _backfill_single_orb(self, tok: str, orb: ORBState) -> None:
        """
        Backfill today's 15-min ORB using FIVE_MINUTE candles strictly filtered to
        09:15 <= timestamp < 09:30 IST (09:15, 09:20, 09:25 bars ONLY).
        """
        today_dt = now_ist().date()
        today_str = today_dt.strftime("%Y-%m-%d")

        for attempt in range(2):
            try:
                params = {
                    "exchange": "NSE",
                    "symboltoken": tok,
                    "interval": "FIVE_MINUTE",
                    "fromdate": f"{today_str} 09:15",
                    "todate": f"{today_str} 09:30",
                }
                res = self.session_mgr.smart_api.getCandleData(params)
                candles = (res or {}).get("data") or []

                # Strict filter: NEVER allow 09:30+ candle into ORB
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
                    return
            except Exception as exc:
                if attempt == 1:
                    log(f"ORB backfill failed for {orb.symbol}: {exc}")
            time.sleep(CONFIG["HIST_API_SLEEP_SEC"])

        # Fallback to tick-accumulated ORB if historical API returned empty
        with self.lock:
            if orb.high > 0 and orb.low < float("inf"):
                orb.locked = True
                log(f"Using tick-accumulated ORB fallback for {orb.symbol}.")

    def finalize_orb_and_rank_watchlist(self) -> None:
        """
        Called once after 09:30:05 IST (or immediately on late startup).
        Backfills exchange-verified ORB bars, applies range filters, and ranks
        top 'stocks in play' by ORB % move and RVOL.
        """
        with self.lock:
            if self.orb_finalized:
                return

        log("Finalizing 15-min ORB (strictly 09:15, 09:20, 09:25 candles)...")

        # Backfill Nifty 50 ORB first
        if CONFIG["USE_NIFTY_REGIME_FILTER"]:
            self._backfill_single_orb(self.nifty_token, self.nifty_orb)
            if self.nifty_orb.locked:
                n_mid = (self.nifty_orb.high + self.nifty_orb.low) / 2.0
                log(
                    f"NIFTY50 ORB Locked | High: {self.nifty_orb.high:.2f} | "
                    f"Mid: {n_mid:.2f} | Low: {self.nifty_orb.low:.2f}"
                )
            else:
                log("WARNING: NIFTY50 ORB could not be locked; regime filter will fail-open.")

        # Backfill all watchlist symbols
        for tok, orb in self.orb_data.items():
            self._backfill_single_orb(tok, orb)
            time.sleep(CONFIG["HIST_API_SLEEP_SEC"])

        # Apply ORB range filter and compute in-play scores
        with self.lock:
            candidates: List[Tuple[str, ORBState]] = []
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

                if orb.range_pct < CONFIG["ORB_MIN_RANGE_PCT"]:
                    orb.eligible = False
                    orb.ineligible_reason = "ORB_RANGE_TOO_NARROW"
                    self._log_skipped_signal(
                        symbol=orb.symbol,
                        side="NONE",
                        ltp=orb.close_price,
                        vwap=0.0,
                        orb=orb,
                        filter_reason="ORB_RANGE_TOO_NARROW",
                        details=f"range={orb.range_pct*100:.2f}% < {CONFIG['ORB_MIN_RANGE_PCT']*100:.2f}%",
                        once_per_session=True,
                    )
                    continue

                if orb.range_pct > CONFIG["ORB_MAX_RANGE_PCT"]:
                    orb.eligible = False
                    orb.ineligible_reason = "ORB_RANGE_TOO_WIDE"
                    self._log_skipped_signal(
                        symbol=orb.symbol,
                        side="NONE",
                        ltp=orb.close_price,
                        vwap=0.0,
                        orb=orb,
                        filter_reason="ORB_RANGE_TOO_WIDE",
                        details=f"range={orb.range_pct*100:.2f}% > {CONFIG['ORB_MAX_RANGE_PCT']*100:.2f}%",
                        once_per_session=True,
                    )
                    continue

                # Composite score combines opening-range expansion and relative volume
                orb.in_play_score = (orb.range_pct * 100.0) * max(orb.rvol, 0.5)
                candidates.append((tok, orb))

            candidates.sort(key=lambda item: item[1].in_play_score, reverse=True)

            if CONFIG["ENABLE_IN_PLAY_RANKING"] and CONFIG["TOP_N_IN_PLAY"]:
                top_n = int(CONFIG["TOP_N_IN_PLAY"])
                for idx, (tok, orb) in enumerate(candidates):
                    if idx >= top_n:
                        orb.eligible = False
                        orb.ineligible_reason = "NOT_IN_PLAY_TOP_N"
                        self._log_skipped_signal(
                            symbol=orb.symbol,
                            side="NONE",
                            ltp=orb.close_price,
                            vwap=0.0,
                            orb=orb,
                            filter_reason="NOT_IN_PLAY_TOP_N",
                            details=f"rank={idx+1}/{len(candidates)}, score={orb.in_play_score:.2f}, rvol={orb.rvol:.2f}x",
                            once_per_session=True,
                        )

            self.orb_finalized = True

            active = [o for o in self.orb_data.values() if o.eligible and o.locked]
            active.sort(key=lambda o: o.in_play_score, reverse=True)
            log(f"Active 'Stocks in Play' ({len(active)} selected):")
            for o in active:
                log(
                    f"  {o.symbol:<12} | H: ₹{o.high:<8.2f} | L: ₹{o.low:<8.2f} | "
                    f"Range: {o.range_pct*100:.2f}% | RVOL: {o.rvol:.2f}x | Score: {o.in_play_score:.2f}"
                )

    # -------------------------------------------------------------------------
    # Risk, Regime & Sizing Helpers
    # -------------------------------------------------------------------------
    def _compute_unrealized_pnl(self) -> float:
        unrealized = 0.0
        for tok, pos in self.positions.items():
            ltp = self.latest_ticks.get(tok, {}).get("ltp", pos.entry_fill)
            if pos.side == "LONG":
                unrealized += (ltp - pos.entry_fill) * pos.qty
            else:
                unrealized += (pos.entry_fill - ltp) * pos.qty
        return unrealized

    def _update_drawdown_and_circuit_breaker(self) -> None:
        total_pnl = self.realized_pnl + self._compute_unrealized_pnl()
        if total_pnl > self.peak_intraday_pnl:
            self.peak_intraday_pnl = total_pnl
        dd = self.peak_intraday_pnl - total_pnl
        if dd > self.max_intraday_drawdown:
            self.max_intraday_drawdown = dd

        if not self.circuit_breaker_triggered:
            max_loss_rupees = CONFIG["CAPITAL"] * CONFIG["DAILY_MAX_DRAWDOWN_PCT"]
            if total_pnl <= -max_loss_rupees:
                self.circuit_breaker_triggered = True
                self.circuit_breaker_reason = (
                    f"Daily drawdown limit hit (P&L ₹{total_pnl:.2f} <= -₹{max_loss_rupees:.2f})"
                )
                log(f"CIRCUIT BREAKER TRIGGERED: {self.circuit_breaker_reason}")
            elif self.consecutive_stop_outs >= CONFIG["MAX_CONSECUTIVE_LOSSES"]:
                self.circuit_breaker_triggered = True
                self.circuit_breaker_reason = (
                    f"{self.consecutive_stop_outs} consecutive stop-outs reached"
                )
                log(f"CIRCUIT BREAKER TRIGGERED: {self.circuit_breaker_reason}")

    def _check_nifty_regime(self, side: str) -> Tuple[bool, str]:
        if not CONFIG["USE_NIFTY_REGIME_FILTER"] or not self.nifty_orb.locked:
            return True, "OK"

        ntick = self.latest_ticks.get(self.nifty_token)
        if not ntick or ntick.get("ltp", 0.0) <= 0:
            return True, "NO_NIFTY_TICK_FAIL_OPEN"

        n_ltp = ntick["ltp"]
        n_vwap = ntick.get("vwap", 0.0)
        # NSE cash index ticks often send ATP = 0; fallback to running intraday TWAP
        n_ref = n_vwap if n_vwap > 0 else (
            self.nifty_twap_sum / self.nifty_twap_count if self.nifty_twap_count > 0 else n_ltp
        )
        n_mid = (self.nifty_orb.high + self.nifty_orb.low) / 2.0

        if side == "LONG":
            orb_ok = (n_ltp > self.nifty_orb.high) if CONFIG["NIFTY_STRICT_ORB"] else (n_ltp >= n_mid)
            if n_ltp >= n_ref and orb_ok:
                return True, "BULLISH_NIFTY"
            return False, f"nifty={n_ltp:.1f}, ref_vwap={n_ref:.1f}, orb_mid={n_mid:.1f}, orb_high={self.nifty_orb.high:.1f}"
        else:
            orb_ok = (n_ltp < self.nifty_orb.low) if CONFIG["NIFTY_STRICT_ORB"] else (n_ltp <= n_mid)
            if n_ltp <= n_ref and orb_ok:
                return True, "BEARISH_NIFTY"
            return False, f"nifty={n_ltp:.1f}, ref_vwap={n_ref:.1f}, orb_mid={n_mid:.1f}, orb_low={self.nifty_orb.low:.1f}"

    def _compute_structure_sl(self, side: str, entry_fill: float, orb: ORBState) -> float:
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

    def _compute_position_qty(self, entry_fill: float, sl: float) -> int:
        sl_dist = abs(entry_fill - sl)
        if sl_dist <= 0 or entry_fill <= 0:
            return 0

        risk_rupees = CONFIG["CAPITAL"] * CONFIG["RISK_PER_TRADE_PCT"]
        qty_by_risk = math.floor(risk_rupees / sl_dist)

        leverage = CONFIG["MIS_LEVERAGE_MULTIPLIER"] if CONFIG["USE_MIS_LEVERAGE"] else 1.0
        total_buying_power = CONFIG["CAPITAL"] * leverage
        used_notional = sum(p.entry_fill * p.qty for p in self.positions.values())
        free_buying_power = max(0.0, total_buying_power - used_notional)

        per_stock_cap = CONFIG["CAPITAL"] * CONFIG["MAX_NOTIONAL_PCT_PER_STOCK"] * leverage
        usable_notional = min(per_stock_cap, free_buying_power)
        qty_by_notional = math.floor(usable_notional / entry_fill)

        return max(0, min(qty_by_risk, qty_by_notional))

    # -------------------------------------------------------------------------
    # Entry, Position Management & Exit Execution (Paper Only)
    # -------------------------------------------------------------------------
    def _try_enter_position(
        self,
        tok: str,
        side: str,
        raw_price: float,
        vwap: float,
        trigger_source: str,
    ) -> None:
        orb = self.orb_data[tok]
        sym = orb.symbol
        t_now = now_ist().time()

        if t_now >= CONFIG["ENTRY_CUTOFF_TIME"]:
            self._log_skipped_signal(
                sym, side, raw_price, vwap, orb, "AFTER_ENTRY_CUTOFF", f"time={t_now.strftime('%H:%M')}", True
            )
            return

        if self.circuit_breaker_triggered:
            self._log_skipped_signal(
                sym, side, raw_price, vwap, orb, "CIRCUIT_BREAKER_ACTIVE", self.circuit_breaker_reason, True
            )
            return

        if tok in self.positions or self.trades_per_symbol.get(sym, 0) >= CONFIG["MAX_TRADES_PER_SYMBOL"]:
            return

        if len(self.positions) >= CONFIG["MAX_OPEN_POSITIONS"]:
            self._log_skipped_signal(
                sym, side, raw_price, vwap, orb, "MAX_OPEN_POSITIONS", f"open={len(self.positions)}"
            )
            return

        # VWAP confirmation
        if CONFIG["REQUIRE_VWAP_ALIGNMENT"] and vwap > 0:
            if side == "LONG" and raw_price <= vwap:
                self._log_skipped_signal(
                    sym, side, raw_price, vwap, orb, "VWAP_FILTER_FAILED", f"ltp={raw_price:.2f} <= vwap={vwap:.2f}"
                )
                return
            if side == "SHORT" and raw_price >= vwap:
                self._log_skipped_signal(
                    sym, side, raw_price, vwap, orb, "VWAP_FILTER_FAILED", f"ltp={raw_price:.2f} >= vwap={vwap:.2f}"
                )
                return

        # Nifty 50 regime confirmation
        nifty_ok, nifty_details = self._check_nifty_regime(side)
        if not nifty_ok:
            self._log_skipped_signal(
                sym, side, raw_price, vwap, orb, "NIFTY_REGIME_MISMATCH", nifty_details
            )
            return

        entry_action = "BUY" if side == "LONG" else "SELL"
        entry_fill = apply_slippage(raw_price, entry_action)
        sl = self._compute_structure_sl(side, entry_fill, orb)
        qty = self._compute_position_qty(entry_fill, sl)
        if qty <= 0:
            self._log_skipped_signal(
                sym, side, raw_price, vwap, orb, "INSUFFICIENT_BUYING_POWER_OR_QTY", f"entry={entry_fill}, sl={sl}"
            )
            return

        initial_risk = abs(entry_fill - sl)
        pos = Position(
            token=tok,
            symbol=sym,
            side=side,
            qty=qty,
            raw_entry=raw_price,
            entry_fill=entry_fill,
            initial_sl=sl,
            sl=sl,
            initial_risk=initial_risk,
            best_price=entry_fill,
            entry_time=now_ist().strftime("%Y-%m-%d %H:%M:%S"),
        )
        self.positions[tok] = pos
        self.trades_per_symbol[sym] = self.trades_per_symbol.get(sym, 0) + 1

        notional = entry_fill * qty
        risk_rs = initial_risk * qty
        log(
            f"[ENTRY {side} | {trigger_source}] {sym} | Qty: {qty} | "
            f"Raw: ₹{raw_price:.2f} -> Fill: ₹{entry_fill:.2f} | "
            f"SL: ₹{sl:.2f} (1R=₹{risk_rs:.0f}) | Notional: ₹{notional:,.0f} | VWAP: ₹{vwap:.2f}"
        )

    def _manage_open_position_tick(self, tok: str, ltp: float) -> None:
        pos = self.positions.get(tok)
        if not pos:
            return

        # 1. Check stop-loss hit first (always tick-level for capital protection)
        if (pos.side == "LONG" and ltp <= pos.sl) or (pos.side == "SHORT" and ltp >= pos.sl):
            reason_map = {
                "INITIAL": "STOP_LOSS",
                "BREAKEVEN": "BREAKEVEN_STOP",
                "TRAILING": "TRAILING_STOP",
            }
            self._close_position(tok, ltp, reason_map.get(pos.stage, "STOP_LOSS"))
            return

        # 2. Update favorable extreme & R-multiple
        if pos.side == "LONG":
            if ltp > pos.best_price:
                pos.best_price = ltp
            r_mult = (pos.best_price - pos.entry_fill) / pos.initial_risk
        else:
            if ltp < pos.best_price:
                pos.best_price = ltp
            r_mult = (pos.entry_fill - pos.best_price) / pos.initial_risk

        # 3. At +1.0R -> Move SL to breakeven (+ estimated charges & exit slippage buffer)
        if r_mult >= CONFIG["BREAKEVEN_TRIGGER_R"] and pos.stage == "INITIAL":
            est = calculate_intraday_charges(pos.side, pos.entry_fill, pos.entry_fill, pos.qty)
            buffer_per_share = (est["total_charges"] / pos.qty) + (pos.entry_fill * CONFIG["SLIPPAGE_PCT"])
            if pos.side == "LONG":
                be_sl = round(min(pos.entry_fill + buffer_per_share, ltp - 0.05), 2)
                if be_sl > pos.sl:
                    pos.sl = be_sl
            else:
                be_sl = round(max(pos.entry_fill - buffer_per_share, ltp + 0.05), 2)
                if be_sl < pos.sl:
                    pos.sl = be_sl
            pos.stage = "BREAKEVEN"
            log(f"[SL -> BREAKEVEN] {pos.symbol} ({pos.side}) reached +{r_mult:.2f}R | New SL: ₹{pos.sl:.2f}")

        # 4. Above +1.5R -> Dynamic trailing stop behind running high/low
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
                    f"[TRAIL ACTIVE] {pos.symbol} ({pos.side}) at +{r_mult:.2f}R | "
                    f"Best: ₹{pos.best_price:.2f} | Trailing SL: ₹{pos.sl:.2f}"
                )
            elif pos.sl != old_sl:
                log(
                    f"[TRAIL RATCHET] {pos.symbol} ({pos.side}) | "
                    f"Best: ₹{pos.best_price:.2f} | SL: ₹{old_sl:.2f} -> ₹{pos.sl:.2f}"
                )

    def _close_position(self, tok: str, raw_exit: float, reason: str) -> None:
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
        if net_pnl < 0 and reason == "STOP_LOSS":
            self.consecutive_stop_outs += 1
        elif net_pnl > 0:
            self.consecutive_stop_outs = 0

        record = {
            "entry_time": pos.entry_time,
            "exit_time": now_ist().strftime("%Y-%m-%d %H:%M:%S"),
            "symbol": pos.symbol,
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
        self._append_csv_row(CONFIG["TRADE_REPORT_CSV"], TRADE_CSV_FIELDS, record)

        log(
            f"[EXIT {pos.side} - {reason}] {pos.symbol} | Raw: ₹{raw_exit:.2f} -> Fill: ₹{exit_fill:.2f} | "
            f"R: {r_realized:+.2f}R | Charges: ₹{charges['total_charges']:.2f} | "
            f"Slip: ₹{slippage_cost:.2f} | Net P&L: ₹{net_pnl:+.2f}"
        )
        self._update_drawdown_and_circuit_breaker()

    # -------------------------------------------------------------------------
    # Synthetic Candle Aggregator & Tick Processing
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

        # Previous candle just closed -> evaluate candle-close triggers
        closed_bar = current
        self.active_candles[tok] = SyntheticCandle(
            bucket=bucket, open=ltp, high=ltp, low=ltp, close=ltp,
            vwap=vwap, volume=volume, close_time=tick_dt,
        )

        # 1. Trailing VWAP cross exit on confirmed candle close
        pos = self.positions.get(tok)
        if (
            pos
            and pos.stage == "TRAILING"
            and CONFIG["TRAIL_EXIT_ON_VWAP_CROSS"]
            and closed_bar.vwap > 0
        ):
            if pos.side == "LONG" and closed_bar.close < closed_bar.vwap:
                self._close_position(tok, ltp, "VWAP_TRAIL_EXIT")
                return
            if pos.side == "SHORT" and closed_bar.close > closed_bar.vwap:
                self._close_position(tok, ltp, "VWAP_TRAIL_EXIT")
                return

        # 2. Confirmed candle-close breakout entry
        if CONFIG["REQUIRE_CANDLE_CLOSE"] and self.orb_finalized:
            orb = self.orb_data.get(tok)
            if not orb or not orb.locked or not orb.eligible:
                return
            buf = CONFIG["BREAKOUT_BUFFER_PCT"]
            long_trigger = orb.high * (1.0 + buf)
            short_trigger = orb.low * (1.0 - buf)

            if closed_bar.close >= long_trigger:
                self._try_enter_position(tok, "LONG", ltp, vwap, f"{tf}M_CLOSE")
            elif closed_bar.close <= short_trigger:
                self._try_enter_position(tok, "SHORT", ltp, vwap, f"{tf}M_CLOSE")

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

            # Track Nifty 50 index state separately
            if tok == self.nifty_token:
                if t_now >= CONFIG["MARKET_OPEN_TIME"]:
                    self.nifty_twap_sum += ltp
                    self.nifty_twap_count += 1
                if CONFIG["MARKET_OPEN_TIME"] <= t_now < CONFIG["ORB_END_TIME"] and not self.nifty_orb.locked:
                    if self.nifty_orb.open_price == 0.0:
                        self.nifty_orb.open_price = ltp
                    self.nifty_orb.high = max(self.nifty_orb.high, ltp)
                    self.nifty_orb.low = min(self.nifty_orb.low, ltp)
                    self.nifty_orb.close_price = ltp
                return

            if tok not in self.watchlist:
                return

            # Pre-09:30 tick fallback accumulation
            if CONFIG["MARKET_OPEN_TIME"] <= t_now < CONFIG["ORB_END_TIME"]:
                orb = self.orb_data[tok]
                if not orb.locked:
                    if orb.open_price == 0.0:
                        orb.open_price = ltp
                    orb.high = max(orb.high, ltp)
                    orb.low = min(orb.low, ltp)
                    orb.close_price = ltp
                    orb.orb_volume = max(orb.orb_volume, vol)
                return

            if t_now >= CONFIG["SQUARE_OFF_TIME"]:
                return

            # Manage open position SL / trailing on every tick
            if tok in self.positions:
                self._manage_open_position_tick(tok, ltp)

            # Update synthetic candle & evaluate candle-close triggers
            self._update_candle_and_handle_close(tok, ltp, vwap, vol, tick_dt)

            # Optional immediate buffered-tick breakout mode (if candle close disabled)
            if not CONFIG["REQUIRE_CANDLE_CLOSE"] and self.orb_finalized and tok not in self.positions:
                orb = self.orb_data[tok]
                if orb.locked and orb.eligible:
                    buf = CONFIG["BREAKOUT_BUFFER_PCT"]
                    if ltp >= orb.high * (1.0 + buf):
                        self._try_enter_position(tok, "LONG", ltp, vwap, "TICK_BUF")
                    elif ltp <= orb.low * (1.0 - buf):
                        self._try_enter_position(tok, "SHORT", ltp, vwap, "TICK_BUF")

            self._update_drawdown_and_circuit_breaker()

    # -------------------------------------------------------------------------
    # Square-Off, Summary & Graceful Shutdown
    # -------------------------------------------------------------------------
    def square_off_all(self, reason: str) -> None:
        with self.lock:
            for open_tok in list(self.positions.keys()):
                pos = self.positions[open_tok]
                sq_px = self.latest_ticks.get(open_tok, {}).get("ltp", pos.raw_entry)
                self._close_position(open_tok, sq_px, reason)

    def print_daily_summary(self) -> None:
        with self.lock:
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

            dd_pct = (self.max_intraday_drawdown / CONFIG["CAPITAL"]) * 100.0
            roi_pct = (net_pnl / CONFIG["CAPITAL"]) * 100.0

            rows = [
                ("Session Date", now_ist().strftime("%Y-%m-%d")),
                ("Total Trades", f"{total} (Wins: {len(wins)}, Losses: {len(losses)})"),
                ("Win Rate", f"{win_rate:.1f}%"),
                ("Gross P&L (Raw)", f"₹{raw_gross:+,.2f}"),
                ("Total Slippage", f"₹{total_slip:,.2f}"),
                ("Total Charges (Brok + Statutory)", f"₹{total_charges:,.2f}"),
                ("Net P&L", f"₹{net_pnl:+,.2f} ({roi_pct:+.2f}%)"),
                ("Profit Factor", pf_str),
                ("Max Intraday Drawdown", f"₹{self.max_intraday_drawdown:,.2f} ({dd_pct:.2f}%)"),
                ("Circuit Breaker Triggered", "YES - " + self.circuit_breaker_reason if self.circuit_breaker_triggered else "NO"),
                ("Filtered / Skipped Setups Logged", str(self.skipped_count)),
            ]

            sep = "+" + "-" * 34 + "+" + "-" * 42 + "+"
            print("\n" + sep, flush=True)
            print(f"| {'DAILY INTRADAY PAPER TRADING SUMMARY':^75} |", flush=True)
            print(sep, flush=True)
            for k, v in rows:
                print(f"| {k:<32} | {v:<40} |", flush=True)
            print(sep + "\n", flush=True)

    def graceful_shutdown(self, reason: str, ws_holder: Optional[Dict[str, Any]] = None) -> None:
        with self.lock:
            if self._shutdown_done:
                return
            self._shutdown_done = True
            self.shutdown_event.set()

        log(f"Initiating graceful shutdown ({reason})...")
        self.square_off_all(reason)
        self.print_daily_summary()

        if ws_holder and ws_holder.get("sws") is not None:
            try:
                ws_holder["sws"].close_connection()
            except Exception as exc:
                log(f"WebSocket close warning: {exc}")

        log(f"Reports flushed: {CONFIG['TRADE_REPORT_CSV']}, {CONFIG['SKIPPED_SIGNALS_CSV']}")


# =============================================================================
# BACKGROUND SCHEDULER / WATCHDOG & AUTO-RECONNECTING WEBSOCKET RUNNER
# =============================================================================
def start_background_threads(
    engine: PaperTradingEngine,
    ws_holder: Dict[str, Any],
) -> None:
    """
    1. ORB Finalizer thread: triggers strict < 09:30 backfill & in-play ranking at 09:30:05 IST.
    2. Watchdog thread: guarantees 15:10 IST square-off & clean process exit even if ticks stall.
    """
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
                engine.graceful_shutdown("15:10_WATCHDOG_SQUARE_OFF", ws_holder)
                # Give main loop a few seconds to exit cleanly; force exit if WS socket hangs
                time.sleep(5)
                os._exit(0)
            time.sleep(CONFIG["WATCHDOG_POLL_SEC"])

    threading.Thread(target=orb_scheduler_worker, name="ORBFinalizer", daemon=True).start()
    threading.Thread(target=watchdog_worker, name="SquareOffWatchdog", daemon=True).start()


def run_websocket_with_reconnect(
    session_mgr: AngelSessionManager,
    engine: PaperTradingEngine,
    ws_holder: Dict[str, Any],
) -> None:
    """
    Maintains a Mode 2 (Quote) SmartWebSocketV2 connection until shutdown_event is set.
    Reconnects with exponential backoff without losing ORB or position state.
    """
    sub_tokens = list(engine.watchlist.keys())
    if CONFIG["USE_NIFTY_REGIME_FILTER"] and engine.nifty_token not in sub_tokens:
        sub_tokens.append(engine.nifty_token)

    token_list = [{"exchangeType": 1, "tokens": sub_tokens}]
    backoff = CONFIG["WS_RECONNECT_BASE_DELAY_SEC"]

    while not engine.shutdown_event.is_set():
        if now_ist().time() >= CONFIG["SQUARE_OFF_TIME"]:
            engine.graceful_shutdown("15:10_AUTO_SQUARE_OFF", ws_holder)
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
    api_key = os.environ["API_KEY"]
    client_id = os.environ["CLIENT_ID"]
    mpin = os.environ["MPIN"]
    totp_secret = os.environ["TOTP_SECRET"]

    session_mgr = AngelSessionManager(api_key, client_id, mpin, totp_secret)
    watchlist = resolve_watchlist_tokens(
        session_mgr.smart_api,
        CONFIG["WATCHLIST_SYMBOLS"],
        CONFIG["SYMBOL_ALIASES"],
    )

    engine = PaperTradingEngine(session_mgr, watchlist)
    ws_holder: Dict[str, Any] = {"sws": None}

    # Register POSIX signal handlers for crash-safe exits (SIGTERM from GitHub Actions, Ctrl+C)
    def handle_signal(signum: int, frame: Any) -> None:
        sig_name = signal.Signals(signum).name
        engine.graceful_shutdown(f"SIGNAL_{sig_name}", ws_holder)
        sys.exit(0)

    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)

    # Exit cleanly if manually triggered after 15:10 IST
    if now_ist().time() >= CONFIG["SQUARE_OFF_TIME"]:
        engine.graceful_shutdown("STARTED_AFTER_SQUARE_OFF", ws_holder)
        return

    # Fetch 5-day 09:15-09:30 historical volume baselines for RVOL ranking
    engine.fetch_historical_rvol_baselines()

    # If started late (>= 09:30:05), backfill ORB and rank watchlist immediately
    if now_ist().time() >= CONFIG["ORB_END_TIME"]:
        engine.finalize_orb_and_rank_watchlist()

    start_background_threads(engine, ws_holder)
    run_websocket_with_reconnect(session_mgr, engine, ws_holder)

    # Final safety flush in case connect loop exited normally
    engine.graceful_shutdown("SESSION_COMPLETE", ws_holder)


if __name__ == "__main__":
    main()
