from datetime import datetime, time as dtime, timedelta, timezone
import os
import time
import pandas as pd
import pyotp
from SmartApi import SmartConnect
from SmartApi.smartWebSocketV2 import SmartWebSocketV2

API_KEY = os.environ["API_KEY"]
CLIENT_ID = os.environ["CLIENT_ID"]
MPIN = os.environ["MPIN"]
TOTP_SECRET = os.environ["TOTP_SECRET"]

IST = timezone(timedelta(hours=5, minutes=30))


def now_ist():
  return datetime.now(IST)


CAPITAL = 100000.0
RISK_PER_TRADE = 0.01  # 1% stop-loss
REWARD_RATIO = 2.0  # 2% target (1:2 R:R)

WATCHLIST = {
    "2885": "RELIANCE",
    "11536": "TCS",
    "1594": "INFY",
    "4963": "ICICIBANK",
    "1333": "HDFCBANK",
}

smartApi = SmartConnect(API_KEY)
totp = pyotp.TOTP(TOTP_SECRET).now()
session = smartApi.generateSession(CLIENT_ID, MPIN, totp)

if not session.get("status"):
  raise RuntimeError(f"Login failed: {session}")

AUTH_TOKEN = session["data"]["jwtToken"]
FEED_TOKEN = smartApi.getfeedToken()
print(f"✅ Logged into Angel One SmartAPI at {now_ist().strftime('%H:%M:%S IST')}")

orb_data = {
    tok: {"high": -1.0, "low": float("inf"), "locked": False}
    for tok in WATCHLIST
}
positions = {}
trade_log = []
latest_prices = {}


def fetch_historical_orb():
  today_str = now_ist().strftime("%Y-%m-%d")
  for tok, sym in WATCHLIST.items():
    if orb_data[tok]["locked"]:
      continue
    try:
      params = {
          "exchange": "NSE",
          "symboltoken": tok,
          "interval": "FIVE_MINUTE",
          "fromdate": f"{today_str} 09:15",
          "todate": f"{today_str} 09:30",
      }
      res = smartApi.getCandleData(params)
      candles = res.get("data") or []
      if candles:
        orb_data[tok]["high"] = max(float(c[2]) for c in candles)
        orb_data[tok]["low"] = min(float(c[3]) for c in candles)
        orb_data[tok]["locked"] = True
        print(
            f"📥 Backfilled {sym} ORB | High: ₹{orb_data[tok]['high']:.2f} |"
            f" Low: ₹{orb_data[tok]['low']:.2f}"
        )
      time.sleep(0.35)
    except Exception as e:
      print(f"⚠️ Historical ORB fetch error for {sym}: {e}")


if now_ist().time() >= dtime(9, 30):
  fetch_historical_orb()


def log_exit(tok, symbol, exit_px, reason):
  pos = positions.pop(tok)
  gross_pnl = (exit_px - pos["entry"]) * pos["qty"]
  charges = (exit_px + pos["entry"]) * pos["qty"] * 0.0004
  net_pnl = round(gross_pnl - charges, 2)
  trade_log.append({
      "timestamp": now_ist().strftime("%Y-%m-%d %H:%M:%S"),
      "symbol": symbol,
      "entry": pos["entry"],
      "exit": exit_px,
      "qty": pos["qty"],
      "gross_pnl": round(gross_pnl, 2),
      "charges": round(charges, 2),
      "net_pnl": net_pnl,
      "reason": reason,
  })
  print(f"🔴 [SELL - {reason}] {symbol} @ ₹{exit_px:.2f} | Net P&L: ₹{net_pnl}")


def process_tick(tok, ltp):
  symbol = WATCHLIST.get(tok)
  if not symbol:
    return
  latest_prices[tok] = ltp
  t_now = now_ist().time()

  if dtime(9, 15) <= t_now < dtime(9, 30):
    orb_data[tok]["high"] = max(orb_data[tok]["high"], ltp)
    orb_data[tok]["low"] = min(orb_data[tok]["low"], ltp)

  elif dtime(9, 30) <= t_now < dtime(15, 15):
    if not orb_data[tok]["locked"] and orb_data[tok]["high"] > 0:
      orb_data[tok]["locked"] = True
      print(
          f"📊 {symbol} 15m ORB Locked | High: ₹{orb_data[tok]['high']:.2f} |"
          f" Low: ₹{orb_data[tok]['low']:.2f}"
      )

    already_traded = any(t["symbol"] == symbol for t in trade_log)
    if (
        tok not in positions
        and not already_traded
        and orb_data[tok]["locked"]
    ):
      if ltp > orb_data[tok]["high"]:
        qty = int((CAPITAL * 0.20) // ltp)
        if qty > 0:
          sl = round(ltp * (1 - RISK_PER_TRADE), 2)
          target = round(ltp * (1 + RISK_PER_TRADE * REWARD_RATIO), 2)
          positions[tok] = {
              "entry": ltp,
              "qty": qty,
              "sl": sl,
              "target": target,
          }
          print(
              f"🟢 [BUY] {symbol} @ ₹{ltp:.2f} | Qty: {qty} | SL: ₹{sl} |"
              f" Target: ₹{target}"
          )

    elif tok in positions:
      pos = positions[tok]
      if ltp <= pos["sl"]:
        log_exit(tok, symbol, ltp, "STOP LOSS")
      elif ltp >= pos["target"]:
        log_exit(tok, symbol, ltp, "TARGET")

  elif t_now >= dtime(15, 15):
    if positions:
      for open_tok in list(positions.keys()):
        sq_px = latest_prices.get(open_tok, positions[open_tok]["entry"])
        log_exit(open_tok, WATCHLIST[open_tok], sq_px, "3:15 AUTO SQUARE-OFF")
    sws.close_connection()


sws = SmartWebSocketV2(AUTH_TOKEN, API_KEY, CLIENT_ID, FEED_TOKEN)


def on_data(wsapp, message):
  if "token" in message and "last_traded_price" in message:
    tok = str(message["token"])
    ltp = float(message["last_traded_price"]) / 100.0
    process_tick(tok, ltp)


def on_open(wsapp):
  print("📡 Connected to Live NSE Tick Stream...")
  token_list = [{"exchangeType": 1, "tokens": list(WATCHLIST.keys())}]
  sws.subscribe("paper_bot_sub", 1, token_list)


def on_error(wsapp, error):
  print(f"⚠️ WebSocket Error: {error}")


def on_close(wsapp):
  pd.DataFrame(trade_log).to_csv("angel_intraday_report.csv", index=False)
  print("💾 Session ended. Saved angel_intraday_report.csv")


sws.on_open = on_open
sws.on_data = on_data
sws.on_error = on_error
sws.on_close = on_close

sws.connect()
