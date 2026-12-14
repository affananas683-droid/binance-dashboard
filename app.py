import requests
import ccxt
import pandas as pd
import streamlit as st
from datetime import datetime

st.set_page_config(page_title="Binance Futures Control Panel", page_icon="🚀", layout="wide")

COINS = ["BTC", "ETH", "SOL", "BNB", "XRP", "DOGE", "ADA", "AVAX", "LINK"]


def fut(coin):
    return f"{coin}/USDT:USDT"  # ccxt symbol for USDT-margined perpetual


# ---------------- Optional password gate (set APP_PASSWORD in .streamlit/secrets.toml) ----------------
def check_password():
    try:
        pw = st.secrets.get("APP_PASSWORD")
    except Exception:
        pw = None
    if not pw or st.session_state.get("authed"):
        return True
    entered = st.text_input("App password", type="password")
    if entered == pw:
        st.session_state.authed = True
        st.rerun()
    elif entered:
        st.error("Wrong password.")
    return False


if not check_password():
    st.stop()

st.title("🚀 Binance Futures Control Panel")

# ---------------- Sidebar ----------------
st.sidebar.header("🔑 Connection")
use_demo = st.sidebar.toggle("Demo mode (fake money)", value=True,
                             help="Uses Binance demo trading. Needs keys from the demo account.")
api_key = st.sidebar.text_input("Binance API Key", type="password")
api_secret = st.sidebar.text_input("Binance API Secret", type="password")
gemini_key = st.sidebar.text_input("Gemini API Key", type="password")

live_ok = True
if not use_demo:
    st.sidebar.error("⚠️ LIVE mode: orders use real money.")
    live_ok = st.sidebar.checkbox("I understand and want to place REAL orders")

st.sidebar.header("⚙️ Scanner")
timeframe = st.sidebar.selectbox("Chart Timeframe", ["15m", "1h", "4h"], index=1)
selected = st.sidebar.multiselect("Coins to scan", COINS, default=["BTC", "ETH", "SOL", "XRP"])


@st.cache_resource(show_spinner=False)
def get_exchange(key, secret, demo):
    ex = ccxt.binanceusdm({
        "apiKey": key or "",
        "secret": secret or "",
        "enableRateLimit": True,
        "options": {"warnOnFetchOpenOrdersWithoutSymbol": False},
    })
    if demo:
        if hasattr(ex, "enable_demo_trading"):
            ex.enable_demo_trading(True)
        else:
            ex.set_sandbox_mode(True)
    ex.load_markets()
    return ex


try:
    ex = get_exchange(api_key, api_secret, use_demo)
except ccxt.BaseError as err:
    st.error(f"Could not connect to Binance: {err}")
    st.stop()


def need_keys():
    if not (api_key and api_secret):
        st.info("Enter your Binance API key and secret in the sidebar to use this tab.")
        return True
    return False


# ---------------- Indicators + AI (from your original code) ----------------
def calculate_indicators(df):
    df = df.copy()
    delta = df["close"].diff()
    gain = delta.clip(lower=0).rolling(window=14).mean()
    loss = -delta.clip(upper=0).rolling(window=14).mean()
    df["rsi"] = 100 - (100 / (1 + gain.div(loss)))
    df.loc[(loss == 0) & (gain > 0), "rsi"] = 100
    df.loc[(loss == 0) & (gain == 0), "rsi"] = 50
    df["ema50"] = df["close"].ewm(span=50, adjust=False).mean()
    return df


def get_ai_signal(symbol, price, rsi, ema50, tf, key):
    url = "https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent"
    trend = "ABOVE 50 EMA (Bullish)" if price > ema50 else "BELOW 50 EMA (Bearish)"
    prompt = f"""You are a strict crypto futures analyst evaluating a possible LONG trade.
Coin: {symbol}
Timeframe: {tf}
Current Futures Price: ${price}
14-Period RSI: {rsi:.2f}
Trend Position: {trend} (50 EMA is ${ema50:.4f})

Recommend BUY MARKET or SKIP. If RSI > 70 or price is bearish without bounce
confirmation, SKIP. If RSI is 40-62 above EMA50, or an oversold bounce (< 35), BUY MARKET.

Respond in exactly this format:
ACTION: [BUY MARKET or SKIP]
TARGET GAIN: [e.g., +1.5% to +3.0% or N/A if SKIP]
ESTIMATED TIME: [e.g., 2 to 6 hours or N/A if SKIP]
REASON: [One short sentence]"""
    try:
        r = requests.post(url, params={"key": key},
                          json={"contents": [{"parts": [{"text": prompt}]}]}, timeout=15)
        r.raise_for_status()
        return r.json()["candidates"][0]["content"]["parts"][0]["text"].strip()
    except (requests.RequestException, KeyError, IndexError, TypeError, ValueError) as err:
        return f"ACTION: ERROR\nTARGET GAIN: N/A\nESTIMATED TIME: N/A\nREASON: Gemini request failed: {err}"


# ---------------- Order logic ----------------
def place_order(symbol, side, otype, margin, lev, mode, limit_price, tp_pct, sl_pct):
    try:
        ex.set_margin_mode(mode, symbol)
    except ccxt.BaseError:
        pass  # already set, or can't change while a position is open
    ex.set_leverage(lev, symbol)

    price = limit_price if otype == "limit" else ex.fetch_ticker(symbol)["last"]
    qty = float(ex.amount_to_precision(symbol, margin * lev / price))
    if qty <= 0:
        raise ValueError("Order size is too small for this coin. Increase margin or leverage.")

    order = ex.create_order(symbol, otype, side, qty, price if otype == "limit" else None)
    msgs = [f"Opened {side.upper()} {qty} {symbol} (order {order['id']})"]

    exit_side = "sell" if side == "buy" else "buy"
    d = 1 if side == "buy" else -1
    if tp_pct > 0:
        tp = float(ex.price_to_precision(symbol, price * (1 + d * tp_pct / 100)))
        ex.create_order(symbol, "market", exit_side, qty, None,
                        {"takeProfitPrice": tp, "reduceOnly": True})
        msgs.append(f"Take profit set at {tp}")
    if sl_pct > 0:
        sl = float(ex.price_to_precision(symbol, price * (1 - d * sl_pct / 100)))
        ex.create_order(symbol, "market", exit_side, qty, None,
                        {"stopLossPrice": sl, "reduceOnly": True})
        msgs.append(f"Stop loss set at {sl}")
    return msgs


tab_scan, tab_trade, tab_pos, tab_acct = st.tabs(
    ["🔍 AI Scanner", "💹 Trade", "📊 Positions & Orders", "💰 Account"])

# ---------------- Scanner ----------------
with tab_scan:
    if st.button("🔍 Scan market", type="primary"):
        if not gemini_key:
            st.error("Enter your Gemini API key in the sidebar.")
        elif not selected:
            st.warning("Select at least one coin in the sidebar.")
        else:
            st.caption(f"Scanned at {datetime.now():%Y-%m-%d %H:%M:%S}")
            cols = st.columns(2)
            for i, coin in enumerate(selected):
                sym = fut(coin)
                with cols[i % 2], st.spinner(f"Analyzing {coin}..."):
                    try:
                        bars = ex.fetch_ohlcv(sym, timeframe=timeframe, limit=100)
                        if len(bars) < 50:
                            raise ValueError("Not enough candles for the 50 EMA.")
                        df = calculate_indicators(pd.DataFrame(
                            bars, columns=["timestamp", "open", "high", "low", "close", "volume"]))
                        price = ex.fetch_ticker(sym).get("last")
                        rsi, ema = df["rsi"].iloc[-1], df["ema50"].iloc[-1]
                        if price is None or pd.isna(rsi) or pd.isna(ema):
                            raise ValueError("Market data is incomplete.")
                        out = get_ai_signal(coin + "/USDT", price, rsi, ema, timeframe, gemini_key)
                        with st.container(border=True):
                            st.subheader(f"{coin}/USDT — ${price:,.4f}")
                            st.text(f"RSI ({timeframe}): {rsi:.1f}  |  50 EMA: ${ema:,.4f}")
                            (st.success if "ACTION: BUY MARKET" in out
                             else st.warning if "ACTION: SKIP" in out else st.error)(out)
                    except (ccxt.BaseError, ValueError, KeyError) as err:
                        st.error(f"Could not analyze {coin}: {err}")

# ---------------- Trade ----------------
with tab_trade:
    if not need_keys():
        with st.form("order_form"):
            c1, c2, c3 = st.columns(3)
            coin = c1.selectbox("Coin", COINS)
            direction = c2.radio("Direction", ["Long (buy)", "Short (sell)"], horizontal=True)
            otype = c3.radio("Order type", ["Market", "Limit"], horizontal=True)
            c4, c5, c6 = st.columns(3)
            margin = c4.number_input("Margin (USDT)", min_value=1.0, value=10.0, step=1.0)
            lev = c5.slider("Leverage", 1, 50, 5)
            mode = c6.selectbox("Margin mode", ["isolated", "cross"])
            c7, c8, c9 = st.columns(3)
            limit_price = c7.number_input("Limit price (limit orders)", min_value=0.0,
                                          value=0.0, format="%.6f")
            tp_pct = c8.number_input("Take profit % price move (0 = none)", min_value=0.0, value=2.0, step=0.5)
            sl_pct = c9.number_input("Stop loss % price move (0 = none)", min_value=0.0, value=1.0, step=0.5)
            st.caption(f"Position size ≈ {margin * lev:,.2f} USDT")
            submitted = st.form_submit_button("🚀 Place order", type="primary")

        if submitted:
            if not live_ok:
                st.error("Tick the live-trading confirmation in the sidebar first.")
            elif otype == "Limit" and limit_price <= 0:
                st.error("Enter a limit price.")
            else:
                try:
                    for m in place_order(fut(coin), "buy" if direction.startswith("Long") else "sell",
                                         otype.lower(), margin, lev, mode, limit_price, tp_pct, sl_pct):
                        st.success(m)
                except (ccxt.BaseError, ValueError) as err:
                    st.error(f"Order failed: {err}")

# ---------------- Positions & orders ----------------
with tab_pos:
    if not need_keys():
        st.button("🔄 Refresh")
        try:
            positions = [p for p in ex.fetch_positions() if float(p.get("contracts") or 0) != 0]
            st.subheader("Open positions")
            if not positions:
                st.info("No open positions.")
            for p in positions:
                with st.container(border=True):
                    c = st.columns([3, 2, 2, 2, 2, 1])
                    c[0].markdown(f"**{p['symbol']}**  \n{p['side'].upper()} · {p.get('leverage')}x")
                    c[1].metric("Size", p["contracts"])
                    c[2].metric("Entry", f"{float(p['entryPrice']):,.4f}")
                    c[3].metric("Mark", f"{float(p.get('markPrice') or 0):,.4f}")
                    c[4].metric("Unrealized PnL", f"{float(p.get('unrealizedPnl') or 0):,.2f}")
                    if c[5].button("Close", key=f"close_{p['symbol']}"):
                        if not live_ok:
                            st.error("Tick the live-trading confirmation first.")
                        else:
                            ex.create_order(p["symbol"], "market",
                                            "sell" if p["side"] == "long" else "buy",
                                            abs(float(p["contracts"])), None, {"reduceOnly": True})
                            st.toast(f"Closed {p['symbol']}")
                            st.rerun()

            st.subheader("Open orders")
            orders = ex.fetch_open_orders()
            if not orders:
                st.info("No open orders.")
            for o in orders:
                c = st.columns([3, 2, 2, 2, 1])
                c[0].write(f"**{o['symbol']}** {o['side'].upper()} {o['type']}")
                c[1].write(f"Qty: {o['amount']}")
                c[2].write(f"Price: {o.get('price') or '-'}")
                c[3].write(f"Trigger: {o.get('triggerPrice') or '-'}")
                if c[4].button("Cancel", key=f"cancel_{o['id']}"):
                    ex.cancel_order(o["id"], o["symbol"])
                    st.toast("Order cancelled")
                    st.rerun()
        except ccxt.BaseError as err:
            st.error(f"Could not load positions/orders: {err}")

# ---------------- Account ----------------
with tab_acct:
    if not need_keys():
        try:
            usdt = ex.fetch_balance().get("USDT", {})
            c1, c2, c3 = st.columns(3)
            c1.metric("Total USDT", f"{float(usdt.get('total') or 0):,.2f}")
            c2.metric("Available", f"{float(usdt.get('free') or 0):,.2f}")
            c3.metric("In use", f"{float(usdt.get('used') or 0):,.2f}")
        except ccxt.BaseError as err:
            st.error(f"Could not load balance: {err}")

st.divider()
st.caption("⚠️ Futures trading with leverage can lose more than you expect. AI signals are "
           "informational only. Test in demo mode first and always use a stop loss.")
this is python code run it as a url web and it should work
