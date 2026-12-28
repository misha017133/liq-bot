import asyncio
import json
import os
import time
import aiohttp
import websockets
from aiohttp import web
from datetime import datetime, timezone, timedelta


def load_credentials():
    """Берёт токен из env (Infrlo) или из secrets.json (локально)."""
    token = os.environ.get("TG_BOT_TOKEN")
    chat_raw = os.environ.get("TG_CHAT_ID")
    if not token or not chat_raw:
        cfg_path = os.path.join(
            os.path.dirname(os.path.abspath(__file__)), "secrets.json")
        if os.path.exists(cfg_path):
            try:
                with open(cfg_path, "r", encoding="utf-8") as f:
                    cfg = json.load(f)
                token = token or cfg.get("bot_token")
                chat_raw = chat_raw or cfg.get("chat_id")
            except Exception as e:
                print("Ошибка чтения secrets.json:", e)
    if not token or not chat_raw:
        raise SystemExit(
            "ОШИБКА: не задан токен бота!\n"
            "На Infrlo задайте env-переменные TG_BOT_TOKEN и TG_CHAT_ID.\n"
            "Локально — файл secrets.json рядом с bot.py."
        )
    return token, int(chat_raw)


BOT_TOKEN, CHAT_ID = load_credentials()

COINS    = ["BTC", "ETH", "SOL", "LTC", "XRP", "DOGE", "NEAR", "APT",
            "DOT", "OP", "ORDI", "GRAM", "STRK", "NOT", "WIF", "HYPE",
            "ZEC", "SUI", "ENA", "UNI", "LINK", "ADA", "TRX", "AVAX",
            "ARB", "XAU",
            "DASH", "BNB", "AAVE", "XLM", "ICP", "ALGO", "ICNT", "RUNE",
            "WLD", "AKE", "GALA", "ATOM", "JASMY", "FIL", "HBAR", "ONDO",
            "FARTCOIN", "TIA", "WLFI", "INJ"]
SYMBOLS  = [c + "USDT" for c in COINS]
COIN_SET = set(COINS)

THRESHOLDS = {"BTC": 100_000, "ETH": 100_000, "XAU": 100_000}
DEFAULT_THRESHOLD = 70_000
LIQ_FLUSH_SEC = 30
INSTANT_USD   = 1_000_000

TF           = "4h"
RSI_PERIOD   = 14
MACD_FAST    = 12
MACD_SLOW    = 26
MACD_SIGNAL  = 9
ADX_PERIOD   = 14
ATR_PERIOD   = 14
BB_PERIOD    = 20
VOL_PERIOD   = 20
BREAKOUT_LB  = 20
SQUEEZE_BW   = 2.0
VOLSPIKE_MUL = 3.0
ADX_STRONG   = 25.0
CCI_PERIOD   = 20
STOCH_K      = 14
STOCH_SMOOTH = 3

DIV_LOOKBACK     = 20
DIV_RECENT_BARS  = 5
DIV_PRICE_MIN    = 0.5

TOP_MOVERS   = 5
TOP_ATTN     = 5
TOP_INTERP   = 5
TOP_DIV      = 5

MAX_TG_LEN   = 3400


def threshold_for(coin):
    return THRESHOLDS.get(coin, DEFAULT_THRESHOLD)


BINANCE = "https://fapi.binance.com"
BYBIT   = "https://api.bybit.com"
OKX     = "https://www.okx.com"

q = asyncio.Queue(maxsize=2000)

_prev_oi     = {}
_prev_price  = {}
_prev_sum_oi = {}
_prev_volume = {}
_prev_ls     = {}
_liq_acc     = {}
_liq_buf     = {}
_okx_ctval   = {}


def _f(x, default=0.0):
    try:
        return float(x)
    except (TypeError, ValueError):
        return default


def tg_len(s):
    return len(s.encode("utf-16-le")) // 2


def fmt_price(p):
    if p >= 1000: return f"${p:,.2f}"
    if p >= 1:    return f"${p:,.4f}"
    if p >= 0.01: return f"${p:.5f}"
    if p >= 0.0001: return f"${p:.6f}"
    return f"${p:.8f}"


def fmt_usd(x):
    if x >= 1e9: return f"${x/1e9:.2f} млрд"
    if x >= 1e6: return f"${x/1e6:.2f} млн"
    return f"${x:,.0f}"


def fmt_qty(x):
    if x >= 1000: return f"{x:,.0f}"
    if x >= 1:    return f"{x:.2f}"
    if x >= 0.01: return f"{x:.4f}"
    return f"{x:.6f}"


def fmt_macd(v):
    if v is None: return "—"
    av = abs(v)
    if av >= 100:    return f"{v:+.2f}"
    if av >= 1:      return f"{v:+.3f}"
    if av >= 0.01:   return f"{v:+.4f}"
    if av >= 0.0001: return f"{v:+.5f}"
    return f"{v:+.7f}"


def pct_str(pct):
    if pct is None: return ""
    if abs(pct) < 0.05: return " (—)"
    arrow = "↗" if pct >= 0 else "↘"
    return f" ({arrow}{pct:+.1f}%)"


def utc_stamp():
    return datetime.now(timezone.utc).strftime("%d.%m.%Y %H:%M UTC")


def seconds_until_next_report():
    now = datetime.now(timezone.utc)
    hours_to_add = 8 - (now.hour % 8)
    target = now.replace(minute=0, second=0, microsecond=0) + timedelta(hours=hours_to_add)
    if target <= now:
        target += timedelta(hours=8)
    return (target - now).total_seconds()


async def _get(s, url, params=None, timeout=10):
    try:
        async with s.get(url, params=params,
                         timeout=aiohttp.ClientTimeout(total=timeout)) as r:
            if r.status != 200: return None
            return await r.json()
    except Exception:
        return None


# ---------- индикаторы ----------

def pad_to_start(series, total_len):
    if not series:
        return [None] * total_len
    if len(series) >= total_len:
        return series[-total_len:]
    return [None] * (total_len - len(series)) + series


def _ema_series(vals, period):
    if len(vals) < period: return []
    k = 2.0 / (period + 1)
    ema = sum(vals[:period]) / period
    result = [ema]
    for v in vals[period:]:
        ema = v * k + ema * (1 - k)
        result.append(ema)
    return result


def calc_rsi_series(closes, period=14):
    if len(closes) < period + 1: return []
    deltas = [closes[i] - closes[i - 1] for i in range(1, len(closes))]
    gains = [max(d, 0.0) for d in deltas]
    losses = [max(-d, 0.0) for d in deltas]
    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period
    result = []
    if avg_loss == 0:
        result.append(100.0)
    else:
        rs = avg_gain / avg_loss
        result.append(100.0 - 100.0 / (1.0 + rs))
    for i in range(period, len(deltas)):
        avg_gain = (avg_gain * (period - 1) + gains[i]) / period
        avg_loss = (avg_loss * (period - 1) + losses[i]) / period
        if avg_loss == 0:
            result.append(100.0)
        else:
            rs = avg_gain / avg_loss
            result.append(100.0 - 100.0 / (1.0 + rs))
    return result


def calc_macd_series(closes, fast=12, slow=26, signal=9):
    if len(closes) < slow + signal:
        return [], [], []
    ema_fast = _ema_series(closes, fast)
    ema_slow = _ema_series(closes, slow)
    if not ema_fast or not ema_slow:
        return [], [], []
    offset = slow - fast
    if offset >= len(ema_fast):
        return [], [], []
    macd_line = [ema_fast[i + offset] - ema_slow[i] for i in range(len(ema_slow))]
    if len(macd_line) < signal:
        return [], [], []
    signal_line = _ema_series(macd_line, signal)
    if not signal_line:
        return [], [], []
    hist = [macd_line[i + signal - 1] - signal_line[i]
            for i in range(len(signal_line))]
    return macd_line, signal_line, hist


def calc_atr(highs, lows, closes, period=14):
    if len(closes) < period + 1: return None
    trs = []
    for i in range(1, len(closes)):
        h, l, pc = highs[i], lows[i], closes[i-1]
        trs.append(max(h - l, abs(h - pc), abs(l - pc)))
    if len(trs) < period: return None
    atr = sum(trs[:period]) / period
    for v in trs[period:]:
        atr = (atr * (period - 1) + v) / period
    return atr


def calc_adx(highs, lows, closes, period=14):
    if len(closes) < period * 2: return None
    tr_list, plus_dm, minus_dm = [], [], []
    for i in range(1, len(closes)):
        h, l, pc = highs[i], lows[i], closes[i-1]
        tr_list.append(max(h - l, abs(h - pc), abs(l - pc)))
        up = h - highs[i-1]
        down = lows[i-1] - l
        plus_dm.append(up if (up > down and up > 0) else 0.0)
        minus_dm.append(down if (down > up and down > 0) else 0.0)

    def wilder(vals, period):
        if len(vals) < period: return []
        result = [sum(vals[:period])]
        for v in vals[period:]:
            result.append(result[-1] - result[-1] / period + v)
        return result

    atr_s = wilder(tr_list, period)
    pdi_s = wilder(plus_dm, period)
    mdi_s = wilder(minus_dm, period)
    if not atr_s or not pdi_s or not mdi_s: return None

    pdi = [100 * p / a if a > 0 else 0 for p, a in zip(pdi_s, atr_s)]
    mdi = [100 * m / a if a > 0 else 0 for m, a in zip(mdi_s, atr_s)]
    dx = [100 * abs(p - m) / (p + m) if (p + m) > 0 else 0
          for p, m in zip(pdi, mdi)]
    if len(dx) < period: return None
    adx_val = sum(dx[:period]) / period
    for v in dx[period:]:
        adx_val = (adx_val * (period - 1) + v) / period
    return adx_val


def calc_bollinger(closes, period=20):
    if len(closes) < period: return None
    recent = closes[-period:]
    sma = sum(recent) / period
    variance = sum((x - sma) ** 2 for x in recent) / period
    std = variance ** 0.5
    upper = sma + 2 * std
    lower = sma - 2 * std
    width = (upper - lower) / sma * 100 if sma > 0 else 0.0
    last = closes[-1]
    pct_b = (last - lower) / (upper - lower) if (upper - lower) > 0 else 0.5
    return {"pct_b": pct_b, "bandwidth": width}


def calc_bollinger_series(closes, period=20):
    if len(closes) < period + 1:
        return []
    bandwidths = []
    for i in range(period, len(closes)):
        window = closes[i-period:i]
        sma = sum(window) / period
        if sma <= 0:
            bandwidths.append(0.0)
            continue
        variance = sum((x - sma) ** 2 for x in window) / period
        std = variance ** 0.5
        bandwidths.append((4 * std) / sma * 100)
    return bandwidths


def calc_bb_percentile(bandwidths):
    if not bandwidths or len(bandwidths) < 5:
        return None
    current = bandwidths[-1]
    if current <= 0:
        return None
    rank = sum(1 for x in bandwidths if x < current)
    return rank / len(bandwidths) * 100


def calc_volume_ratio(volumes, period=20):
    if len(volumes) < period + 1: return None
    avg = sum(volumes[-period-1:-1]) / period
    if avg <= 0: return None
    return volumes[-1] / avg


def detect_breakout(closes, lookback=20):
    if len(closes) < lookback + 1: return None
    recent = closes[-lookback-1:-1]
    last = closes[-1]
    if last >= max(recent) * 1.001: return "up"
    if last <= min(recent) * 0.999: return "down"
    return None


def calc_cci_series(highs, lows, closes, period=20):
    if len(closes) < period:
        return []
    result = []
    for i in range(period - 1, len(closes)):
        tps = [(highs[j] + lows[j] + closes[j]) / 3
               for j in range(i - period + 1, i + 1)]
        sma = sum(tps) / period
        mean_dev = sum(abs(tp - sma) for tp in tps) / period
        if mean_dev == 0:
            result.append(0.0)
        else:
            result.append((tps[-1] - sma) / (0.015 * mean_dev))
    return result


def calc_stoch_series(highs, lows, closes, period=14, smooth=3):
    if len(closes) < period:
        return []
    fast_k = []
    for i in range(period - 1, len(closes)):
        high_n = max(highs[i - period + 1:i + 1])
        low_n = min(lows[i - period + 1:i + 1])
        if high_n == low_n:
            fast_k.append(50.0)
        else:
            fast_k.append((closes[i] - low_n) / (high_n - low_n) * 100)
    if smooth <= 1:
        return fast_k
    result = []
    for i in range(smooth - 1, len(fast_k)):
        result.append(sum(fast_k[i - smooth + 1:i + 1]) / smooth)
    return result


def calc_cvd_series(volumes, taker_buys):
    if not volumes or len(volumes) != len(taker_buys):
        return []
    cvd = []
    running = 0.0
    for v, tb in zip(volumes, taker_buys):
        delta = 2 * tb - v
        running += delta
        cvd.append(running)
    return cvd


def detect_single_divergence(prices, indicator,
                              lookback=DIV_LOOKBACK,
                              recent_bars=DIV_RECENT_BARS):
    n = min(len(prices), len(indicator))
    if n < lookback + recent_bars:
        return None
    prices = prices[-n:]
    indicator = indicator[-n:]

    recent_window = [(p, i) for p, i in
                     zip(prices[-recent_bars:], indicator[-recent_bars:])
                     if p is not None and i is not None]
    prev_window = [(p, i) for p, i in
                   zip(prices[-lookback:-recent_bars],
                       indicator[-lookback:-recent_bars])
                   if p is not None and i is not None]

    if not recent_window or not prev_window:
        return None

    prev_max_p, prev_max_i = max(prev_window, key=lambda x: x[0])
    recent_max_p, recent_max_i = max(recent_window, key=lambda x: x[0])

    up_pct = (recent_max_p - prev_max_p) / prev_max_p * 100 if prev_max_p > 0 else 0
    if up_pct >= DIV_PRICE_MIN and recent_max_i < prev_max_i:
        return "bearish"

    prev_min_p, prev_min_i = min(prev_window, key=lambda x: x[0])
    recent_min_p, recent_min_i = min(recent_window, key=lambda x: x[0])

    dn_pct = (prev_min_p - recent_min_p) / prev_min_p * 100 if prev_min_p > 0 else 0
    if dn_pct >= DIV_PRICE_MIN and recent_min_i > prev_min_i:
        return "bullish"

    return None


def estimate_liq_magnets(highs, lows, closes, volumes, current_price):
    if len(closes) < 20 or current_price <= 0:
        return {"above": [], "below": []}
    bin_size = current_price * 0.01
    long_liq = {}
    short_liq = {}
    start = max(0, len(closes) - 40)
    for i in range(start, len(closes)):
        entry = closes[i]
        vol = volumes[i] if i < len(volumes) else 0
        if vol <= 0 or entry <= 0:
            continue
        for mult, weight in ((0.96, 0.5), (0.98, 0.3), (0.99, 0.2)):
            bucket = round(entry * mult / bin_size) * bin_size
            long_liq[bucket] = long_liq.get(bucket, 0) + vol * weight
        for mult, weight in ((1.04, 0.5), (1.02, 0.3), (1.01, 0.2)):
            bucket = round(entry * mult / bin_size) * bin_size
            short_liq[bucket] = short_liq.get(bucket, 0) + vol * weight
    above = [(p, v) for p, v in short_liq.items() if p > current_price * 1.005]
    below = [(p, v) for p, v in long_liq.items() if p < current_price * 0.995]
    above.sort(key=lambda x: -x[1])
    below.sort(key=lambda x: -x[1])
    total_a = sum(v for _, v in above) or 1
    total_b = sum(v for _, v in below) or 1
    above_top = [(p, v / total_a * 100) for p, v in above[:2]]
    below_top = [(p, v / total_b * 100) for p, v in below[:2]]
    return {"above": above_top, "below": below_top}


async def fetch_klines(s, symbol, interval="4h", limit=101):
    j = await _get(s, f"{BINANCE}/fapi/v1/klines",
                   {"symbol": symbol, "interval": interval, "limit": limit})
    if not j or not isinstance(j, list): return None
    try:
        now_ms = int(time.time() * 1000)
        closed = [k for k in j
                  if isinstance(k, list) and len(k) > 9 and _f(k[6]) < now_ms]
        if len(closed) < 2:
            closed = j[:-1] if len(j) > 1 else j
        out = {
            "high":   [_f(k[2]) for k in closed],
            "low":    [_f(k[3]) for k in closed],
            "close":  [_f(k[4]) for k in closed],
            "volume": [_f(k[5]) for k in closed],
            "taker_buy": [_f(k[9]) if (isinstance(k, list) and len(k) > 9) else 0.0
                          for k in closed],
        }
        if len(out["close"]) < 2: return None
        return out
    except Exception:
        return None


# ---------- отправка ----------

async def enqueue(text):
    try:
        q.put_nowait(text)
    except asyncio.QueueFull:
        try: q.get_nowait()
        except asyncio.QueueEmpty: pass
        try: q.put_nowait(text)
        except asyncio.QueueFull: pass


def split_by_utf16(text, limit):
    if tg_len(text) <= limit:
        return [text]
    parts = []
    current = ""
    for line in text.split("\n"):
        candidate = (current + "\n" + line) if current else line
        if tg_len(candidate) > limit:
            if current:
                parts.append(current)
            while tg_len(line) > limit:
                cut = limit
                while cut > 0 and tg_len(line[:cut]) > limit:
                    cut -= 1
                if cut <= 0:
                    cut = 1
                parts.append(line[:cut])
                line = line[cut:]
            current = line
        else:
            current = candidate
    if current:
        parts.append(current)
    return parts


async def sender():
    connector = aiohttp.TCPConnector(ssl=False)
    async with aiohttp.ClientSession(connector=connector) as s:
        while True:
            text = await q.get()
            url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
            for attempt in range(3):
                try:
                    async with s.post(url, json={
                        "chat_id": CHAT_ID, "text": text,
                        "parse_mode": "HTML",
                        "disable_web_page_preview": True,
                    }) as r:
                        if r.status == 200:
                            break
                        body = ""
                        try:
                            body = await r.text()
                        except Exception:
                            pass
                        if r.status == 429:
                            retry = 3
                            try:
                                j = json.loads(body)
                                retry = j.get("parameters", {}).get("retry_after", 3)
                            except Exception: pass
                            await asyncio.sleep(retry)
                            continue
                        print(f"TG ERROR {r.status}: {body[:300]}")
                        if r.status == 400 and "too long" in body.lower():
                            pieces = split_by_utf16(text, MAX_TG_LEN)
                            if len(pieces) > 1:
                                for p in pieces:
                                    await enqueue(p)
                        break
                except Exception as e:
                    print("sender:", e)
                    await asyncio.sleep(3)
            await asyncio.sleep(0.2)


async def _ws_loop(name, url, handler, ping_interval=20, app_ping=False):
    delay = 5
    while True:
        try:
            async with websockets.connect(url, ping_interval=ping_interval) as ws:
                delay = 5
                ka = None
                if app_ping:
                    async def keepalive():
                        while True:
                            await asyncio.sleep(25)
                            try: await ws.send("ping")
                            except Exception: return
                    ka = asyncio.create_task(keepalive())
                try:
                    await handler(ws)
                finally:
                    if ka: ka.cancel()
        except Exception as e:
            print(f"{name}:", e)
            await asyncio.sleep(delay)
            delay = min(delay * 2, 120)


def liq_emoji(side):
    return "🔴" if side == "ШОРТ" else "🟢"


def _display_sym(exchange, coin):
    return f"{coin}-USDT-SWAP" if exchange == "OKX" else f"{coin}USDT"


async def add_liquidation(exchange, coin, side, qty, usd):
    _liq_acc[(coin, side)] = _liq_acc.get((coin, side), 0.0) + usd
    if usd >= INSTANT_USD:
        emoji = liq_emoji(side)
        sym = _display_sym(exchange, coin)
        avg_px = usd / qty if qty > 0 else 0.0
        await enqueue(
            f"⚡ {emoji} <b>{exchange}</b> {sym} · {side} · "
            f"<b>{fmt_usd(usd)}</b>\n"
            f"{fmt_qty(qty)} {coin} @ {fmt_price(avg_px)}"
        )
        return
    key = (exchange, coin, side)
    rec = _liq_buf.get(key)
    if rec is None: _liq_buf[key] = [qty, usd, 1]
    else: rec[0] += qty; rec[1] += usd; rec[2] += 1


async def liq_flusher():
    while True:
        await asyncio.sleep(LIQ_FLUSH_SEC)
        if not _liq_buf: continue
        snapshot = list(_liq_buf.items())
        _liq_buf.clear()
        for (ex, coin, side), (qty, usd, cnt) in snapshot:
            if usd < threshold_for(coin): continue
            avg_px = usd / qty if qty > 0 else 0.0
            emoji = liq_emoji(side)
            sym = _display_sym(ex, coin)
            cnt_str = f" ({cnt} ликв.)" if cnt > 1 else ""
            await enqueue(
                f"{emoji} <b>{ex}</b> {sym} · {side} · "
                f"<b>{fmt_usd(usd)}</b>\n"
                f"{fmt_qty(qty)} {coin} @ {fmt_price(avg_px)}{cnt_str}"
            )


async def binance_liq():
    url = "wss://fstream.binance.com/stream?streams=!forceOrder@arr"
    sym_set = set(SYMBOLS)

    async def handler(ws):
        async for raw in ws:
            o = json.loads(raw).get("data", {}).get("o")
            if not o: continue
            sym = o.get("s")
            if sym not in sym_set: continue
            px, qty = _f(o.get("p")), _f(o.get("q"))
            usd = px * qty
            if usd <= 0 or qty <= 0: continue
            side = "ЛОНГ" if o.get("S") == "SELL" else "ШОРТ"
            await add_liquidation("Binance", sym[:-4], side, qty, usd)

    await _ws_loop("binance_liq", url, handler)


async def bybit_liq():
    url = "wss://stream.bybit.com/v5/public/linear"

    async def handler(ws):
        topics = [f"allLiquidation.{s}" for s in SYMBOLS]
        for i in range(0, len(topics), 10):
            await ws.send(json.dumps({"op": "subscribe", "args": topics[i:i+10]}))
            await asyncio.sleep(0.3)
        async for raw in ws:
            m = json.loads(raw)
            if not str(m.get("topic", "")).startswith("allLiquidation"): continue
            for d in m.get("data", []):
                px, qty = _f(d.get("p")), _f(d.get("v"))
                usd = px * qty
                if usd <= 0 or qty <= 0: continue
                side = "ЛОНГ" if d.get("S") == "Buy" else "ШОРТ"
                sym = str(d.get("s", ""))
                coin = sym[:-4] if sym.endswith("USDT") else sym
                if coin not in COIN_SET: continue
                await add_liquidation("Bybit", coin, side, qty, usd)

    await _ws_loop("bybit_liq", url, handler)


async def okx_load_ctval():
    connector = aiohttp.TCPConnector(ssl=False)
    async with aiohttp.ClientSession(connector=connector) as s:
        delay = 5
        while not _okx_ctval:
            j = await _get(s, f"{OKX}/api/v5/public/instruments", {"instType": "SWAP"})
            if j and isinstance(j.get("data"), list):
                for d in j["data"]:
                    inst_id = d.get("instId")
                    v = _f(d.get("ctVal"))
                    if inst_id and v > 0: _okx_ctval[inst_id] = v
            if not _okx_ctval:
                print(f"OKX: ctVal не загружен, повтор через {delay}с")
                await asyncio.sleep(delay)
                delay = min(delay * 2, 60)
            else:
                print(f"OKX: загружено ctVal для {len(_okx_ctval)} инструментов")


async def okx_liq():
    url = "wss://ws.okx.com:8443/ws/v5/public"
    await okx_load_ctval()

    async def handler(ws):
        await ws.send(json.dumps({
            "op": "subscribe",
            "args": [{"channel": "liquidation-orders", "instType": "SWAP"}],
        }))
        async for raw in ws:
            if raw == "pong": continue
            try: m = json.loads(raw)
            except Exception: continue
            if m.get("event") == "error":
                print("OKX liq:", m)
                continue
            for inst in m.get("data", []):
                inst_id = inst.get("instId", "")
                coin = inst_id.split("-")[0]
                if coin not in COIN_SET: continue
                ctval = _okx_ctval.get(inst_id)
                if not ctval: continue
                for d in inst.get("details", []):
                    px  = _f(d.get("bkPx"))
                    sz  = _f(d.get("sz"))
                    qty = sz * ctval
                    usd = qty * px
                    if usd <= 0 or qty <= 0: continue
                    ps = d.get("posSide")
                    if ps == "long": side = "ЛОНГ"
                    elif ps == "short": side = "ШОРТ"
                    else: side = "ЛОНГ" if d.get("side") == "sell" else "ШОРТ"
                    await add_liquidation("OKX", coin, side, qty, usd)

    await _ws_loop("okx_liq", url, handler, ping_interval=None, app_ping=True)


async def fetch_binance_volumes(s):
    j = await _get(s, f"{BINANCE}/fapi/v1/ticker/24hr")
    if not j or not isinstance(j, list): return {}
    out = {}
    for t in j:
        if isinstance(t, dict) and "symbol" in t:
            out[t["symbol"]] = _f(t.get("quoteVolume"))
    return out


async def fetch_coin(s, coin, vol_map=None):
    sym = f"{coin}USDT"
    inst = f"{coin}-USDT-SWAP"
    out = {
        "coin": coin, "binance": None, "bybit": None, "okx": None,
        "price": None, "price_pct": None,
        "volume": None, "volume_pct": None,
        "ls_ratio": None, "ls_long_pct": None, "ls_pct": None,
        "sum_oi": None, "sum_oi_pct": None,
        "liq_long": 0.0, "liq_short": 0.0,
        "rsi": None, "macd_line": None, "macd_hist": None,
        "cci": None, "stoch": None,
        "adx": None, "atr_pct": None,
        "bb_pct_b": None, "bb_bandwidth": None,
        "bb_percentile": None,
        "volume_ratio": None,
        "breakout": None, "squeeze": False,
        "cvd_norm": None,
        "liq_magnets": None,
        "divergences": {},
    }

    pm = await _get(s, f"{BINANCE}/fapi/v1/premiumIndex", {"symbol": sym})
    if pm and "markPrice" in pm:
        out["price"] = _f(pm.get("markPrice"))
        oi = await _get(s, f"{BINANCE}/fapi/v1/openInterest", {"symbol": sym})
        if oi and "openInterest" in oi:
            mark = _f(pm.get("markPrice"))
            fr = _f(pm.get("lastFundingRate")) * 100
            out["binance"] = (_f(oi.get("openInterest")) * mark, fr)

    if vol_map: out["volume"] = vol_map.get(sym)

    ls = await _get(s, f"{BINANCE}/futures/data/globalLongShortAccountRatio",
                    {"symbol": sym, "period": "1h", "limit": 1})
    if ls and isinstance(ls, list) and ls:
        row = ls[0]
        la = _f(row.get("longAccount"))
        sa = _f(row.get("shortAccount"))
        ratio = _f(row.get("longShortRatio"))
        if ratio <= 0 and sa > 0: ratio = la / sa
        if ratio > 0:
            out["ls_ratio"] = ratio
            out["ls_long_pct"] = la * 100

    kl = await fetch_klines(s, sym, TF, 101)
    if kl:
        closes = kl["close"]
        highs = kl["high"]
        lows = kl["low"]
        vols = kl["volume"]
        taker_buys = kl.get("taker_buy", [])

        rsi_series = calc_rsi_series(closes, RSI_PERIOD)
        macd_line_s, signal_s, macd_hist_s = calc_macd_series(
            closes, MACD_FAST, MACD_SLOW, MACD_SIGNAL)
        cci_series = calc_cci_series(highs, lows, closes, CCI_PERIOD)
        stoch_series = calc_stoch_series(highs, lows, closes, STOCH_K, STOCH_SMOOTH)

        out["rsi"] = rsi_series[-1] if rsi_series else None
        if macd_line_s:
            out["macd_line"] = macd_line_s[-1]
        if macd_hist_s:
            out["macd_hist"] = macd_hist_s[-1]
        out["cci"] = cci_series[-1] if cci_series else None
        out["stoch"] = stoch_series[-1] if stoch_series else None

        out["adx"] = calc_adx(highs, lows, closes, ADX_PERIOD)
        atr = calc_atr(highs, lows, closes, ATR_PERIOD)
        if atr and closes[-1] > 0:
            out["atr_pct"] = atr / closes[-1] * 100
        bb = calc_bollinger(closes, BB_PERIOD)
        if bb:
            out["bb_pct_b"] = bb["pct_b"]
            out["bb_bandwidth"] = bb["bandwidth"]
            if bb["bandwidth"] < SQUEEZE_BW:
                out["squeeze"] = True
        bb_series = calc_bollinger_series(closes, BB_PERIOD)
        out["bb_percentile"] = calc_bb_percentile(bb_series)
        out["volume_ratio"] = calc_volume_ratio(vols, VOL_PERIOD)
        out["breakout"] = detect_breakout(closes, BREAKOUT_LB)

        rsi_aligned = pad_to_start(rsi_series, len(closes))
        macd_aligned = pad_to_start(macd_hist_s, len(closes))
        cci_aligned = pad_to_start(cci_series, len(closes))
        stoch_aligned = pad_to_start(stoch_series, len(closes))

        cvd_aligned = None
        if taker_buys and len(taker_buys) == len(vols):
            total_v = sum(vols)
            total_tb = sum(taker_buys)
            if total_v > 0 and 0.1 < total_tb / total_v < 0.9:
                cvd_series = calc_cvd_series(vols, taker_buys)
                cvd_aligned = pad_to_start(cvd_series, len(closes))
                if len(cvd_series) >= 11:
                    cvd_delta = cvd_series[-1] - cvd_series[-11]
                    avg_v = sum(vols[-11:]) / 11 or 1
                    out["cvd_norm"] = cvd_delta / (avg_v * 10)

        divergences = {}
        for name, series in [
            ("RSI", rsi_aligned),
            ("MACD", macd_aligned),
            ("CCI", cci_aligned),
            ("Stoch", stoch_aligned),
            ("CVD", cvd_aligned),
        ]:
            if not series or not any(x is not None for x in series):
                continue
            div = detect_single_divergence(closes, series)
            if div:
                divergences[name] = div
        out["divergences"] = divergences

        out["liq_magnets"] = estimate_liq_magnets(
            highs, lows, closes, vols, closes[-1])

    j = await _get(s, f"{BYBIT}/v5/market/tickers",
                   {"category": "linear", "symbol": sym})
    if j:
        lst = j.get("result", {}).get("list") or []
        if lst:
            px = _f(lst[0].get("lastPrice"))
            if not out["price"]: out["price"] = px
            fr = _f(lst[0].get("fundingRate")) * 100
            oi_val = lst[0].get("openInterestValue")
            oi_usd = _f(oi_val) if oi_val not in (None, "") else _f(lst[0].get("openInterest")) * px
            out["bybit"] = (oi_usd, fr)

    j = await _get(s, f"{OKX}/api/v5/public/open-interest", {"instId": inst})
    if j:
        d = (j.get("data") or [{}])[0]
        if d and d.get("oiUsd") not in (None, ""):
            oi_usd = _f(d.get("oiUsd"))
            fr = 0.0
            j2 = await _get(s, f"{OKX}/api/v5/public/funding-rate", {"instId": inst})
            if j2:
                d2 = (j2.get("data") or [{}])[0]
                fr = _f(d2.get("fundingRate")) * 100
            out["okx"] = (oi_usd, fr)
            if not out["price"]:
                j3 = await _get(s, f"{OKX}/api/v5/market/ticker", {"instId": inst})
                if j3:
                    d3 = (j3.get("data") or [{}])[0]
                    if d3.get("last"): out["price"] = _f(d3.get("last"))

    return out


# ---------- правила ----------

def _get_funding(r):
    for ex in ("binance", "bybit", "okx"):
        v = r.get(ex)
        if v and len(v) >= 2:
            return v[1]
    return None


STRONG_DIV_INDICATORS = {"RSI", "MACD", "CVD"}


def interpret_coin(r):
    out = []

    rsi = r.get("rsi")
    macd_hist = r.get("macd_hist")
    cci = r.get("cci")
    stoch = r.get("stoch")
    adx = r.get("adx")
    atr_pct = r.get("atr_pct")
    bb_pct_b = r.get("bb_pct_b")
    bb_bandwidth = r.get("bb_bandwidth")
    bb_percentile = r.get("bb_percentile")
    squeeze = r.get("squeeze")
    vol_ratio = r.get("volume_ratio")
    breakout = r.get("breakout")
    oi_pct = r.get("sum_oi_pct")
    price_pct = r.get("price_pct")
    ls_ratio = r.get("ls_ratio")
    funding = _get_funding(r)
    price = r.get("price")

    ob_osc = []
    if rsi is not None and rsi >= 70: ob_osc.append("RSI")
    if cci is not None and cci >= 100: ob_osc.append("CCI")
    if stoch is not None and stoch >= 80: ob_osc.append("Stoch")

    ob_confirm = []
    if funding is not None and funding >= 0.05:
        ob_confirm.append(f"фандинг {funding:+.3f}%")
    if ls_ratio is not None and ls_ratio >= 2.5:
        ob_confirm.append(f"L/S {ls_ratio:.2f}")
    if bb_pct_b is not None and bb_pct_b >= 0.95:
        ob_confirm.append(f"BB {bb_pct_b:.2f}")

    if len(ob_osc) >= 2 or (len(ob_osc) >= 1 and ob_confirm):
        triggers = []
        if len(ob_osc) >= 2:
            triggers.append("OB: " + ", ".join(ob_osc))
        triggers.extend(ob_confirm)
        if triggers:
            out.append((100, "⚠️ Перегрев лонгов — риск лонг-сквиза ("
                        + ", ".join(triggers) + ")"))

    os_osc = []
    if rsi is not None and rsi <= 30: os_osc.append("RSI")
    if cci is not None and cci <= -100: os_osc.append("CCI")
    if stoch is not None and stoch <= 20: os_osc.append("Stoch")

    os_confirm = []
    if funding is not None and funding <= -0.05:
        os_confirm.append(f"фандинг {funding:+.3f}%")
    if ls_ratio is not None and ls_ratio <= 0.7:
        os_confirm.append(f"L/S {ls_ratio:.2f}")
    if bb_pct_b is not None and bb_pct_b <= 0.05:
        os_confirm.append(f"BB {bb_pct_b:.2f}")

    if len(os_osc) >= 2 or (len(os_osc) >= 1 and os_confirm):
        triggers = []
        if len(os_osc) >= 2:
            triggers.append("OS: " + ", ".join(os_osc))
        triggers.extend(os_confirm)
        if triggers:
            out.append((100, "⚠️ Перегрев шортов — возможен шорт-сквиз ("
                        + ", ".join(triggers) + ")"))

    if rsi is not None and rsi >= 70 and macd_hist is not None and macd_hist < 0:
        out.append((90, "🔄 RSI перекуплен + MACD падает — возможный разворот вниз"))
    if rsi is not None and rsi <= 30 and macd_hist is not None and macd_hist > 0:
        out.append((90, "🔄 RSI перепродан + MACD растёт — возможный разворот вверх"))

    if (breakout == "up" and vol_ratio is not None and vol_ratio >= 3
            and adx is not None and adx >= 25):
        out.append((80, f"🚀 Сильный бычий пробой (объём ×{vol_ratio:.1f}, ADX {adx:.0f})"))
    if (breakout == "down" and vol_ratio is not None and vol_ratio >= 3
            and adx is not None and adx >= 25):
        out.append((80, f"📉 Сильный медвежий пробой (объём ×{vol_ratio:.1f}, ADX {adx:.0f})"))

    if vol_ratio is not None and vol_ratio >= 5:
        out.append((70, f"⚡ Аномальный объём (×{vol_ratio:.1f} от среднего)"))

    if oi_pct is not None and oi_pct >= 10:
        out.append((60, f"📊 Резкий рост OI (+{oi_pct:.1f}%)"))
    if oi_pct is not None and oi_pct <= -10:
        out.append((60, f"📊 Резкое падение OI ({oi_pct:.1f}%)"))

    if (squeeze and adx is not None and adx < 20
            and bb_bandwidth is not None):
        out.append((60, f"💤 Сжатие BB (ширина {bb_bandwidth:.1f}%) — тишина перед бурей"))

    if (adx is not None and adx >= 25 and macd_hist is not None and macd_hist > 0
            and bb_pct_b is not None and bb_pct_b > 0.5):
        out.append((50, f"↗️ Устойчивый бычий тренд (ADX {adx:.0f})"))
    if (adx is not None and adx >= 25 and macd_hist is not None and macd_hist < 0
            and bb_pct_b is not None and bb_pct_b < 0.5):
        out.append((50, f"↘️ Устойчивый медвежий тренд (ADX {adx:.0f})"))

    if funding is not None and abs(funding) >= 0.1:
        out.append((40, f"⚠️ Экстремальный фандинг {funding:+.3f}%"))

    if breakout == "up":
        weak = False
        if vol_ratio is not None and vol_ratio < 2: weak = True
        if adx is not None and adx < 20: weak = True
        if weak:
            out.append((30, "🚀 Пробой ↑ без подтверждения — возможен прокол"))
    if breakout == "down":
        weak = False
        if vol_ratio is not None and vol_ratio < 2: weak = True
        if adx is not None and adx < 20: weak = True
        if weak:
            out.append((30, "📉 Пробой ↓ без подтверждения — возможен прокол"))

    if atr_pct is not None and atr_pct >= 5:
        out.append((20, f"🌊 Высокая волатильность (ATR {atr_pct:.1f}%)"))

    if (bb_percentile is not None and bb_percentile <= 10
            and adx is not None and adx < 25):
        out.append((65, f"💤 Экстремальное сжатие BB (процентиль {bb_percentile:.0f}%) — "
                        f"готовится сильный пробой"))

    if price and r.get("liq_magnets"):
        lm = r["liq_magnets"]
        best_magnet = None
        for zone, items in (("above", lm.get("above", [])),
                            ("below", lm.get("below", []))):
            if not items: continue
            p, strength = items[0]
            if strength < 20: continue
            dist = abs(p - price) / price * 100
            if dist > 3: continue
            if best_magnet is None or dist < best_magnet[0]:
                best_magnet = (dist, zone, p, strength)
        if best_magnet:
            dist, zone, p, strength = best_magnet
            arrow = "↑" if zone == "above" else "↓"
            out.append((50, f"🧲 Магнит {arrow} {fmt_price(p)} ({dist:.1f}%) — "
                            f"цель по ликвидности, сила {strength:.0f}%"))

    divs = r.get("divergences") or {}
    if divs:
        bearish = sorted([k for k, v in divs.items() if v == "bearish"])
        bullish = sorted([k for k, v in divs.items() if v == "bullish"])
        if bearish and bullish:
            out.append((60, f"⚠️ Противоречивые дивергенции: "
                            f"↓{','.join(bearish)} / ↑{','.join(bullish)}"))
        elif bearish:
            if len(bearish) >= 2:
                out.append((95, f"🔀 Мульти-дивергенция вниз ({', '.join(bearish)}) — "
                                f"сильный сигнал разворота"))
            else:
                name = bearish[0]
                prio = 88 if name in STRONG_DIV_INDICATORS else 78
                out.append((prio, f"🐻 Дивергенция вниз ({name}) — сигнал разворота"))
        elif bullish:
            if len(bullish) >= 2:
                out.append((95, f"🔀 Мульти-дивергенция вверх ({', '.join(bullish)}) — "
                                f"сильный сигнал разворота"))
            else:
                name = bullish[0]
                prio = 88 if name in STRONG_DIV_INDICATORS else 78
                out.append((prio, f"🐂 Дивергенция вверх ({name}) — сигнал разворота"))

    if price_pct is not None and oi_pct is not None:
        if price_pct >= 3 and oi_pct >= 3:
            out.append((70, f"✅ Рост подтверждён: цена ↑{price_pct:+.1f}%, "
                            f"OI ↑{oi_pct:+.1f}% — новые лонги"))
        elif price_pct <= -3 and oi_pct >= 3:
            line = (f"📉 Падение подтверждено: цена ↓{price_pct:+.1f}%, "
                    f"OI ↑{oi_pct:+.1f}% — новые шорты")
            if funding is not None and funding <= -0.05:
                line += f" · фандинг {funding:+.3f}% → риск сквиза"
            out.append((70, line))
        elif price_pct >= 3 and oi_pct <= -3:
            out.append((65, f"⚠️ Слабый рост: цена ↑{price_pct:+.1f}%, "
                            f"OI ↓{oi_pct:+.1f}% — закрытие шортов"))
        elif price_pct <= -3 and oi_pct <= -3:
            out.append((70, f"⚡ Капитуляция: цена ↓{price_pct:+.1f}%, "
                            f"OI ↓{oi_pct:+.1f}% — возможен отскок"))

    out.sort(key=lambda x: -x[0])
    return out


# ---------- форматирование ----------

def format_coin(r):
    header = f"<b>{r['coin']}</b>"
    if r.get("price"):
        header += f" · {fmt_price(r['price'])}{pct_str(r.get('price_pct'))}"
    lines = [header]

    interps = interpret_coin(r)
    if interps:
        for _, text in interps[:2]:
            lines.append(f"  {text}")

    p1 = []
    if r.get("sum_oi"):
        p1.append(f"ΣOI {fmt_usd(r['sum_oi'])}{pct_str(r.get('sum_oi_pct'))}")
    if r.get("volume"):
        p1.append(f"Vol {fmt_usd(r['volume'])}{pct_str(r.get('volume_pct'))}")
    if p1: lines.append("  " + " · ".join(p1))

    if r.get("liq_long") or r.get("liq_short"):
        parts = []
        if r.get("liq_long"):  parts.append(f"🟢 {fmt_usd(r['liq_long'])}")
        if r.get("liq_short"): parts.append(f"🔴 {fmt_usd(r['liq_short'])}")
        lines.append("  Liq 8ч: " + " · ".join(parts))

    p3 = []
    if r.get("ls_ratio"):
        p3.append(f"L/S {r['ls_ratio']:.2f}{pct_str(r.get('ls_pct'))}")
    if r.get("rsi") is not None:
        rsi = r["rsi"]
        zone = " 🔥" if rsi >= 70 else (" ❄️" if rsi <= 30 else "")
        p3.append(f"RSI({TF}) {rsi:.1f}{zone}")
    if r.get("macd_hist") is not None:
        h = r["macd_hist"]
        arrow = "↗" if h >= 0 else "↘"
        p3.append(f"MACD {fmt_macd(r['macd_line'])} ({arrow}{fmt_macd(h)})")
    if p3: lines.append("  " + " · ".join(p3))

    p4 = []
    if r.get("adx") is not None:
        adx = r["adx"]
        p4.append(f"ADX {adx:.0f}{' 💪' if adx >= ADX_STRONG else ''}")
    if r.get("atr_pct") is not None:
        p4.append(f"ATR {r['atr_pct']:.2f}%")
    if r.get("bb_pct_b") is not None:
        bb = r["bb_pct_b"]
        tag = " ⬆️" if bb >= 0.95 else (" ⬇️" if bb <= 0.05 else "")
        p4.append(f"BB {bb:.2f}{tag}")
    if r.get("bb_percentile") is not None:
        bb_p = r["bb_percentile"]
        tag = " 💤" if bb_p <= 10 else (" 💥" if bb_p >= 90 else "")
        p4.append(f"BBpct {bb_p:.0f}{tag}")
    if r.get("volume_ratio") is not None:
        vr = r["volume_ratio"]
        tag = " ⚡" if vr >= VOLSPIKE_MUL else ""
        p4.append(f"Vol {vr:.1f}×{tag}")
    if p4: lines.append("  " + " · ".join(p4))

    p5 = []
    if r.get("cci") is not None:
        cci = r["cci"]
        zone = " 🔥" if cci >= 100 else (" ❄️" if cci <= -100 else "")
        p5.append(f"CCI({CCI_PERIOD}) {cci:.0f}{zone}")
    if r.get("stoch") is not None:
        stoch = r["stoch"]
        zone = " 🔥" if stoch >= 80 else (" ❄️" if stoch <= 20 else "")
        p5.append(f"Stoch({STOCH_K}) {stoch:.0f}{zone}")
    if p5: lines.append("  " + " · ".join(p5))

    p6 = []
    cvd_norm = r.get("cvd_norm")
    if cvd_norm is not None and abs(cvd_norm) > 0.15:
        arrow = "↗" if cvd_norm > 0 else "↘"
        p6.append(f"CVD {arrow}")
    if r.get("liq_magnets") and r.get("price"):
        lm = r["liq_magnets"]
        cur = r["price"]
        parts = []
        for zone, items in (("above", lm.get("above", [])),
                            ("below", lm.get("below", []))):
            if not items: continue
            p, strength = items[0]
            if strength < 20: continue
            dist = abs(p - cur) / cur * 100
            if dist > 5: continue
            arrow = "↑" if zone == "above" else "↓"
            parts.append(f"{arrow}{fmt_price(p)} ({dist:.1f}%)")
        if parts:
            p6.append("🧲 " + " · ".join(parts))
    if p6: lines.append("  " + " · ".join(p6))

    for ex, label in (("binance", "Binance"), ("bybit", "Bybit"), ("okx", "OKX")):
        v = r.get(ex)
        if not v: continue
        oi, fr, pct = v
        lines.append(f"  {label}: OI {fmt_usd(oi)}{pct_str(pct)} · фр {fr:+.3f}%")

    if len(lines) == 1 and not r.get("price"):
        return None
    return "\n".join(lines)


def build_movers(oi_movers, price_movers):
    def top(lst, n=TOP_MOVERS):
        ups = sorted([x for x in lst if x[1] > 0], key=lambda x: x[1], reverse=True)[:n]
        downs = sorted([x for x in lst if x[1] < 0], key=lambda x: x[1])[:n]
        return ups, downs
    oi_up, oi_down = top(oi_movers)
    p_up, p_down = top(price_movers)
    lines = []
    if oi_up:   lines.append("  OI ↗: " + ", ".join(f"{c} {p:+.1f}%" for c, p in oi_up))
    if oi_down: lines.append("  OI ↘: " + ", ".join(f"{c} {p:+.1f}%" for c, p in oi_down))
    if p_up:    lines.append("  Цена ↗: " + ", ".join(f"{c} {p:+.1f}%" for c, p in p_up))
    if p_down:  lines.append("  Цена ↘: " + ", ".join(f"{c} {p:+.1f}%" for c, p in p_down))
    if not lines: return ""
    return "🔥 <b>За 8 часов:</b>\n" + "\n".join(lines)


def build_attention(results):
    if not results: return ""
    b_up, b_dn, vol_sp, sq, adx_s = [], [], [], [], []
    rsi_hot, rsi_cold, fund_ext = [], [], []
    cci_hot, cci_cold, stoch_hot, stoch_cold = [], [], [], []

    for r in results:
        if isinstance(r, Exception): continue
        coin = r["coin"]

        if r.get("breakout") == "up":     b_up.append(coin)
        elif r.get("breakout") == "down": b_dn.append(coin)
        if r.get("volume_ratio") and r["volume_ratio"] >= VOLSPIKE_MUL:
            vol_sp.append((coin, r["volume_ratio"]))
        if r.get("squeeze"): sq.append(coin)
        if r.get("adx") and r["adx"] >= ADX_STRONG:
            adx_s.append((coin, r["adx"]))
        if r.get("rsi") is not None:
            if r["rsi"] >= 70: rsi_hot.append((coin, r["rsi"]))
            elif r["rsi"] <= 30: rsi_cold.append((coin, r["rsi"]))
        if r.get("cci") is not None:
            if r["cci"] >= 100: cci_hot.append((coin, r["cci"]))
            elif r["cci"] <= -100: cci_cold.append((coin, r["cci"]))
        if r.get("stoch") is not None:
            if r["stoch"] >= 80: stoch_hot.append((coin, r["stoch"]))
            elif r["stoch"] <= 20: stoch_cold.append((coin, r["stoch"]))
        if r.get("binance"):
            fr = r["binance"][1]
            if abs(fr) >= 0.05:
                fund_ext.append((coin, fr))

    lines = []
    if b_up:   lines.append("  🚀 Пробой ↑: " + ", ".join(b_up[:TOP_ATTN]))
    if b_dn:   lines.append("  📉 Пробой ↓: " + ", ".join(b_dn[:TOP_ATTN]))
    if vol_sp:
        top = sorted(vol_sp, key=lambda x: -x[1])[:TOP_ATTN]
        lines.append("  ⚡ Объём ×3+: " + ", ".join(f"{c} {v:.1f}×" for c, v in top))
    if sq:     lines.append("  💤 Сжатие BB: " + ", ".join(sq[:TOP_ATTN]))
    if adx_s:
        top = sorted(adx_s, key=lambda x: -x[1])[:TOP_ATTN]
        lines.append("  💪 ADX>{:.0f}: ".format(ADX_STRONG) +
                     ", ".join(f"{c} {v:.0f}" for c, v in top))
    if rsi_hot:
        top = sorted(rsi_hot, key=lambda x: -x[1])[:TOP_ATTN]
        lines.append("  🔥 RSI>70: " + ", ".join(f"{c} {v:.1f}" for c, v in top))
    if rsi_cold:
        top = sorted(rsi_cold, key=lambda x: x[1])[:TOP_ATTN]
        lines.append("  ❄️ RSI<30: " + ", ".join(f"{c} {v:.1f}" for c, v in top))
    if cci_hot:
        top = sorted(cci_hot, key=lambda x: -x[1])[:TOP_ATTN]
        lines.append("  🔥 CCI>100: " + ", ".join(f"{c} {v:.0f}" for c, v in top))
    if cci_cold:
        top = sorted(cci_cold, key=lambda x: x[1])[:TOP_ATTN]
        lines.append("  ❄️ CCI<-100: " + ", ".join(f"{c} {v:.0f}" for c, v in top))
    if stoch_hot:
        top = sorted(stoch_hot, key=lambda x: -x[1])[:TOP_ATTN]
        lines.append("  🔥 Stoch>80: " + ", ".join(f"{c} {v:.0f}" for c, v in top))
    if stoch_cold:
        top = sorted(stoch_cold, key=lambda x: x[1])[:TOP_ATTN]
        lines.append("  ❄️ Stoch<20: " + ", ".join(f"{c} {v:.0f}" for c, v in top))
    if fund_ext:
        top = sorted(fund_ext, key=lambda x: -abs(x[1]))[:TOP_ATTN]
        lines.append("  ⚠️ Фандинг: " + ", ".join(f"{c} {v:+.3f}%" for c, v in top))

    if not lines: return ""
    return f"🎯 <b>На что смотреть ({TF}):</b>\n" + "\n".join(lines)


def build_interpretations(results):
    items = []
    for r in results:
        if isinstance(r, Exception): continue
        interps = interpret_coin(r)
        if not interps: continue
        best_prio = interps[0][0]
        items.append((best_prio, r["coin"], interps))

    if not items: return ""
    items.sort(key=lambda x: -x[0])
    items = items[:TOP_INTERP]

    lines = []
    for _, coin, interps in items:
        lines.append(f"  <b>{coin}</b>: {interps[0][1]}")
        if len(interps) > 1:
            lines.append(f"      {interps[1][1]}")

    return "🧠 <b>Выводы:</b>\n" + "\n".join(lines)


def build_divergences_summary(results):
    bearish_items = []
    bullish_items = []
    for r in results:
        if isinstance(r, Exception): continue
        divs = r.get("divergences") or {}
        if not divs: continue
        coin = r["coin"]
        b = sorted([k for k, v in divs.items() if v == "bearish"])
        u = sorted([k for k, v in divs.items() if v == "bullish"])
        if b: bearish_items.append((len(b), coin, b))
        if u: bullish_items.append((len(u), coin, u))

    if not bearish_items and not bullish_items:
        return ""

    bearish_items.sort(key=lambda x: -x[0])
    bullish_items.sort(key=lambda x: -x[0])

    lines = ["🔀 <b>Дивергенции (все индикаторы):</b>"]
    for cnt, coin, names in bearish_items[:TOP_DIV]:
        lines.append(f"  ↓ <b>{coin}</b>: {', '.join(names)}")
    for cnt, coin, names in bullish_items[:TOP_DIV]:
        lines.append(f"  ↑ <b>{coin}</b>: {', '.join(names)}")

    return "\n".join(lines)


def build_price_oi_summary(results):
    strong_up, weak_up, strong_dn, cap = [], [], [], []
    for r in results:
        if isinstance(r, Exception): continue
        coin = r["coin"]
        pp = r.get("price_pct")
        op = r.get("sum_oi_pct")
        if pp is None or op is None: continue
        if pp >= 3 and op >= 3:     strong_up.append(coin)
        elif pp >= 3 and op <= -3:  weak_up.append(coin)
        elif pp <= -3 and op >= 3:  strong_dn.append(coin)
        elif pp <= -3 and op <= -3: cap.append(coin)

    lines = []
    if strong_up:
        lines.append("  ✅ Рост подтв.: " + ", ".join(strong_up[:TOP_ATTN]))
    if weak_up:
        lines.append("  ⚠️ Слабый рост: " + ", ".join(weak_up[:TOP_ATTN]))
    if strong_dn:
        lines.append("  📉 Падение подтв.: " + ", ".join(strong_dn[:TOP_ATTN]))
    if cap:
        lines.append("  ⚡ Капитуляция: " + ", ".join(cap[:TOP_ATTN]))

    if not lines: return ""
    return "📊 <b>Цена-OI:</b>\n" + "\n".join(lines)


def pack_messages(header, blocks, limit=MAX_TG_LEN):
    if tg_len(header) > limit:
        header_parts = split_by_utf16(header, limit)
        messages = list(header_parts)
    else:
        messages = []
        current = header
        idx = 0
        while idx < len(blocks):
            block = blocks[idx]
            candidate = current + "\n\n" + block
            if tg_len(candidate) <= limit:
                current = candidate
                idx += 1
            else:
                if current:
                    messages.append(current)
                if tg_len(block) > limit:
                    for p in split_by_utf16(block, limit):
                        messages.append(p)
                    idx += 1
                    current = ""
                else:
                    current = ""
        if current:
            messages.append(current)
        return messages

    current = ""
    for block in blocks:
        candidate = (current + "\n\n" + block) if current else block
        if tg_len(candidate) > limit:
            if current:
                messages.append(current)
            if tg_len(block) > limit:
                for p in split_by_utf16(block, limit):
                    messages.append(p)
                current = ""
            else:
                current = block
        else:
            current = candidate
    if current:
        messages.append(current)
    return messages


async def oi_funding():
    global _prev_oi, _prev_price, _prev_sum_oi, _prev_volume, _prev_ls
    connector = aiohttp.TCPConnector(ssl=False)
    async with aiohttp.ClientSession(connector=connector) as s:
        while True:
            wait = seconds_until_next_report()
            next_time = datetime.now(timezone.utc) + timedelta(seconds=wait)
            print(f"OI: следующий отчёт в {next_time.strftime('%d.%m %H:%M UTC')} "
                  f"(через {wait/60:.0f} мин)")
            await asyncio.sleep(wait)

            try:
                acc_liq = dict(_liq_acc)
                _liq_acc.clear()

                vol_map = await fetch_binance_volumes(s)
                results = await asyncio.gather(
                    *[fetch_coin(s, c, vol_map) for c in COINS],
                    return_exceptions=True,
                )

                new_prev_oi, new_prev_price = {}, {}
                new_prev_sum_oi, new_prev_volume = {}, {}
                new_prev_ls = {}

                blocks, sum_oi_movers, price_movers = [], [], []

                for r in results:
                    if isinstance(r, Exception):
                        print("OI coin error:", r)
                        continue
                    coin = r["coin"]

                    for ex in ("binance", "bybit", "okx"):
                        v = r.get(ex)
                        if not v: continue
                        oi, fr = v
                        key = (coin, ex)
                        prev = _prev_oi.get(key)
                        pct = (oi - prev) / prev * 100 if prev and prev > 0 else None
                        r[ex] = (oi, fr, pct)
                        new_prev_oi[key] = oi

                    ex_vals = [r[ex] for ex in ("binance", "bybit", "okx") if r.get(ex)]
                    if ex_vals:
                        sum_oi = sum(v[0] for v in ex_vals)
                        prev = _prev_sum_oi.get(coin)
                        sum_pct = (sum_oi - prev) / prev * 100 if prev and prev > 0 else None
                        r["sum_oi"] = sum_oi
                        r["sum_oi_pct"] = sum_pct
                        new_prev_sum_oi[coin] = sum_oi
                        if sum_pct is not None:
                            sum_oi_movers.append((coin, sum_pct))

                    if r.get("price"):
                        prev = _prev_price.get(coin)
                        pct = (r["price"] - prev) / prev * 100 if prev and prev > 0 else None
                        r["price_pct"] = pct
                        new_prev_price[coin] = r["price"]
                        if pct is not None:
                            price_movers.append((coin, pct))

                    if r.get("volume"):
                        prev = _prev_volume.get(coin)
                        pct = (r["volume"] - prev) / prev * 100 if prev and prev > 0 else None
                        r["volume_pct"] = pct
                        new_prev_volume[coin] = r["volume"]

                    if r.get("ls_ratio"):
                        prev = _prev_ls.get(coin)
                        pct = (r["ls_ratio"] - prev) / prev * 100 if prev and prev > 0 else None
                        r["ls_pct"] = pct
                        new_prev_ls[coin] = r["ls_ratio"]

                    r["liq_long"] = acc_liq.get((coin, "ЛОНГ"), 0.0)
                    r["liq_short"] = acc_liq.get((coin, "ШОРТ"), 0.0)

                    block = format_coin(r)
                    if block: blocks.append(block)

                _prev_oi = new_prev_oi
                _prev_price = new_prev_price
                _prev_sum_oi = new_prev_sum_oi
                _prev_volume = new_prev_volume
                _prev_ls = new_prev_ls

                movers_block = build_movers(sum_oi_movers, price_movers)
                attn_block = build_attention(results)
                interp_block = build_interpretations(results)
                div_block = build_divergences_summary(results)
                price_oi_block = build_price_oi_summary(results)

                if blocks:
                    header_parts = ["📊 <b>Открытый интерес и фандинг</b>",
                                    f"<i>{utc_stamp()}</i>"]
                    if interp_block:
                        header_parts.append("")
                        header_parts.append(interp_block)
                    if div_block:
                        header_parts.append("")
                        header_parts.append(div_block)
                    if price_oi_block:
                        header_parts.append("")
                        header_parts.append(price_oi_block)
                    if attn_block:
                        header_parts.append("")
                        header_parts.append(attn_block)
                    if movers_block:
                        header_parts.append("")
                        header_parts.append(movers_block)
                    header = "\n".join(header_parts)

                    for m in pack_messages(header, blocks):
                        await enqueue(m)
                else:
                    print("OI: no data for any coin")
            except Exception as e:
                print("OI:", e)


# ---------- health server для Infrlo ----------

async def health_server():
    port = int(os.environ.get("PORT", "8080"))

    async def handle_health(request):
        return web.Response(text="ok")

    app = web.Application()
    app.router.add_get("/", handle_health)
    app.router.add_get("/health", handle_health)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", port)
    await site.start()
    print(f"Health server on :{port}")


async def main():
    tasks = [
        asyncio.create_task(health_server(), name="health"),
        asyncio.create_task(sender(),        name="sender"),
        asyncio.create_task(liq_flusher(),   name="liq_flusher"),
        asyncio.create_task(oi_funding(),    name="oi_funding"),
        asyncio.create_task(binance_liq(),   name="binance_liq"),
        asyncio.create_task(bybit_liq(),     name="bybit_liq"),
        asyncio.create_task(okx_liq(),       name="okx_liq"),
    ]
    done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_EXCEPTION)
    for t in done:
        if not t.cancelled() and t.exception():
            print(f"TASK {t.get_name()} CRASHED:", t.exception())
    for t in pending: t.cancel()
    await asyncio.gather(*pending, return_exceptions=True)


if __name__ == "__main__":
    asyncio.run(main())
