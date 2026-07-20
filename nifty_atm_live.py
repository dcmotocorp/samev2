"""
nifty_atm_live.py — NIFTY ATM Options Live Price Tracker
=========================================================
Streams real-time LTP, OI, change% for NIFTY ATM CE + PE.

Data strategy:
  1. REST quotes  → immediately fetches last-known price for every subscribed token
                    (works after hours, populates all rows instantly)
  2. WebSocket    → overwrites REST data with live ticks during market hours

So you always see prices: REST data fills the screen immediately, and live
ticks replace them cell-by-cell as they arrive.

v2 Scrip Master endpoint (two-step):
  Step 1: GET {real_base_url}/script-details/1.0/masterscrip/file-paths
  Step 2: Download nse_fo CSV from returned filesPaths URL

v2 CSV columns: pSymbolName, pOptionType, pExpiryDate (unix ts), dStrikePrice;
"""

import os, sys, io, csv, gzip, time, json, signal
import argparse, datetime, threading, urllib.parse
import requests
from typing import Optional, Dict, List, Tuple

_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, _HERE)
from kotak_connect import connect, API_BASE
from kotak_websocket import KotakWebSocket

# ── Constants ─────────────────────────────────────────────────────────────────
NIFTY_INTERVAL    = 50
UNDERLYING        = "NIFTY"
FO_SEGMENT        = "nse_fo"
CM_SEGMENT        = "nse_cm"
NIFTY_INDEX_TOKEN = "Nifty 50"
DISPLAY_HZ        = 2

SCRIP_MASTER_PATH      = "script-details/1.0/masterscrip/file-paths"
QUOTES_PATH            = "script-details/1.0/quotes/neosymbol/{tokens}/{qtype}"
SCRIP_CACHE_FILE       = os.path.join(_HERE, "scrip_master_nse_fo_v2.csv")
SCRIP_CACHE_MAX_AGE    = 8 * 3600
KOTAK_EXPIRY_OFFSET_S  = 315511200  # Kotak stores expiry as (actual_ts - 315511200)
REST_FETCH_DELAY_S     = 1.5        # seconds after subscription before REST fallback

# ── ANSI ──────────────────────────────────────────────────────────────────────
G=" \033[92m";R="\033[91m";Y="\033[93m";C="\033[96m";W="\033[97m"
DIM="\033[2m";B="\033[1m";RST="\033[0m";CLR="\033[H\033[J"
def fg(t,*c): return "".join(c)+str(t)+RST
def dim(t):   return DIM+str(t)+RST


# ══════════════════════════════════════════════════════════════════════════════
# SCRIP MASTER
# ══════════════════════════════════════════════════════════════════════════════
class ScripMaster:
    def __init__(self, session):
        self.session = session
        self._rows: List[dict] = []
        self._idx:  Dict[Tuple, dict] = {}
        self._by_token: Dict[str, dict] = {}
        self._expiries: List[str] = []
        self._col: dict = {}

    def load(self, force_refresh=False) -> bool:
        cache_ok = (not force_refresh and os.path.exists(SCRIP_CACHE_FILE)
                    and (time.time()-os.path.getmtime(SCRIP_CACHE_FILE)) < SCRIP_CACHE_MAX_AGE)
        if cache_ok:
            print(f"  [ScripMaster] Loading from cache...")
            with open(SCRIP_CACHE_FILE,"r",encoding="utf-8",errors="replace") as f:
                raw = f.read()
        else:
            raw = self._download()
            if not raw: return False
            try:
                with open(SCRIP_CACHE_FILE,"w",encoding="utf-8") as f: f.write(raw)
            except Exception as e:
                print(f"  [ScripMaster] Cache warning: {e}")
        self._parse(raw)
        return len(self._rows) > 0

    def get_expiries(self) -> List[str]: return list(self._expiries)

    def get_nearest_expiry(self, on_or_after=None) -> Optional[str]:
        ref = on_or_after or datetime.date.today()
        for ex in self._expiries:
            try:
                if datetime.datetime.strptime(ex,"%d%b%Y").date() >= ref: return ex
            except: pass
        return None

    def find_option(self, strike, expiry, opt_type) -> Optional[dict]:
        return self._idx.get((expiry.upper(), strike, opt_type.upper()))

    def ws_token(self, row) -> str:
        return f"{FO_SEGMENT}|{(row.get('pSymbol') or '').strip()}"

    def raw_symbol(self, row) -> str:
        return (row.get("pSymbol") or "").strip()

    def _download(self) -> Optional[str]:
        real_base = self.session.get("real_base_url","").rstrip("/") or API_BASE.rstrip("/")
        url = f"{real_base}/{SCRIP_MASTER_PATH}"
        headers = {"Authorization": self.session.get("access_token",""),
                   "Content-Type":"application/x-www-form-urlencoded",
                   "neo-fin-key":"neotradeapi"}
        print(f"  [ScripMaster] Step 1 → {url}")
        try:
            r = requests.get(url, headers=headers, timeout=20)
            print(f"  [ScripMaster] HTTP {r.status_code}")
            if r.status_code != 200:
                print(f"  Body: {r.text[:300]}"); return None
            paths = r.json().get("data",{}).get("filesPaths",[])
            print(f"  [ScripMaster] Files: {[p.split('/')[-1] for p in paths]}")
            fo_url = next((p for p in paths if "nse_fo" in p.lower()), None)
            if not fo_url:
                print("  [ScripMaster] nse_fo file not found"); return None
            print(f"  [ScripMaster] Step 2 → {fo_url.split('/')[-1]}")
            r2 = requests.get(fo_url, timeout=60)
            content = r2.content
            if content[:2] == b'\x1f\x8b': content = gzip.decompress(content)
            text = content.decode("utf-8", errors="replace")
            print(f"  [ScripMaster] Downloaded {len(text):,} chars")
            return text
        except Exception as e:
            print(f"  [ScripMaster] Download failed: {e}"); return None

    def _detect(self, fnames, candidates):
        for c in candidates:
            if c in fnames: return c
        return None

    def _ts_to_date(self, ts_val) -> Optional[str]:
        try:
            dt = datetime.datetime.fromtimestamp(float(ts_val)+KOTAK_EXPIRY_OFFSET_S, tz=datetime.timezone.utc)
            return dt.strftime("%d%b%Y").upper()
        except: return None

    def _parse(self, raw: str):
        self._rows.clear(); self._idx.clear(); self._by_token.clear()
        reader = csv.DictReader(io.StringIO(raw))
        if not reader.fieldnames:
            print("  [ScripMaster] No header"); return
        fnames = list(reader.fieldnames)
        print(f"  [ScripMaster] Columns: {fnames[:10]}{'...' if len(fnames)>10 else ''}")
        c_sym  = self._detect(fnames,["pSymbol","Symbol","token"])
        c_name = self._detect(fnames,["pSymbolName","pSymbolNm","SymbolName"])
        c_opt  = self._detect(fnames,["pOptionType","pInstType","OptionType"])
        c_exp  = self._detect(fnames,["pExpiryDate","pExDt","ExpiryDate"])
        c_strk = self._detect(fnames,["dStrikePrice;","dStrikePrice","pStrikePric","StrikePrice"])
        c_tsym = self._detect(fnames,["pTrdSym","pTrdSymbol","pTradingSymbol","TradingSymbol"])
        self._col = {k:v for k,v in {"sym":c_sym,"name":c_name,"opt":c_opt,
                                      "exp":c_exp,"strk":c_strk,"tsym":c_tsym}.items() if v}
        print(f"  [ScripMaster] Column map: {self._col}")
        if not c_sym:
            print("  [ScripMaster] Token column not found"); return
        exp_is_ts = (c_exp == "pExpiryDate")
        loaded=0; expiry_set=set()
        for row in reader:
            name_v=(row.get(c_name,"")or"").strip().upper() if c_name else ""
            opt_v =(row.get(c_opt,"")or"").strip().upper()  if c_opt  else ""
            if name_v != UNDERLYING or opt_v not in("CE","PE"): continue
            token=(row.get(c_sym,"")or"").strip()
            exp_raw=(row.get(c_exp,"")or"").strip() if c_exp else ""
            strk_raw=(row.get(c_strk,"")or"0").strip() if c_strk else "0"
            tsym=(row.get(c_tsym,"")or"").strip() if c_tsym else ""
            expiry_str = self._ts_to_date(exp_raw) if exp_is_ts else exp_raw.upper()
            if not expiry_str or not token: continue
            try: strk_raw_f = float(strk_raw)
            except: continue
            # dStrikePrice; is strike×100 if >100000, else plain strike
            strike = int(round(strk_raw_f/100)) if strk_raw_f>100_000 else int(round(strk_raw_f))
            if strike == 0: continue
            row["_token"]=token; row["_expiry"]=expiry_str; row["_strike"]=strike
            row["_opt_type"]=opt_v; row["_trd_sym"]=tsym; row["_ws_token"]=f"{FO_SEGMENT}|{token}"
            self._rows.append(row)
            self._idx[(expiry_str,strike,opt_v)] = row
            self._by_token[token] = row
            expiry_set.add(expiry_str)
            loaded+=1
        def _sk(s):
            for fmt in("%d%b%Y","%d%b%y"):
                try: return datetime.datetime.strptime(s,fmt)
                except: pass
            return datetime.datetime.max
        self._expiries = sorted(expiry_set, key=_sk)
        print(f"  [ScripMaster] {loaded:,} NIFTY options. Expiries: {self._expiries[:4]}")


# ══════════════════════════════════════════════════════════════════════════════
# TICK STATE
# ══════════════════════════════════════════════════════════════════════════════
class TickState:
    """Thread-safe per-token state store. Tracks source: REST or LIVE websocket."""
    def __init__(self):
        self._lock = threading.Lock()
        self._store: Dict[str,dict] = {}
        self._ts:    Dict[str,float] = {}
        self._src:   Dict[str,str]   = {}  # "REST" or "LIVE"

    def update(self, key, data, src="LIVE"):
        with self._lock:
            ex = self._store.get(key,{})
            ex.update({k:v for k,v in data.items() if v is not None})
            self._store[key]=ex; self._ts[key]=time.time()
            # Only upgrade REST→LIVE, never LIVE→REST
            if self._src.get(key) != "LIVE":
                self._src[key] = src

    def get(self, key) -> dict:
        with self._lock: return dict(self._store.get(key,{}))

    def src(self, key) -> str:
        with self._lock: return self._src.get(key,"")

    def age(self, key) -> Optional[float]:
        with self._lock:
            t=self._ts.get(key); return (time.time()-t) if t else None

    def ltp(self, key) -> Optional[float]:
        d = self.get(key)
        for f in ("ltp","last_traded_price","iv"):
            v=d.get(f)
            if v:
                try: return float(v)
                except: pass
        return None

    def ff(self, key, *fields) -> Optional[float]:
        d = self.get(key)
        for f in fields:
            v=d.get(f)
            if v:
                try: return float(v)
                except: pass
        return None

    def fi(self, key, *fields) -> Optional[int]:
        d = self.get(key)
        for f in fields:
            v=d.get(f)
            if v:
                try: return int(float(v))
                except: pass
        return None


# ══════════════════════════════════════════════════════════════════════════════
# REST QUOTES HELPER
# ══════════════════════════════════════════════════════════════════════════════
def _normalise_rest_item(item: dict) -> dict:
    """
    Convert a Kotak v2 REST quotes item to our internal field names.

    v2 REST uses completely different field names from the websocket binary protocol.
    This maps v2 → internal names so the rest of the code works unchanged.

    Confirmed v2 REST fields (from live response):
        exchange_token      → tk   (instrument token — matches pSymbol)
        exchange            → e    (exchange segment e.g. "nse_fo")
        ltp                 → ltp  (last traded price — same name ✓)
        last_volume         → v    (volume)
        last_traded_quantity→ ltq
        total_buy           → tbq  (total buy qty)
        total_sell          → tsq  (total sell qty)
        avg_cost            → ap   (average price / VWAP)
        lstup_time          → ltt  (last update time)
        display_symbol      → ts   (trading symbol)

    Fields not in v2 REST response (will remain blank until websocket provides them):
        oi  (open interest)
        nc  (net change %)
        cng (change)
        bp  (bid price)
        sp  (ask/sell price)
        c   (previous close)
    """
    def _get(*keys):
        for k in keys:
            v = item.get(k)
            if v is not None and v != "": return str(v)
        return None

    out = dict(item)  # start with all original fields

    # Token and exchange — v2 uses exchange_token / exchange
    tk = _get("exchange_token", "tk", "instrument_token")
    ex = _get("exchange", "e", "exchange_segment")
    if tk: out["tk"] = tk
    if ex: out["e"]  = ex

    # Price fields
    ltp = _get("ltp", "last_traded_price")
    if ltp: out["ltp"] = out["last_traded_price"] = ltp

    # Volume
    vol = _get("last_volume", "v", "volume", "total_volume")
    if vol: out["v"] = out["volume"] = vol

    # Qty fields
    ltq = _get("last_traded_quantity", "ltq")
    if ltq: out["ltq"] = ltq

    tbq = _get("total_buy", "tbq", "total_buy_quantity")
    if tbq: out["tbq"] = tbq

    tsq = _get("total_sell", "tsq", "total_sell_quantity")
    if tsq: out["tsq"] = tsq

    # Average price
    ap = _get("avg_cost", "ap", "average_price", "vwap")
    if ap: out["ap"] = ap

    # Trading symbol
    ts = _get("display_symbol", "ts", "trading_symbol", "symbol")
    if ts: out["ts"] = ts

    # Change fields (v2 REST might use pct_change / change etc.)
    nc = _get("pct_change", "percent_change", "nc", "net_change_percentage",
              "percentChange", "pctChange", "change_percentage")
    if nc: out["nc"] = nc

    cng = _get("change", "cng", "price_change", "priceChange")
    if cng: out["cng"] = cng

    # OI
    oi = _get("open_interest", "oi", "openInterest")
    if oi: out["oi"] = oi

    # Bid / Ask
    bp = _get("best_bid", "bp", "bid_price", "buy_price")
    if bp: out["bp"] = bp

    sp = _get("best_ask", "sp", "ask_price", "sell_price")
    if sp: out["sp"] = sp

    # Prev close / close
    c = _get("prev_close", "close", "c", "previous_close", "previousClose")
    if c: out["c"] = c

    return out


def _extract_list(body) -> list:
    """Pull the data list out of any Kotak response envelope."""
    if isinstance(body, list):
        return body
    if isinstance(body, dict):
        inner = (body.get("data") or body.get("Data")
                 or body.get("result") or body.get("quotes") or [])
        if isinstance(inner, list):
            return inner
        if isinstance(inner, dict):
            return (inner.get("haveData") or inner.get("data")
                    or inner.get("result") or [])
    return []


def fetch_rest_quotes(session, tokens: List[str],
                      require_bid_ask: bool = False) -> Dict[str, dict]:
    """
    Fetch last-known prices for a list of ws_tokens ("nse_fo|42295", ...).
    Returns {ws_token: normalised_tick_dict}.
    Works after market hours — returns EOD snapshot.
    """
    real_base = session.get("real_base_url","").rstrip("/") or API_BASE.rstrip("/")
    auth = session.get("access_token","")
    token_str = ",".join(tokens)
    encoded   = urllib.parse.quote(token_str)

    best_effort = {}
    for qtype in ("scrip_details", "all", "ltp"):
        url = f"{real_base}/{QUOTES_PATH.format(tokens=encoded, qtype=qtype)}"
        try:
            r = requests.get(url, headers={"Authorization": auth,
                "Content-Type":"application/x-www-form-urlencoded"}, timeout=10)
            if r.status_code != 200:
                print(f"  [REST] {qtype} HTTP {r.status_code} — skipping")
                continue

            raw_list = _extract_list(r.json())
            if not raw_list:
                continue

            # First pass: normalise all items
            result = {}
            for item in raw_list:
                if not isinstance(item, dict): continue
                norm = _normalise_rest_item(item)

                # Token identification: v2 uses exchange_token, v1 used tk
                tk = norm.get("tk","").strip()
                ex = norm.get("e", FO_SEGMENT).strip()
                if not tk: continue

                ws_key = f"{ex}|{tk}" if "|" not in tk else tk
                result[ws_key] = norm

            if result:
                print(f"  [REST] {qtype}: {len(result)} quotes — "
                      f"fields: {[k for k in list(result.values())[0].keys() if not k.startswith('_')][:12]}")
                if not best_effort:
                    best_effort = result
                if require_bid_ask:
                    def _positive(value):
                        try:
                            return float(value or 0) > 0
                        except (TypeError, ValueError):
                            return False
                    if not any(
                        _positive(q.get("sp") or q.get("best_ask") or q.get("ask_price")
                                  or q.get("sell_price"))
                        for q in result.values()
                    ):
                        continue
                return result

            # If we got items but couldn't extract token, log what was returned
            if raw_list and isinstance(raw_list[0], dict):
                print(f"  [REST] {qtype}: {len(raw_list)} items, no token found. "
                      f"All keys: {list(raw_list[0].keys())}")

        except Exception as e:
            print(f"  [REST] {qtype} exception: {e}")

    if require_bid_ask:
        print("  [REST] No executable bid/ask returned")
        return {}
    print("  [REST] All endpoints failed — WebSocket only mode")
    return best_effort


# ══════════════════════════════════════════════════════════════════════════════
# ATM WATCHER
# ══════════════════════════════════════════════════════════════════════════════
class NiftyATMWatcher:
    def __init__(self, session, sm: ScripMaster, expiry=None, num_strikes=1, debug=False):
        self.session     = session
        self.sm          = sm
        self.expiry      = expiry
        self.num_strikes = num_strikes
        self.debug       = debug

        self.state = TickState()
        self.ws: Optional[KotakWebSocket] = None
        self.spot:       Optional[float] = None
        self.atm_strike: Optional[int]   = None
        self.active_subs: Dict[str,str]  = {}

        self._stop         = threading.Event()
        self._last_render  = 0.0
        self._tick_count   = 0
        self._ws_ticks     = 0   # live websocket ticks (options only)
        self._connect_time: Optional[float] = None
        self._rest_done    = False  # has REST fetch run for current ATM

    # ── Lifecycle ─────────────────────────────────────────────────────────────
    def run(self):
        self._resolve_expiry()
        print(f"\n  Expiry  : {fg(self.expiry, B, Y)}")
        print(f"  Strikes : ATM ± {self.num_strikes}")
        print(f"\n  Connecting to WebSocket...")

        self.ws = KotakWebSocket(token=self.session["trade_token"],
                                 sid=self.session["trade_sid"])
        self.ws.on_connect = self._on_connect
        self.ws.on_data    = self._on_data
        self.ws.on_error   = self._on_error
        self.ws.on_close   = self._on_close
        self.ws.connect()

        try:
            while not self._stop.is_set():
                time.sleep(0.1)
        except KeyboardInterrupt:
            self._shutdown()

    def _shutdown(self):
        print(f"\n\n{dim('Shutting down...')}")
        self._stop.set()
        if self.ws: self.ws.close()

    # ── WebSocket callbacks ───────────────────────────────────────────────────
    def _on_connect(self):
        self._connect_time = time.time()
        print(f"\n  {fg('✓ WebSocket connected', G, B)}")
        # Subscribe NIFTY 50 index
        self.ws.subscribe_index(f"{CM_SEGMENT}|{NIFTY_INDEX_TOKEN}")
        # If ATM already known (reconnect), re-subscribe options
        if self.atm_strike:
            self._do_subscribe_options(self.atm_strike)

    def _on_data(self, tick: dict):
        if not tick: return
        self._tick_count += 1
        if self.debug:
            print(f"\n  [TICK] {tick}")

        exchange  = (tick.get("e")  or "").strip()
        raw_token = (tick.get("tk") or "").strip()
        trd_sym   = (tick.get("ts") or "").strip()

        # ── Is this an index tick? ─────────────────────────────────────────
        is_index = (exchange == CM_SEGMENT
                    or raw_token == NIFTY_INDEX_TOKEN
                    or "Nifty 50" in trd_sym
                    or "Nifty 50" in raw_token)

        if is_index:
            self.state.update("__NIFTY_INDEX__", tick)
            iv = tick.get("iv") or tick.get("last_traded_price")
            if iv:
                try:
                    new_spot = float(iv)
                    self.spot = new_spot
                    new_atm = int(round(new_spot / NIFTY_INTERVAL) * NIFTY_INTERVAL)
                    if new_atm != self.atm_strike:
                        self.atm_strike  = new_atm
                        self._rest_done  = False
                        self._do_subscribe_options(new_atm)
                except: pass

        # ── F&O options tick ──────────────────────────────────────────────
        elif raw_token:
            # Accept numeric tokens OR full "exchange|token" format
            if "|" in raw_token:
                # e.g. tk = "nse_fo|42295" — rare but handle it
                store_key = raw_token
            elif raw_token.isdigit() or raw_token.lstrip("-").isdigit():
                store_key = f"{exchange or FO_SEGMENT}|{raw_token}"
            else:
                store_key = None  # non-numeric non-index token — ignore

            if store_key:
                self.state.update(store_key, tick, src="LIVE")
                self._ws_ticks += 1

        # ── Throttled render ──────────────────────────────────────────────
        now = time.time()
        if now - self._last_render >= (1.0/DISPLAY_HZ):
            self._last_render = now
            self._render()

    def _on_error(self, err): print(f"\n  {fg(f'WS error: {err}', R)}")
    def _on_close(self):      print(f"\n  {fg('WS closed', Y)}")

    # ── Subscription ─────────────────────────────────────────────────────────
    def _do_subscribe_options(self, atm_strike: int):
        """Subscribe options for ATM ± num_strikes. Also schedules REST fallback."""
        tokens = []
        new_subs = {}
        for delta in range(-self.num_strikes, self.num_strikes+1):
            strike = atm_strike + delta*NIFTY_INTERVAL
            for opt in ("CE","PE"):
                row = self.sm.find_option(strike, self.expiry, opt)
                if not row:
                    if self.debug: print(f"  [DBG] Not in master: {strike} {opt} {self.expiry}")
                    continue
                wt  = self.sm.ws_token(row)
                lbl = f"{UNDERLYING} {self.expiry} {strike} {opt}"
                tokens.append(wt)
                new_subs[wt] = lbl
                new_subs[self.sm.raw_symbol(row)] = lbl  # for reverse lookup by raw tk

        if not tokens:
            print(f"\n  {fg(f'No instruments for ATM {atm_strike} expiry {self.expiry}', R)}")
            print(f"  Available expiries: {self.sm.get_expiries()[:5]}")
            return

        self.active_subs = new_subs

        # ── WebSocket subscription ────────────────────────────────────────
        # Remove old option subscriptions to avoid accumulation on reconnect.
        # Keep only the index subscription (added first) by clearing and re-adding.
        if self.ws:
            # Prune stored subscriptions to only the last index sub + new option sub
            self.ws._subscriptions = [s for s in self.ws._subscriptions
                                       if getattr(s,'_is_index', False)]
        sub_str = "&".join(tokens)
        if self.debug: print(f"\n  [DBG] subscribe_scrips: {sub_str}")
        print(f"\n  [WS] Subscribing {len(tokens)} options for ATM {atm_strike}...")
        if self.ws and self.ws.connected:
            self.ws.subscribe_scrips(sub_str)

        # ── Schedule REST fallback fetch ──────────────────────────────────
        # After a short delay, fetch last-known prices via REST for any tokens
        # that the websocket hasn't populated yet (e.g. after market hours).
        threading.Timer(REST_FETCH_DELAY_S, self._rest_fallback, args=[list(tokens)]).start()

    def _rest_fallback(self, ws_tokens: List[str]):
        """Fetch REST quotes for tokens that still have no websocket data."""
        if self._rest_done: return
        self._rest_done = True

        # Find tokens with no data yet
        missing = [t for t in ws_tokens if self.state.ltp(t) is None]
        all_tokens = ws_tokens  # fetch ALL even if some already have WS data

        if not all_tokens: return
        print(f"\n  [REST] Fetching quotes for {len(all_tokens)} tokens"
              f" ({len(missing)} have no WS data yet)...")

        quotes = fetch_rest_quotes(self.session, all_tokens)
        if not quotes:
            print("  [REST] No data returned — will rely on WebSocket only")
            return

        populated = 0
        for ws_tok in all_tokens:
            # quotes keyed by "nse_fo|42295" or similar
            q = quotes.get(ws_tok)
            if not q:
                # Try alternate key forms
                raw = ws_tok.split("|")[-1]
                q = quotes.get(raw) or quotes.get(f"{FO_SEGMENT}|{raw}")
            if q:
                # Only update state if this token has NO live WS data yet
                if self.state.src(ws_tok) != "LIVE":
                    self.state.update(ws_tok, q, src="REST")
                    populated += 1

        print(f"  [REST] Populated {populated}/{len(all_tokens)} tokens from REST")
        self._render()  # Immediate re-render after REST data arrives

    # ── Expiry resolution ─────────────────────────────────────────────────────
    def _resolve_expiry(self):
        if not self.expiry:
            self.expiry = self.sm.get_nearest_expiry() or ""
            print(f"  [Expiry] Auto: {self.expiry}")
            return
        raw = self.expiry.upper().strip()
        for fmt in ("%d%b%y","%d%b%Y"):
            try:
                self.expiry = datetime.datetime.strptime(raw,fmt).strftime("%d%b%Y").upper()
                break
            except: pass
        if self.expiry not in self.sm.get_expiries():
            nearest = self.sm.get_nearest_expiry()
            print(f"  {fg(f'Expiry {self.expiry} not found → {nearest}', Y)}")
            self.expiry = nearest or self.expiry

    # ── Terminal renderer ─────────────────────────────────────────────────────
    def _fp(self, v, w=10):
        return fg(f"{v:>{w}.2f}", W, B) if v is not None else dim(f"{'—':>{w}}")

    def _fc(self, v, w=9):
        if v is None: return dim(f"{'—':>{w}}")
        s="+" if v>=0 else ""
        return fg(f"{s}{v:>{w-1}.2f}%", G if v>=0 else R)

    def _render(self):
        now_str = datetime.datetime.now().strftime("%H:%M:%S.%f")[:-3]
        up_str = ""
        if self._connect_time:
            e=int(time.time()-self._connect_time)
            up_str=f"{e//60}m{e%60:02d}s"

        # Market hours check (IST = UTC+5:30)
        ist_now = datetime.datetime.utcnow() + datetime.timedelta(hours=5, minutes=30)
        market_open = datetime.time(9,15) <= ist_now.time() <= datetime.time(15,30)
        mkt_str = fg("MARKET OPEN",G,B) if market_open else fg("MARKET CLOSED",DIM)

        lines = [CLR]
        lines.append(fg("╔"+"═"*74+"╗",C))
        ttl=" NIFTY ATM Options — Live Feed "
        rhs=f" ticks:{self._tick_count}(ws:{self._ws_ticks})  up:{up_str}  {now_str} "
        pad=max(0,74-len(ttl)-len(rhs))
        lines.append(fg("║",C)+fg(ttl,B,W)+" "*pad+dim(rhs)+fg("║",C))
        lines.append(fg("╠"+"═"*74+"╣",C))

        # Spot row
        spot_str = fg(f"{self.spot:>10,.2f}",B,Y) if self.spot else dim(f"{'waiting...':>10}")
        chg_val  = self.state.ff("__NIFTY_INDEX__","cng","change")
        chg_pct  = self.state.ff("__NIFTY_INDEX__","nc","net_change_percentage")
        nifty_chg=""
        if chg_val is not None and chg_pct is not None:
            nifty_chg=fg(f"  {chg_val:+.2f}  ({chg_pct:+.2f}%)",G if chg_val>=0 else R)
        lines.append(fg("║",C)+f"  NIFTY 50 :  {spot_str}{nifty_chg}   {mkt_str}")
        atm_s=fg(str(self.atm_strike),B,C) if self.atm_strike else dim("—")
        exp_s=fg(self.expiry or "—",W)
        lines.append(fg("║",C)+f"  ATM Strike:  {atm_s}    Expiry: {exp_s}")
        lines.append(fg("╠"+"═"*74+"╣",C))

        # Table header
        hdr=(f"  {'Strike':<8}  {'Type':<4}  {'LTP':>10}  {'Chg%':>9}"
             f"  {'OI':>12}  {'Vol':>10}  {'Bid':>8}  {'Ask':>8}  {'Src':>4}")
        lines.append(fg("║",C)+dim(hdr))
        lines.append(fg("║",C)+dim("  "+"─"*72))

        if self.atm_strike and self.expiry:
            for delta in range(-self.num_strikes, self.num_strikes+1):
                strike = self.atm_strike + delta*NIFTY_INTERVAL
                for opt in ("CE","PE"):
                    row = self.sm.find_option(strike, self.expiry, opt)
                    if not row:
                        lines.append(fg("║",C)+dim(f"  {strike:<8}  {opt:<4}  no instrument in master"))
                        continue
                    wt   = self.sm.ws_token(row)
                    ltp  = self.state.ltp(wt)
                    chgp = self.state.ff(wt,"nc","net_change_percentage")
                    oi   = self.state.fi(wt,"oi","open_interest")
                    vol  = self.state.fi(wt,"v","volume")
                    bid  = self.state.ff(wt,"bp","buy_price")
                    ask  = self.state.ff(wt,"sp","sell_price")
                    src  = self.state.src(wt)

                    oi_s  = f"{oi:>12,}" if oi else dim(f"{'—':>12}")
                    if vol is None:     vol_s=dim(f"{'—':>10}")
                    elif vol>=1_000_000:vol_s=f"{vol/1e6:>9.1f}M"
                    elif vol>=1_000:    vol_s=f"{vol/1000:>9.1f}K"
                    else:               vol_s=f"{vol:>10}"
                    bid_s = f"{bid:>8.2f}" if bid else dim(f"{'—':>8}")
                    ask_s = f"{ask:>8.2f}" if ask else dim(f"{'—':>8}")
                    atm_m = fg(" ◄ATM",B,Y) if delta==0 else "     "
                    oc    = G if opt=="CE" else R

                    # Source indicator
                    if src == "LIVE":   src_s = fg("LIVE",G)
                    elif src == "REST": src_s = fg("REST",Y)
                    else:               src_s = dim("  —")

                    lines.append(
                        fg("║",C)+
                        f"  {fg(f'{strike:<8}',B,W)}"
                        f"  {fg(opt,B,oc):<4}  "
                        f"{self._fp(ltp)}  {self._fc(chgp)}"
                        f"  {oi_s}  {vol_s}  {bid_s}  {ask_s}  {src_s}{atm_m}"
                    )
                if delta < self.num_strikes:
                    lines.append(fg("║",C)+dim("  "+"·"*72))
        else:
            lines.append(fg("║",C)+dim("  Waiting for NIFTY spot price..."))

        # Footer
        lines.append(fg("╠"+"═"*74+"╣",C))
        if self.atm_strike and self.expiry:
            ce_r=self.sm.find_option(self.atm_strike,self.expiry,"CE")
            pe_r=self.sm.find_option(self.atm_strike,self.expiry,"PE")
            ce_s=(ce_r.get("_trd_sym") or self.sm.ws_token(ce_r)) if ce_r else "—"
            pe_s=(pe_r.get("_trd_sym") or self.sm.ws_token(pe_r)) if pe_r else "—"
            lines.append(fg("║",C)+f"  {dim('ATM CE:')} {fg(ce_s,C)}   {dim('ATM PE:')} {fg(pe_s,C)}")

        ws_ok = bool(getattr(self,"ws",None) and getattr(self.ws,"connected",False))
        rest_info = dim("REST=last close  LIVE=websocket tick  —=no data")
        lines.append(fg("║",C)+
                     f"  {fg('● LIVE',G,B) if ws_ok else fg('● DISCONNECTED',R)}"
                     f"   {dim('wss://mlhsm.kotaksecurities.com')}   {rest_info}")
        lines.append(fg("╚"+"═"*74+"╝",C))

        sys.stdout.write("\n".join(lines)+"\n")
        sys.stdout.flush()


# ══════════════════════════════════════════════════════════════════════════════
# MAIN
# ══════════════════════════════════════════════════════════════════════════════
def main():
    parser = argparse.ArgumentParser(description="NIFTY ATM Options — Kotak Neo v2")
    parser.add_argument("--expiry",        "-e", default=None)
    parser.add_argument("--strikes",       "-s", type=int, default=1)
    parser.add_argument("--refresh-scrip", "-r", action="store_true")
    parser.add_argument("--list-expiries", "-l", action="store_true")
    parser.add_argument("--debug",         "-d", action="store_true")
    args = parser.parse_args()

    print(); print(fg("╔"+"═"*52+"╗",C))
    print(fg("║",C)+fg("  NIFTY ATM Options — Live Tracker (Kotak Neo v2)  ",B,W)+fg("║",C))
    print(fg("╚"+"═"*52+"╝",C))

    print(f"\n{fg('[1/3] Authenticating...', Y)}")
    try:
        session = connect()
    except Exception as e:
        print(f"\n  {fg(f'Login failed: {e}', R)}"); sys.exit(1)

    print(f"\n{fg('[2/3] Loading instrument master...', Y)}")
    print(f"  real_base_url: {session.get('real_base_url')}")
    sm = ScripMaster(session)
    if not sm.load(force_refresh=args.refresh_scrip):
        print(f"\n  {fg('✗ Scrip master failed', R)}"); sys.exit(1)
    if not sm._rows:
        print(f"\n  {fg('✗ No NIFTY options in master', R)}"); sys.exit(1)

    expiries = sm.get_expiries()
    print(f"\n  Expiries ({len(expiries)}): {', '.join(expiries[:6])}"
          +(f" +{len(expiries)-6}" if len(expiries)>6 else ""))

    if args.list_expiries:
        print("\n  All NIFTY expiries:\n")
        for i,ex in enumerate(expiries):
            print(f"    {ex}"+(fg("  ← nearest",G) if i==0 else ""))
        sys.exit(0)

    print(f"\n{fg('[3/3] Starting live feed...', Y)}")
    print(f"  Strategy: WebSocket (live ticks) + REST fallback (last close prices)")

    watcher = NiftyATMWatcher(
        session=session, sm=sm,
        expiry=args.expiry, num_strikes=args.strikes, debug=args.debug)
    signal.signal(signal.SIGINT, lambda s,f: (watcher._shutdown(), sys.exit(0)))
    watcher.run()

if __name__ == "__main__":
    main()
