#!/usr/bin/env python3
"""kalshi_flow spider: overnight crowd recorder for the cow-theory test.

Every ~5 min, lists open tennis match markets on Kalshi (public endpoints, no API key),
appends every new trade to ~/kalshi-flow/trades-YYYY-MM-DD.jsonl and one price/volume
snapshot per market to ~/kalshi-flow/snaps-YYYY-MM-DD.jsonl. Once a day at 7 AM local
time it POSTs a compact summary of the previous 24h (type kalshi_flow_daily).
Raw files older than 14 days are deleted.

Env: SPIDER_DRY=1 prints webhook payloads instead of POSTing; KALSHI_FLOW_ONCE=1 runs
one poll cycle (plus a summary build, printed) and exits."""
import json, os, sys, time, glob, gzip, shutil, traceback, urllib.request, urllib.parse, urllib.error
import datetime as dt
from collections import defaultdict

BASE = "https://api.elections.kalshi.com/trade-api/v2"
URL = "https://api2.cursor.sh/automations/webhook/9a29ec51-6d61-52d3-b269-3f7486a00542"
DRY = os.environ.get("SPIDER_DRY") == "1"
ONCE = os.environ.get("KALSHI_FLOW_ONCE") == "1"
DATA = os.path.expanduser("~/kalshi-flow")
os.makedirs(DATA, exist_ok=True)
STATE = os.path.join(DATA, "state.json")
try:
    from zoneinfo import ZoneInfo
    CT = ZoneInfo("America/Chicago")
except Exception:
    CT = None

# Tennis MATCH series only (not set/game/tournament-winner markets, not table tennis).
SERIES = [
    "KXATPMATCH", "KXATPCHALLENGERMATCH", "KXCHALLENGERMATCH", "KXWTAMATCH", "KXWTACHALLENGERMATCH",
    "KXITFMATCH", "KXITFWMATCH", "KXATPDOUBLES", "KXATPCHALLENGERDOUBLES", "KXWTADOUBLES",
    "KXITFDOUBLES", "KXITFWDOUBLES", "KXEXHIBITIONMEN", "KXEXHIBITIONWOMEN", "KXTENNISEXHIBITION",
    "KXDAVISCUPMATCH", "KXUNITEDCUPMATCH", "KXLAVERCUPMATCH", "KXLAVERCUPDOUBLESMATCH",
    "KXMIXEDDOUBLESMATCH", "KXBATTLEOFSEXES", "KXSIXKINGSMATCH", "KXSIXKINGSSLAMMATCH",
]
POLL_S = 300
REQ_GAP = 0.25          # polite pause between requests
BACKFILL_S = 6 * 3600   # first time we see a market, pull this much recent history
OVERLAP_S = 120         # re-scan window for late-published trades (deduped by trade id)
KEEP_DAYS = 14
DONE = {"finalized", "settled", "determined"}

def log(msg): print(time.strftime("%m-%d %H:%M:%S"), msg, flush=True)
def fl(x):
    try: return float(x)
    except Exception: return None
def iso_ts(s):
    try: return dt.datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()
    except Exception: return None
def day(ts=None): return time.strftime("%Y-%m-%d", time.localtime(ts if ts is not None else time.time()))

# ---------- state ----------
def load_state():
    try:
        with open(STATE) as f: return json.load(f)
    except Exception: return {}
def save_state(st):
    tmp = STATE + ".tmp"
    with open(tmp, "w") as f: json.dump(st, f, separators=(",", ":"))
    os.replace(tmp, STATE)

# ---------- http ----------
_last_req = [0.0]
def get(path, params=None, tries=5):
    url = BASE + path + ("?" + urllib.parse.urlencode(params) if params else "")
    delay = 2
    for i in range(tries):
        wait = REQ_GAP - (time.time() - _last_req[0])
        if wait > 0: time.sleep(wait)
        _last_req[0] = time.time()
        try:
            req = urllib.request.Request(url, headers={"Accept": "application/json", "User-Agent": "spider-nest/kalshi_flow"})
            with urllib.request.urlopen(req, timeout=30) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            if e.code == 429 or e.code >= 500:
                log(f"http {e.code} {path}; backoff {delay}s"); time.sleep(delay); delay = min(delay * 2, 60); continue
            log(f"http {e.code} {path} {params}"); return None
        except Exception as e:
            log(f"net error {path}: {e!r}"); time.sleep(delay); delay = min(delay * 2, 60)
    return None

def post(p):
    p["spider"] = "kalshi_flow"
    body = json.dumps(p, separators=(",", ":"))
    if DRY:
        print("DRY POST", len(body), "bytes:", body, flush=True); return "dry"
    try:
        key = open(os.path.expanduser("~/.spider_key")).read().strip()
    except Exception as e:
        log(f"no webhook key: {e}"); return None
    req = urllib.request.Request(URL, data=body.encode(), method="POST",
        headers={"Content-Type": "application/json", "Authorization": "Bearer " + key})
    for i in range(3):
        try:
            with urllib.request.urlopen(req, timeout=30) as r: return r.status
        except Exception as e:
            log(f"post error: {e}"); time.sleep(30)

# ---------- files ----------
def append(kind, rows):
    if not rows: return
    with open(os.path.join(DATA, f"{kind}-{day()}.jsonl"), "a") as f:
        for r in rows: f.write(json.dumps(r, separators=(",", ":")) + "\n")

def read_kind(kind, since_day):
    """Yield rows from kind-*.jsonl(.gz) files dated >= since_day."""
    for p in sorted(glob.glob(os.path.join(DATA, f"{kind}-*.jsonl")) + glob.glob(os.path.join(DATA, f"{kind}-*.jsonl.gz"))):
        d = os.path.basename(p).split("-", 1)[1][:10]
        if d < since_day: continue
        op = gzip.open if p.endswith(".gz") else open
        try:
            with op(p, "rt") as f:
                for line in f:
                    try: yield json.loads(line)
                    except Exception: pass
        except Exception as e:
            log(f"read error {p}: {e}")

def housekeep():
    today = dt.date.today()
    for p in glob.glob(os.path.join(DATA, "*.jsonl")) + glob.glob(os.path.join(DATA, "*.jsonl.gz")):
        try:
            d = dt.date.fromisoformat(os.path.basename(p).split("-", 1)[1][:10])
        except Exception:
            continue
        age = (today - d).days
        if age > KEEP_DAYS:
            os.remove(p)
        elif age >= 1 and p.endswith(".jsonl"):   # gzip finished days to save space
            with open(p, "rb") as fi, gzip.open(p + ".gz", "wb") as fo: shutil.copyfileobj(fi, fo)
            os.remove(p)

# ---------- polling ----------
def list_open():
    out = {}
    for s in SERIES:
        cursor = None
        for _ in range(10):
            p = {"series_ticker": s, "status": "open", "limit": 1000}
            if cursor: p["cursor"] = cursor
            d = get("/markets", p)
            if d is None: break
            for m in d.get("markets", []):
                out[m["ticker"]] = m
            cursor = d.get("cursor")
            if not cursor or not d.get("markets"): break
    return out

def fetch_by_tickers(tickers):
    out = {}
    tickers = list(tickers)
    for i in range(0, len(tickers), 50):
        d = get("/markets", {"tickers": ",".join(tickers[i:i + 50]), "limit": 100})
        if d is None: continue
        for m in d.get("markets", []):
            out[m["ticker"]] = m
    return out

def fetch_trades(tk, min_ts):
    trades, cursor = [], None
    for _ in range(20):
        p = {"ticker": tk, "limit": 1000, "min_ts": int(min_ts - OVERLAP_S)}
        if cursor: p["cursor"] = cursor
        d = get("/markets/trades", p)
        if d is None: return None
        trades += d.get("trades", [])
        cursor = d.get("cursor")
        if not cursor or not d.get("trades"): break
    return trades

def poll(st):
    t0 = time.time()
    cur = st.setdefault("cursors", {})    # tk -> {"ts": last trade ts, "ids": trade ids at that ts}
    meta = st.setdefault("markets", {})   # tk -> small metadata incl. status/result
    watch = st.setdefault("watch", {})    # tk -> ts it left the open list (keep polling trades until settled)
    openm = list_open()
    now = time.time()

    # markets that dropped out of 'open' since last poll: look them up for status/result
    gone = [tk for tk in list(watch) + [tk for tk in meta if tk not in openm and tk not in watch
                                        and meta[tk].get("st") not in DONE and now - meta[tk].get("seen", 0) < 3 * 86400]]
    gone = sorted(set(gone))
    looked = fetch_by_tickers(gone) if gone else {}

    snaps = []
    for tk, m in openm.items():
        snaps.append({"t": int(now), "tk": tk, "yb": fl(m.get("yes_bid_dollars")), "ya": fl(m.get("yes_ask_dollars")),
                       "lp": fl(m.get("last_price_dollars")), "v": fl(m.get("volume_fp")), "st": m.get("status")})
    append("snaps", snaps)

    allm = dict(looked); allm.update(openm)
    new_rows, n_req = [], 0
    for tk, m in allm.items():
        mm = meta.setdefault(tk, {})
        mm.update({"ev": m.get("event_ticker"), "p": m.get("yes_sub_title"), "st": m.get("status"),
                   "res": m.get("result") or "", "seen": int(now)})
        vol = fl(m.get("volume_fp")) or 0.0
        c = cur.get(tk)
        if c is None:
            c = cur[tk] = {"ts": now - BACKFILL_S, "recent": [], "vol": None}
        # settled and already swept once after settling -> stop
        if mm.get("st") in DONE and c.get("final"):
            continue
        if c.get("vol") is not None and vol == c["vol"] and mm.get("st") not in DONE:
            continue   # no new volume, no new trades
        tr = fetch_trades(tk, c["ts"] - 1); n_req += 1
        if tr is None: continue
        # Kalshi can publish a trade a little late, so re-scan the last OVERLAP_S seconds and
        # skip ids we already recorded in that window (cursor = newest trade time seen).
        recent = [x for x in c.get("recent", []) if x[0] >= c["ts"] - OVERLAP_S]
        seen_ids = {x[1] for x in recent}
        fresh = []
        for x in tr:
            ts = iso_ts(x.get("created_time", ""))
            if ts is None or ts < c["ts"] - OVERLAP_S: continue
            if x.get("trade_id") in seen_ids: continue
            seen_ids.add(x.get("trade_id"))
            fresh.append((ts, x))
        if fresh:
            fresh.sort(key=lambda z: z[0])
            for ts, x in fresh:
                new_rows.append({"ts": round(ts, 3), "id": x.get("trade_id"), "tk": tk, "ev": mm.get("ev"),
                                 "n": fl(x.get("count_fp")), "yp": fl(x.get("yes_price_dollars")),
                                 "side": x.get("taker_outcome_side") or x.get("taker_side")})
            newest = max(c["ts"], fresh[-1][0])
            recent += [[ts, x.get("trade_id")] for ts, x in fresh]
            c["ts"] = newest
            c["recent"] = [x for x in recent if x[0] >= newest - OVERLAP_S]
        c["vol"] = vol
        if mm.get("st") in DONE:
            c["final"] = True
    # trades file: bucket by trade day isn't needed; file by recording day keeps appends simple
    append("trades", new_rows)

    # update watch list
    for tk in openm: watch.pop(tk, None)
    for tk in gone:
        m = looked.get(tk)
        if m is None: continue
        if m.get("status") in DONE or cur.get(tk, {}).get("final"):
            watch.pop(tk, None)
        else:
            watch.setdefault(tk, int(now))
    for tk, since in list(watch.items()):
        if now - since > 3 * 86400: watch.pop(tk, None)
    # prune old metadata/cursors
    for tk in list(meta):
        if tk not in openm and now - meta[tk].get("seen", 0) > (KEEP_DAYS + 1) * 86400:
            meta.pop(tk, None); cur.pop(tk, None)
    st["last_poll"] = int(now)
    save_state(st)
    log(f"poll: {len(openm)} open markets, {len(looked)} followed after close, {n_req} trade calls, "
        f"{len(new_rows)} new trades, {len(snaps)} snaps, {time.time() - t0:.0f}s")
    return {"open": len(openm), "new_trades": len(new_rows), "series_open": sorted({tk.split('-')[0] for tk in openm})}

# ---------- daily summary ----------
def ct_hour(ts):
    d = dt.datetime.fromtimestamp(ts, CT) if CT else dt.datetime.fromtimestamp(ts)
    return d.hour

def build_summary(st, end_ts=None):
    end_ts = end_ts or time.time()
    start_ts = end_ts - 86400
    since_day = day(start_ts - 86400)
    meta = st.get("markets", {})
    trades = [t for t in read_kind("trades", since_day) if start_ts <= t.get("ts", 0) <= end_ts]
    # dedupe by trade id, just in case
    uniq = {}
    for t in trades: uniq[t.get("id") or (t["tk"], t["ts"])] = t
    trades = list(uniq.values())
    by_ev = defaultdict(list)
    for t in trades:
        by_ev[t.get("ev") or t["tk"].rsplit("-", 1)[0]].append(t)
    # all recorded trades per event (for 'first trade' and favorite), last few days
    allev = defaultdict(list)
    for t in read_kind("trades", day(start_ts - 3 * 86400)):
        allev[t.get("ev") or t["tk"].rsplit("-", 1)[0]].append(t)
    # latest snapshot per ticker for status/result fallback
    lastsnap = {}
    for s in read_kind("snaps", since_day):
        lastsnap[s["tk"]] = s

    def mstatus(tk):
        mm = meta.get(tk, {})
        return mm.get("st"), mm.get("res") or ""

    matches = []
    for ev, ts_in in by_ev.items():
        tickers = sorted({t["tk"] for t in allev[ev]} | {t["tk"] for t in ts_in} |
                         {tk for tk, mm in meta.items() if mm.get("ev") == ev})
        sts = {tk: mstatus(tk) for tk in tickers}
        finished = any((s in DONE) or r in ("yes", "no") for s, r in sts.values()) or \
                   any(s in ("closed",) for s, r in sts.values())
        if not finished: continue
        allt = sorted(allev[ev] or ts_in, key=lambda t: t["ts"])
        # collapse to one 'player A' view: pick the first ticker alphabetically as side A
        a_tk = tickers[0]
        def a_price(t):
            yp = t.get("yp")
            if yp is None: return None
            return yp if t["tk"] == a_tk else 1 - yp
        def backs_a(t):
            yes = (t.get("side") == "yes")
            return yes if t["tk"] == a_tk else (not yes)
        first = next((t for t in allt if t.get("yp") is not None), None)
        pa = a_price(first) if first else None
        if pa is None: continue
        fav_is_a = pa >= 0.5
        fav_tk = a_tk if fav_is_a else (tickers[1] if len(tickers) > 1 else a_tk)
        fav_p = pa if fav_is_a else 1 - pa
        fav_name = meta.get(fav_tk, {}).get("p") or fav_tk.rsplit("-", 1)[-1]
        fb = ob = 0.0
        hours = defaultdict(float)
        for t in ts_in:
            n = t.get("n") or 0
            if backs_a(t) == fav_is_a: fb += n
            else: ob += n
            hours[ct_hour(t["ts"])] += n
        total = fb + ob
        res = None
        for tk, (s, r) in sts.items():
            if r == "yes":
                won_a = (tk == a_tk)
                res = "fav" if won_a == fav_is_a else "dog"
        peak = max(hours, key=hours.get) if hours else None
        matches.append({"ev": ev, "fav": fav_name[:22], "fp": round(fav_p, 3),
                        "fb": round(fb), "ob": round(ob),
                        "one": round(fb / total, 2) if total else None,
                        "c": round(total), "h": peak, "r": res})
    matches.sort(key=lambda m: -m["c"])
    n_finished = len(matches)
    matches = matches[:40]
    out = {"type": "kalshi_flow_daily",
           "window_end": dt.datetime.fromtimestamp(end_ts, CT).strftime("%m-%d %H:%M CT") if CT else str(int(end_ts)),
           "trades": len(trades), "markets": len({t["tk"] for t in trades}),
           "events": len(by_ev), "finished": n_finished,
           "legend": "fp=fav price at 1st trade; fb/ob=fav/other-side taker buys (contracts); one=fb/(fb+ob); c=contracts; h=busiest hr CT; r=fav/dog won",
           "matches": matches}
    while len(json.dumps(out, separators=(",", ":"))) > 19000 and out["matches"]:
        out["matches"] = out["matches"][:-1]
    return out

def refresh_results(st):
    """Before the daily summary, look up status/result of markets that traded and aren't known settled."""
    meta = st.setdefault("markets", {})
    since_day = day(time.time() - 2 * 86400)
    tks = {t["tk"] for t in read_kind("trades", since_day)}
    need = [tk for tk in tks if meta.get(tk, {}).get("st") not in DONE]
    for tk, m in fetch_by_tickers(need).items():
        mm = meta.setdefault(tk, {})
        mm.update({"ev": m.get("event_ticker"), "p": m.get("yes_sub_title"), "st": m.get("status"),
                   "res": m.get("result") or ""})
        mm.setdefault("seen", int(time.time()))
    save_state(st)

# ---------- main loop ----------
def main():
    st = load_state()
    fails = 0
    while True:
        try:
            poll(st)
            fails = 0
        except Exception as e:
            fails += 1
            log("poll failed: " + traceback.format_exc()[-800:])
            if fails >= 6 and time.time() - st.get("last_crash_alert", 0) > 3600:
                post({"type": "kalshi_flow_crash", "fails": fails, "err": repr(e)[:200]})
                st["last_crash_alert"] = time.time(); save_state(st)
        try:
            now = dt.datetime.now()
            today = now.strftime("%Y-%m-%d")
            if ONCE or (now.hour == 7 and st.get("last_report") != today):
                if not ONCE:
                    st["last_report"] = today; save_state(st)   # mark first so a failure can't spam
                refresh_results(st)
                s = build_summary(st)
                if ONCE:
                    print("SUMMARY", json.dumps(s, separators=(",", ":")), flush=True)
                else:
                    post(s)
            if st.get("last_clean") != today:
                housekeep(); st["last_clean"] = today; save_state(st)
        except Exception:
            log("daily/housekeep failed: " + traceback.format_exc()[-800:])
        if ONCE: break
        # sleep to the next 5-min boundary
        time.sleep(max(5, POLL_S - (time.time() % POLL_S)))

if __name__ == "__main__":
    main()
