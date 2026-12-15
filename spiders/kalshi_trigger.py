#!/usr/bin/env python3
"""kalshi_trigger spider: wakes Leora only when a Kalshi tennis favorite is worth betting.

Every ~10 min, but only between 10:00 AM and 9:59 PM America/Chicago, it scans open Kalshi
tennis match markets (public endpoints, no API key, never places orders) and looks for
pre-match favorites that meet the pip's FALLBACK_2H rules (mirrored from
run_fav85_once.py):
  - market status active/open, 0.75 <= YES ask <= 0.90, spread (ask - bid) <= 0.05, volume >= 100
  - one market per event (highest volume)
  - match scheduled to start within the next 2h and not started: milestone.start_date (UTC)
    from GET /milestones?related_event_ticker=..., status not_started on
    GET /live_data/{type}/milestone/{id}, milestone details.status sch/not_started, no
    stoppage/postponement, no scores, not more than 10 min past its start
  - scheduled start between 10:00 AM and 9:59 PM CT
  - YES player maps cleanly to a competitor (UUID + milestone checks)
When at least one candidate exists it POSTs
  {"type":"kalshi_candidates","spider":"kalshi_trigger","count":N,"candidates":[{ticker,player,ask,start_ct}...]}
to the webhook. At most one POST every 2 hours (last-sent time kept in
~/kalshi_trigger_state.json so restarts don't reset it), and no POST when every candidate's
ticker was already in the previous POST. Payload is kept under ~1.8 KB.

Env: SPIDER_DRY=1 prints webhook payloads instead of POSTing.
     SPIDER_ONCE=1 does one scan (prints the result) and exits.
     SPIDER_IGNORE_HOURS=1 skips only the 10 AM-10 PM scan-time gate (testing)."""
import json, os, sys, time, re, traceback, unicodedata, urllib.request, urllib.parse, urllib.error
import datetime as dt
try:
    from zoneinfo import ZoneInfo
    CT = ZoneInfo("America/Chicago")
except Exception:   # no tz database: US Central with DST rules (2nd Sun Mar .. 1st Sun Nov)
    CT = None

BASE = "https://api.elections.kalshi.com/trade-api/v2"
URL = "https://api2.cursor.sh/automations/webhook/9a29ec51-6d61-52d3-b269-3f7486a00542"
DRY = os.environ.get("SPIDER_DRY") == "1"
ONCE = os.environ.get("SPIDER_ONCE") == "1"
IGNORE_HOURS = os.environ.get("SPIDER_IGNORE_HOURS") == "1"
STATE = os.path.expanduser("~/kalshi_trigger_state.json")

# Same series list as run_fav85_once.py.
SERIES = [
    "KXWTAMATCH", "KXWTACHALLENGERMATCH", "KXITFWMATCH", "KXWTADOUBLES", "KXITFWDOUBLES", "KXEXHIBITIONWOMEN",
    "KXATPMATCH", "KXATPCHALLENGERMATCH", "KXCHALLENGERMATCH", "KXITFMATCH", "KXATPDOUBLES",
    "KXATPCHALLENGERDOUBLES", "KXITFDOUBLES", "KXEXHIBITIONMEN", "KXTENNISEXHIBITION", "KXDAVISCUPMATCH",
    "KXUNITEDCUPMATCH", "KXLAVERCUPMATCH", "KXLAVERCUPDOUBLESMATCH", "KXMIXEDDOUBLESMATCH", "KXBATTLEOFSEXES",
    "KXSIXKINGSMATCH", "KXSIXKINGSSLAMMATCH", "KXWTTTEAMMATCH",
]
SCAN_S = 600
REQ_GAP = 0.25
FIRST_HOUR, END_HOUR = 10, 22          # scan window [10:00, 22:00) CT
MIN_ASK, MAX_ASK, MAX_SPREAD, MIN_VOL = 0.75, 0.90, 0.05, 100.0
FALLBACK_WINDOW_S = 7200
PREMATCH_LATE_GRACE_S = 600
BAD_MS_STATUS = {"pp", "s", "ss", "postponed", "suspended", "interrupted", "delayed", "cancelled", "canceled",
                 "abandoned", "walkover", "retired"}
BAD_WIDGET = {"suspended", "postponed", "delayed", "cancelled", "canceled", "abandoned", "interrupted"}
PREMATCH_MS_OK = {"sch", "not_started"}
LIVE_STATUS = ("live", "in_progress", "started", "inplay")
POST_GAP_S = 2 * 3600
MAX_PAYLOAD = 1800
MAX_LIST = 10

def log(msg): print(time.strftime("%m-%d %H:%M:%S"), msg, flush=True)
def fl(x):
    try: return float(x) if x not in (None, "") else None
    except Exception: return None
def parse_iso(x):
    try: return dt.datetime.fromisoformat(str(x).replace("Z", "+00:00")).timestamp()
    except Exception: return None
def ct(ts):
    if CT is not None: return dt.datetime.fromtimestamp(ts, CT)
    u = dt.datetime.fromtimestamp(ts, dt.timezone.utc).replace(tzinfo=None)
    y = u.year
    mar = dt.datetime(y, 3, 8); dst_start = mar + dt.timedelta(days=(6 - mar.weekday()) % 7, hours=8)
    nov = dt.datetime(y, 11, 1); dst_end = nov + dt.timedelta(days=(6 - nov.weekday()) % 7, hours=7)
    return u - dt.timedelta(hours=5 if dst_start <= u < dst_end else 6)

# ---------- state ----------
def load_state():
    try:
        with open(STATE) as f: return json.load(f)
    except Exception: return {}
def save_state(st):
    tmp = STATE + ".tmp"
    with open(tmp, "w") as f: json.dump(st, f, separators=(",", ":"))
    os.replace(tmp, STATE)

# ---------- http (public, unauthenticated) ----------
_last_req = [0.0]
def get(path, params=None, tries=4):
    url = BASE + path + ("?" + urllib.parse.urlencode(params) if params else "")
    delay = 2
    for i in range(tries):
        wait = REQ_GAP - (time.time() - _last_req[0])
        if wait > 0: time.sleep(wait)
        _last_req[0] = time.time()
        try:
            req = urllib.request.Request(url, headers={"Accept": "application/json", "User-Agent": "spider-nest/kalshi_trigger"})
            with urllib.request.urlopen(req, timeout=30) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            if e.code == 429 or e.code >= 500:
                log(f"http {e.code} {path}; backoff {delay}s"); time.sleep(delay); delay = min(delay * 2, 30); continue
            log(f"http {e.code} {path} {params}"); return None
        except Exception as e:
            log(f"net error {path}: {e!r}"); time.sleep(delay); delay = min(delay * 2, 30)
    return None

def post(p):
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

# ---------- market scan ----------
def list_open():
    out, errs = {}, []
    for s in SERIES:
        cursor = None
        for _ in range(6):
            p = {"series_ticker": s, "status": "open", "limit": 1000}
            if cursor: p["cursor"] = cursor
            d = get("/markets", p)
            if d is None:
                errs.append(s); break
            for m in d.get("markets", []):
                out[m["ticker"]] = m
            cursor = d.get("cursor")
            if not cursor or not d.get("markets"): break
    return out, errs

def price_ok(m):
    if m.get("status") not in ("active", "open"): return False
    bid, ask, vol = fl(m.get("yes_bid_dollars")), fl(m.get("yes_ask_dollars")), fl(m.get("volume_fp")) or 0.0
    if bid is None or ask is None: return False
    if not (MIN_ASK - 1e-9 <= ask <= MAX_ASK + 1e-9): return False
    if (ask - bid) > MAX_SPREAD + 1e-9: return False
    if vol < MIN_VOL: return False
    return True

_SB_CACHE = {}
def get_scoreboard(event_ticker):
    """Same milestone selection as the pip. Returns dict (never raises)."""
    if event_ticker in _SB_CACHE: return _SB_CACHE[event_ticker]
    sb = {"event": event_ticker, "ok": False, "reason": None}
    try:
        d = get("/milestones", {"related_event_ticker": event_ticker, "limit": 5})
        if d is None:
            sb["reason"] = "milestones_fetch_failed"; _SB_CACHE[event_ticker] = sb; return sb
        ms_list = [m for m in (d.get("milestones") or [])
                   if str(m.get("type") or "").startswith("tennis")
                   and event_ticker in ((m.get("primary_event_tickers") or []) + (m.get("related_event_tickers") or [])
                                        + [(m.get("details") or {}).get("main_game_event_ticker")])]
        ids = {m.get("id") for m in ms_list}
        if not ms_list:
            sb["reason"] = "no_tennis_milestone"
        elif len(ids) > 1:
            sb["reason"] = "multiple_milestones"
        else:
            ms = ms_list[0]
            md = ms.get("details") or {}
            sb.update({"milestone_id": ms.get("id"), "milestone_type": ms.get("type"),
                       "milestone_title": ms.get("title"),
                       "ms_first": md.get("first_competitor_id"), "ms_second": md.get("second_competitor_id"),
                       "ms_status": md.get("status"), "ms_start": ms.get("start_date")})
            ld = get(f"/live_data/{ms['type']}/milestone/{ms['id']}")
            if ld is None:
                sb["reason"] = "live_data_fetch_failed"; _SB_CACHE[event_ticker] = sb; return sb
            det = (ld.get("live_data") or {}).get("details") or {}
            sb["status"] = str(det.get("status") or "").lower()
            sb["c1_id"], sb["c2_id"] = det.get("competitor1_id"), det.get("competitor2_id")
            sb["c1_rs"] = det.get("competitor1_round_scores") or []
            sb["c2_rs"] = det.get("competitor2_round_scores") or []
            sb["stoppage"] = str(det.get("stoppage_status") or "").lower()
            sb["widget"] = str(det.get("widget_status") or "").lower()
            sb["winner"] = det.get("winner") or ""
            sb["ok"] = True
    except Exception as e:
        sb["reason"] = f"scoreboard_err:{e}"
    _SB_CACHE[event_ticker] = sb
    return sb

def is_live_with_score(sb):
    if not sb.get("ok"): return False
    return sb.get("status") in LIVE_STATUS and (bool(sb.get("c1_rs")) or bool(sb.get("c2_rs")))

def match_timing(sb, now):
    """Pre-match-only version of the pip's match_timing. Returns (kind, start_ts, reason)."""
    st = parse_iso(sb.get("ms_start")) if sb.get("ms_start") else None
    if not sb.get("ok"): return "skip", st, "no_scoreboard:" + str(sb.get("reason"))
    ms_status = str(sb.get("ms_status") or "").lower()
    status = sb.get("status") or ""
    if ms_status in BAD_MS_STATUS: return "skip", st, f"stopped_ms_status={ms_status}"
    if sb.get("stoppage"): return "skip", st, "stoppage"
    if sb.get("widget") in BAD_WIDGET: return "skip", st, "widget"
    if sb.get("winner"): return "skip", st, "already_has_winner"
    if status in LIVE_STATUS:
        return "skip", st, "live_prematch_only" if is_live_with_score(sb) else "live_status_but_no_score"
    if status == "not_started":
        if sb.get("c1_rs") or sb.get("c2_rs"): return "skip", st, "not_started_but_has_scores"
        if ms_status not in PREMATCH_MS_OK: return "skip", st, "ms_status_not_prematch"
        if st is None: return "skip", st, "start_time_unknown"
        if st > now + FALLBACK_WINDOW_S: return "skip", st, "start_gt_2h"
        if st < now - PREMATCH_LATE_GRACE_S: return "skip", st, "past_start_not_started_delayed"
        return "prematch_2h", st, "starts_within_2h"
    return "skip", st, f"status={status or 'unknown'}"

def _norm(s):
    return unicodedata.normalize("NFKD", s or "").encode("ascii", "ignore").decode().lower()

def _name_side(name, title):
    parts = re.split(r"\s+vs\.?\s+", _norm(title))
    if len(parts) != 2: return None
    toks = [t for t in re.split(r"[\s/.,'-]+", _norm(name)) if len(t) >= 2]
    h1 = any(re.search(r"\b" + re.escape(t) + r"\b", parts[0]) for t in toks)
    h2 = any(re.search(r"\b" + re.escape(t) + r"\b", parts[1]) for t in toks)
    if h1 and not h2: return "first"
    if h2 and not h1: return "second"
    return None

def mapped_ok(market, event_markets, sb):
    if not sb.get("ok"): return False
    c1, c2 = sb.get("c1_id"), sb.get("c2_id")
    if not c1 or not c2 or c1 == c2: return False
    f, s = sb.get("ms_first"), sb.get("ms_second")
    if f or s:
        if f != c1 or s != c2: return False
    yid = (market.get("custom_strike") or {}).get("tennis_competitor")
    if not yid: return False
    if yid == c1: p = 1
    elif yid == c2: p = 2
    else: return False
    others = [((m.get("custom_strike") or {}).get("tennis_competitor")) for m in event_markets
              if m.get("ticker") != market.get("ticker")]
    opp_id = c2 if p == 1 else c1
    if not others or any(o != opp_id for o in others): return False
    side = _name_side(market.get("yes_sub_title"), sb.get("milestone_title"))
    if side is not None and side != ("first" if p == 1 else "second"): return False
    return True

def scan(now=None):
    """Returns (candidates, skipped_counts, info). candidates sorted by start time."""
    now = time.time() if now is None else now
    _SB_CACHE.clear()
    markets, errs = list_open()
    by_ev = {}
    for m in markets.values():
        by_ev.setdefault(m["event_ticker"], []).append(m)
    qualifying = [m for m in markets.values() if price_ok(m)]
    skipped, seen, out = {}, set(), []
    def sk(why): skipped[why] = skipped.get(why, 0) + 1
    for m in sorted(qualifying, key=lambda m: -(fl(m.get("volume_fp")) or 0)):
        ev = m["event_ticker"]
        if ev in seen: continue
        sb = get_scoreboard(ev)
        kind, st, why = match_timing(sb, now)
        if kind != "prematch_2h": sk(why); continue
        if not mapped_ok(m, by_ev.get(ev, [m]), sb): sk("unmapped"); continue
        s = ct(st)
        if not (FIRST_HOUR <= s.hour < END_HOUR): sk("start_outside_10am_10pm"); continue
        seen.add(ev)
        out.append({"ticker": m["ticker"], "player": m.get("yes_sub_title") or "", "ask": fl(m.get("yes_ask_dollars")),
                    "start_ct": s.strftime("%-I:%M %p"), "_start": st})
    out.sort(key=lambda c: c["_start"])
    info = {"open_markets": len(markets), "qualifying_price": len(qualifying), "series_errors": errs}
    return out, skipped, info

def build_payload(cands):
    lst = [{"ticker": c["ticker"], "player": c["player"][:24], "ask": c["ask"], "start_ct": c["start_ct"]}
           for c in cands[:MAX_LIST]]
    p = {"type": "kalshi_candidates", "spider": "kalshi_trigger", "count": len(cands), "candidates": lst}
    while len(json.dumps(p, separators=(",", ":"))) > MAX_PAYLOAD and p["candidates"]:
        p["candidates"] = p["candidates"][:-1]
    return p

def in_window(now=None):
    h = ct(time.time() if now is None else now).hour
    return FIRST_HOUR <= h < END_HOUR

def cycle(st):
    nowc = ct(time.time())
    if not IGNORE_HOURS and not in_window():
        log(f"outside 10 AM-10 PM CT ({nowc:%H:%M}); no scan"); return
    t0 = time.time()
    cands, skipped, info = scan()
    log(f"scan {nowc:%H:%M} CT: {info['open_markets']} open markets, {info['qualifying_price']} pass price/spread/volume, "
        f"{len(cands)} candidate(s); skipped {skipped}; {time.time() - t0:.0f}s"
        + (f"; series errors {info['series_errors']}" if info["series_errors"] else ""))
    for c in cands:
        log(f"  cand {c['ticker']} {c['player']} ask {c['ask']} start {c['start_ct']} CT")
    if info["series_errors"] and len(info["series_errors"]) >= len(SERIES) // 2:
        log("too many series failed; not treating as a clean scan")
    if not cands:
        if ONCE: print("RESULT: no candidates; nothing to send", flush=True)
        return
    tickers = sorted(c["ticker"] for c in cands)
    prev = set(st.get("last_tickers") or [])
    last_sent = float(st.get("last_sent") or 0)
    payload = build_payload(cands)
    if set(tickers) <= prev:
        why = "all candidates already in previous POST"
    elif time.time() - last_sent < POST_GAP_S:
        why = f"rate limit: last POST {int((time.time() - last_sent) / 60)} min ago (< 2h)"
    else:
        why = None
    if why:
        log("not sending: " + why)
        if ONCE: print("RESULT: would NOT send (" + why + "):", json.dumps(payload, separators=(",", ":")), flush=True)
        return
    if ONCE: print("RESULT: would send:", flush=True)
    r = post(payload)
    if r is not None and not DRY:
        st["last_sent"] = time.time(); st["last_tickers"] = tickers; save_state(st)
    elif DRY:
        log("(dry run: last-sent state not updated)")

def main():
    st = load_state()
    while True:
        try:
            cycle(st)
            st = st if DRY else load_state()
        except Exception:
            log("scan failed: " + traceback.format_exc()[-800:])
        if ONCE: break
        time.sleep(max(5, SCAN_S - (time.time() % SCAN_S)))

if __name__ == "__main__":
    main()
