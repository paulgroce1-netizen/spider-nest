#!/usr/bin/env python3
"""powerball34 spider: one-shot test job.

Downloads the public Powerball winning-numbers history (NY Open Data, dataset d6yy-54nr),
keeps the main draws from the last 10 years (2016-12-14 .. 2026-12-14), and counts how many
times 34 came up as a white ball and as the red Powerball (the Powerball pool is 1-26, so 0).
POSTs one JSON summary (type powerball_count) to the webhook, writes ~/powerball34.done,
then idles forever. It never exits: the nest restarts any spider that exits.

On startup, if ~/powerball34.done exists, it does nothing but idle.
If the download keeps failing, it POSTs {"type":"powerball_count","error":...} once,
writes the marker, and idles.

Env: SPIDER_DRY=1 prints the webhook payload instead of POSTing."""
import csv, io, json, os, time, traceback, urllib.request
from collections import Counter

URL = "https://api2.cursor.sh/automations/webhook/9a29ec51-6d61-52d3-b269-3f7486a00542"
SOURCE = "https://data.ny.gov/resource/d6yy-54nr.csv?$limit=50000"
DRY = os.environ.get("SPIDER_DRY") == "1"
MARKER = os.path.expanduser("~/powerball34.done")
NUMBER = 34
START, END = "2016-12-14", "2026-12-14"
DL_TRIES = 5

def log(msg): print(time.strftime("%m-%d %H:%M:%S"), msg, flush=True)

def idle():
    while True:
        time.sleep(3600)

def mark_done(note):
    try:
        with open(MARKER, "w") as f: f.write(time.strftime("%Y-%m-%d %H:%M:%S ") + note + "\n")
    except Exception as e:
        log(f"could not write marker: {e}")

def post(p):
    p["spider"] = "powerball34"
    body = json.dumps(p, separators=(",", ":"))
    if DRY:
        print("DRY POST", len(body), "bytes:", body, flush=True); return "dry"
    try:
        key = open(os.path.expanduser("~/.spider_key")).read().strip()
    except Exception as e:
        log(f"no webhook key: {e}"); key = None
    for i in range(5):
        if key:
            try:
                req = urllib.request.Request(URL, data=body.encode(), method="POST",
                    headers={"Content-Type": "application/json", "Authorization": "Bearer " + key})
                with urllib.request.urlopen(req, timeout=30) as r:
                    if 200 <= r.status < 300: return r.status
                    log(f"post status {r.status}")
            except Exception as e:
                log(f"post error: {e}")
        time.sleep(min(30 * 2 ** i, 600))
    return None

def download():
    delay = 10
    last = None
    for i in range(DL_TRIES):
        try:
            req = urllib.request.Request(SOURCE, headers={"Accept": "text/csv", "User-Agent": "spider-nest/powerball34"})
            with urllib.request.urlopen(req, timeout=60) as r:
                text = r.read().decode("utf-8-sig")
            rows = list(csv.DictReader(io.StringIO(text)))
            if not rows or "draw_date" not in rows[0] or "winning_numbers" not in rows[0]:
                raise ValueError("unexpected CSV format")
            return rows
        except Exception as e:
            last = e
            log(f"download try {i + 1}/{DL_TRIES} failed: {e!r}")
            if i < DL_TRIES - 1:
                time.sleep(delay); delay *= 2
    raise RuntimeError(f"download failed after {DL_TRIES} tries: {last!r}")

def analyze(rows):
    draws = {}
    for r in rows:
        d = (r.get("draw_date") or "")[:10]
        if not (START <= d <= END): continue
        nums = [int(x) for x in (r.get("winning_numbers") or "").split()]
        if len(nums) != 6: continue
        draws[d] = nums            # main draw only; Double Play column ignored; dedupe by date
    if not draws:
        raise RuntimeError("no draws in window")
    white = Counter(); pb = Counter(); hits = []
    for d in sorted(draws):
        nums = draws[d]
        white.update(nums[:5]); pb[nums[5]] += 1
        if NUMBER in nums[:5]: hits.append(d)
    top = sorted(white.items(), key=lambda kv: (-kv[1], kv[0]))[0]
    bottom = sorted(white.items(), key=lambda kv: (kv[1], kv[0]))[0]
    return {"type": "powerball_count", "number": NUMBER, "draws": len(draws),
            "white_hits": white[NUMBER], "pb_hits": pb[NUMBER],
            "last_hit": hits[-1] if hits else None,
            "top": [top[0], top[1]], "bottom": [bottom[0], bottom[1]],
            "source": SOURCE}

def main():
    if os.path.exists(MARKER):
        log("marker exists; nothing to do, idling"); idle()
    try:
        payload = analyze(download())
    except Exception as e:
        log("job failed: " + traceback.format_exc()[-600:])
        post({"type": "powerball_count", "error": str(e)[:300]})
        mark_done("error"); idle()
    # keep trying to deliver the result; only mark done once the POST succeeds
    while post(payload) is None:
        log("post failed; retrying in 1h")
        time.sleep(3600)
    mark_done("ok")
    log("done; idling")
    idle()

if __name__ == "__main__":
    main()
