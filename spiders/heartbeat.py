import json, os, time, urllib.request, datetime as dt
URL = "https://api2.cursor.sh/automations/webhook/9a29ec51-6d61-52d3-b269-3f7486a00542"
KEY = open(os.path.expanduser("~/.spider_key")).read().strip()
BEATS = os.path.expanduser("~/hb_beats.txt")

def post(p):
    p["spider"] = "heartbeat"
    req = urllib.request.Request(URL, data=json.dumps(p).encode(), method="POST",
        headers={"Content-Type": "application/json", "Authorization": "Bearer " + KEY})
    for i in range(3):
        try:
            with urllib.request.urlopen(req, timeout=30) as r: return r.status
        except Exception as e:
            print("post error:", e); time.sleep(30)

def report():
    ts = [float(x) for x in open(BEATS).read().split()] if os.path.exists(BEATS) else []
    gaps = [(b - a) / 60 for a, b in zip(ts, ts[1:])]
    post({"type": "heartbeat_report", "beats": len(ts),
          "longest_gap_min": round(max(gaps), 1) if gaps else None})
    open(BEATS, "w").close()

# no hello here: the nest restarts spiders when code changes, and each hello would wake Leora
PING_STAMP = os.path.expanduser("~/.hb_ping_20261217")
if not os.path.exists(PING_STAMP):
    open(PING_STAMP, "w").write(str(time.time()))
    post({"type": "ping", "msg": "nest is awake", "tag": "2026-12-17"})
last = None
while True:
    with open(BEATS, "a") as f: f.write(f"{time.time()}\n")
    now = dt.datetime.now()
    if now.hour == 6 and last != now.date():
        report(); last = now.date()
    time.sleep(300)
