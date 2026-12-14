#!/usr/bin/env python3
"""The nest: pulls new code every 5 min and keeps every spider in spiders/ running.
A spider is restarted when its file changes. List a spider's file name in disabled.txt to stop it."""
import os, subprocess, time, hashlib, glob
HOME = os.path.dirname(os.path.abspath(__file__))
LOGS = os.path.expanduser("~/spider-logs"); os.makedirs(LOGS, exist_ok=True)
procs = {}  # name -> (Popen, hash)

def sha(p): return hashlib.sha1(open(p, "rb").read()).hexdigest()

def log(msg): print(time.strftime("%m-%d %H:%M"), msg, flush=True)

while True:
    r = subprocess.run(["git", "-C", HOME, "pull", "-q", "--ff-only"], capture_output=True, text=True)
    if r.returncode: log("pull failed: " + r.stderr.strip()[:200])
    dis = set()
    if os.path.exists(os.path.join(HOME, "disabled.txt")):
        dis = {l.strip() for l in open(os.path.join(HOME, "disabled.txt")) if l.strip() and not l.startswith("#")}
    want = {os.path.basename(p): p for p in glob.glob(os.path.join(HOME, "spiders", "*.py")) if os.path.basename(p) not in dis}
    for name in list(procs):
        p, h = procs[name]
        if name not in want or p.poll() is not None or sha(want[name]) != h:
            if p.poll() is None: p.terminate(); p.wait(10)
            else: log(f"{name} exited with {p.returncode}")
            del procs[name]
    for name, path in want.items():
        if name not in procs:
            out = open(os.path.join(LOGS, name.replace(".py", ".log")), "a")
            procs[name] = (subprocess.Popen(["python", "-u", path], stdout=out, stderr=subprocess.STDOUT), sha(path))
            log("started " + name)
    time.sleep(300)
