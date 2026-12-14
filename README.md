# spider-nest
Watcher scripts ("spiders") for Paul's always-on Android phone (Termux). `nest.py` pulls this repo every 5 minutes and keeps every script in `spiders/` running. No secrets live here; keys stay in files on the phone.
- `spiders/kalshi_flow.py`: records every trade and 5-minute price snapshots for open Kalshi tennis match markets (public data, no key) into `~/kalshi-flow/`, and sends one `kalshi_flow_daily` summary at 7 AM for the cow-theory test.
