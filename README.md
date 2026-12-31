# Proxy Subscription

A single, regularly updated proxy subscription built from public free-node
sources and verified with mainland China reachability in mind.

## Subscription

Use this one link in Clash / FlClash / Mihomo clients:

```
https://cdn.jsdelivr.net/gh/qingfeng19990812/proxy-subscription@main/subscriptions/final.yaml
```

The jsDelivr mirror is provided because the raw GitHub domain may be
unreachable from some networks. Mirrors can lag behind the latest run by a
few hours.

## What is included

`final.yaml` contains only two tiers, in this order:

1. **Manual verification** — endpoints manually tested from mainland China
   monitoring points on China Telecom, China Unicom, and China Mobile in
   Shanghai, sorted by the measured average latency. These are the only
   latency figures shown for this tier.
2. **Relay verification** — nodes verified to work through a relay whose
   exit address was confirmed to be in mainland China, sorted by region.
   Relay testing proves the protocol works; it does not provide a local
   latency figure.

Nodes that only passed overseas testing are not included in the final
subscription.

## How it works

- GitHub Actions runs every two hours and re-fetches all public sources in
  `sources.json` (roughly 10,000 raw candidates per round before
  deduplication).
- Every known node is tested with a real proxy connection through mihomo,
  with no per-round cap. If test coverage is not 100%, the round fails and
  the previous subscription stays published.
- Only nodes that pass in the current round can enter the subscription.
  History (first/last seen, success/failure counts, region, purity score)
  is kept in `data/state.json`; nodes unseen for seven days are dropped.
- Download speed is measured only for the lowest-latency nodes, with a
  small payload, to avoid abusing free nodes.
- Mainland manual batch checks run three times a day on mainland carrier
  monitoring points, cross-validating the same batch of endpoints across
  several platforms. TCPing results only prove that a port is reachable
  from the mainland; protocol-level validation is required before a node
  is treated as usable.
- `subscriptions/report.json` records each round's raw, deduplicated,
  tested, untested, and alive counts, plus relay verification results.

## Important notes

- Overseas test results only prove a node works from the test location.
  They do not prove reachability from mainland China carriers, and overseas
  latency does not represent local performance. Always re-test in your own
  client and trust the local result.
- Free public nodes are operated by strangers and may log traffic. Do not
  use them for banking, payments, primary email, or work accounts.
- Nodes can stop working at any time. Enable automatic subscription
  updates in your client (every 2-6 hours is recommended).

## Local run

```bash
pip install -r requirements.txt
python scripts/update.py --no-test        # fetch and merge only
MIHOMO_BIN=/path/to/mihomo python scripts/update.py
python -m unittest discover -s tests
```
