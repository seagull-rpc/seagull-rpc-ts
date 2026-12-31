# Seagull v5 and v6 over WebSocket

Local measurements from December 27, 2026 on a Xeon E5-2690 v4 with Go 1.27.5, Chrome 159, and Firefox 162. Both browsers ran headless. Values are in milliseconds. Each cell shows median and p95, summarized across runs by taking the median for each metric. The browsers ran three times each and Go ran six times. The version order was reversed for each browser's second run.

| Client | v5 connection | v6 connection | v5 Echo | v6 Echo |
|---|---:|---:|---:|---:|
| Go | 0.989 / 1.611 | 2.354 / 3.126 | 0.115 / 0.147 | 0.101 / 0.133 |
| Chrome | 10.730 / 11.285 | 11.048 / 11.650 | 0.315 / 0.425 | 0.320 / 0.450 |
| Firefox | 6.710 / 74.980 | 9.550 / 28.360 | 0.580 / 0.780 | 0.540 / 0.720 |

For each version and client, a run measures 60 fresh connections after 10 warm-up connections and 200 short sequential Echo calls after 20 warm-up calls. Connection time includes client setup, WebSocket, handshake, and bootstrap. Identity keys are generated before measurement. Resumption and migration are disabled. Browser bundle loading, WAN, TLS, and concurrent clients are outside the measurement. Results varied substantially, particularly for Firefox, where the v5 connection p95 ranged from 6.68 to 295.74 ms. The small Echo differences are insufficient to establish a speedup.

Run from `seagull-rpc-ts` after `npm ci`:

```sh
node test/pqbench/run.mjs
BENCH_REVERSE=1 node test/pqbench/run.mjs
# Install puppeteer-core 26 separately to run against system Firefox.
BENCH_FIREFOX_PUPPETEER=/absolute/path/to/node_modules/puppeteer-core node test/pqbench/run.mjs
```

Set `SEAGULL_CHROME` and `SEAGULL_FIREFOX` to override the browser paths. The runner starts a temporary local Go server, checks the responses, and prints JSON. The original summaries are in `results.json`.
