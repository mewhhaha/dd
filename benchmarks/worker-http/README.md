# Worker HTTP benchmark

[January 1, 2027 comparison with workerd](#scriptw-aot) · [Realistic sites](#realistic-sites) · [Many small sites](#many-small-sites) · Data and commands for the six [README graphs](../../README.md#benchmarks). Other experiments below use the builds and hosts named in each section.

## ScriptW and Wtime update at `3ecd899`

Across nine workers, CPU time per request changed by **−0.1% on native dd** and **−0.9% on standalone Goose**. Warm p95 latency rose **1.3%** on native dd and fell **2.2%** on standalone. The largest apparent slowdown, native routing p95, shrank from +20.7% to +0.2% in a longer run.

[The update](https://github.com/mewhhaha/dd/compare/7a07ae5...3ecd899) moved ScriptW from `11c9512f` to `46663897` and Wtime from `c118bd54` to `a9227743`. It also updated the standalone Linux provider to `556d446`. Both builds used GooseW v2026.6-35 and the Wtime v0.18.59 bootstrap compiler.

![Change across nine workers from 7a07ae5 to 3ecd899. CPU and memory changed by less than 1% overall on both servers.](charts/scriptw-update.svg)

**React Router caveat.** Both timed versions returned HTTP 200 but emitted invalid JavaScript for scroll restoration in React Router and React Server Components (RSC) HTML. The [subsequent fix](https://github.com/mewhhaha/dd/commit/ecaf469c1cf72cb5fa8bb2ef23a65960d79750eb) restored the original 376-byte script on both servers. A separate check executed it against a saved scroll position. These timings predate that fix.

### Which slowdowns repeated?

| Workload and metric | Six rounds | Longer check | Slower rounds in check |
| --- | ---: | ---: | ---: |
| Native routing p95 | +20.7% | +0.21% | 4/8 |
| Native hot KV read p95 | −2.0% | −1.01% | 4/8 |
| Standalone Hono cart median | +1.5% | +0.65% | 4/6 |
| Standalone Hono cart p95 | +4.3% | −2.64% | 3/6 |
| Native Solid start | +3.4% | −0.93% | 4/16 |
| Native RSC payload start | −4.1% | +0.96% | 9/16 |
| Native routing start | +1.6% | −0.67% | 7/16 |

### Reading the measurements

The [per-round CSV](scriptw-update.csv) pairs rows by series, server, workload and round. Divide the newer value by the older value in each round, take the median ratio and convert it to a percentage change. The overall row uses the geometric mean of the nine workload ratios. Lower is better throughout. The shared 16-thread Linux host had variable load, so small changes may reflect scheduling.

- **Update.** Six rounds used the [HTTP workloads](edge.py) on loopback. Each round restored a copy of each deployment, rotated launch order and alternated requests. We checked responses, storefront counters, fixed sessions, matching shard counts and artifact reuse with zero recompilations. Start covers launch through the first checked response, excluding deployment. After 11 more warmups, each build served 120 timed requests per worker, or 60 for each React workload. CPU covers the server process tree. p95 is the time by which 95% of responses completed.
- **Warm and start.** Longer runs used 3,200 requests per build for each native workload in the warm recheck and 900 for standalone Hono. Startup rechecks used 16 paired launches per workload.
- **Memory.** Proportional set size (PSS) counts each process's share of resident memory. Standalone executable mappings differed by several MiB in the original runs. The chart uses the separate memory series for standalone, with four pairs of fresh executable copies per workload measured after 20 requests each. The CSV retains both sets of readings.
- **Prior.** The [earlier comparison](charts/before-scriptw-update.svg) covers the starting checkout `5f386e5` through `7a07ae5` in a separate three-build rotation. Native startup fell 19.0% and native PSS fell 27.5% before the dependency update. Only the older build in this comparison emitted a working scroll script, so the two HTML responses differed.

### How uncertain are the standalone results?

| Workload and metric | Median paired change | Range across pairs | Slower rounds | Two-sided sign test |
| --- | ---: | ---: | ---: | ---: |
| Hono cart start | +8.39% | −25.66% to +57.81% | 4/6 | 0.68750 |
| Durable counter p95 | +2.80% | −0.28% to +19.88% | 5/6 | 0.21875 |
| Solid SSR p95 | +1.77% | −5.76% to +9.78% | 5/6 | 0.21875 |

Run `python3 benchmarks/worker-http/scriptw_pairs.py` from the repository root to reproduce these figures. Each p95 in this table comes from 120 requests. The unit of comparison is the paired round. Under independent sampling from a continuous distribution, the smallest and largest of six changes bracket the population median with probability 1 − 2/64 = 96.875%. All three intervals include zero. These are exploratory, per-metric intervals. Shared host load can correlate rounds and weaken that coverage.

The Hono warm recheck also logged six launches in `start_ms` (+0.15% median, three slower). The baseline median start was 208 ms there versus 511 ms in the update series. Keep those observations separate. The dedicated `start` series covers only native workloads.

### Proposed follow-up

First compare Hono startup with fresh storage and after reopening the same storage. Record launch to listen and listen to first checked response separately. In the slowest relative round, 89 ms of the 298 ms increase came before listening and 209 ms after. Next repeat Durable counter and Solid SSR p95 with 1,000 timed requests per build per round. Retain individual latencies and process-tree CPU to investigate occasional stalls.

To isolate the dependency update, compare `ecaf469` with `7a07ae5` carrying just the scroll fix. This backport still needs build and correctness checks. Verify function source and execute the React Router and RSC document scripts against a saved scroll position on both servers before timing. Separately compare `3ecd899` with `ecaf469` on the three workloads above to measure the fix itself. Neither comparison has been timed here.

Use an idle host and identical worker bundles. Restore separate deployments built by each revision, require one artifact hit and zero recompilations, and check shard counts, sessions and counters. For each primary metric, schedule 48 pairs across three sessions, randomizing order with eight launches of each build first per session. For warm latency, keep the warmup and alternating request protocol above.

Choose slowdown limits before collecting data. For the three primary comparisons (fresh Hono start and both warm p95s), sort each set of 48 paired changes and report the 16th and 33rd values as interval endpoints. Under the same independence assumption, each interval has 98.67% coverage, giving at least 95% simultaneous coverage by the union bound. If an interval straddles its limit, the result is inconclusive.

## Scriptw AOT

The [six README graphs](../../README.md#benchmarks) use the [edge results](aot-edge-results.json) and [framework results](aot-framework-results.json) collected on **January 1, 2027**. Each file contains every round and the medians used by the chart generator. The [December 30 results](https://github.com/mewhhaha/dd/tree/8b9d3d293d0153a2b46352b99497252209c76805/benchmarks/worker-http#scriptw-aot) came from another host. Compare the two servers within one run, not across dates.

- **dd** was the default Linux x86-64 release build of the sources at [`6e6f6f10`](https://github.com/mewhhaha/dd/commit/6e6f6f10fb8ad16279cb380a3b8f7d8359bb7c00), with goosew v2026.6-37, wtime-aot v0.18.59 for bootstrapping and Clang 18.1.3. The timed binary used Scriptw [`1534f8da`](https://github.com/mewhhaha/scriptw/commit/1534f8dac40b39ecaec35d1b9f6ae1ef04089cae).
- **workerd** was the [2026-12-27 release](https://www.npmjs.com/package/workerd/v/1.20261227.1) with V8 16.1.169.4. The runner invoked the Linux executable directly to exclude npm launcher overhead and sample the server process.
- **Host and bundles.** A cloud VM with four Intel Xeon CPUs at 2.10 GHz ran Ubuntu 24.04, Linux 6.18.44 and Python 3.13.18. Both servers and the client shared the four CPUs. Both engines received the same application bundles and private modules, with the workerd adapters for [storage](workerd-store.js) and [RSC](workerd-context.js).

### Reading the graphs

The [runner](edge.py) rotated the workloads and alternated the server order across 20 paired rounds. Each engine ran first ten times. Each timed launch used its own temporary directory. The runner deployed the workers and seeded the KV and counter data before timing. The two servers used their own local storage implementations.

- **Cold start** spans process launch through the first complete, checked HTTP response. The client probed for an open TCP port. The storefronts created storage and populated their catalog on first use.
- **Warm latency** is the median of 20 round medians. After the first response and ten warmups, each round timed 60 sequential requests over one persistent connection with a 3 ms pause before each request. The pause is outside the latency sample. This gives 1,200 timed warm responses per server per workload.
- **Server memory** is the median proportional set size (PSS) of the server and its live descendants, in MiB. Sampling starts 250 ms after disconnect. The [sampler](run.py) reads Linux `smaps_rollup` and retries if the process tree changes. On this host the kernel omits per-thread child lists, so the sampler finds descendants using parent IDs. A background compiler can still be active even when the deployed worker loads from cache. Peak memory can be higher.

The bars show each server’s median. To see how often the difference held within a pair, the table counts **rounds in which dd had the lower value**, out of 20. A count near ten means each server had the lower value in about half the pairs.

| Workload | Warm latency | Cold start | Memory |
| --- | ---: | ---: | ---: |
| URL routing | 17 | 20 | 20 |
| JSON filter | 17 | 20 | 20 |
| Hot KV read | 20 | 20 | 20 |
| Durable counter | 18 | 20 | 20 |
| Hono cart | 20 | 20 | 20 |
| Solid 2.0 SSR | 20 | 20 | 20 |
| React Router | 0 | 20 | 20 |
| RSC document | 0 | 20 | 20 |
| RSC Flight payload | 0 | 20 | 20 |

The timed requests include response status, body and media type checks where applicable. After stopping the timer, the runner checked each storefront counter and saved the first response’s session cookie for reuse.

### Requests per second

The pause before each request in the runner above lets the CPUs go idle, and waking them takes most of a small request’s time. [throughput.py](throughput.py) keeps 16 connections busy with `wrk` instead. Its [results](throughput-results.json) hold three rounds of four seconds after a two second warmup, with the server order alternating.

### Reproduce the comparison

To regenerate the graphs from the checked-in JSON alone, run `python3 benchmarks/worker-http/plot_readme.py` from the repository root.

To repeat the measurements on Linux x86-64, install the [native build dependencies](../../README.md#quickstart), `taskset` from util-linux, `wrk`, Node 24.22.3, pnpm 12.8.1 and Bun 1.5.0. Start at the repository root and choose four available CPUs for `CPUS`. The final two commands replace the recorded results and graphs with your own.

```sh
set -eu
CPUS=0-3
python3 -B benchmarks/worker-http/test_process_tree.py
pnpm install --frozen-lockfile
./build.sh server cli storage-bench
npm install --prefix out/workerd --ignore-scripts --no-audit --no-fund workerd@1.20261227.1
WORKERD="$PWD/out/workerd/node_modules/@cloudflare/workerd-linux-64/bin/workerd"
"$WORKERD" --version
npm ci --prefix benchmarks/worker-http/solid --ignore-scripts
npm run --prefix benchmarks/worker-http/solid build
pnpm --filter dd-vite-react-router-example --filter dd-vite-react-router-rsc-example build
mkdir -p out/bench
bun build examples/vite-hono/src/worker.ts --target browser --format esm --outfile out/bench/bundle.js
python3 - <<'PYTHON'
from pathlib import Path
bundle = Path("out/bench/bundle.js").read_text()
prefix, marker, end = bundle.rpartition("export {")
assert marker and end.split() == ["worker_default", "as", "default", "};"]
Path("out/bench/store.js").write_text(prefix + "export default worker_default;\n")
PYTHON
taskset -c "$CPUS" python3 -B benchmarks/worker-http/edge.py --workerd "$WORKERD" \
  --rounds 20 --requests 60 --hono-worker out/bench/store.js > out/bench/aot-edge-results.json
taskset -c "$CPUS" python3 -B benchmarks/worker-http/edge.py --workerd "$WORKERD" \
  --rounds 20 --requests 60 --frameworks > out/bench/aot-framework-results.json
taskset -c "$CPUS" python3 -B benchmarks/worker-http/throughput.py --workerd "$WORKERD" \
  --hono-worker out/bench/store.js > benchmarks/worker-http/throughput-results.json
taskset -c "$CPUS" python3 -B benchmarks/worker-http/apps.py --workerd "$WORKERD" > benchmarks/worker-http/apps-results.json
taskset -c "$CPUS" python3 -B benchmarks/worker-http/sites.py --workerd "$WORKERD" > benchmarks/worker-http/sites-results.json
cp out/bench/aot-edge-results.json out/bench/aot-framework-results.json benchmarks/worker-http/
python3 benchmarks/worker-http/plot_readme.py
```

### Load test per kind of storage

[load.py](load.py) repeats one operation from 1, 8, 64, 256 and 1,024 connections. Each connection sends its next request when the last one is answered, so the rate stops rising where the server can’t do more. [load.js](load.js) is the worker, with one route per operation and values of about 1 KB. The [results](load-results.json) hold three rounds of two seconds per level after a one second warmup, with the server order alternating. They come from dd `d27c40a` and workerd 2026-12-27 on a cloud VM with four CPUs.

![Most requests per second for each storage operation, dd vs workerd. The table below has every number.](charts/load-peak.svg)

![Requests per second from 1 to 1,024 connections for each storage operation, dd vs workerd.](charts/load-curves.svg)

Requests per second at 1 / 8 / 64 / 256 / 1,024 connections, and p99 latency at the level with the highest rate:

| Operation | dd | p99 | workerd | p99 | workerd’s arrangement |
| --- | --- | ---: | --- | ---: | --- |
| No storage | 13,893 / 73,651 / 111,017 / 103,745 / 98,876 | 1.2 ms | 13,326 / 25,320 / 29,398 / 24,825 / 19,071 | 15.3 ms | one object |
| KV read, one key | 12,336 / 70,040 / 90,445 / 95,860 / 87,919 | 4.8 ms | 6,012 / 8,490 / 10,724 / 10,558 / 8,367 | 42.7 ms | an object each |
| KV read, 10,000 keys | 8,429 / 33,649 / 44,341 / 41,529 / 37,607 | 3.0 ms | 5,496 / 8,179 / 9,918 / 9,385 / 7,846 | 44.7 ms | an object each |
| KV list, 100 keys | 1,409 / 2,981 / 3,023 / 2,792 / 2,477 | 29.8 ms | 1,979 / 2,732 / 3,440 / 3,113 / 2,534 | 28.3 ms | one object |
| Memory read, one object | 12,017 / 27,391 / 25,955 / 25,603 / 24,086 | 0.6 ms | 6,303 / 8,772 / 10,900 / 10,043 / 8,000 | 48.5 ms | one object |
| Memory read, 1,000 objects | 8,952 / 36,039 / 43,447 / 41,608 / 38,013 | 3.1 ms | 5,789 / 8,427 / 10,297 / 9,745 / 7,814 | 49.5 ms | one object |
| Cache read, 1,000 entries | 6,197 / 29,383 / 31,403 / 31,386 / 31,695 | 40.2 ms | 9,347 / 14,687 / 12,168 / 14,290 / 9,328 | 13.2 ms | an object each |
| KV write, one key | 4,671 / 27,219 / 47,194 / 43,455 / 41,020 | 2.6 ms | 4,224 / 6,715 / 8,894 / 8,533 / 6,185 | 50.5 ms | one object |
| KV write, 10,000 keys | 4,048 / 18,482 / 23,444 / 23,000 / 20,944 | 5.1 ms | 2,954 / 5,991 / 7,613 / 7,965 / 6,184 | 676.8 ms | one object |
| KV, 9 reads to 1 write | 6,818 / 29,057 / 36,987 / 37,205 / 34,267 | 13.9 ms | 5,240 / 7,579 / 9,324 / 8,763 / 7,476 | 48.6 ms | an object each |
| Memory update, one object | 3,055 / 15,739 / 18,932 / 18,149 / 17,996 | 4.9 ms | 3,069 / 3,769 / 5,049 / 4,766 / 4,358 | 66.1 ms | one object |
| Memory update, 1,000 objects | 2,653 / 14,054 / 17,986 / 17,406 / 17,376 | 6.7 ms | 2,495 / 3,840 / 5,215 / 4,804 / 3,985 | 53.0 ms | one object |
| Memory update, 10 items | 1,107 / 4,736 / 5,119 / 4,713 / 4,296 | 24.1 ms | 1,993 / 2,791 / 3,618 / 3,334 / 3,017 | 52.1 ms | one object |
| Cache write, 1,000 entries | 3,366 / 9,366 / 10,759 / 10,990 / 10,668 | 27.9 ms | 2,588 / 3,689 / 5,295 / 5,308 / 4,175 | 680.2 ms | an object each |

workerd’s KV at its peak in each arrangement:

| Operation | KV binding with Miniflare’s store | An object each | One object |
| --- | ---: | ---: | ---: |
| KV read, one key | 5,071 | 10,724 | 10,513 |
| KV read, 10,000 keys | 4,900 | 9,918 | 9,508 |
| KV list, 100 keys | 113 | 2,349 | 3,440 |
| KV write, one key | 2,282 | 8,687 | 8,894 |
| KV write, 10,000 keys | 2,177 | 7,907 | 7,965 |
| KV, 9 reads to 1 write | 3,727 | 9,324 | 8,880 |

The binding’s `list` returns names without values, so the worker reads the values in a second call there. From 256 connections on, no such list finished within the two seconds.

No request failed. Before and after each operation the runner checks 100 answers, and every acknowledged Memory update had to be in the stored counters.

What to know when reading this:

- **Memory is a Durable Object on workerd**, with the object’s own SQLite storage (`ctx.storage.kv`). [load-workerd.js](load-workerd.js) runs it two ways. “An object each” gives every Memory object its own Durable Object, as a worker for Cloudflare would. “One object” runs the whole worker inside one, which saves the calls between objects.
- **workerd has the KV binding but no store behind it.** Its configuration names a service that keeps the values. “KV binding” uses the one from Miniflare, which `wrangler dev` sets up. In the other two arrangements KV is a Durable Object’s storage without that layer. Cloudflare’s hosted KV is a different system, and this says nothing about it.
- **The cache is workerd’s own**, a directory on disk behind its `--experimental` flag. “An object each” there means that the worker runs outside any object. The cache and the KV binding were measured about an hour after the rest, on the same machine.
- **The charts and tables use workerd’s fastest arrangement** for each operation.
- **Both sync KV and Memory writes to disk before they answer.** That was checked with `strace` for the Durable Objects, not for Miniflare’s store.
- **dd uses several cores.** It runs JavaScript on three here and storage on others, workerd runs a worker on one thread. A machine with fewer cores narrows the gap.
- **The client shares the CPUs.** It used up to 0.75 of the four, most on the quickest operations, so those could go higher with a separate client.
- **Many keys are slower than one** because dd answers a repeated read of an unchanged key from memory. The 10,000 keys together are too large for that cache.

dd is slower at listing keys: a list asks all 32 shards on the server’s one event loop. The change in `d27c40a`, which reads keys and values together and sends text without base64, raised its peak from about 690 to 3,000 lists per second. Updates of ten items are close because such a request makes ten reads and ten writes in JavaScript and waits for one commit.

```sh
npm install --prefix out/workerd --ignore-scripts --no-audit --no-fund miniflare@5.20261217.1 workerd@1.20261227.1
python3 -B benchmarks/worker-http/load.py --workerd "$WORKERD" \
  --miniflare out/workerd/node_modules/miniflare > benchmarks/worker-http/load-results.json
python3 benchmarks/worker-http/plot_readme.py
```

For a quick look at one operation, add for example `--operations "KV list, 100 keys" --connections 16 --rounds 1`.

### Realistic sites

[sites.py](sites.py) runs one app per server and keeps it loaded. The apps are ordinary workers that store their data in KV and Memory:

- **[Shop](apps/shop.js)** lists and searches products, keeps carts and takes orders.
- **[Social](apps/social.js)** builds feeds and profiles, and stores posts, likes and comments.
- **[Chat](apps/chat.js)** checks a signed token on every request and stores messages, reactions and read marks.
- **[Blog](apps/blog.js)** renders Markdown to HTML with regular expressions, serves RSS and takes comments and edits.
- **[Analytics](apps/analytics.js)** validates batches of page views, counts them by hour, page, browser and referrer, and exports CSV.

A fixed random sequence of 8,000 requests mixes each site’s operations. On workerd every site is a configured worker with one SQLite-backed Durable Object ([adapter](apps/workerd-site.js)). That object runs on one thread, and so does the worker. dd runs JavaScript on up to three threads on this host and stores each object and key in one of 32 files.

The [results](sites-results.json) are medians of three rounds. CPU and times are in ms, memory in MiB after the load. The first p99 is under load from 16 connections. The last times are for one request at a time.

| Site | Requests/s dd | workerd | CPU dd | workerd | p99 under load dd | workerd | Median dd | workerd | p95 dd | workerd | Memory dd | workerd |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Shop | 18,685 | 5,434 | 0.17 | 0.18 | 3.9 | 7.4 | 0.19 | 0.30 | 0.62 | 0.60 | 118 | 161 |
| Social | 12,261 | 4,969 | 0.26 | 0.19 | 7.4 | 9.4 | 0.32 | 0.32 | 1.05 | 0.65 | 117 | 160 |
| Chat | 9,927 | 3,880 | 0.33 | 0.24 | 3.9 | 7.9 | 0.46 | 0.40 | 0.84 | 0.71 | 100 | 160 |
| Blog | 16,727 | 6,007 | 0.19 | 0.16 | 2.7 | 8.9 | 0.45 | 0.32 | 0.80 | 0.60 | 86 | 157 |
| Analytics | 5,523 | 2,249 | 0.59 | 0.40 | 7.6 | 11.7 | 0.66 | 0.64 | 1.01 | 0.81 | 217 | 161 |

What holds dd back with one request at a time: each request passes between threads, and every commit is synced to disk before the worker continues, where workerd holds back only the response. The JavaScript itself also runs slower than in V8’s compiled code, which shows most on the analytics events.

<details>
<summary>Median time of each operation, one at a time, in ms</summary>

| Site | Operation | dd | workerd |
| --- | --- | ---: | ---: |
| Shop | home | 0.18 | 0.25 |
| Shop | product | 0.16 | 0.24 |
| Shop | search | 0.20 | 0.29 |
| Shop | view cart | 0.12 | 0.16 |
| Shop | add to cart | 0.40 | 0.45 |
| Shop | checkout | 0.81 | 0.56 |
| Social | feed | 0.28 | 0.29 |
| Social | profile | 0.22 | 0.28 |
| Social | read post | 0.18 | 0.20 |
| Social | like | 0.40 | 0.47 |
| Social | comment | 0.36 | 0.43 |
| Social | publish | 1.82 | 0.44 |
| Chat | channel | 0.43 | 0.35 |
| Chat | channels | 0.20 | 0.19 |
| Chat | send | 0.63 | 0.51 |
| Chat | react | 0.69 | 0.50 |
| Chat | mark seen | 0.51 | 0.46 |
| Chat | search messages | 0.34 | 0.34 |
| Blog | article | 0.49 | 0.31 |
| Blog | index | 0.11 | 0.23 |
| Blog | rss | 0.12 | 0.18 |
| Blog | comment on article | 0.40 | 0.48 |
| Blog | preview | 0.10 | 0.18 |
| Blog | edit | 0.94 | 0.53 |
| Analytics | events | 0.66 | 0.66 |
| Analytics | dashboard | 0.32 | 0.36 |
| Analytics | export | 0.33 | 0.35 |

</details>

### Many small sites

[apps.py](apps.py) runs 32 tenants on one server: 24 [shops](apps/shop.js) and 8 [social sites](apps/social.js). Each has its own source and its own stored data. A fixed random sequence of 20,000 requests picks popular tenants more often (Zipf) and mixes twelve operations. The answers are checked, and at the end one order must raise the order count by one and the items sold by three.

Each server keeps at most 16 tenants loaded. That is dd’s default under load, and it goes back to eight after a quiet second. On workerd a [host worker](apps/workerd-host.js) loads tenants with Worker Loader, stores their data in Durable Object facets and stops the least recently used one. On one connection, 24 of 100 requests start a worker on both. With 16 connections, dd started one for 70 of 100 requests and workerd for 24, because several requests for one tenant at once take several of dd’s 16 places.

The [results](apps-results.json) are medians of three rounds. Things to know when reading them:

- The host worker and the facets add about 0.4 ms to every request on workerd. Workers named in its configuration file don’t pay this, but they can’t be stopped and started.
- The host worker allocates an unused buffer every 16 starts. Otherwise V8 never collects the stopped workers and workerd runs out of memory within seconds.
- dd used 128 MiB at the end and workerd 365 MiB. The workerd number depends on when V8 collects its stopped workers, so it is not a fair comparison of memory.
- dd syncs every commit to disk before the worker continues. During a publish, which writes one post, one counter and eight timelines, workerd synced once.

Median time of each operation on a tenant that stays loaded, in ms:

| Operation | dd | workerd |
| --- | ---: | ---: |
| Home | 0.20 | 0.54 |
| Product | 0.17 | 0.53 |
| Search | 0.23 | 0.56 |
| View cart | 0.12 | 0.47 |
| Add to cart | 0.53 | 0.86 |
| Checkout | 1.08 | 1.00 |
| Feed | 0.34 | 0.60 |
| Profile | 0.26 | 0.56 |
| Read post | 0.20 | 0.49 |
| Like | 0.43 | 0.82 |
| Comment | 0.45 | 0.84 |
| Publish | 2.03 | 0.94 |

### Where cold start time goes

The [README comparison](../../README.md#benchmarks) times a process restart through the first complete response. That includes two distinct costs. First dd loads and validates the deployed worker before opening the public port. Then the first request gets its own worker instance and may have to create storage. Since December 31, dd prepares empty storage files in the background, which removed most of the difference described below. The cart and product pages also [populate a catalog](../../examples/vite-react-router/app/storefront.ts) on first use.

An earlier experiment on a shared Ryzen 7 7800X3D separated those costs for the [edge workers](restart-edge-results.json) and [framework workers](restart-framework-results.json) at [`f9244f0`](https://github.com/mewhhaha/dd/commit/f9244f0cea4ffbefbd780d5bfe2c92ac7ebe1e91). Each round deployed once, started a process for one checked response (**First**), then restarted it with the same storage and session for a second checked response (**Reopen**). Both processes started cold. All 54 measured dd launches restored one compiled artifact and recorded zero compilations. The KV and counter workers already had seed data before both starts.

![dd process launch through first response. Reopening storage saves 78–90 ms for the five storefront workloads and changes the four simpler workloads by at most 2 ms.](charts/restart-pair.svg)

- **URL routing** took 30.9 ms to reach the public port on dd and 17.7 ms on workerd. The HTTP step took about 6 ms on both. Reopening storage barely changed either result.
- **Hono cart** took 134 ms on dd with fresh storage and 56 ms on restart. The HTTP step alone fell from 92 to 15 ms. On workerd it fell from 22 to 15 ms. The [workerd adapter](workerd-store.js) uses one SQLite-backed Durable Object. dd opened seven state shards in the median run.
- **RSC document** took 204 ms on dd with fresh storage and 118 ms on restart. The HTTP step fell from 132 to 52 ms. Even on restart, dd took 67 ms to reach the port, compared with 19 ms for workerd.

These are separate medians from three paired rounds. The totals need not equal the sum of the phase medians. The listen interval includes process launch, TCP polling and client setup. The HTTP interval includes the new connection and response check. The two launches differ in all persisted application state, including the cart session. Host load varied between experiments.

#### What the traces showed

In a separate three-round instrumented dd build, the first Hono request spent a median 18 ms opening shard databases and 53 ms setting up their schemas and restoring version floors. On a restart those costs fell to 1.7 and 0.6 ms. Before batching, [shard initialization](../../src/dd_storage.goose) committed six table definitions and one version-floor insert separately under [full synchronization](../../src/sqlite/host.goose). The [batching measurements](#sqlite-schema-batching) below isolate the cost of those extra commits.

The remaining pre-listen cost grows with the compiled module. On the RSC document, the instrumented build spent about 7 ms preparing and reading the [artifact](../../src/dd_artifact.goose), 11 ms hashing it, 31 ms opening the native image and 24 ms [validating startup](../../src/dd_worker.goose). Validation included 22 ms [instantiating the guest](../../src/guest/driver.goose). The first fetch spent another 15 ms instantiating a separate guest. The [newer comparison](#reusing-worker-initialization) measures the changes to image loading, validation and guest reuse together.

#### Starting a different worker on every request

[churn.py](churn.py) rotates through 32 deployed workers on one connection, so no request finds a warm instance. dd resumes each one from its [parked file](../../docs/architecture.md#parked-workers). The script checks that every timed request started an instance. workerd has no saved form of a worker, so its Worker Loader compiles a new isolate for each request.

| Median | JSON on dd | JSON on workerd | Routing on dd | Routing on workerd |
| --- | --- | --- | --- | --- |
| Start a worker and respond | 0.14 ms | 4.25 ms | 0.18 ms | 4.52 ms |
| Warm response | 0.07 ms | 0.12 ms | 0.08 ms | 0.14 ms |

A cold request on dd took 31 times less time than on workerd for JSON and 25 times less for routing. Both numbers include the HTTP round trip and the request itself. A warm response already accounts for about half of the time on dd. Before parking, the same rotation took about 12.6 ms on dd because only eight modules stayed loaded.

Restarting dd with 32 deployed workers took 11 ms to open the public port, down from about 430 ms, because parked workers need no validation run.

Two costs remain. The first deployment of new source takes about half a second to compile on this machine, while workerd compiles on the first request. And a worker that reads the clock or logs during initialization cannot be parked, so it still takes the slower path.

These [results](churn-results.json) come from a shared four-core Xeon at 2.1 GHz with workerd 2026-12-17. Samples are sequential on one connection and do not measure throughput. To reproduce:

```sh
./build.sh server cli
python3 benchmarks/worker-http/churn.py --workerd "$WORKERD" > benchmarks/worker-http/churn-results.json
```

#### Reusing worker initialization

These older measurements predate [parked workers](#starting-a-different-worker-on-every-request). The native Linux server handed the validated instance to its first request. Later instances shared initialized linear memory with copy-on-write. The loader maps cached artifacts privately, and wtime avoids copying executable text into each new Store. These measurements cover the combined changes. A single-request launch exercises the first handoff and includes the cost of creating the sealed image. It does not measure throughput from sharing the image across concurrent lanes.

![Launch to first response on main and the new build. All nine medians fell.](charts/restore-first.svg)

In eight alternating rounds against [main at b87d8c0](https://github.com/mewhhaha/dd/commit/b87d8c0), **62 of 72** first responses finished sooner. The median of the nine percentage reductions was **21%**. The first HTTP step after the port opened fell from 12.8 to 1.2 ms on URL routing and from 9.2 to 1.1 ms on JSON. The durable counter was the closest overall, winning five of eight launches. It took 2.8 ms longer to reach the port, then saved 6.3 ms on HTTP. Phase medians need not sum to the median total.

![Restarting with existing storage. The new build reduced median launch time by 16 to 37 percent.](charts/restore-reopen.svg)

A second cold process reopened each directory using the same session. RSC document time fell from 235.6 to 181.1 ms. The [edge](restore-edge-results.json) and [framework](restore-framework-results.json) results include individual samples, both executable hashes, time to listen, time for HTTP and shard counts. All 288 timed dd launches across both builds restored an artifact without compiling.

![Updated dd against workerd. Eight medians favor workerd, while the durable counter is close.](charts/restore-workerd.svg)

In a separate four-round comparison with workerd 2026-12-14, dd took **1.78 times as long** to launch and respond at the median of the nine ratios. Workerd won all four pairs on eight workloads. The counter split two pairs each. Its 58.2 vs 59.9 ms medians are too close to call. The [edge](restore-edge-workerd-results.json) and [framework](restore-framework-workerd-results.json) runs show that dd took longer to reach the public port on every workload. On routing, the first HTTP step took just 2.3 ms on dd against 10.6 ms on workerd, but dd took 76.8 ms to listen against 33.8 ms on workerd.

Both comparisons used CPUs 4–7 on the same shared Ryzen 7 7800X3D with ext4 on NVMe. Host contention varied substantially. Compare the two bars within each pair. The absolute times in different runs are not directly comparable.

To reproduce, build the original server at `b87d8c0` with `./build.sh server cli` and save `out/dd_server` as `out/main-b87d8c0`. Rebuild on the candidate and use the same bundles and native `WORKERD` path as above.

```sh
compare_restore() {
  family="$1"
  shift
  taskset -c 4-7 python3 -B benchmarks/worker-http/compare-startup.py \
    --baseline-server out/main-b87d8c0 --server out/dd_server --rounds 8 "$@" \
    > "benchmarks/worker-http/restore-$family-results.json"
  taskset -c 4-7 python3 -B benchmarks/worker-http/edge.py --workerd "$WORKERD" \
    --rounds 4 --restart-pair "$@" > "benchmarks/worker-http/restore-$family-workerd-results.json"
}
compare_restore edge --hono-worker out/bench/store.js
compare_restore framework --frameworks
python3 -B benchmarks/worker-http/plot_readme.py
```

#### Reproduce the restart pairs

Use the builds and native `WORKERD` path above. Each run checks response content and session counters. dd also has to report an artifact hit and zero compilations after each response. Use `--server PATH` to test another dd binary.

```sh
python3 -B benchmarks/worker-http/edge.py --workerd "$WORKERD" --rounds 3 --restart-pair \
  --hono-worker out/bench/store.js > benchmarks/worker-http/restart-edge-results.json
python3 -B benchmarks/worker-http/edge.py --workerd "$WORKERD" --rounds 3 --restart-pair \
  --frameworks > benchmarks/worker-http/restart-framework-results.json
python3 benchmarks/worker-http/plot_readme.py
```

#### SQLite schema batching

The native server now opens a shard with one `BEGIN IMMEDIATE` transaction for all six tables and the initial version floor. A failure rolls back the whole initialization. Existing shards keep their data and version floors. Both builds used WAL with `synchronous=FULL`. The standalone Goose SQLite provider already provisions the schema and still runs its schema checks outside write transactions.

On two separately traced Hono launches per build, batching cut the number of WAL syncs across seven new shards **from 69 to 27** per process. That saves six `fdatasync` calls per shard. Reopening the same storage took three WAL syncs on both builds. These counts include the whole server process. The timings below were collected without tracing.

![First HTTP response on main and with batched SQLite initialization. All five storefronts improved.](charts/schema-batch.svg)

Across ten alternating rounds, batching cut median launch-to-response time by **19–33%** for the five storefronts. Hono went from 164.5 to 110.6 ms and the RSC document went from 196.0 to 157.9 ms. All 50 first responses finished sooner with batching. The four control workloads took 0.9–3.9 ms longer to launch and respond. After the port opened, their response times changed by less than 0.5 ms. On reopening existing storage, the storefront launch medians changed by at most 2.6 ms.

We compared the same Linux release build settings at [main `14daa1f`](https://github.com/mewhhaha/dd/commit/14daa1fc992a661122c0d75e1073c503f2598929) and with batching on a shared Ryzen 7 7800X3D, using CPUs 4–7 and ext4 on NVMe. The runner alternated which build ran first between rounds. Each server started from a fresh copy of its own deployed directory, served one checked response, then restarted with the same storage and session. Every measured launch had one artifact hit and zero compilations. The graph shows medians after the public port opened. The [edge](schema-edge-results.json) and [framework](schema-framework-results.json) samples also include launch time, shard counts and the second response after restart.

Only the five storefronts create multiple new shards on the first request. The router and JSON workers never open state shards. The KV and counter workers already have seed data. Host load varied enough to move even these controls, so use the paired measurements for this change and avoid comparing absolute times across runs with workerd.

The [Memory benchmark](schema-memory-results.json) uses one object per shard. On each launch it warms the worker and HTTP connection with one increment, then times 31 serial increments on the other shards. It checks all 32 counters, including their progression from 1 to 2 across restart. Each sample is the mean time per checked HTTP write in that round. The median fell from **11.89 to 6.30 ms** on fresh storage and from 2.90 to 2.86 ms on reopen.

In [ten earlier rounds under heavier load](schema-contention-results.json), the first write fell from 21.91 to 13.42 ms. The storefront HTTP step was faster in 46 of 50 pairs. We kept these samples separate because launch time was highly variable even on routes without storage.

##### Why keep multiple shards?

We also tried routing every object and KV key of a single worker to one file. This reduced the number of files opened by Hono from seven to one. In the [blocked commit test](../../scripts/verify-durable-state.py), a second object timed out while the first object's disk sync was stalled. With separate shards the second write completed during the stall and a reader of the first object correctly waited. SQLite [allows one writer per WAL](https://sqlite.org/wal.html#concurrency). Sharing one WAL per worker would couple independent writers.

In [celld v0.6.3](https://github.com/denoland/celld/blob/8702f6d186c77698dbfb30cf29e3b1922a88f008/README.md), each object had its own SQLite database. dd keeps the file count bounded by routing each complete object to one of 32 shared shards. If individual objects need to move between shards, a future design could transfer the object's rows, revision, replay records and pending effects under an ownership handoff. That would add migration and recovery work. Its performance is unmeasured.

##### Reproduce the comparison

Build `./build.sh server cli` at `14daa1f` and save `out/dd_server` as `out/main-14daa1f`. Rebuild on the candidate with the same dependencies and prepare the bundles described above. Run from the repository root on a persistent filesystem.

```sh
compare_schema_startup() {
  taskset -c 4-7 python3 -B benchmarks/worker-http/compare-startup.py \
    --baseline-server out/main-14daa1f --server out/dd_server --rounds 10 "$@"
}
compare_schema_startup --hono-worker out/bench/store.js > benchmarks/worker-http/schema-edge-results.json
compare_schema_startup --frameworks > benchmarks/worker-http/schema-framework-results.json
compare_schema_startup --memory-shards > benchmarks/worker-http/schema-memory-results.json
python3 -B benchmarks/worker-http/plot_readme.py
```

### Concurrent Memory updates

The [Memory load benchmark](memory-load.py) times a complete wave of loopback HTTP requests. Each connection issues one request, and the wave ends when the client has checked every response. One object receives all increments in the first case. The other cases give each connection its own object, either on one shard or on separate shards. The client checks every returned count, including the complete sequence for concurrent increments, and reads all objects back after each workload.

![Time to finish eight durable increments. One object went from 12.31 to 2.78 ms, independent objects on one shard from 4.10 to 2.69 ms and objects spread across eight shards from 4.37 to 2.52 ms.](charts/memory-write.svg)

At the default eight slots, the median wave of increments to one object took **77% less time**. The median of the per-round p95s went from 21.95 to 4.01 ms. The candidate finished faster in all six paired rounds for both one object and independent objects sharing a shard, and in five of six for the spread case. The [scheduler](../../docs/architecture.md#scheduling-and-durable-kv-commits) overlaps eligible point updates and waits for a full-sync commit before releasing results. The [durability probe](../../scripts/verify-durable-state.py) checks this by stalling a commit and by rejecting a write with dependent operations.

![Time to finish eight reads. One object went from 0.43 to 0.42 ms, one shard from 0.55 to 0.40 ms and eight shards from 0.48 to 0.41 ms.](charts/memory-read.svg)

The chart uses the [eight-client results](memory-8-results.json). Each bar is the median of six round medians, with 64 waves per round. Each workload warms up for four waves first. The runner alternates two native Linux builds, [main at 2ee9304](https://github.com/mewhhaha/dd/commit/2ee9304f0a3d877faef578594060a46b8b577e1a) and the candidate. Each starts from its own temporary directory on ext4 on NVMe with WAL and full synchronization. Both use a single execution permit. Other work ran on the same Ryzen 7 7800X3D, so small differences can be noise. The raw files include hashes, per-round wave medians, p95s, requests per second and counter deltas. The largest commit metric is a running maximum for each server.

For a [single client](memory-1-results.json), the first write case was nearly flat at 1.24 vs 1.25 ms. Its p95 rose from 1.99 to 2.83 ms. In a [longer repeat](memory-single-check.json) under heavier host load, that p95 fell from 9.02 to 7.34 ms. With only one connection all three cases exercise a single object, and the final read case in the repeat had a worse p95, rising from 0.62 to 2.52 ms. These runs give no consistent evidence of a single-client improvement.

At 32 clients, the [higher concurrency run](memory-32-results.json) compares main's fixed eight slots with `DD_SCRIPTW_SLOTS=32` on the candidate. Median write waves fell from 24.58 to 4.57 ms for one object, 16.84 to 4.06 ms for independent objects on one shard and 14.77 to 3.96 ms across shards. Reads of one object rose from 1.31 to 1.53 ms and reads across shards from 1.24 to 1.38 ms. Each additional lane can also retain a guest heap. Eight slots remain the default.

A [128-client capacity check](memory-128-results.json) saw 108 commands share a commit. This short run checked every increment and had no baseline. The [storage bench](../../src/dd_storage_bench.goose) exercises all 128 commands in one transaction. These limits apply to the native server. Standalone Goose keeps eight lanes.

To reproduce, build the original server with `./build.sh server cli`, save `out/dd_server` as `out/main-2ee9304`, then build the candidate with the same dependencies.

```sh
memory_load() {
  python3 -B benchmarks/worker-http/memory-load.py --baseline out/main-2ee9304 \
    --server out/dd_server --rounds 6 "$@"
}
memory_load --clients 1 --waves 96 > benchmarks/worker-http/memory-1-results.json
memory_load --clients 8 --waves 64 > benchmarks/worker-http/memory-8-results.json
memory_load --clients 32 --slots 32 --waves 24 > benchmarks/worker-http/memory-32-results.json
python3 -B benchmarks/worker-http/memory-load.py --baseline out/main-2ee9304 \
  --clients 1 --rounds 8 --waves 256 > benchmarks/worker-http/memory-single-check.json
python3 -B benchmarks/worker-http/memory-load.py --clients 128 --slots 128 \
  --rounds 1 --waves 4 > benchmarks/worker-http/memory-128-results.json
python3 -B benchmarks/worker-http/plot_readme.py
```

### Storage read measurements

[storage.py](storage.py) starts both Linux servers in separate temporary directories, deploys the [same worker](storage.js) and verifies every response. It measures one outstanding request on a warm loopback HTTP connection. Unique request IDs force fresh worker runs. The no-storage and Memory routes help distinguish general request costs from KV work. Two pairs of keys exercise alternating reads on different shards and on one shard.

Build the native and [standalone servers](../../docs/development.md#experimental-goose-providers) with the storage counters. To compare a change, save the original standalone binary before rebuilding it.

```sh
./build.sh server server-goose
cp out/dd_server_goose out/goose-before
# After changing the code
./build.sh server server-goose
python3 -B benchmarks/worker-http/storage.py --before out/goose-before > out/storage.json
python3 -B benchmarks/worker-http/plot_storage.py out/storage.json --reference before
python3 -B benchmarks/worker-http/plot_storage.py out/storage.json --reference native
```

Omit `--before` for a native versus standalone run. Use `--cases hot same-shard --rounds 1 --requests 100` for a quick diagnostic. Repeat with `--no-memo` to force the SQL path. Use longer runs for tail latency. The comparison prints relative changes and writes separate SVGs to `out/storage-charts`.

Each round rotates server order. The JSON includes executable hashes, run settings, per-round measurements and their medians. HTTP latency includes the Python client and response check. CPU time comes from Linux task scheduling counters across the server process tree, including standalone workers. The tool rejects a change in the task set during a timed batch. It samples private metrics outside timing and rejects whole-response reuse.

Counter deltas are totals per measured batch. `dd_scriptw_kv_bridge_reads` counts authorized KV gets sent to the scheduler. `dd_scriptw_kv_selects` counts SQL selects added to read batches after combining duplicate gets. `dd_scriptw_kv_reply_bytes` counts encoded value bytes returned by the scheduler, excluding queue headers. `dd_scriptw_local_kv_reads` counts reads served from a lane's own value. A local read can still require scheduler validation, so bridge and local counts can overlap.

#### KV results on standalone Goose

The [six-round comparison](storage-results.json) used 1,000 checked requests per case per round on a Ryzen 7 7800X3D. Both standalone builds used `-O2`. The [instrumented baseline](https://github.com/mewhhaha/dd/commit/3a64bf3c97b4cd3f97619d02c8b17b2c377dd4d6) kept only the most recent KV row per shard. Alternating keys on that shard forced 6,000 selects. The new worker cache served all 6,000 reads locally, with no selects. Median latency fell from 600 to 148 µs and server CPU from 564 to 125 µs per request. Native DD took 104 µs at the median.

![Median HTTP latency before and after enabling standalone KV reuse](charts/storage-before-p50_us.svg)

The median of the six same-shard p99s fell from 950 to 324 µs. Single-key results were mixed. Median latency rose 9% for 32 B and 5% for 8 KiB in this run. In a [nine-round follow-up](storage-hot-results.json) with 1,500 requests per case, it fell 4% and 7% respectively. The no-storage control also varied. These runs show no consistent single-key latency gain, even though the 8 KiB case avoided sending 46.9 MiB of values back to workers in the first run.

![HTTP p99 latency before and after enabling standalone KV reuse](charts/storage-before-p99_us.svg)

The standalone scheduler still validates each hit. Removing that round trip would require sharing reservation and invalidation state safely across processes, including updates from other SQLite writers. The [native comparison](charts/storage-native-p50_us.svg) shows the remaining gap. Use `--rounds 6 --requests 1000` for the first workload and `--rounds 9 --requests 1500 --cases plain hot large alternating` for the follow-up.

### Optional Goose compression

The [paired compression run](codecs-results.json) compared the regular server with [the Goose encoder](../../experiments/dd_encoder.goose) on Linux x86-64. Both served the same 64 KiB of HTML as a cacheable response and as eight 8 KiB chunks. Each pair alternated request order for 50 warm requests per server after four warmups. With Scriptw cedfd15, wtime 906075a and goose-codecs 96d14e9, the Goose server used 14–57% more CPU across these eight cases. CPU time covers all server threads. The client verified every byte with independent decoders and checked 32 more tagged streams per server with eight concurrent clients.

![Goose used 14–57% more server CPU per request than the native codecs.](charts/codecs-cpu.svg)

The Goose gzip and deflate responses were 101 bytes smaller for buffered HTML. Streaming Brotli had the largest difference, with 2,943 bytes for Goose and 704 bytes for the native encoder. This fixture repeats a single block. Test other content before generalizing the ratios.

![Compressed body sizes for buffered and streaming gzip, deflate, Brotli and Zstandard.](charts/codecs-size.svg)

To reproduce, see [the experimental build instructions](../../docs/development.md#experimental-goose-providers), then run the comparison from the repository root.

```sh
./build.sh server cli server-codecs
python3 -B benchmarks/worker-http/compare-codecs.py --requests 50
```

### Property reads and builtin calls

[Scriptw #74](https://github.com/mewhhaha/scriptw/issues/74) tracks named lookup fallbacks. [Scriptw #75](https://github.com/mewhhaha/scriptw/issues/75) tracks calls to resolved builtins. The [dd patch](../../src/scriptw/upstream.patch) handles real array and primitive string lengths early. It also forwards the argument list for `Function.prototype.call` and reads the size of fixed, attached typed arrays after resolving the actual getter. Proxies, shadowed properties and resizable buffers retain their normal behavior.

The [focused worker](dispatch.js) checks the result of 4,000 iterations per request. Its CPU time fell from 7.79 to 6.11 ms (22%). The full release used 5.3% less CPU on React Router, 2.9% less on the RSC document, 4.1% less on Flight and 2.1% less on Solid. The RSC document still took 50.31 ms of CPU compared with 6.64 ms on workerd.

![CPU per warm request for the focused loop, Solid, React Router, the RSC document and Flight](charts/dispatch-cpu.svg)

The [paired results](dispatch-results.json) compare [4bdd81f](https://github.com/mewhhaha/dd/commit/4bdd81f) with the optimized release including Scriptw a10aa7d and wtime baf1aa5. The subsequent Scriptw pin 0a0f500 produced identical staged compiler sources. Each route ran 50 measured requests per process in each of two passes. The runner rotated request order and reversed launch order on the second pass. This was a busy shared Linux x86-64 host. Warm p95 fell on all four routes, while p99 rose from 250 to 252 ms for the RSC document and 58 to 60 ms for Flight. The tail measurements varied between runs.

Build the same framework bundles as above, save the baseline as `out/dd-before`, then run both comparisons.

```sh
python3 -B benchmarks/worker-http/compare-tail.py out/dd-before out/dd_server --dispatch --requests 50
python3 -B benchmarks/worker-http/compare-tail.py out/dd-before out/dd_server --requests 50 --workerd "$WORKERD"
```

### Warm instance reuse

We also compared the [previous Scriptw path](https://github.com/mewhhaha/dd/commit/8b5e533) with the current release build on identical split React bundles. Both ran native Wasm. Each worker ran twice in opposite binary order with 60 measured warm requests per round. The [paired results](aot-reuse-results.json) include CPU, latency, response size and process memory.

![CPU per warm request fell from 30.5 to 12.6 ms for React Router, 56.2 to 33.8 ms for the RSC document and 27.6 to 7.7 ms for Flight.](charts/aot-cpu.svg)

The previous driver retired a warm instance after a caught exception left an allocated slab in wtime. Keeping one slab with its instance avoids repeating initialization. The guest also collects less often between requests. Together with the compiler updates, this reduced warm CPU by 40–72% while increasing server PSS by 7–9 MiB. The workerd runs above used a separate set of rounds on the same shared machine.

The following historical results include the retired JavaScript VM. Use the linked revisions when reproducing them.

## Native typed arrays and interpreter branches

[Moving typed arrays into Goose](https://github.com/mewhhaha/dd/commit/b2da354) reduced CPU time most on the two HTML renderers. In a separate profile of [the previous build](https://github.com/mewhhaha/dd/commit/7549440), JavaScript typed array helpers accounted for 48% of executed bytecode on React Router and 33% on the RSC document. Flight spent only 5% of its instructions there. Its serializers also benefit from combining type comparisons and jumps.

![Mean CPU per warm request fell 40% for React Router, 26% for the RSC document, 8% for Flight and 4% for Solid.](charts/js-views-cpu.svg)

The updated server used 3.9 times workerd’s CPU on React Router, 5.0 times on the RSC document and 2.9 times on Flight. The largest remaining gap in milliseconds was the document, which used 30.18 ms of CPU compared with workerd’s 5.99 ms.

![Warm p95 fell from 133.66 to 86.09 ms for React Router and from 212.78 to 161.03 ms for the RSC document. Solid and Flight rose by less than a millisecond.](charts/js-views-p95.svg)

The shared host was heavily loaded. Compare the three builds within this run. The [raw results](js-views-results.json) include p99, which in 180 samples per workload depends on the second slowest request. React Router p99 rose from 179.59 to 460.36 ms. A separate run on CPUs 4–7 alternated 400 requests per dd build for each of three routes. React Router p99 fell from 104.12 to 85.47 ms, Solid from 35.34 to 26.62 ms and Flight from 94.97 to 91.53 ms. The CPU gains held up better across runs than the tail latency changes.

The [runner](compare-tail.py) rotated request order across both dd builds and workerd 2026-12-14 on CPUs 12–15. Each pass started fresh processes, checked a first request and ten warmups, then timed 90 requests per server on persistent connections. The second pass reversed launch order. CPU measures all server threads from just before sending each request through the checked response. The 3 ms pauses between requests are outside the timers.

To repeat, build the [framework workers](#run-the-framework-benchmark) once, save the previous server as `out/dd-before` and use the same bundles for all three servers.

```sh
./build.sh server cli
taskset -c 12-15 python3 -B benchmarks/worker-http/compare-tail.py \
  out/dd-before out/dd_server --requests 90 --workerd "$(command -v workerd)"
```

## Default JavaScript VM improvements

This follow-up compares [the previous server](https://github.com/mewhhaha/dd/commit/f81cc64) with the timer, bytecode cache and interpreter changes in [PR #91](https://github.com/mewhhaha/dd/pull/91). We rebuilt the [framework workers](#framework-workloads) and used the same workerd version as the paired runs below. The machine was heavily loaded. Compare the builds within this experiment. The older tables and README charts describe separate runs.

### Warm requests

Each of four rounds ran the previous server, the new server and workerd on CPUs 4–7, reversing the order every other round. Each process served a first request, 10 warmups and 26 timed, checked requests with a 3 ms pause between requests. The charts show the median of the four round averages for CPU and the median of the four memory readings.

![CPU per warm request fell across the four framework workloads. React Router dropped from 25.55 to 21.18 ms.](charts/js-warm-cpu.svg)

![Server PSS fell 33–47% across the four framework workloads. The RSC document dropped from 37.95 to 24.72 MiB.](charts/js-memory-pss.svg)

Warm p50 fell from 13.22 to 9.76 ms on Solid and from 83.69 to 55.36 ms on React Router. The RSC document rose from 105.85 to 109.52 ms, while Flight fell from 34.59 to 33.69 ms. The updated dd server still used about 6.8 times as much CPU per request as workerd on React Router and 6.3 times as much on the RSC document.

To reduce the time between samples under changing load, we also kept both dd servers warm and alternated which server went first on each request. Across 100 checked requests per server on CPUs 10–13, the RSC document p50 fell from 79.54 to 72.76 ms and p95 from 141.22 to 134.21 ms. Flight p50 fell from 24.57 to 18.62 ms, while p95 rose from 44.74 to 48.79 ms.

### Restart cost

We deployed each worker once and alternated the two builds across four restarts each on CPUs 10–13. Each run used the same data directory for that workload. We measured the Linux process CPU clock immediately after the first checked response. The updated server reused the shared prelude for every workload and the entry module for Solid and RSC. Initial deployment pays the cost of writing the images.

![CPU through the first response fell by 33–44%. The RSC document dropped from 137.63 to 76.94 ms.](charts/js-restart-cpu.svg)

The URL worker’s peak resident memory through its first response rose from 17.32 to 18.45 MiB. The RSC document’s peak dropped from 41.93 to 32.35 MiB. Peak RSS and the warm PSS readings above measure different points in the worker lifecycle.

## Buffered uploads

The [upload benchmark](uploads.py) compares two native Linux servers. Save the baseline as `out/dd-before` and run the following from the repository root.

```sh
./build.sh server cli
taskset -c 0 python3 -B benchmarks/worker-http/uploads.py out/dd-before out/dd_server --rounds 6
```

Each round starts both builds in alternating order and deploys a Scriptw echo worker. The client pre-encodes each POST, alternates which build goes first on each request and checks every response byte. The cases include a 1 KiB upload that fits in one read, a GET, a 1 MiB `Content-Length` control and chunked uploads up to 8 MiB. A zero chunk size on a POST denotes the fixed-length control.

For each large upload the benchmark compares 4 or 16 KiB chunks with the same payload in 256-byte chunks. Each JSON line reports the first request for that case and the warm mean and median in microseconds. The warm measurements exclude two initial requests. Wall time (`mean_us`, `p50_us`) includes the loopback round trip and response checks. CPU (`cpu_us`, `p50_cpu_us`) covers all threads of the server process. Peak RSS in KiB is cumulative since server launch and includes earlier cases.

## Streaming response latency

The [follow-up](https://github.com/mewhhaha/dd/commit/2d3d1c8) sends queued bytes directly to the socket loop. In the Flight workload this turned six data chunks into one. The server still sends live data immediately and waits for each write to drain before pulling more. The RSC document already used one data chunk.

The charts compare [merged PR #91](https://github.com/mewhhaha/dd/commit/a323a72) with the follow-up on CPUs 0–3. Each build served 800 checked requests per workload in two passes. We reversed launch order between passes and alternated which server went first on each request. The [runner](compare-tail.py) uses a persistent connection per build, a first request, ten warmups and a 3 ms pause outside each timer. The [results](js-tail-results.json) pool both passes.

![Warm p95 fell on all four routes, with Flight dropping from 9.56 to 9.04 ms.](charts/js-warm-p95.svg)

![Warm p99 fell on three routes. RSC document p99 rose from 42.16 to 42.65 ms.](charts/js-warm-p99.svg)

Host load matters. In a separate run on CPUs 10–13, Flight p95 fell from 18.09 to 16.49 ms and p99 from 22.91 to 21.78 ms. React Router p95 rose from 27.30 to 29.05 ms across those two passes. Flight improved at both percentiles on both CPU sets.

To repeat the comparison, save the baseline server as `out/dd-before`, build the [framework workers](#run-the-framework-benchmark) and run the following from the repository root.

```sh
./build.sh server cli
taskset -c 0-3 python3 -B benchmarks/worker-http/compare-tail.py out/dd-before out/dd_server --requests 400
```

## Paired runs with workerd

The original paired runs below predate [persistent Scriptw artifacts](#hono-with-persistent-artifacts). They compare [dd at `96ab215`](https://github.com/mewhhaha/dd/commit/96ab21507c9b000376fd4045c656e1a6766406dd) with the native Linux x86-64 binary from [workerd 1.20261214.1](https://www.npmjs.com/package/workerd/v/1.20261214.1). Both run the same worker source on the same host. The comparison covers local HTTP responses and local disk storage. It excludes Cloudflare’s network, distributed Workers KV, browser hydration and asset downloads.

### How to read the comparison

- **Cold** starts just before process launch and ends after the first complete response. Both servers start with a configured worker and a warm OS file cache. The client polls the public TCP port every millisecond. **First** is the HTTP portion of cold time, including a new connection after the port opens. The [standalone dd runs](#edge-workloads) below use an HTTP readiness check instead.
- **Warm** p50 and p95 cover 100 distinct request IDs after the first response and 10 warmups on one persistent HTTP/1.1 connection. The client pauses 3 ms after each response, outside the timer. **CPU** is the server process CPU time across all threads over the warm interval divided by 100. It excludes the Python client.
- **RAM** is proportional set size (PSS) for the whole server process tree 250 ms after disconnect. Each case runs alone. The shared Ryzen 7 7800X3D host was also running other jobs. Scheduling delays varied between rounds, particularly for tail latency.
- Each value is the median across six rounds. The [runner](edge.py) rotates workload order and runs the two servers back to back for each case. Each server goes first three times. The [edge results](workerd-edge-results.json) and [framework results](workerd-framework-results.json) include all rounds. A label such as `workerd scriptw /json` identifies the workerd measurement paired with dd’s Scriptw run. Workerd always runs JavaScript in V8.

### Local storage and request handling

Routing and JSON processing use a plain worker on both servers. For the other cases, dd supplies KV and Memory backed by local SQLite. The [workerd adapter](workerd-store.js) routes the request by hostname to a [SQLite-backed Durable Object](https://developers.cloudflare.com/durable-objects/api/sqlite-storage-api/). It runs the worker inside the object so Memory callbacks can use synchronous reads and writes in `transactionSync`. KV and Memory have separate key prefixes in the same object. The benchmark uses one tenant and one shopper. It measures the cost of each storage path without assuming equivalent commit or replication guarantees.

The KV and counter workers start from data written by a previous process on the same disk. The product pages and cart initialize their own catalogs during the first request. The [RSC shim](workerd-context.js) connects the bundled Vite adapter to workerd’s `AsyncLocalStorage`. The client checks every response, including the rendered counter and header on the product routes. See [framework workloads](#framework-workloads) for what each page renders.

### Edge results

| Workload | Runtime | Cold (ms) | First (ms) | Warm p50 (ms) | Warm p95 (ms) | CPU (µs/req) | RAM (MiB) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Route a URL | dd | 25 | 1.24 | 0.36 | 1.12 | 247 | 14.7 |
| Route a URL | workerd | 32 | 8.95 | 0.28 | 0.76 | 140 | 61.5 |
| Filter 128 JSON rows | dd | 22 | 1.23 | 0.43 | 1.55 | 326 | 15.2 |
| Filter 128 JSON rows | workerd | 34 | 9.47 | 0.31 | 0.72 | 182 | 67.3 |
| Read a hot KV key | dd | 22 | 1.73 | 0.35 | 1.10 | 250 | 16.0 |
| Read a hot KV key | workerd | 33 | 11.0 | 0.39 | 0.79 | 272 | 70.1 |
| Increment a durable counter | dd | 27 | 5.90 | 2.13 | 3.62 | 978 | 25.7 |
| Increment a durable counter | workerd | 39 | 12.9 | 1.79 | 4.13 | 490 | 68.9 |
| Route a URL | dd Scriptw | 258 | 8.78 | 0.27 | 1.05 | 148 | 130.7 |
| Route a URL | workerd | 30 | 8.76 | 0.23 | 0.63 | 124 | 60.7 |
| Filter 128 JSON rows | dd Scriptw | 225 | 7.18 | 0.24 | 0.98 | 146 | 131.9 |
| Filter 128 JSON rows | workerd | 28 | 8.40 | 0.23 | 0.67 | 151 | 67.8 |
| Read a hot KV key | dd Scriptw | 259 | 10.9 | 0.24 | 1.34 | 98 | 131.5 |
| Read a hot KV key | workerd | 32 | 10.1 | 0.39 | 0.76 | 275 | 69.6 |
| Increment a durable counter | dd Scriptw | 275 | 17.8 | 1.53 | 2.84 | 390 | 139.2 |
| Increment a durable counter | workerd | 32 | 11.7 | 1.41 | 2.45 | 393 | 70.1 |
| Render a Hono cart | dd Scriptw | 445 | 111.5 | 2.81 | 5.10 | 1343 | 176.6 |
| Render a Hono cart | workerd | 52 | 28.9 | 2.43 | 3.48 | 595 | 76.2 |

### Framework results

On all four routes, workerd had lower warm p50 latency and dd used less resident memory in every paired round. Per-request CPU time also differed substantially. For the RSC document, dd used 45.5 ms of CPU per warm request and workerd used 6.2 ms.

| Workload | Runtime | Cold (ms) | First (ms) | Warm p50 (ms) | Warm p95 (ms) | CPU (µs/req) | RAM (MiB) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Solid 2.0 SSR | dd | 235 | 155.9 | 14.9 | 28.9 | 2116 | 21.4 |
| Solid 2.0 SSR | workerd | 86 | 49.8 | 3.88 | 12.8 | 1095 | 79.9 |
| React Router framework mode | dd | 426 | 232.6 | 57.0 | 107.8 | 25239 | 33.2 |
| React Router framework mode | workerd | 225 | 128.5 | 10.8 | 36.0 | 3562 | 99.9 |
| RSC document | dd | 495 | 240.6 | 63.7 | 170.4 | 45480 | 42.7 |
| RSC document | workerd | 162 | 119.5 | 13.9 | 31.3 | 6249 | 137.8 |
| RSC Flight payload | dd | 376 | 188.4 | 34.6 | 77.7 | 10625 | 39.1 |
| RSC Flight payload | workerd | 183 | 120.0 | 6.53 | 24.9 | 2553 | 94.0 |

### Hono with persistent artifacts

This earlier comparison used [six paired Hono rounds](hono-artifact-results.json) with the same bundle, workerd version, CPU set and measurement protocol as the preceding experiment. The dd server started with the compiled artifact saved by the deployment process. Both runtimes created the shopping session and seeded the catalog during the first request.

| Runtime | Cold (ms) | First (ms) | Warm p50 (ms) | Warm p95 (ms) | CPU (µs/req) | RAM (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| dd Scriptw | 293 | 242.7 | 4.39 | 9.71 | 1590 | 64.6 |
| workerd | 81 | 61.4 | 2.52 | 13.11 | 640 | 76.3 |

To isolate the change from host contention, we also alternated [the previous server](https://github.com/mewhhaha/dd/commit/d75a1a811b5e4e650b41cad950f91c8a6e73cb14) and the new server for six rounds each. Every round used a fresh data directory, one deployment, a restart, a checked cart request and 30 more requests with the same cookie. We sampled the Linux process CPU clock and PSS at TCP readiness. The table shows medians. Wall times include scheduling delays on the shared machine.

| Hono measurement | Previous server | With saved artifacts |
| --- | ---: | ---: |
| First deployment, elapsed | 398 ms | 571 ms |
| Restart to TCP readiness, elapsed | 444 ms | 44 ms |
| Restart to TCP readiness, server CPU | 371 ms | 41 ms |
| PSS before first request | 165.5 MiB | 54.1 MiB |
| PSS 250 ms after requests | 175.1 MiB | 62.8 MiB |

The initial deployment includes starting the compiler process, transferring the result, loading it into the server and persisting an 8.74 MiB artifact. A restart skips compilation. The first HTTP request after readiness still took about 135 ms on both dd builds in this comparison. The two sets of runs saw different host loads, so compare timings within each table.

### Reproduce the paired runs

Build the [Hono bundle](#stateful-hono-cart) and [three framework workers](#run-the-framework-benchmark) first. Use the same CPU list and filesystem for both servers. The commands below run the packaged ELF directly, avoiding the Node.js launcher.

```sh
./build.sh server cli
npm install --prefix out/workerd --ignore-scripts --no-audit --no-fund workerd@1.20261214.1
workerd=out/workerd/node_modules/@cloudflare/workerd-linux-64/bin/workerd
taskset -c 4-7 python3 -B benchmarks/worker-http/edge.py --workerd "$workerd" \
  --hono-worker out/bench/store.js --rounds 6 --requests 100 > out/workerd-edge.json
taskset -c 4-7 python3 -B benchmarks/worker-http/edge.py --workerd "$workerd" \
  --frameworks --rounds 6 --requests 100 > out/workerd-frameworks.json
```

To compare the native Scriptw builds of both React examples, run the following
after building Solid and installing workerd as above.

```sh
pnpm --filter dd-vite-react-router-example --filter dd-vite-react-router-rsc-example build
taskset -c 4-7 python3 -B benchmarks/worker-http/edge.py --workerd "$workerd" \
  --frameworks --rounds 6 --requests 100 > out/workerd-scriptw-frameworks.json
```

The runner reads each generated `dd.deploy.json`, supplies the same private
JavaScript chunks to both engines and requires native execution for cases
labeled `dd scriptw`. Solid keeps its normal runtime. Use the regular `build`
command for the React examples to repeat the VM comparison.

## Edge workloads

[The edge benchmark](edge.py) measures a server restart, the first request after readiness, warm latency, and resident memory. Each case runs alone with one deployed worker. The [December 16 run](edge-results.json) used [dd at `ca6dff2`](https://github.com/mewhhaha/dd/commit/ca6dff2f2a5a09cafd2ce8e27f53ab5fccdcbeae) on Linux x86-64, a Ryzen 7 7800X3D, and an ext4 filesystem on local NVMe. Other CPU-intensive jobs shared the host, so scheduling delays are part of these results.

| Workload | Cold start | First request | Warm p50 | Warm p95 | RAM |
| --- | ---: | ---: | ---: | ---: | ---: |
| Route a URL | 40 ms | 0.85 ms | 0.34 ms | 1.73 ms | 12.3 MiB |
| Filter 128 JSON rows | 46 ms | 0.98 ms | 0.43 ms | 2.17 ms | 12.3 MiB |
| Read a hot KV key | 54 ms | 2.24 ms | 0.34 ms | 2.00 ms | 12.9 MiB |
| Increment a durable counter | 46 ms | 7.56 ms | 3.04 ms | 7.02 ms | 29.9 MiB |
| Route a URL (Scriptw) | 421 ms | 19.73 ms | 0.28 ms | 1.96 ms | 130.0 MiB |
| Filter 128 JSON rows (Scriptw) | 503 ms | 18.27 ms | 0.30 ms | 1.92 ms | 129.6 MiB |
| Read a hot KV key (Scriptw) | 435 ms | 11.87 ms | 0.23 ms | 1.74 ms | 129.4 MiB |
| Increment a durable counter (Scriptw) | 514 ms | 34.48 ms | 2.72 ms | 6.34 ms | 136.0 MiB |
| Render a Hono cart (Scriptw) | 842 ms | 175.10 ms | 4.90 ms | 10.57 ms | 174.0 MiB |

The [router](../../examples/router.js) parses the URL and returns the path. [JSON](worker.js) parses 128 rows, sums the selected IDs, and serializes the result. [KV](kv.js) reads one hot 32-byte value. [Memory](memory.js) atomically increments a counter in an entity with 96 other keys. [Hono](../../examples/vite-hono/src/worker.ts) renders an empty cart for one shopper, reads KV and Memory, and overlaps a 1 ms timer with a durable counter increment. The client checks every response and verifies each increment.

- **Cold start** includes launching `dd_server`, restoring the existing deployment, polling `/readyz` at 1 ms intervals, and receiving the first full response. Deployment and seeding happen in a separate process before timing. The OS file cache stays warm. The version used in this run recompiled Scriptw deployments on restart. Current builds reuse [saved artifacts](#hono-with-persistent-artifacts).
- **First request** is the part of the cold start after readiness, including the new TCP connection. The first Hono request creates the session. Later requests reuse the cookie.
- **Warm p50 and p95** are the median and 95th percentile of 200 sequential requests after the first request and 10 warmups. Each request carries a distinct ID. The client waits 3 ms between requests, outside the timer. Times include Python client overhead and loopback HTTP/1.1 on one persistent connection. The front cache is off.
- **RAM** is Linux proportional set size (PSS) from `smaps_rollup` for the server and its children 250 ms after the client disconnects. It includes the runtime and storage. It measures neither peak usage nor the additional cost of another worker.

The table reports the median of each metric across seven rounds. Each round rotates the order of cases and starts with fresh databases under `out/`. The server uses its default settings except that Scriptw deployments require native execution.

### Reproduce the run

Run from the repository root on Linux x86-64. Choose CPUs available on your machine. The recorded run used Python 3.14.10, Bun 1.4.5 and Hono 4.13.23. To include the Hono row, install the workspace dependencies with `pnpm install --frozen-lockfile` and follow the [cart bundling steps](#stateful-hono-cart) through the creation of `out/bench/store.js`. Otherwise omit `--hono-worker out/bench/store.js`.

```sh
./build.sh server cli
taskset -c 4-7 python3 -B benchmarks/worker-http/edge.py \
  --rounds 7 --requests 200 --hono-worker out/bench/store.js > out/edge.json
```

## Framework workloads

[The framework run](framework-results.json) uses the [default JavaScript VM at `b0e1612`](https://github.com/mewhhaha/dd/commit/b0e161262700bf6944916c0f7e942a90b3c648bd), which carries the Vite `AsyncLocalStorage` context across promises and timers and accepts a null GET body. Both changes are required by the production RSC build. The [edge benchmark protocol](#edge-workloads) applies here too. Each row has its own server, seven fresh deployments, and 200 measured warm requests per round. The shared machine was also running builds and tests. The individual rounds show the variation under load.

| Product page | Body | Cold start | First request | Warm p50 | Warm p95 | RAM |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Solid 2.0 SSR | 766 B | 231 ms | 163 ms | 13.0 ms | 23.0 ms | 22.1 MiB |
| React Router framework mode | 14.4 kB | 282 ms | 205 ms | 60.7 ms | 101.3 ms | 33.2 MiB |
| RSC document | 28.9 kB | 402 ms | 220 ms | 88.5 ms | 170.8 ms | 44.8 MiB |
| RSC Flight payload | 17.2 kB | 298 ms | 157 ms | 30.0 ms | 48.8 ms | 39.1 MiB |

All four cases load the same product from [the storefront](../../examples/vite-react-router/app/storefront.ts). Each request reads the catalog and recent orders from KV, loads the shopper’s cart, increments a durable Memory counter and waits on a 1 ms timer. The first request also populates the catalog in SQLite and creates the session. Subsequent requests reuse the cookie. The client checks the product name, timer label, content type, rendered count and `x-memory-count` on every response.

- [Solid 2.0.5](solid/worker.jsx) renders a small product page with JSX and `renderToString`. It includes related products and cart state.
- [React Router 8.5.3 framework mode](../../examples/vite-react-router/) renders the full storefront with React 19.3.0, route data and hydration scripts.
- [React Server Components](../../examples/vite-react-router-rsc/) serves two distinct responses. `GET /projects/runtime` returns the complete document with embedded Flight data. `GET /projects/runtime.rsc` returns only the `text/x-component` payload for navigation. Each timing covers the entire response.

Response size is the median uncompressed body size for warm requests. The client does not download assets, run browser JavaScript or hydrate the page. These workers produce different pages and payloads, so the timings describe the applications as deployed.

Warm medians varied across the seven rounds.

| Workload | Lowest warm p50 | Highest warm p50 |
| --- | ---: | ---: |
| Solid 2.0 SSR | 8.5 ms | 14.5 ms |
| React Router framework mode | 30.5 ms | 76.1 ms |
| RSC document | 54.4 ms | 130.4 ms |
| RSC Flight payload | 16.4 ms | 47.1 ms |

### Run the framework benchmark

Use Node.js 24, pnpm 12 and npm. The React examples use the workspace lockfile. The benchmark keeps Solid and its Vite plugin in a separate package. Run from the repository root and adjust the CPU list for your machine.

```sh
./build.sh server cli
pnpm --filter dd-vite-react-router-example --filter dd-vite-react-router-rsc-example install --frozen-lockfile
pnpm --filter dd-vite-react-router-example --filter dd-vite-react-router-rsc-example build
npm ci --prefix benchmarks/worker-http/solid --ignore-scripts
npm run --prefix benchmarks/worker-http/solid build
taskset -c 4-7 python3 -B benchmarks/worker-http/edge.py \
  --frameworks --rounds 7 --requests 200 > out/frameworks.json
```

## Goose and released dd

Each runtime serves [the same worker](worker.js). `/text` returns a constant string. `/json` parses a fixed 128-row document, sums the selected IDs and returns two integers. The Python client checks the HTTP status and exact body on every request.

On Linux, build the Goose server and CLI and supply matching server and CLI binaries from the [dd v0.1.18 release](https://github.com/mewhhaha/dd/releases/tag/v0.1.18). Choose a directory on the filesystem you want to measure. The default temporary directory may be on tmpfs.

```sh
./build.sh server cli
mkdir -p out/bench
for clients in 1 8; do
  taskset -c 4-7 python3 -B benchmarks/worker-http/compare-goose.py \
    --baseline-server /path/to/dd-server-linux-x64 --baseline-cli /path/to/dd-cli-linux-x64 \
    --directory "$PWD/out/bench" --rounds 6 --requests 400 --writes 64 --connections "$clients"
done
```

To compare latency at a paced load use `--pause-ms 3 --connections 1 --unique-requests`. Each request gets a distinct header. The runner reports median and p99 latency excluding the pause, plus CPU time per request.

The runner deploys the same workers to the release's default runtime and to the current Scriptw compiler. Add `--previous-goose /path/to/previous/out/dd_server` for a third build compatible with the current Goose CLI. Each build uses its own fresh data directory, full durability and persistent HTTP/1.1 connections. Each round rotates the order of the servers. The client keeps up to one request outstanding per connection and reads responses in rotation. Adjust CPU affinity to your machine.

[The KV worker](kv.js) reads or overwrites one hot key with a 32-byte value, alternating values between write rounds. The client checks every response and reads the key back after each write round. Output includes each round's requests per second, the median, and median server process CPU time per request in microseconds. The rates include Python client overhead, scheduling, HTTP and any worker execution and storage operations. They measure warm end-to-end throughput at the chosen concurrency. Use `--directory /dev/shm` to investigate filesystem effects separately.

Use `--memory --pause-ms 3 --connections 1` for [single-key Memory access](memory.js). The runner seeds 96 values of 256 characters and a counter in the same entity. It measures `read` and `atomic` against the counter, checks every result and reads the final count back. The counter sorts after the initial page, so this workload measures whether a single-key lookup avoids fetching unrelated rows. Set `DD_SCRIPTW_MEMO=0` to measure the SQLite lookup on every read. Each build uses an independent entity and every request carries a unique ID.

Use `--memory-groups --connections 8 --pause-ms 15 --rounds 6 --writes 4` to send 24 paced waves of [independent increments](memory-groups.js). The eight entities share a Goose shard. Each sample covers the entire wave, from sending the first request to checking the last response. CPU time is also per wave. The runner reads the final count of each entity back. The measured builds may group different numbers of writes per transaction.

To measure the first Hono request after idle expiry, add `DD_SCRIPTW_IDLE_MS=150` to the environment for the cart comparison below and use `--pause-ms 300 --requests 1`. The pause gives the instance time to expire between requests. The compiled module may remain cached.

The standard workload repeats identical requests. Warm Scriptw instances execute every fetch. Set `DD_SCRIPTW_IDLE_MS=0` to measure isolated snapshots with deterministic result reuse, including the computation around a write. Every write still waits for a durable commit. Use the same command with these options to separate the effects.

- `--unique-requests` changes the X-Request-ID header on every request. It forces fresh worker execution while allowing version-checked KV row hits.
- `--distinct-keys` runs the [KV routes](kv-shards.js) with one key per connection across up to eight Goose shards. Each key gets a read-back check. Combine with `--unique-requests` to vary the headers too.
- Set `DD_SCRIPTW_MEMO=0` in the environment to disable both result and row reuse.

To compare execution threads, run the eight-connection command with `DD_SCRIPTW_THREADS=1`, then with `DD_SCRIPTW_THREADS=2` or higher. One thread keeps grouped commits enabled and gives a baseline for thread scheduling overhead. The private metrics `dd_scriptw_parallel_requests` and `dd_kv_group_commits` show whether the server grouped requests and writes.

To isolate storage, run `./build.sh storage-bench && ./out/dd_storage_bench`. This measures elapsed time for checked reads, individual writes and groups of eight writes to one 32-byte value in an in-memory SQLite database, including the Goose storage layer and host calls. Untimed checks verify that a failed group rolls back and that a writer with a stale version can still advance the persisted floor and publish its update.

## Stateful Hono cart

Use the regular server and the repository’s installed Hono dependency. The following commands use Bun to bundle the existing TypeScript storefront. The last step spells the default export as an expression, which dd’s single-module loader requires.

```sh
./build.sh server cli
mkdir -p out/bench
bun build examples/vite-hono/src/worker.ts --target browser --format esm --outfile out/bench/bundle.js
python3 - <<'PYTHON'
from pathlib import Path
bundle = Path("out/bench/bundle.js").read_text()
prefix, marker, end = bundle.rpartition("export {")
assert marker and end.split() == ["worker_default", "as", "default", "};"]
Path("out/bench/store.js").write_text(prefix + "export default worker_default;\n")
PYTHON
python3 -B benchmarks/worker-http/compare-goose.py \
  --baseline-server /path/to/dd-server-linux-x64 --baseline-cli /path/to/dd-cli-linux-x64 \
  --server out/dd_server --hono-worker out/bench/store.js --directory "$PWD/out/bench" \
  --pause-ms 3 --connections 1 --rounds 5 --requests 20
```

The runner deploys the same bundle to both servers with `EXAMPLE_MEMORY` and `STORE_DB`. It keeps one session cookie per server, warms up with five requests, then rotates server order each round. Each `GET /api/cart` must render an empty cart and advance `x-memory-count` by exactly one. This includes framework routing, a timer, KV catalog reads, Memory transactions and HTML rendering. It does not measure checkout or streaming.

## Historical Rust dd and workerd comparison

The following commands apply to the Rust tree at the time of the measurements.

Build dd with the `dist` profile (matching the Linux release workflow). Put `workerd` on your path, then run from the repository root with default runtime settings (no `DD_*` env flags).

```sh
cargo build --locked --profile dist -p dd_server --bin dd_server -p cli --bin cli \
  --no-default-features --features dd_server/websocket,dd_server/otel,dd_server/js-compiler,dd_server/embed-bootstrap
taskset -c 4-7 python3 -B benchmarks/worker-http/run.py \
  --dd target/dist/dd_server --cli target/dist/cli \
  --workerd workerd --rounds 8 --warmup 80 --requests 400 \
  --thread-cpu --output /tmp/worker-http.json
```

To compare two dd builds, add `--baseline-dd /path/to/old/dd_server --baseline-cli /path/to/old/cli`. Each CLI packages the same worker source for its own server. If both builds share a Scriptw runtime key, you can omit `--baseline-cli` to reuse `--cli`.

The December 7, 2026 run ([results.json](results.json), rendered in [dd-vs-workerd.svg](dd-vs-workerd.svg) and [comparison.svg](comparison.svg)) used Linux x86-64 on an AMD Ryzen 7 7800X3D (`taskset -c 4-7`), `dist` profile (`lto = "fat"`, `panic = "abort"`, per-crate `opt-level = "z"` for cold compiler/storage/ICU/TLS/CLI/telemetry crates with hot serving crates at `opt-level = 3`, zstd-19 compressed embedded runtime & bootstrap images, **60.3 MiB** all-in-one binary vs `workerd` **149.4 MiB**) with default runtime settings (demand-driven multiplexed isolate executor pool, auto-precompiled plain JS, lazy Web APIs, single-slot `UrlState`/`UspState`, 1 MiB initial GC heap, lock-free `DirectPool` + HTTP/1.1 & HTTP/2 fast paths, inline small UTF-8 `POST` bodies + direct `Request.prototype.json()/text()` & lazy inline `Response` fast paths, zero-request-use `worker_projection`, zero-allocation local deferred service bindings, busy-aware idle GC, trailing-edge deploy + deferred idle page/allocator reclaim, Scriptw `c58fba550` with ICU 2.3 & streaming file-backed compressed runtime images, wtime `dd42e745` with 8 GiB shift-by-1 GC pointer cage, leaf-partitioned Linux `memfd` CoW snapshot restore & GC GVN/LICM), and `workerd 2026-11-27`. Across 8 rotated rounds, `dd` measured **40.8 µs** `/text` p50 (`61.8 µs` p95, `13.6 µs` server CPU, `22,078 req/s`) vs `workerd` **54.7 µs** (`94.8 µs` p95, `37.2 µs` CPU, `16,289 req/s`), **53.1 µs** `/json` p50 (`79.7 µs` p95, `27.4 µs` CPU, `17,377 req/s`) vs **62.6 µs** (`93.5 µs` p95, `48.0 µs` CPU, `14,780 req/s`), **0.44 ms** first text request vs **0.58 ms**, and **23.0 MiB** idle PSS vs **70.0 MiB**. Adjust the CPU set to match the machine.

Each round starts fresh processes and rotates runtime order. Each route gets 80 warmups followed by 400 sequential requests on one persistent HTTP/1.1 connection. Timing includes the client, loopback, routing and worker response. The charts report the median across rounds for each percentile. The p95 is the time within which 95% of requests completed in that round. Startup, saturation throughput and hibernation require separate measurements. For size-constrained deployments, building runtime-only `dd_server` with `--profile dist-small --no-default-features --features dd_server/websocket,dd_server/otel,dd_server/external-assets` produces a 23.6 MiB `dd_server` binary plus 47.2 MiB of companion assets (0.46 ms first request, 43.8 µs text p50, 58.9 µs JSON p50, and 30.4 MiB idle PSS with tmpfs assets across three rotated rounds on the same cores).

The first request is timed after deployment and TCP readiness, using a fresh connection. dd stages and keeps the validated serving isolate on deploy by default when global capacity allows. Idle PSS sums Linux `smaps_rollup` across the server and its children 250 ms after the last connection closes. It includes each runtime’s local serving infrastructure. The paired runs below estimate changes between earlier dd revisions under shared conditions. Regenerate charts with:

```sh
python3 -B benchmarks/worker-http/plot.py benchmarks/worker-http/results.json benchmarks/worker-http/comparison.svg
python3 -B benchmarks/worker-http/plot_dd_vs_workerd.py benchmarks/worker-http/results.json benchmarks/worker-http/dd-vs-workerd.svg
python3 -B benchmarks/worker-http/plot_scaling_vs_workerd.py benchmarks/worker-http/scaling-vs-workerd-results.json benchmarks/worker-http/scaling-vs-workerd.svg
python3 -B benchmarks/worker-http/plot_scaling.py benchmarks/worker-http/scaling-results.json benchmarks/worker-http/scaling.svg
```

### Where dd spends time

The Rust health endpoint took 38 µs at p50, versus 224 µs for a worker returning text. In a separate instrumented run on the baseline build (`2402c8d`), median server-side intervals for the text route were 7 µs in the HTTP handler before dispatch, 8 µs to reach the scheduler, and 11 µs from the scheduler to the isolate. The isolate took 130 µs from entering request dispatch to calling the response-start op. The scheduler received that event 55 µs later. Once the scheduler received the response chunk, the isolate took another 25 µs to complete the request. These are medians of individual intervals.

A second trace on `0eb55cc` measured smaller intervals inside the isolate. Receiving and decoding the request descriptor took 13 µs. Running the text handler took 19 µs. Publishing its already-built response headers and first chunk took 51 µs. A pair of consecutive probes measured about 6 µs of instrumentation overhead.

dd combines headers, a small static text body, and request completion into one host call. That replaces separate encoding, header staging, response start, and completion calls. Eight paired release runs against `0eb55cc` reduced warm text p50 from 300 to 216 µs and warm JSON p50 from 331 to 252 µs. The paired runs used 500 measured requests per route and alternated which build ran first.

dd canonicalizes request URLs and normalizes headers before sending the request into JavaScript. A small static response can carry its completed body with the terminal event. Hyper then writes the body directly. Larger and incremental bodies still use the streaming writer's backpressure.

The earlier metadata and body admission changes in `3941dc8` also improved latency. Alternating against `2402c8d` over eight rounds gave these results. Both builds used the same Scriptw and wtime revisions, CPU affinity, worker and request count.

| Route | Previous p50 | Updated p50 | Previous p95 | Updated p95 |
| --- | ---: | ---: | ---: | ---: |
| Text | 400 µs | 346 µs | 978 µs | 695 µs |
| JSON | 442 µs | 383 µs | 1,120 µs | 747 µs |

### Dispatch and HTTP delivery

A socket and runtime trace on `0db24a6` used the same listener and keep-alive connection for the health endpoint, two native handlers matching the worker's text response, and the worker. The native full body took 52 µs and the native chunked body took 64 µs. Both wrote to the socket once. The worker also wrote once. On the worker route, dispatch to isolate entry took 21 µs, isolate entry to the response op took 84 µs, and response op to scheduler delivery took 32 µs. The timestamps include probe overhead. These are interval medians.

The terminal event removes the body-channel handoff for completed responses. Ordinary requests send the invocation descriptor directly into JavaScript, skipping the staged request lookup and host callback. The worker also avoids allocating a dispatch callback and eagerly constructing a consumed body for each static text response.

Eight paired runs on the same host, alternating build order, took text p50 from 246 to 227 µs and JSON p50 from 285 to 262 µs between `0db24a6` and `41078aa`. Text p95 varied across comparisons. In this run it went from 401 to 411 µs, and JSON p95 fell from 441 to 417 µs.

`46b08cf` sends the terminal event to the scheduler immediately when the isolate has no earlier events queued and the scheduler has room. In two comparisons of eight paired rounds each against `eb2ce13`, text p50 went from 199 to 189 µs and from 192 to 176 µs. JSON p50 went from 229 to 221 µs and from 229 to 216 µs. A compact delimiter-separated request descriptor gave similar text latency and raised JSON p50 by 9 µs, so dd keeps the JSON descriptor. The paired runs and the three-runtime chart used separate samples.

A separate `/proc` thread CPU sample on the updated path used four rounds of 3,000 requests per route. The isolate used about 104 µs of CPU per text request and 146 µs per JSON request. The scheduler used 25–26 µs and HTTP threads used 42–43 µs. These are median CPU totals per request across rounds.

Splitting the JSON fixture into parse, prebuilt traversal and stringify routes put the largest incremental cost in parsing. In six rotated rounds, parse-only added 31 µs over dd's control route, and traversal and stringify each added about 5 µs. The route totals include HTTP delivery and ordinary response construction.

Scriptw's AOT-generated parser reuses the next code unit from its whitespace scan. With dd's pinned wtime and the same 128-row document, parser CPU time fell from 19.51 to 18.07 µs per parse across nine paired rounds. Small-object and unique-key fixtures also improved. An earlier key cache slowed small objects and was dropped.

### Typed HTTP and body transfers

Against `46b08cf`, eight alternating release runs of `bd0c89c` reduced warm text p50 from 201 to 189 µs and JSON p50 from 249 to 225 µs. An earlier comparison measured 163 to 159 µs and 204 to 199 µs, respectively. A separate allocator probe counted 121 to 109 calls per text request and 143 to 131 per JSON request across the Rust server process, excluding allocations inside the Wasm GC heap.

Rust passes a compact request descriptor into the guest. Headers stay encoded until JavaScript uses them. At identical engine revisions, the typed descriptor and the JSON descriptor produced similar text and JSON latency. Keeping headers in Rust until the first read added about 23 µs of isolate CPU for that read, so the deployed path transfers them with the descriptor.

Body chunks stay in Rust until the worker reads them. In six alternating runs, a worker that reads an 8 MiB POST as an `ArrayBuffer`, modifies one byte and returns the buffer improved from 59.1 to 46.2 ms. Streaming the same request body straight back took 4.69 to 5.13 ms. Each comparison checked the entire response body. Exact-size owned response buffers can be forwarded while holding a budget for the whole allocation. Slices of unknown backing size still get copied into bounded chunks.

### Outbound I/O, scheduler and cold paths

- Reusing the outbound pool cut median fetch latency from 4.96 ms to 0.97 ms and connections from 220 to one per round on an HTTP/1.1 keep-alive origin on loopback. dd resolves and validates every destination before looking up a pool. Empty request bodies skip the upload producer task.
- Publishing idle state only on change improved throughput from about 9,585 to 11,115 requests per second for four workers and 14,889 to 15,649 for 24 workers in one repeated scheduler comparison. The 24-worker quiet tenant's p99 rose from 7.14 to 7.60 ms while its median fell from 896 to 726 µs. A two-thread scheduler improved one 24-worker tail measurement and regressed the four-worker case, so dd keeps one scheduler thread.
- With prepared host linkage and the scheduler change, the direct service fixture's first response fell from 2.77 to 2.64 ms and its I/O wake fell from 14.30 to 13.65 ms. The compressed I/O image was about 951 KB. An uncompressed image was about 4.4 MB and took 22.2 ms to wake in a separate comparison.
- A 75 ms upstream wait stayed live at the 250 ms hibernation threshold. Over a 750 ms wait, memory hibernation at that threshold freed about 5.4 MiB of process RSS for roughly 477 ms, or 2.6 MiB-seconds. Time from upstream release to response rose from 1.4 ms live to 12.7 ms with a memory image and 13.1 ms with a disk image. This was a single blocked isolate on local I/O.
- In the local bulk-stream fixture, changing acknowledgement chunks from 64 to 256 KiB improved completion from 34.8 to 33.4 ms for 8 MiB, and raised time to first byte from 30.9 to 31.3 ms. Completion also rose from 11.65 to 11.83 ms for 1 MiB. dd keeps 64 KiB.

In a separate startup experiment, the same `bd0c89c` binary with `DD_RUNTIME_PREWARM_WORKERS=hello` reduced the median first HTTP response after deployment from 3.19 to 1.08 ms. Deployment took about 84 ms in both cases. With a 50 ms top-level `await`, the first response fell from 54.57 to 0.86 ms, and deployment plus first response fell from 191 to 134 ms. Each case used eight rotated release runs. Prewarming uses an ordinary isolate admission slot.

A repeated Rust module-loader fixture measured 53.3 to 0.22 µs for the 410-byte benchmark worker and 5.00 ms to 8.58 µs for a generated 47,390-byte module once the immutable transform was cached. This measures the loader and source transform. Each isolate still resolves and evaluates its modules in its own Store.

## Matched V8 experiment

The experimental branch passes request metadata as scalar arguments and keeps the default text or JSON content type lazy until JavaScript asks for the headers. The native inline response path receives those standard headers directly. Custom headers, body limits and streamed-response fallback use the ordinary paths.

Nine rotated rounds on Linux x86-64 with a Ryzen 7 7800X3D compared the release builds against workerd 2026-11-23. Both dd builds use Scriptw `44972966` and wtime `fbf56fc7`. Each route had 350 warmups and 1,800 measured requests per round. The host was busy, with a one-minute load average of 13.05 at the start. Values are medians across rounds in µs per request.

| Runtime | Text p50 / p95 | JSON p50 / p95 | Text server CPU | JSON server CPU |
| --- | ---: | ---: | ---: | ---: |
| dd main (`37c6031`) | 244.7 / 275.6 | 306.4 / 351.6 | 193.4 | 258.8 |
| dd experimental | 230.1 / 262.7 | 290.5 / 337.9 | 178.7 | 244.0 |
| workerd (V8) | 91.4 / 144.7 | 110.5 / 152.3 | 48.3 | 68.0 |

```sh
taskset -c 0,7,8,15 python3 -B benchmarks/worker-http/run.py \
  --dd target/release/dd_server --baseline-dd /path/to/main/dd_server \
  --cli target/release/cli --workerd workerd \
  --rounds 9 --warmup 350 --requests 1800 --thread-cpu --output /tmp/dd-v8.json
```

In dd experimental, the isolate accounts for 105.1 µs of text CPU time and 164.7 µs of JSON CPU time. The HTTP executor accounts for 47.0 and 47.2 µs. The scheduler accounts for 26.5 and 32.1 µs. These are separate medians from Linux thread CPU counters. They omit client and off-CPU time. In an earlier five-round baseline, dd's isolate took 80 µs for text and 110 µs for JSON. The JSON diagnostic routes used 109 µs for parse with a text response, 87 µs for traversal of prebuilt rows with a JSON response, and 83 µs for stringify of the two-field result.

The binary response-clock experiment improved text on one comparison and left JSON p50 flat while increasing its p95. The branch keeps the existing clock format.

### Scheduler experiment

A separate nine-round comparison placed the JavaScript Store and its scheduler on the same Tokio local executor. Compared with this branch, server CPU fell from 152 to 132 µs for text and from 182 to 168 µs for JSON. Text p50 rose from 179 to 187 µs and JSON p50 rose from 212 to 217 µs. P95 also rose on both routes. This branch keeps the separate threads. The local executor probe also needs deadline enforcement outside the thread running the Store before it can serve general worker traffic.

### Request bookkeeping after PR 64

With the same Scriptw `876d8c5b` and wtime `576f13ad` pins as the merged baseline, dd uses one JavaScript request record and registers it for abort only when the handler or response needs an asynchronous continuation. Rust drops the unused reply channel for streamed invocations and reuses the validated public URL path for ordinary DNS hosts.

Nine rotated rounds used the release command above with `55fe6f2` as `--baseline-dd`, workerd 2026-11-23, 350 warmups and 1,800 measured requests per route. Times are medians across rounds in µs per request.

| Runtime | Text p50 / p95 | JSON p50 / p95 | Text server CPU | JSON server CPU |
| --- | ---: | ---: | ---: | ---: |
| dd `55fe6f2` | 141.1 / 175.4 | 164.9 / 195.2 | 124.1 | 143.2 |
| dd with less request bookkeeping | 141.3 / 173.8 | 161.5 / 196.6 | 120.7 | 139.3 |
| workerd | 89.8 / 101.4 | 99.8 / 118.2 | 38.6 | 49.9 |

A separate pilot gave eligible synchronous inline responses a reply slot shared with the scheduler. Eight paired rounds on each of two CPU sets compared both modes of the same binary. With four simultaneous clients hitting four workers, median throughput went from 8.80 to 9.36k requests/sec on two physical cores and from 9.98 to 10.76k on four. The first CPU set also raised single-worker p95 from 183 to 197 µs for text and 203 to 239 µs for JSON. Single-worker results varied on the second CPU set. The pilot was dropped because the latency gain did not reproduce across both CPU sets.

### Scriptw and wtime handoff

A guest-only benchmark repeated the same 128-row parse, sum and stringify kernel in one live process. Each sample ran 5,000 checked iterations and excluded process start, compilation, HTTP and Web API code. It compared dd’s dynamically compiled JavaScript with a directly compiled `NativeHost` module using the same Scriptw and wtime pins. Across two runs, median times ranged from 10.3–10.8 µs on Node 26.13.1 (V8 14.6), 18.7–23.7 µs through dd, and 19.6–20.3 µs in the directly compiled module. Parse alone took 10.0–10.1, 17.0–17.2 and 16.5–17.8 µs respectively. Compiling earlier can remove cold-path work. The direct module still shows a warm parser gap.

- **Scriptw parser.** The current private object builder follows canonical shape transitions, but hashes buffered keys after parsing them. Try matching an expected sequence of plain keys against source code units before materializing strings. Publish values directly into the existing shape on a match. Measure repeated-shape, unique-key, escaped-key and small-object inputs with the same emitted Wasm and pinned backend. Keep the normal parser for mismatch, escaped keys, duplicates, revivers and numeric property ordering. The V8 comparison suggests roughly 7 µs per request of parse headroom on this fixture. [Scriptw parser](https://github.com/mewhhaha/scriptw/blob/44972966edbe12c7fe4c32b9719ee40405c520ba/crates/scriptw-aot-wasm/src/builtins/json/parse_object.rs) · [V8's repeated-shape fast path](https://v8.dev/blog/json-stringify#the-express-lane-on-the-fast-path)
- **Scriptw embedding.** Each host call constructs a guest argument array with boxed entries. In a separate bridge-only check, replacing the 56-byte packet and its ten DataView reads with scalars cut the call from 3.18 to 1.16 µs. A typed entrypoint could skip this boxing across request entry and other frequent host calls. The measured bare-call gain sets the scale. Profile request construction and post-fetch completion separately before changing the public embedding ABI. [Scriptw host call](https://github.com/mewhhaha/scriptw/blob/44972966edbe12c7fe4c32b9719ee40405c520ba/crates/scriptw-engine/src/embedding/operations.rs#L710)
- **wtime backend.** Retest the same emitted Wasm when the parser register-allocation changes from local wtime commit `52f073e` land on dd's integration branch. This run holds wtime fixed and cannot assign the guest-only gap to Scriptw or wtime individually.

## Comparing wtime revisions inside dd

This historical comparison used a [Rust example](https://github.com/mewhhaha/dd/blob/e3f6e0c21e0f67838b77882ce97f8fa2d7caf9cc/crates/runtime/examples/bench_engine_revision.rs) to measure the worker service directly. For this comparison dd was `358beaa` and Scriptw was `d8083e4c`. Each build used the same benchmark source, Rust 1.99.0, release flags and CPU set. Six runs per revision, with order rotated, gave these medians.

| wtime | First JSON request | Warm JSON p50 | Idle RSS per worker | Wake to response |
| --- | ---: | ---: | ---: | ---: |
| v0.1.17 (`8a33097`) | 3.20 ms | 143 µs | 4.84 MiB | 24.0 ms |
| main (`c9eec1e`) | 2.90 ms | 147 µs | 4.84 MiB | 20.9 ms |
| performance branch (`2869b04`) | 2.99 ms | 144 µs | 4.84 MiB | 14.0 ms |

First and warm latency measure `RuntimeService::invoke` after deployment. The idle figure is the server’s RSS increase after invoking 24 predeployed workers, each verified to have one idle, live isolate. The wake measurement releases a blocked HTTP response only after the server reports the worker hibernated. It ends when the worker delivers its response. The compressed image was about 920 KiB on all three revisions.

In a separate six-run comparison, the build with accelerated SHA-256 for module identity and snapshot checksums woke in 14.1 ms against 23.6 ms on v0.1.17. First requests took 3.47 and 2.91 ms respectively, and warm JSON p50 was 146 and 156 µs. dd selected those two hashing changes from the performance branch.

The earlier dd build (`7f95467`, Scriptw `c4617c8e`, wtime `3eab156`) was also measured end to end against the original dd build (`358beaa`, wtime v0.1.17). Alternating the two builds for six runs each on the loaded host gave these medians.

| dd build | First JSON request | Warm JSON p50 | Idle RSS per worker | Wake to response |
| --- | ---: | ---: | ---: | ---: |
| Original | 7.23 ms | 238 µs | 4.84 MiB | 41.6 ms |
| `7f95467` | 8.79 ms | 263 µs | 4.90 MiB | 33.6 ms |

For a register-only Wasm checksum, adding a cancellation check at each native loop header changed the median CPU time for five million iterations from 4.138 to 4.148 ms (+0.25%). A longer, finite checksum took another 80 ms to finish on the old engine after cancellation was requested. The new engine trapped within 1 µs at the timer’s resolution, and the same Store ran its next call. Both builds used the same input and CPU.

Run the example in a checkout of the [Rust version of dd](https://github.com/mewhhaha/dd/tree/e3f6e0c21e0f67838b77882ce97f8fa2d7caf9cc).

```sh
cargo run --locked --release -p runtime --example bench_engine_revision
```

To compare against another revision, check it out separately. In a scratch dd checkout, add a Cargo patch pointing `wtime-aot-host` at the local host crate, then run `cargo tree -i wtime-aot-host` to verify the source for both Scriptw and dd. Run the same example in release mode and record the exact commit.

## Worker scaling and concurrency

### `dd` vs `workerd` (`dist` profile)

The December 7, 2026 multi-worker and concurrency suite ([run_scaling.py](run_scaling.py), raw data in [scaling-vs-workerd-results.json](scaling-vs-workerd-results.json), rendered in [scaling-vs-workerd.svg](scaling-vs-workerd.svg)) compares `dd` (`dist`, default settings) against `workerd 2026-11-27` across 3 rotated rounds (medians, `taskset -c 4-11` on AMD Ryzen 7 7800X3D).

```sh
taskset -c 4-11 python3 -B benchmarks/worker-http/run_scaling.py \
  --dd target/dist/dd_server --workerd workerd --workers 48 --rounds 3 \
  --output /tmp/scaling-vs-workerd.json
```

![dd vs workerd scaling and concurrency](scaling-vs-workerd.svg)

| Workload | `dd` (`dist`) | `workerd 2026-11-27` | Delta |
| --- | ---: | ---: | ---: |
| 48 distinct workers (`c=8`) p50 / p95 / p99 / RPS | **303 µs** / **758 µs** / **1.05 ms** / **20,511 /s** | 329 µs / 800 µs / 12.78 ms / 8,241 /s | **2.49× RPS, -8% p50, -5% p95, -92% p99** |
| `POST /echo` seq p50 / p95 / RPS | **58.1 µs** / **82.3 µs** / **16,181 /s** | 77.6 µs / 121.0 µs / 11,749 /s | **-25% p50, -32% p95, 1.38× RPS** |
| `POST /echo` `c=8` p50 / p95 / p99 / RPS | 428 µs / **805 µs** / **1.01 ms** / 16,993 /s | 420 µs / 832 µs / 1.07 ms / 17,253 /s | **-3% p95, -6% p99**, -2% RPS (Python `http.client` GIL; raw sockets `50.7k–75.5k` vs `33.6k–38.8k /s`, `1.31×–2.25×`) |
| I/O egress (`c=32`, 15 ms origin) p50 / p95 / p99 / RPS | 15.5 ms / **25.1 ms** / **28.0 ms** / **1,813 /s** | 15.4 ms / 38.7 ms / 39.5 ms / 1,731 /s | **1.54× p95 (-35%), -29% p99, +5% RPS**, +1% p50 |
| Service binding seq p50 / p95 / RPS | **78.9 µs** / **124.8 µs** / **11,732 /s** | 88.1 µs / 141.6 µs / 10,246 /s | **-10% p50, -12% p95, +15% RPS** |
| Service binding `c=8` p50 / p99 / RPS | **325 µs** / **1.05 ms** / **20,717 /s** | 341 µs / 1.23 ms / 20,079 /s | **-5% p50, -14% p99, +3% RPS** |
| 48-worker resident PSS (active / 0.5 s idle) / threads | **153 / 110 MiB** / **7 threads** | 162 / 162 MiB / 17 threads | **1.48× lower idle PSS (-32%), -5% active PSS, -10 OS threads** |
| 48-worker idle hibernation (after 5 s idle, RAM / disk) | **79.9 MiB** / **41.4 MiB** | 162 MiB (stays resident) | **2.03×–3.92× lower RAM** (`27–30 ms` wake; **-17.6 MiB** RAM vs `v0.1.16`) |
| All-in-one / runtime-only binary footprint (Linux x86-64) | **60.3 MiB** / **23.6 MiB** | 149.4 MiB | **-60% all-in-one (-24.8 MiB vs `v0.1.16`), -84% runtime-only** |

### `dd` baseline (`8f14807`) vs current

The December 7, 2026 before/after comparison ([scaling-results.json](scaling-results.json), rendered in [scaling.svg](scaling.svg)) compares the current `dist` runtime against baseline `8f14807` across 3 rotated rounds (medians, `taskset -c 4-11` on AMD Ryzen 7 7800X3D).

![dd worker scaling and concurrency](scaling.svg)

| Workload | Baseline (`8f14807`) | Current | Change |
| --- | ---: | ---: | ---: |
| `POST /echo` seq p50 / RPS | 401.5 µs / 2,389 /s | **71.7 µs** / **12,047 /s** | **5.60× faster p50, 5.04× RPS** |
| `POST /echo` `c=8` p50 / p99 / RPS | 997.0 µs / 2.78 ms / 6,902 /s | **572.0 µs** / **1.67 ms** / **12,480 /s** | **1.74× p50, -40% p99, +81% RPS** |
| Service binding seq p50 / RPS | 461.3 µs / 2,080 /s | **95.3 µs** / **9,806 /s** | **4.84× faster p50, 4.71× RPS** |
| Service binding `c=8` p50 / p99 / RPS | 1,422 µs / 7.18 ms / 4,506 /s | **445.3 µs** / **1.64 ms** / **14,612 /s** | **3.19× p50, -77% p99, 3.24× RPS** |
| 48 workers (default) deploy | 867.8 ms | **584.8 ms** | **-33%** |
| 48 workers (default) `c=8` p50 / p99 / RPS | 5,298 µs / 18.50 ms / 1,246 /s | **483.8 µs** / **1.82 ms** / **13,089 /s** | **10.95× p50, -90% p99, 10.51× RPS** (20 threads) |
| 48 workers (default) restore boot | 849.1 ms | **248.5 ms** | **3.42× faster** |
| 48 workers (`cap=8`) deploy / restore | 853.9 ms / 862.8 ms | **571.1 ms** / **254.1 ms** | **-33% deploy, 3.40× faster boot** |
| 48 workers (`cap=8`) p99 / active PSS / idle PSS | 18.23 ms / 99.1 MiB / 90.3 MiB | **13.95 ms** / **88.8 MiB** / **65.2 MiB** | **-23% p99, -10% active RAM, -28% idle RAM** |
| Heavy-init churn (6 workers, `cap=2`) p50 / RPS | 3.52 ms / 876 /s | **2.36 ms** / **1,469 /s** | **1.49× p50, +68% RPS** |
| I/O egress (`c=32`, 1 isolate, 15 ms origin) p50 / p99 / RPS | 127.0 ms / 153.9 ms / 242 /s | **15.7 ms** / **28.7 ms** / **1,764 /s** | **8.09× p50, -81% p99, 7.28× RPS** |
| I/O egress (`c=32`, default, 15 ms origin) p50 / p99 / RPS | 16.2 ms / 51.1 ms / 1,552 /s | **15.9 ms** / **28.3 ms** / **1,720 /s** | **-2% p50, -45% p99, +11% RPS** |

Key architectural changes driving these numbers:
- **Compact release binaries (`60.3 MiB` all-in-one, `23.6 MiB` runtime-only)**: `[profile.dist]` combines `lto = "fat"`, `panic = "abort"`, and per-crate `opt-level = "z"` for 41 cold compiler/storage/ICU/TLS/CLI/telemetry crates while keeping hot serving crates at `opt-level = 3`. `scriptw` `c58fba550` (ABI 128 runtime-image slimming + unified ICU 2.3 + opt-in `zstd -19` runtime images) and `wtime` `dd42e745` (`STORE_ABI_VERSION = 5`, 8 GiB shift-by-1 GC pointer cage with `3.0 GiB` OLD_A / `3.0 GiB` OLD_B / `2.0 GiB` nursery, paired with a 16 MiB chunked direct-bytes bridge in `dd_v8`) compress `scriptw-runtime.so`, `scriptw-runtime-package.bin`, and `bootstrap.wtmn`, streaming them into a SHA-256-verified cache and mapping them read-only so clean file-backed pages stay `madvise(MADV_DONTNEED)`-reclaimable (-24.8 MiB vs `v0.1.16`, -60% smaller than `workerd`).
- **Two-zone leaf-object CoW snapshots (`wtime`) & trailing-edge deploy reclaim**: `wtime` segregates relocation-free leaf GC objects into a dense zero-hole prefix at the start of `StoreSnapshot::heap_bytes` and restores that prefix via Linux sealed-`memfd` `MAP_PRIVATE | MAP_FIXED`, achieving 93–95% page sharing across 48 warm workers while post-deploy trailing-edge reclaim drops `dd_server` clean `.text`/`.rodata` and `scriptw-runtime-package.bin` plus trimmed compiler arenas.
- **Demand-driven multiplexed executor pool, multi-host local HTTP lanes & deduplicated heartbeat probes**: `IsolateExecutorPool` packs distinct quiet JS workers (up to 64 per slot, keeping synchronous pure-Wasm workers isolated) onto active executor threads while fanning same-worker scale-out and CPU-busy workloads (`>= 50%` over 8 ms or `>= 2` concurrent requests) 1:1 across cores, and `dd_server` caps default Tokio async workers at `available_parallelism().div_ceil(2).clamp(2, 4)` (cutting 48-worker resident footprint from `233 MiB / 20 threads` to `109.8 MiB / 7 threads` — `1.48×` less RAM and `10` fewer OS threads than `workerd`). Multi-host keep-alive connections stay on executor lanes via `SharedExecutorLane`, backed by an `O(1)` `HashMap` idle-isolate map, a thread-local `THREAD_ROUTE_CACHE` (256 entries), and per-executor deduplicated `ExecutorProbe` tasks whose progress heartbeat skips redundant cross-thread wakeups while actively serving. Local HTTP lanes track a 12-request `>= 75%` duty-cycle window (`>= 4` connection switches) with a 35 ms scale-up cooldown (burst doubling reserved for deep backlogs), callee-first yielding before newly scaled service-binding callers advertise HTTP lanes, busy-aware idle GC (50 ms deferral), and deferred idle page/allocator reclaim (120 ms).
- **Single-slot `UrlState`/`UspState`, inline small `POST` bodies, direct `Request.json()/text()` & lock-free `DirectPool` fast paths**: `URL` and `URLSearchParams` store internal fields on monomorphic null-prototype `UrlState`/`UspState` records behind a single Symbol slot (replacing 11 computed Symbol writes, caching sliced query strings in the 4-slot `fastUrlKeys` cache, and scanning `searchParams.get()/has()` with `charCodeAt`), cutting `make_tenant_worker` sequential latency by 18% and `48w c=8` server CPU by 33%. Buffered `POST`/`PUT`/`PATCH`/`DELETE`/`OPTIONS` bodies (`<= 64 KiB`) bypass Hyper/coordinator queuing via `fast_http1` + `DirectPool`, enter JS through the scalar packed entrypoint, inline non-BOM UTF-8 bodies (`<= 16 KiB`) directly across a 0-arg `FastSyncOp::Text0` slot without `HttpPreparedBodies` handle churn, consume clean inline UTF-8 strings directly in `Request.prototype.json()/text()` without allocating `InnerBody`, execute synchronous `.text()`/`.json()` reads directly off lazy `ResponseState`, and extend `worker_projection` to zero-request-use `fetch()`/`fetch(_req, env)` handlers.
- **Zero-allocation local deferred service bindings & single-entry async settlement**: `IsolateExecutorPool` tracks reverse JS service-binding peer edges across per-worker `WorkerManager` tasks so caller#k and callee#k co-locate onto the same executor slot regardless of cold-start order, and scaling callers notify warm JS callees via `PairCoLocatedCallee` to pair 1:1 across cores under concurrency. Co-located bodyless service-binding calls start via a borrowed `FastSyncOp::Str3U32x2` op (`op_service_binding_fetch_local_start`) directly into a reusable per-isolate `DeferredLocalServiceFetches` queue (zero `Box::pin(Future)`, zero `FuturesUnordered`, zero `pending_meta` map churn), execute parked sibling callees top-level on the executor thread's cached fiber, and settle 200 OK inline replies via a 1-byte-tagged thread-local scratch string directly into Promise #1 (`registerMapped` / `startMapped`) before `try_pump_microtasks_local` drains JS continuations.
- **Fused outbound `fetch` & concurrent I/O**: simple outbound `GET` fetches fuse `prepare + send` into one `op_http_fetch` host call, drain small bodies in one `op_http_response_take_text` / `op_http_response_take_bytes` op without constructing a `ReadableStream`, share a `SharedEgressPool` (HTTP/1.1 & HTTP/2 connection reuse across isolates), and allow 16 concurrent in-flight requests per isolate.
- **Lazy Web APIs, debounced allocator trim & idle-worker hibernation**: heavy Web APIs (`streams`, `blob`, `form_data`, `crypto`, `structured_clone`) load lazily outside the bootstrap heap snapshot, debounced `malloc_trim(0)` reclaims retained allocator arenas when traffic or isolates go idle, and idle isolates automatically hibernate into compressed `DDHB0001` images after 5 s (`--runtime-idle-hibernate-after-ms` / `DD_RUNTIME_IDLE_HIBERNATE_AFTER_MS`), shrinking 48 parked workers to 79.9 MiB in RAM (41.4 MiB on disk) while preserving JS heap state across ~27–30 ms wakes.
- **Auto-precompiled JS, memory density & deploy throughput**: plain JS workers auto-precompile into a shared lock-free `CompiledPrecompiledWorker` cache, initial GC heap starts at `1 MiB`, empty binding configs & redundant packed-text setup are skipped on cold start, heavy-init workers (`>= 15 ms` init) reuse bounded warm heap snapshots across evictions (`MAX_WARM_WORKER_SNAPSHOTS = 4`), `DeploymentValidator` runs on pooled threads (auto-exiting after 200 ms idle), persisted workers restore in parallel, and host `.text` page reclamation is debounced.
