# bunqueue vs BullMQ + Redis

Run 2026-12-10T13:03:33.514Z: AMD Ryzen 9 9950X 16-Core Processor (22 logical CPUs), Ubuntu 24.04.5 LTS, Linux 6.8.0-147-generic, governor unknown; Bun 1.4.5, Node.js v24.23.0, Docker version 29.1.3, build 29.1.3-0ubuntu3~24.04.2, redis:8.10.2; bunqueue 2.9.27, BullMQ 6.7.12, ioredis 6.1.1. Broker on CPUs 2,3,4,5, clients on 6-21. Each cell: median of 5 measured runs after one warm-up, with the min–max range.

## In memory

| Scenario | bunqueue | bunqueue, long polling | BullMQ on Node.js | BullMQ on Bun | bunqueue vs best BullMQ |
| --- | --- | --- | --- | --- | --- |
| Add, one at a time (jobs/s) | 37,891 <small>(36,457–38,159)</small> | – | 25,985 <small>(24,315–26,703)</small> | 29,466 <small>(28,115–29,741)</small> | **1.29x** |
| Add, 64 in flight (jobs/s) | 318,322 <small>(302,420–331,377)</small> | – | 90,402 <small>(90,113–90,616)</small> | 91,502 <small>(89,581–91,663)</small> | **3.48x** |
| addBulk, 100 per call (jobs/s) | 302,888 <small>(301,169–313,370)</small> | – | 59,802 <small>(59,686–60,380)</small> | 65,963 <small>(65,682–66,587)</small> | **4.59x** |
| Drain, 1 worker process x 50 (jobs/s) | 76,376 <small>(71,066–76,599)</small> | 76,405 <small>(71,100–76,481)</small> | 45,351 <small>(45,302–45,395)</small> | 43,276 <small>(43,041–43,313)</small> | **1.68x** |
| Drain, 4 worker processes x 50 (jobs/s) | 86,428 <small>(82,933–86,653)</small> | 86,583 <small>(82,989–86,647)</small> | 47,464 <small>(47,434–47,511)</small> | 47,427 <small>(47,413–47,452)</small> | **1.82x** |
| Drain, 8 worker processes x 50 (jobs/s) | 82,964 <small>(82,767–86,622)</small> | 82,927 <small>(82,852–86,499)</small> | 46,451 <small>(46,363–47,457)</small> | 47,395 <small>(46,322–47,465)</small> | **1.75x** |
| Pickup latency p50 at 1,000 jobs/s (ms) | 25.6 <small>(25.6–25.7)</small> | 0.69 <small>(0.66–0.70)</small> | 0.83 <small>(0.80–0.86)</small> | 0.74 <small>(0.70–0.78)</small> | **1.07x** |
| Pickup latency p99 at 1,000 jobs/s (ms) | 50.2 <small>(50.2–50.3)</small> | 1.23 <small>(1.20–1.23)</small> | 1.40 <small>(1.40–1.47)</small> | 1.28 <small>(1.25–1.32)</small> | **1.05x** |
| Pickup latency p50 at 5,000 jobs/s (ms) | 20.5 <small>(20.2–20.6)</small> | 0.77 <small>(0.76–0.78)</small> | 1.04 <small>(1.01–1.05)</small> | 0.90 <small>(0.89–0.90)</small> | **1.17x** |
| Pickup latency p99 at 5,000 jobs/s (ms) | 48.3 <small>(48.3–48.7)</small> | 2.34 <small>(2.28–2.47)</small> | 1.59 <small>(1.56–1.64)</small> | 1.38 <small>(1.38–1.40)</small> | **0.59x** |
| Pickup latency p50 at 10,000 jobs/s (ms) | 19.5 <small>(19.0–20.0)</small> | 0.85 <small>(0.85–0.86)</small> | 1.32 <small>(1.31–1.33)</small> | 1.09 <small>(1.09–1.10)</small> | **1.28x** |
| Pickup latency p99 at 10,000 jobs/s (ms) | 48.9 <small>(48.4–49.3)</small> | 3.69 <small>(3.63–3.83)</small> | 1.99 <small>(1.97–2.01)</small> | 1.69 <small>(1.67–1.76)</small> | **0.46x** |
| Delayed job lateness p50 (ms) | 4.30 <small>(4.02–4.45)</small> | 3.25 <small>(3.19–3.53)</small> | 42.4 <small>(42.3–42.4)</small> | 42.6 <small>(42.4–42.8)</small> | **13.04x** |
| Delayed job lateness p99 (ms) | 46.8 <small>(46.5–47.9)</small> | 10.2 <small>(10.1–11.5)</small> | 85.7 <small>(85.5–85.8)</small> | 85.6 <small>(85.5–85.8)</small> | **8.37x** |
| Retries (3 attempts per job) (jobs/s) | 15,279 <small>(14,176–15,282)</small> | 14,231 <small>(14,217–15,280)</small> | 5,690 <small>(5,619–5,805)</small> | 7,117 <small>(7,113–7,128)</small> | **2.15x** |

Broker resident memory with a 1,000,000-job backlog: bunqueue 1180 MiB (idle 53 MiB), Redis 594 MiB (idle 24 MiB).

## Durable (bunqueue SQLite WAL vs Redis AOF everysec)

| Scenario | bunqueue | bunqueue, long polling | BullMQ on Node.js | BullMQ on Bun | bunqueue vs best BullMQ |
| --- | --- | --- | --- | --- | --- |
| Add, one at a time (jobs/s) | 14,857 <small>(14,150–15,250)</small> | – | 24,981 <small>(24,191–25,409)</small> | 27,823 <small>(27,541–28,050)</small> | **0.53x** |
| Add, 64 in flight (jobs/s) | 54,622 <small>(49,084–56,858)</small> | – | 74,982 <small>(71,207–75,732)</small> | 70,262 <small>(69,159–70,666)</small> | **0.73x** |
| addBulk, 100 per call (jobs/s) | 60,506 <small>(54,799–65,838)</small> | – | 49,358 <small>(49,003–50,371)</small> | 52,334 <small>(52,039–55,270)</small> | **1.16x** |
| Drain, 1 worker process x 50 (jobs/s) | 7,510 <small>(6,571–8,119)</small> | 7,979 <small>(6,322–8,391)</small> | 37,007 <small>(36,979–37,015)</small> | 35,552 <small>(34,284–35,602)</small> | **0.22x** |
| Drain, 4 worker processes x 50 (jobs/s) | 7,654 <small>(7,512–7,685)</small> | 7,569 <small>(7,483–7,627)</small> | 37,655 <small>(36,904–39,139)</small> | 39,093 <small>(38,345–39,120)</small> | **0.20x** |
| Drain, 8 worker processes x 50 (jobs/s) | 7,456 <small>(7,399–7,484)</small> | 7,456 <small>(7,428–7,538)</small> | 38,367 <small>(36,938–39,105)</small> | 37,606 <small>(36,256–38,361)</small> | **0.19x** |
| Pickup latency p50 at 1,000 jobs/s (ms) | 23.7 <small>(23.1–24.3)</small> | 0.87 <small>(0.87–0.89)</small> | 0.84 <small>(0.79–0.89)</small> | 0.72 <small>(0.70–0.75)</small> | **0.83x** |
| Pickup latency p99 at 1,000 jobs/s (ms) | 55.7 <small>(51.9–56.8)</small> | 19.1 <small>(18.2–19.3)</small> | 1.45 <small>(1.39–1.51)</small> | 1.28 <small>(1.26–1.30)</small> | **0.07x** |
| Pickup latency p50 at 5,000 jobs/s (ms) | 15.4 <small>(15.3–16.2)</small> | 11.9 <small>(11.6–12.5)</small> | 1.08 <small>(1.07–1.08)</small> | 0.93 <small>(0.92–0.93)</small> | **0.08x** |
| Pickup latency p99 at 5,000 jobs/s (ms) | 46.1 <small>(45.3–46.8)</small> | 35.4 <small>(33.0–36.4)</small> | 1.73 <small>(1.69–1.78)</small> | 1.75 <small>(1.54–1.83)</small> | **0.05x** |
| Pickup latency p50 at 10,000 jobs/s (ms) | 3,640 <small>(3,505–6,342)</small> | 3,664 <small>(3,495–3,758)</small> | 1.40 <small>(1.39–1.41)</small> | 1.13 <small>(1.12–1.14)</small> | **0.00x** |
| Pickup latency p99 at 10,000 jobs/s (ms) | 6,776 <small>(6,628–9,021)</small> | 6,725 <small>(6,542–7,074)</small> | 8.35 <small>(6.65–10.1)</small> | 8.87 <small>(7.72–9.26)</small> | **0.00x** |
| Delayed job lateness p50 (ms) | 11.9 <small>(11.8–12.4)</small> | 11.5 <small>(11.4–12.3)</small> | 41.7 <small>(41.4–42.1)</small> | 41.5 <small>(41.4–41.7)</small> | **3.59x** |
| Delayed job lateness p99 (ms) | 46.1 <small>(32.6–47.5)</small> | 27.0 <small>(26.7–28.9)</small> | 85.8 <small>(85.2–86.8)</small> | 84.2 <small>(83.8–87.1)</small> | **3.12x** |
| Retries (3 attempts per job) (jobs/s) | 1,514 <small>(1,491–1,525)</small> | 1,502 <small>(1,502–1,514)</small> | 5,678 <small>(5,531–5,713)</small> | 6,432 <small>(6,427–6,650)</small> | **0.24x** |

Broker resident memory with a 1,000,000-job backlog: bunqueue 1319 MiB (idle 56 MiB), Redis 607 MiB (idle 24 MiB).

Ratios compare the better bunqueue configuration with the better BullMQ runtime; above 1x bunqueue is ahead (higher throughput or lower latency). For latency rows the ratio is BullMQ latency / bunqueue latency.
