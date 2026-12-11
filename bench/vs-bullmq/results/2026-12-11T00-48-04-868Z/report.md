# bunqueue vs BullMQ + Redis

Run 2026-12-11T00:48:04.869Z: AMD Ryzen 9 9950X 16-Core Processor (22 logical CPUs), Debian GNU/Linux 13 (trixie), Linux 6.12.121+deb13-cloud-amd64, governor unknown; Bun 1.4.5, Node.js v24.24.0, Docker version 26.1.5+dfsg1, build a72d7cd, redis:8.10.2; bunqueue 2.9.27, BullMQ 6.7.12, ioredis 6.1.1. Broker on CPUs 2,3,4,5, clients on 6-21. Each cell: median of 5 measured runs after one warm-up, with the min–max range.

## In memory

| Scenario | bunqueue | bunqueue, long polling | BullMQ on Node.js | BullMQ on Bun | bunqueue vs best BullMQ |
| --- | --- | --- | --- | --- | --- |
| Add, one at a time (jobs/s) | 13,023 <small>(12,812–13,108)</small> | – | 8,459 <small>(8,344–8,495)</small> | 9,949 <small>(9,892–10,002)</small> | **1.31x** |
| Add, 64 in flight (jobs/s) | 291,331 <small>(282,300–319,285)</small> | – | 87,719 <small>(87,265–88,418)</small> | 86,840 <small>(86,518–87,270)</small> | **3.32x** |
| addBulk, 100 per call (jobs/s) | 308,864 <small>(291,126–318,502)</small> | – | 60,100 <small>(59,995–60,499)</small> | 63,309 <small>(63,115–63,523)</small> | **4.88x** |
| Drain, 1 worker process x 50 (jobs/s) | 76,458 <small>(76,304–82,754)</small> | 76,370 <small>(76,300–82,844)</small> | 43,419 <small>(43,385–43,461)</small> | 41,403 <small>(41,298–41,476)</small> | **1.76x** |
| Drain, 4 worker processes x 50 (jobs/s) | 68,726 <small>(68,616–71,078)</small> | 68,726 <small>(68,656–71,120)</small> | 46,347 <small>(45,416–46,388)</small> | 46,307 <small>(44,292–46,369)</small> | **1.48x** |
| Drain, 8 worker processes x 50 (jobs/s) | 64,195 <small>(62,161–66,314)</small> | 64,294 <small>(64,211–66,344)</small> | 44,306 <small>(43,357–46,403)</small> | 42,370 <small>(41,502–45,305)</small> | **1.45x** |
| Pickup latency p50 at 1,000 jobs/s (ms) | 25.6 <small>(25.6–25.6)</small> | 0.69 <small>(0.69–0.70)</small> | 0.94 <small>(0.92–0.95)</small> | 0.87 <small>(0.87–0.88)</small> | **1.26x** |
| Pickup latency p99 at 1,000 jobs/s (ms) | 50.3 <small>(50.3–50.3)</small> | 1.24 <small>(1.24–1.25)</small> | 1.63 <small>(1.60–1.65)</small> | 1.44 <small>(1.42–1.44)</small> | **1.16x** |
| Pickup latency p50 at 5,000 jobs/s (ms) | 19.8 <small>(19.4–20.0)</small> | 0.84 <small>(0.84–0.84)</small> | 1.35 <small>(1.33–1.35)</small> | 1.10 <small>(1.10–1.10)</small> | **1.30x** |
| Pickup latency p99 at 5,000 jobs/s (ms) | 47.4 <small>(47.1–47.7)</small> | 2.68 <small>(2.58–2.72)</small> | 1.99 <small>(1.98–2.01)</small> | 1.73 <small>(1.69–1.75)</small> | **0.64x** |
| Pickup latency p50 at 10,000 jobs/s (ms) | 19.1 <small>(17.5–19.2)</small> | 0.93 <small>(0.93–0.93)</small> | 2.00 <small>(1.98–2.01)</small> | 1.47 <small>(1.47–1.47)</small> | **1.58x** |
| Pickup latency p99 at 10,000 jobs/s (ms) | 47.9 <small>(47.6–48.0)</small> | 4.19 <small>(4.06–4.59)</small> | 5.06 <small>(4.41–5.49)</small> | 4.95 <small>(4.92–5.34)</small> | **1.18x** |
| Delayed job lateness p50 (ms) | 4.09 <small>(3.60–4.20)</small> | 2.88 <small>(2.70–2.97)</small> | 41.1 <small>(40.3–41.4)</small> | 41.0 <small>(40.5–41.2)</small> | **14.23x** |
| Delayed job lateness p99 (ms) | 48.0 <small>(47.3–48.3)</small> | 9.66 <small>(9.47–10.2)</small> | 84.7 <small>(84.5–84.9)</small> | 84.4 <small>(84.2–85.5)</small> | **8.74x** |
| Retries (3 attempts per job) (jobs/s) | 15,280 <small>(15,250–15,287)</small> | 15,259 <small>(15,227–15,290)</small> | 2,626 <small>(2,557–2,664)</small> | 3,628 <small>(3,628–3,630)</small> | **4.21x** |

Broker resident memory with a 1,000,000-job backlog: bunqueue 1106 MiB (idle 46 MiB), Redis 580 MiB (idle 29 MiB).

## Durable (bunqueue SQLite WAL vs Redis AOF everysec)

| Scenario | bunqueue | bunqueue, long polling | BullMQ on Node.js | BullMQ on Bun | bunqueue vs best BullMQ |
| --- | --- | --- | --- | --- | --- |
| Add, one at a time (jobs/s) | 10,493 <small>(10,401–10,660)</small> | – | 7,998 <small>(7,934–8,033)</small> | 9,166 <small>(9,009–9,278)</small> | **1.14x** |
| Add, 64 in flight (jobs/s) | 104,740 <small>(97,819–106,829)</small> | – | 71,178 <small>(70,588–71,373)</small> | 69,657 <small>(69,424–69,933)</small> | **1.47x** |
| addBulk, 100 per call (jobs/s) | 101,142 <small>(100,235–105,717)</small> | – | 51,802 <small>(51,254–52,182)</small> | 52,935 <small>(52,648–53,440)</small> | **1.91x** |
| Drain, 1 worker process x 50 (jobs/s) | 10,185 <small>(9,504–10,295)</small> | 10,081 <small>(9,244–10,084)</small> | 36,975 <small>(35,665–36,996)</small> | 34,293 <small>(34,279–34,359)</small> | **0.28x** |
| Drain, 4 worker processes x 50 (jobs/s) | 9,162 <small>(8,839–9,290)</small> | 8,957 <small>(8,611–9,203)</small> | 39,132 <small>(39,096–39,137)</small> | 36,912 <small>(36,879–37,609)</small> | **0.23x** |
| Drain, 8 worker processes x 50 (jobs/s) | 8,878 <small>(8,800–8,955)</small> | 8,916 <small>(8,878–9,035)</small> | 37,633 <small>(36,912–38,377)</small> | 36,219 <small>(35,027–36,927)</small> | **0.24x** |
| Pickup latency p50 at 1,000 jobs/s (ms) | 19.7 <small>(19.1–22.2)</small> | 0.80 <small>(0.79–0.80)</small> | 0.96 <small>(0.94–0.97)</small> | 0.89 <small>(0.88–0.89)</small> | **1.11x** |
| Pickup latency p99 at 1,000 jobs/s (ms) | 49.0 <small>(48.9–49.4)</small> | 17.8 <small>(16.1–18.2)</small> | 1.67 <small>(1.66–1.68)</small> | 1.47 <small>(1.46–1.48)</small> | **0.08x** |
| Pickup latency p50 at 5,000 jobs/s (ms) | 15.5 <small>(14.6–19.2)</small> | 6.69 <small>(6.46–11.7)</small> | 1.40 <small>(1.39–1.41)</small> | 1.15 <small>(1.14–1.15)</small> | **0.17x** |
| Pickup latency p99 at 5,000 jobs/s (ms) | 53.2 <small>(49.7–63.5)</small> | 22.4 <small>(21.5–37.1)</small> | 2.58 <small>(2.24–2.85)</small> | 2.68 <small>(2.37–2.75)</small> | **0.12x** |
| Pickup latency p50 at 10,000 jobs/s (ms) | 1,005 <small>(942–1,133)</small> | 1,108 <small>(1,016–1,246)</small> | 2.21 <small>(2.17–2.23)</small> | 1.58 <small>(1.57–1.59)</small> | **0.00x** |
| Pickup latency p99 at 10,000 jobs/s (ms) | 2,685 <small>(2,613–2,942)</small> | 2,879 <small>(2,817–3,046)</small> | 12.5 <small>(12.0–13.6)</small> | 12.8 <small>(11.4–13.6)</small> | **0.00x** |
| Delayed job lateness p50 (ms) | 7.91 <small>(7.47–8.07)</small> | 7.35 <small>(7.30–7.67)</small> | 38.9 <small>(38.7–40.2)</small> | 39.1 <small>(38.6–40.4)</small> | **5.29x** |
| Delayed job lateness p99 (ms) | 40.5 <small>(35.9–46.5)</small> | 30.3 <small>(27.3–38.8)</small> | 83.4 <small>(82.7–87.4)</small> | 84.9 <small>(83.1–86.3)</small> | **2.75x** |
| Retries (3 attempts per job) (jobs/s) | 2,295 <small>(2,269–2,295)</small> | 2,295 <small>(2,269–2,322)</small> | 2,594 <small>(2,593–2,661)</small> | 3,326 <small>(3,323–3,328)</small> | **0.69x** |

Broker resident memory with a 1,000,000-job backlog: bunqueue 1204 MiB (idle 49 MiB), Redis 596 MiB (idle 29 MiB).

Ratios compare the better bunqueue configuration with the better BullMQ runtime; above 1x bunqueue is ahead (higher throughput or lower latency). For latency rows the ratio is BullMQ latency / bunqueue latency.
