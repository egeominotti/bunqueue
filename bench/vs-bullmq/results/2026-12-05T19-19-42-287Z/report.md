# bunqueue vs BullMQ + Redis

Run 2026-12-05T19:19:42.288Z: AMD Ryzen 9 9950X 16-Core Processor (22 logical CPUs), Ubuntu 24.04.5 LTS, Linux 6.8.0-155-generic, governor unknown; Bun 1.4.5, Node.js v24.23.0, Docker version 29.1.3, build 29.1.3-0ubuntu3~24.04.2, redis:8.10.2; bunqueue 2.9.26, BullMQ 6.7.12, ioredis 6.1.1. Broker on CPUs 2,3,4,5, clients on 6-21. Each cell: median of 5 measured runs after one warm-up, with the min–max range.

## In memory

| Scenario | bunqueue | bunqueue, long polling | BullMQ on Node.js | BullMQ on Bun | bunqueue vs best BullMQ |
| --- | --- | --- | --- | --- | --- |
| Add, one at a time (jobs/s) | 35,992 <small>(35,058–36,625)</small> | – | 26,299 <small>(25,619–26,721)</small> | 29,532 <small>(29,292–29,678)</small> | **1.22x** |
| Add, 64 in flight (jobs/s) | 265,062 <small>(250,489–279,085)</small> | – | 91,211 <small>(90,879–91,596)</small> | 92,213 <small>(91,568–92,430)</small> | **2.87x** |
| addBulk, 100 per call (jobs/s) | 250,857 <small>(225,164–259,545)</small> | – | 59,857 <small>(59,453–60,275)</small> | 64,887 <small>(64,677–65,131)</small> | **3.87x** |
| Drain, 1 worker process x 50 (jobs/s) | 76,245 <small>(66,387–76,311)</small> | 76,440 <small>(76,326–82,960)</small> | 45,392 <small>(45,358–45,435)</small> | 43,213 <small>(43,163–43,240)</small> | **1.68x** |
| Drain, 4 worker processes x 50 (jobs/s) | 82,910 <small>(79,701–82,991)</small> | 76,653 <small>(76,512–82,901)</small> | 47,469 <small>(47,394–47,506)</small> | 48,585 <small>(47,410–48,633)</small> | **1.71x** |
| Drain, 8 worker processes x 50 (jobs/s) | 82,906 <small>(79,700–82,941)</small> | 82,900 <small>(79,724–86,466)</small> | 46,356 <small>(46,336–46,405)</small> | 46,351 <small>(46,303–46,372)</small> | **1.79x** |
| Pickup latency p50 at 1,000 jobs/s (ms) | 25.6 <small>(25.6–25.7)</small> | 0.66 <small>(0.65–0.69)</small> | 0.82 <small>(0.79–0.85)</small> | 0.73 <small>(0.70–0.81)</small> | **1.11x** |
| Pickup latency p99 at 1,000 jobs/s (ms) | 50.2 <small>(50.2–50.3)</small> | 1.21 <small>(1.20–1.22)</small> | 1.43 <small>(1.40–1.44)</small> | 1.30 <small>(1.27–1.32)</small> | **1.07x** |
| Pickup latency p50 at 5,000 jobs/s (ms) | 20.4 <small>(19.5–20.9)</small> | 0.78 <small>(0.77–0.79)</small> | 1.03 <small>(1.03–1.05)</small> | 0.90 <small>(0.89–0.91)</small> | **1.16x** |
| Pickup latency p99 at 5,000 jobs/s (ms) | 48.3 <small>(48.1–49.0)</small> | 2.82 <small>(2.63–3.12)</small> | 1.59 <small>(1.57–1.63)</small> | 1.39 <small>(1.38–1.41)</small> | **0.49x** |
| Pickup latency p50 at 10,000 jobs/s (ms) | 19.6 <small>(18.8–20.3)</small> | 0.87 <small>(0.86–0.87)</small> | 1.32 <small>(1.31–1.33)</small> | 1.07 <small>(1.07–1.08)</small> | **1.24x** |
| Pickup latency p99 at 10,000 jobs/s (ms) | 48.9 <small>(48.6–49.7)</small> | 5.43 <small>(5.16–6.58)</small> | 1.98 <small>(1.98–1.99)</small> | 1.65 <small>(1.63–1.68)</small> | **0.30x** |
| Delayed job lateness p50 (ms) | 4.78 <small>(4.49–4.84)</small> | 3.56 <small>(3.40–3.69)</small> | 42.5 <small>(42.4–42.7)</small> | 42.7 <small>(42.4–42.8)</small> | **11.95x** |
| Delayed job lateness p99 (ms) | 47.0 <small>(46.7–47.5)</small> | 13.1 <small>(12.6–13.3)</small> | 85.8 <small>(85.4–86.4)</small> | 85.8 <small>(85.5–86.2)</small> | **6.53x** |
| Retries (3 attempts per job) (jobs/s) | 13,279 <small>(13,232–14,183)</small> | 14,182 <small>(13,261–14,185)</small> | 5,845 <small>(5,831–5,877)</small> | 7,115 <small>(6,868–7,117)</small> | **1.99x** |

Broker resident memory with a 1,000,000-job backlog: bunqueue 2392 MiB (idle 57 MiB), Redis 578 MiB (idle 24 MiB).

## Durable (bunqueue SQLite WAL vs Redis AOF everysec)

| Scenario | bunqueue | bunqueue, long polling | BullMQ on Node.js | BullMQ on Bun | bunqueue vs best BullMQ |
| --- | --- | --- | --- | --- | --- |
| Add, one at a time (jobs/s) | 10,546 <small>(10,402–10,882)</small> | – | 23,970 <small>(23,916–24,410)</small> | 26,995 <small>(25,884–27,034)</small> | **0.39x** |
| Add, 64 in flight (jobs/s) | 30,840 <small>(20,846–38,580)</small> | – | 67,848 <small>(64,962–69,117)</small> | 69,422 <small>(67,923–74,088)</small> | **0.44x** |
| addBulk, 100 per call (jobs/s) | 44,711 <small>(40,734–46,102)</small> | – | 52,412 <small>(50,142–52,800)</small> | 57,176 <small>(56,585–57,615)</small> | **0.78x** |
| Drain, 1 worker process x 50 (jobs/s) | 3,009 <small>(2,562–3,902)</small> | 3,518 <small>(2,672–4,946)</small> | 36,975 <small>(36,949–37,017)</small> | 35,544 <small>(35,513–36,849)</small> | **0.10x** |
| Drain, 4 worker processes x 50 (jobs/s) | 3,339 <small>(2,414–3,404)</small> | 3,282 <small>(2,643–3,410)</small> | 38,350 <small>(36,290–38,370)</small> | 37,592 <small>(36,257–37,630)</small> | **0.09x** |
| Drain, 8 worker processes x 50 (jobs/s) | 2,874 <small>(2,557–3,325)</small> | 2,995 <small>(2,517–3,252)</small> | 37,614 <small>(36,946–37,645)</small> | 37,636 <small>(36,914–38,262)</small> | **0.08x** |
| Pickup latency p50 at 1,000 jobs/s (ms) | 20.6 <small>(19.3–20.7)</small> | 1.11 <small>(1.06–1.13)</small> | 0.85 <small>(0.73–0.89)</small> | 0.73 <small>(0.71–0.76)</small> | **0.66x** |
| Pickup latency p99 at 1,000 jobs/s (ms) | 49.0 <small>(48.8–49.8)</small> | 9.73 <small>(8.57–11.2)</small> | 1.45 <small>(1.33–1.54)</small> | 1.29 <small>(1.27–1.32)</small> | **0.13x** |
| Pickup latency p50 at 5,000 jobs/s (ms) | 7,851 <small>(1,008–8,978)</small> | 8,364 <small>(1,005–10,298)</small> | 1.08 <small>(1.07–1.09)</small> | 0.92 <small>(0.91–0.93)</small> | **0.00x** |
| Pickup latency p99 at 5,000 jobs/s (ms) | 14,819 <small>(7,220–16,706)</small> | 15,098 <small>(2,552–16,080)</small> | 1.76 <small>(1.68–1.81)</small> | 1.74 <small>(1.61–1.76)</small> | **0.00x** |
| Pickup latency p50 at 10,000 jobs/s (ms) | 21,646 <small>(18,705–26,199)</small> | 25,274 <small>(22,204–39,017)</small> | 1.42 <small>(1.40–1.42)</small> | 1.18 <small>(1.17–1.18)</small> | **0.00x** |
| Pickup latency p99 at 10,000 jobs/s (ms) | 41,280 <small>(33,001–50,567)</small> | 46,024 <small>(35,272–70,089)</small> | 9.97 <small>(9.31–10.8)</small> | 8.91 <small>(8.71–10.1)</small> | **0.00x** |
| Delayed job lateness p50 (ms) | 614 <small>(570–3,253)</small> | 628 <small>(591–673)</small> | 41.4 <small>(40.9–41.6)</small> | 41.2 <small>(40.9–41.7)</small> | **0.07x** |
| Delayed job lateness p99 (ms) | 1,083 <small>(1,055–5,741)</small> | 1,129 <small>(1,082–1,164)</small> | 86.0 <small>(83.4–86.2)</small> | 84.1 <small>(83.4–86.1)</small> | **0.08x** |
| Retries (3 attempts per job) (jobs/s) | 619 <small>(558–772)</small> | 615 <small>(574–994)</small> | 5,250 <small>(5,242–5,256)</small> | 6,235 <small>(6,049–6,431)</small> | **0.10x** |

Broker resident memory with a 1,000,000-job backlog: bunqueue 2473 MiB (idle 60 MiB), Redis 586 MiB (idle 24 MiB).

Ratios compare the better bunqueue configuration with the better BullMQ runtime; above 1x bunqueue is ahead (higher throughput or lower latency). For latency rows the ratio is BullMQ latency / bunqueue latency.
