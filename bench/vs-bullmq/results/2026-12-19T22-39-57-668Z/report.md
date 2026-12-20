# bunqueue vs BullMQ + Redis

Run 2026-12-19T22:39:57.668Z: AMD Ryzen 9 9950X 16-Core Processor (22 logical CPUs), Debian GNU/Linux 13 (trixie), Linux 6.12.121+deb13-cloud-amd64, governor unknown; Bun 1.5.0, Node.js v24.24.0, Docker version 26.1.5+dfsg1, build a72d7cd, redis:8.10.2; bunqueue 2.10.2, BullMQ 6.7.12, ioredis 6.1.1. Broker on CPUs 2-5, clients on 6-21. Each cell: median of 5 measured runs after one warm-up, with the min–max range.

## In memory

| Scenario | bunqueue | bunqueue, long polling | BullMQ on Node.js | BullMQ on Bun | bunqueue vs best BullMQ |
| --- | --- | --- | --- | --- | --- |
| Add, one at a time (jobs/s) | 13,771 <small>(13,549–13,904)</small> | – | 8,585 <small>(8,529–8,600)</small> | 10,225 <small>(10,174–10,316)</small> | **1.35x** |
| Add, 64 in flight (jobs/s) | 317,812 <small>(283,053–321,993)</small> | – | 88,150 <small>(87,882–88,607)</small> | 87,985 <small>(87,554–88,208)</small> | **3.61x** |
| addBulk, 100 per call (jobs/s) | 348,008 <small>(325,902–359,741)</small> | – | 60,159 <small>(60,020–60,574)</small> | 69,345 <small>(69,085–70,521)</small> | **5.02x** |
| Drain, 1 worker process x 50 (jobs/s) | 82,743 <small>(82,616–90,082)</small> | 90,107 <small>(82,563–90,443)</small> | 43,410 <small>(43,387–43,459)</small> | 41,417 <small>(41,352–41,512)</small> | **2.08x** |
| Drain, 4 worker processes x 50 (jobs/s) | 73,758 <small>(73,738–76,560)</small> | 73,738 <small>(71,109–73,763)</small> | 46,390 <small>(44,354–46,436)</small> | 46,366 <small>(44,244–47,411)</small> | **1.59x** |
| Drain, 8 worker processes x 50 (jobs/s) | 68,723 <small>(66,415–71,093)</small> | 68,678 <small>(66,329–71,148)</small> | 44,316 <small>(43,362–46,342)</small> | 46,341 <small>(43,334–46,354)</small> | **1.48x** |
| Pickup latency p50 at 1,000 jobs/s (ms) | 25.6 <small>(25.6–25.6)</small> | 0.68 <small>(0.68–0.69)</small> | 0.94 <small>(0.86–0.95)</small> | 0.85 <small>(0.85–0.86)</small> | **1.25x** |
| Pickup latency p99 at 1,000 jobs/s (ms) | 50.3 <small>(50.2–50.3)</small> | 1.23 <small>(1.22–1.23)</small> | 1.62 <small>(1.51–1.64)</small> | 1.43 <small>(1.42–1.44)</small> | **1.17x** |
| Pickup latency p50 at 5,000 jobs/s (ms) | 20.3 <small>(19.8–20.6)</small> | 0.82 <small>(0.82–0.82)</small> | 1.34 <small>(1.34–1.35)</small> | 1.09 <small>(1.08–1.09)</small> | **1.32x** |
| Pickup latency p99 at 5,000 jobs/s (ms) | 47.6 <small>(47.3–47.9)</small> | 2.03 <small>(1.95–2.06)</small> | 1.97 <small>(1.97–2.00)</small> | 1.67 <small>(1.67–1.74)</small> | **0.82x** |
| Pickup latency p50 at 10,000 jobs/s (ms) | 19.0 <small>(19.0–19.5)</small> | 0.90 <small>(0.89–0.90)</small> | 1.99 <small>(1.99–2.00)</small> | 1.45 <small>(1.45–1.45)</small> | **1.62x** |
| Pickup latency p99 at 10,000 jobs/s (ms) | 47.9 <small>(47.7–48.5)</small> | 3.29 <small>(3.11–3.42)</small> | 4.70 <small>(4.44–5.00)</small> | 4.65 <small>(4.61–4.76)</small> | **1.41x** |
| Delayed job lateness p50 (ms) | 3.19 <small>(3.07–3.35)</small> | 2.56 <small>(2.40–2.65)</small> | 41.2 <small>(41.1–41.6)</small> | 41.2 <small>(40.8–42.0)</small> | **16.09x** |
| Delayed job lateness p99 (ms) | 47.9 <small>(46.4–48.1)</small> | 9.21 <small>(8.75–9.47)</small> | 85.0 <small>(84.9–85.3)</small> | 84.5 <small>(84.1–84.7)</small> | **9.17x** |
| Retries (3 attempts per job) (jobs/s) | 15,282 <small>(15,254–15,289)</small> | 15,274 <small>(15,175–15,294)</small> | 2,587 <small>(2,553–2,628)</small> | 3,628 <small>(3,626–3,629)</small> | **4.21x** |

Broker resident memory with a 1,000,000-job backlog: bunqueue 855 MiB (idle 38 MiB), Redis 627 MiB (idle 29 MiB).

## Durable (bunqueue SQLite WAL vs Redis AOF everysec)

| Scenario | bunqueue | bunqueue, long polling | BullMQ on Node.js | BullMQ on Bun | bunqueue vs best BullMQ |
| --- | --- | --- | --- | --- | --- |
| Add, one at a time (jobs/s) | 11,184 <small>(11,021–11,338)</small> | – | 8,009 <small>(7,885–8,086)</small> | 9,596 <small>(9,422–9,663)</small> | **1.17x** |
| Add, 64 in flight (jobs/s) | 114,636 <small>(113,657–116,298)</small> | – | 70,616 <small>(70,577–70,766)</small> | 69,956 <small>(69,682–70,793)</small> | **1.62x** |
| addBulk, 100 per call (jobs/s) | 117,161 <small>(113,769–117,705)</small> | – | 51,369 <small>(51,057–51,578)</small> | 57,367 <small>(57,276–57,687)</small> | **2.04x** |
| Drain, 1 worker process x 50 (jobs/s) | 18,137 <small>(16,359–18,145)</small> | 18,127 <small>(17,813–18,150)</small> | 36,958 <small>(36,943–37,033)</small> | 34,354 <small>(34,284–35,515)</small> | **0.49x** |
| Drain, 4 worker processes x 50 (jobs/s) | 16,782 <small>(16,644–17,212)</small> | 16,503 <small>(16,236–16,782)</small> | 39,086 <small>(38,345–39,111)</small> | 37,643 <small>(37,591–38,356)</small> | **0.43x** |
| Drain, 8 worker processes x 50 (jobs/s) | 16,105 <small>(15,604–16,238)</small> | 15,975 <small>(15,244–16,109)</small> | 37,582 <small>(36,928–37,608)</small> | 37,576 <small>(36,228–37,627)</small> | **0.43x** |
| Pickup latency p50 at 1,000 jobs/s (ms) | 23.9 <small>(19.5–24.7)</small> | 0.78 <small>(0.78–0.79)</small> | 0.94 <small>(0.89–0.96)</small> | 0.88 <small>(0.86–0.89)</small> | **1.13x** |
| Pickup latency p99 at 1,000 jobs/s (ms) | 49.7 <small>(49.5–49.8)</small> | 17.6 <small>(17.2–17.8)</small> | 1.65 <small>(1.55–1.67)</small> | 1.45 <small>(1.44–1.46)</small> | **0.08x** |
| Pickup latency p50 at 5,000 jobs/s (ms) | 19.6 <small>(19.4–20.1)</small> | 4.22 <small>(4.14–4.31)</small> | 1.40 <small>(1.40–1.43)</small> | 1.14 <small>(1.14–1.14)</small> | **0.27x** |
| Pickup latency p99 at 5,000 jobs/s (ms) | 50.1 <small>(49.0–50.4)</small> | 20.4 <small>(19.5–20.6)</small> | 2.47 <small>(2.23–2.79)</small> | 2.74 <small>(2.29–2.98)</small> | **0.12x** |
| Pickup latency p50 at 10,000 jobs/s (ms) | 15.6 <small>(15.1–15.7)</small> | 15.3 <small>(14.9–16.7)</small> | 2.26 <small>(2.21–2.28)</small> | 1.55 <small>(1.54–1.56)</small> | **0.10x** |
| Pickup latency p99 at 10,000 jobs/s (ms) | 50.9 <small>(50.3–53.6)</small> | 37.4 <small>(36.1–52.0)</small> | 14.8 <small>(13.7–16.4)</small> | 14.1 <small>(13.9–15.6)</small> | **0.38x** |
| Delayed job lateness p50 (ms) | 5.15 <small>(4.74–5.39)</small> | 4.36 <small>(4.04–4.46)</small> | 39.5 <small>(38.7–39.6)</small> | 39.8 <small>(38.7–40.3)</small> | **9.05x** |
| Delayed job lateness p99 (ms) | 44.4 <small>(42.4–48.0)</small> | 26.2 <small>(25.6–33.7)</small> | 85.5 <small>(83.2–88.3)</small> | 83.4 <small>(82.6–85.0)</small> | **3.18x** |
| Retries (3 attempts per job) (jobs/s) | 2,295 <small>(2,269–2,321)</small> | 2,295 <small>(2,295–2,322)</small> | 2,663 <small>(2,560–2,663)</small> | 3,327 <small>(3,326–3,382)</small> | **0.69x** |

Broker resident memory with a 1,000,000-job backlog: bunqueue 973 MiB (idle 42 MiB), Redis 624 MiB (idle 29 MiB).

Ratios compare the better bunqueue configuration with the better BullMQ runtime; above 1x bunqueue is ahead (higher throughput or lower latency). For latency rows the ratio is BullMQ latency / bunqueue latency.
