# Shared Timers & Durations

> **Category:** Shared utilities · **Source:** `src/shared/timers.ts`, `src/shared/durations.ts`

## Purpose

Bun and Node.js coerce native `setTimeout`/`setInterval` delays outside `[0, 2^31 - 1]` ms (~24.8 days) to `~1 ms` with overflow/NaN/negative warnings, while `Bun.sleep` resolves `NaN` and negative delays immediately. `timers.ts` centralizes `MAX_TIMER_DELAY_MS` (`2_147_483_647`) and safe chunked timers; `durations.ts` validates durations, counts, and numeric env vars at system boundaries. Both modules are dependency-free and bundled into portable `bunqueue-client`.

## Public Interface

### `src/shared/timers.ts`

```ts
const MAX_TIMER_DELAY_MS = 2_147_483_647;
interface SafeTimer { clear(): void; ref(): SafeTimer; unref(): SafeTimer; }
function safeTimeout(fn: () => void, delayMs: number): SafeTimer;
function safeInterval(fn: () => void, periodMs: number): SafeTimer;
function safeDeadline(fn: () => void, deadlineEpochMs: number): SafeTimer;
function clampTimerDelay(ms: number): number;
```

All four also accept a trailing test-only `chunkMs` parameter (default `MAX_TIMER_DELAY_MS`).

| Input | `safeTimeout` | `safeInterval` | `safeDeadline` | `clampTimerDelay` |
| --- | --- | --- | --- | --- |
| In range | Single native `setTimeout(fn, ms)` | Single native `setInterval(fn, ms)` (`> 0`) | Chunk(s), wall clock re-checked | `ms` |
| `> 2^31 - 1`, finite | Chunks against monotonic `performance.now()` | Re-armed per period in chunks (no burst after stall) | Chunks, wall clock re-checked | `2^31 - 1` |
| `Infinity` | Arms nothing, never fires | Arms nothing, never ticks | Arms nothing, never fires | `2^31 - 1` |
| Negative / `-Infinity` | Next timer tick (never sync) | `RangeError` | Past deadline: next timer tick | `0` |
| `0` | Native, next timer tick | `RangeError` | Past deadline: next timer tick | `0` |
| `NaN` / non-number | `TypeError` | `TypeError` | `TypeError` | `TypeError` |

- `safeTimeout` tracks monotonic `performance.now()` (immune to wall-clock jumps); `safeDeadline` tracks `Date.now()` and re-checks on every chunk (use for persisted/wire absolute deadlines).
- `safeInterval` schedules the next tick before invoking `fn` so `clear()` inside `fn` stops it and throwing `fn` stays armed.
- `ref()`/`unref()` propagate across all future chunks; always cancel via `timer.clear()`.
- Fast-path overhead for in-range `safeTimeout` is ~1.5 ns (~3%) over raw `setTimeout`, so hot paths (TCP command timeouts, job timeouts) use `safeTimeout` directly. Single-timer schedulers with re-check loops (cron, job-timeout heap, workflow clock) use `clampTimerDelay`.

### `src/shared/durations.ts`

- **`assertDuration(value, name, { min?, max?, allowInfinity?, integer? })`:** validates public client options/arguments; throws `TypeError` (non-number) or `RangeError` (`NaN`, disallowed `Infinity`, fraction when `integer`, out of `[min, max]`).
- **`assertInteger(value, name, { min?, max?, allowInfinity?, unit? })`:** validates counts/limits/ports/byte caps as safe integers (`<= Number.MAX_SAFE_INTEGER`) within `[min, max]`.
- **`readEnvInteger(raw, { unit?, suffixes?, numberSyntax? })`:** classifies env strings into `{ kind: 'number', value } | { kind: 'invalid' } | { kind: 'misread' }`. Default `WRITTEN` grammar accepts optional `+/-`, integer, truncated decimal fraction, matching unit (`ms`/`mb`/custom), and trailing `# comment`; classifies `parseInt` traps (`30s`, `1e4`, `6789abc`) as `misread`.
- **`parseIntegerEnv(name, raw, fallback, opts?)` / `parseDurationEnv(...)`:** returns `fallback` for `undefined`/`''`; always throws on `misread` or unsafe integers; supports explicit legacy tolerance (`invalid`, `unreadable`, `negative`, `warn`) where compatibility requires warn-and-fallback.
- **`describeValue(value)`:** consistent error formatting across `durations.ts` and `src/config/`.

## Validation Policy

1. **Public options & args:** validate with `assertDuration`/`assertInteger` at constructor/method entry (throw rather than silently clamping). Client normalizers coerce compatible numeric strings and ignore inactive-mode options before asserting.
2. **Server env & config:** parse with `parseIntegerEnv`/`parseDurationEnv`; fail startup on misread or unsafe values.
3. **Computed delays:** arm with `safeTimeout`/`safeDeadline` (or `clampTimerDelay` + re-check).
4. **Persisted timestamps:** always check `Number.isFinite` before arming so a corrupt persisted row (`nextRun`, workflow wait start) is repaired or failed cleanly instead of throwing inside a scheduler loop.
5. **`Bun.sleep`:** safe for already-validated positive/long delays; portable `bunqueue-client` maps `Bun.sleep` to a `safeTimeout`-backed `sleep`.

## Consumers by Layer

| Layer | Usage |
| --- | --- |
| Shared primitives (`src/shared/`) | `asyncLock`, `rwLock` (`safeTimeout`); `lockTimeout`, `workerTimeouts` (`parseDurationEnv`, `assertDuration`) |
| Server config (`src/config/`) | `numbers`, `envSetting`, `cliFlags`, `backup`, `schema*`, `logging` (`readEnvInteger`, `parseIntegerEnv`, `assertDuration`, `describeValue`) |
| Engine & background (`src/application/`, `src/domain/`) | `background/lifecycle`, `workerManager` (`safeInterval`); `background/timeouts` (`clampTimerDelay`); `completionWaiters`, `waiterManager`, PG refresh/maintenance (`safeTimeout`, `assertDuration`) |
| Server infrastructure (`src/infrastructure/`) | `cron/runtime` (`clampTimerDelay`); `rateLimiter`, `tcp/*`, `handlers/pull`, `statsLog`, `shutdownCoordinator`, `s3Backup*`, `postgres/*`, `cli/client` |
| Client & workflow (`src/client/`) | `job-wait/session` (`safeDeadline`, `safeTimeout`); `addBatcher`, `tcp/*`, `worker/*`, `sandboxed/*`, `bunqueue/*` (`assertDuration`, `assertInteger`, `safeTimeout`, `safeInterval`); `workflow/*` (`clampTimerDelay`) |
| MCP & TypeScript SDK (`src/mcp/`, `sdk/typescript/`) | MCP `BUNQUEUE_PORT`/`BUNQUEUE_POOL_SIZE`; portable `canonical-transport/runtime.ts`; legacy entry `timing.ts` (`legacy-coercion.ts`, `sdk-clamps.ts`) |

Tests: `test/shared-timers*.test.ts` (fake clocks + real 30-day chunked/unref processes with zero `Timeout*Warning`) and `test/shared-durations.test.ts`.
