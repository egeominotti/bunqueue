#!/usr/bin/env bash
# Act 1: Live Polyglot Relay Pipeline
# Go (200 orders + 10 decoys) + Node.js bunqueue-client (100 orders)
#   -> Python Worker (tags: ['stage:py'], ack_batch, job.stream(), SHA-256)
#   -> Rust --release Worker (tags: ['stage:rust'], FNV-1a, unique orderIds, bounded 30s)
#   -> Bun SandboxedWorker(process) (4 OS PIDs, full cryptographic chain verification)
set -euo pipefail

WORK_DIR="${OMEGA_WORK_DIR:-$(pwd)}"
OUT_DIR="${OMEGA_OUT_DIR:?set OMEGA_OUT_DIR}"
mkdir -p "$OUT_DIR"

ACT1_TMP=$(mktemp -d /tmp/bq-omega-act1.XXXXXX)
read -r TCP_PORT HTTP_PORT < <(bun -e '
  const p = () => { const s = Bun.listen({ hostname: "127.0.0.1", port: 0, socket: { data() {} } }); const port = s.port; s.stop(true); return port; };
  const a = p(); let b = p(); while (b === a) b = p();
  console.log(a, b);
')

export OMEGA_WORK_DIR="$WORK_DIR"
export OMEGA_OUT_DIR="$OUT_DIR"
export OMEGA_ACT1_TMP="$ACT1_TMP"
export OMEGA_TCP_PORT="$TCP_PORT"
export OMEGA_TOKEN="omega-poly-tok"

echo "=== [ACT 1] Live Polyglot Relay Pipeline (TCP:${TCP_PORT} HTTP:${HTTP_PORT}) ==="
DATA_PATH="$ACT1_TMP/act1.sqlite" HOST=127.0.0.1 TCP_PORT="$TCP_PORT" HTTP_PORT="$HTTP_PORT" \
  AUTH_TOKENS="$OMEGA_TOKEN" bun "$WORK_DIR/src/main.ts" >"$OUT_DIR/act1-broker.log" 2>&1 &
BPID=$!

cleanup_act1() {
  trap - EXIT INT TERM
  if kill -0 "$BPID" 2>/dev/null; then
    kill -TERM "$BPID" 2>/dev/null || true
    for _ in $(seq 1 20); do
      kill -0 "$BPID" 2>/dev/null || break
      sleep 0.25
    done
    kill -KILL "$BPID" 2>/dev/null || true
    wait "$BPID" 2>/dev/null || true
  fi
  rm -rf "$ACT1_TMP"
}
trap cleanup_act1 EXIT INT TERM

HEALTHY=0
for _ in $(seq 1 40); do
  if curl -sf "http://127.0.0.1:${HTTP_PORT}/health" >/dev/null 2>&1; then
    HEALTHY=1
    break
  fi
  sleep 0.25
done
if [ "$HEALTHY" -ne 1 ]; then
  echo "FAIL: Act 1 broker failed /health on :${HTTP_PORT}" >&2
  tail -n 40 "$OUT_DIR/act1-broker.log" >&2 || true
  exit 1
fi

# 1A. Go SDK produces 200 orders tagged ['stage:py', 'gpu:a100'] with weight=2 + 10 decoys
mkdir -p "$ACT1_TMP/omega_go"
cat > "$ACT1_TMP/omega_go/main.go" <<'GOEOF'
package main

import (
	"fmt"
	"os"
	"strconv"

	bq "github.com/egeominotti/bunqueue/sdk/go"
)

func main() {
	port, err := strconv.Atoi(os.Getenv("OMEGA_TCP_PORT"))
	if err != nil {
		panic(err)
	}
	q := bq.NewQueue("poly-s1", bq.Options{Host: "127.0.0.1", Port: port, Token: os.Getenv("OMEGA_TOKEN")})
	defer q.Close()
	items := make([]bq.BulkEntry, 200)
	for i := 0; i < 200; i++ {
		items[i] = bq.BulkEntry{
			Name: "order",
			Data: map[string]any{"orderId": i, "origin": "go", "seed": fmt.Sprintf("go-seed-%d-🔥", i)},
			Opts: bq.JobOptions{"tags": []string{"stage:py", "gpu:a100"}, "weight": 2, "priority": (i % 5) + 1},
		}
	}
	if _, err := q.AddBulk(items); err != nil {
		panic(err)
	}
	for d := 0; d < 10; d++ {
		if _, err := q.Add("decoy", map[string]any{"orderId": 9000 + d, "origin": "decoy"}, bq.JobOptions{"tags": []string{"stage:decoy"}}); err != nil {
			panic(err)
		}
	}
	fmt.Println("GO_PRODUCED=200")
}
GOEOF
printf 'module omega_go\ngo 1.26.5\nrequire github.com/egeominotti/bunqueue/sdk/go v0.0.0\nreplace github.com/egeominotti/bunqueue/sdk/go => %s/sdk/go\n' \
  "$WORK_DIR" > "$ACT1_TMP/omega_go/go.mod"
(cd "$ACT1_TMP/omega_go" && go mod tidy && go run .)

# 1B. Node.js bunqueue-client produces 100 orders (orderId 200..299)
cat > "$ACT1_TMP/omega_node.mjs" <<'NODEEOF'
import { pathToFileURL } from 'node:url';
import { join } from 'node:path';
const { Queue } = await import(pathToFileURL(join(process.env.OMEGA_WORK_DIR, 'sdk/typescript/dist/index.js')).href);
const q = new Queue('poly-s1', {
  connection: {
    host: '127.0.0.1',
    port: Number(process.env.OMEGA_TCP_PORT),
    token: process.env.OMEGA_TOKEN,
    poolSize: 2,
  },
});
await q.addBulk(
  Array.from({ length: 100 }, (_, i) => ({
    name: 'order',
    data: { orderId: 200 + i, origin: 'node', seed: `node-seed-${200 + i}-🚀` },
    opts: { tags: ['stage:py', 'gpu:a100'], weight: 2 },
  }))
);
await q.close();
console.log('NODE_PRODUCED=100');
process.exit(0);
NODEEOF
node "$ACT1_TMP/omega_node.mjs"

# 1C. Python Worker consumes ONLY 300 'stage:py' orders (0 decoys), enriches with SHA-256 + job.stream()
cat > "$ACT1_TMP/omega_py.py" <<'PYEOF'
import hashlib, json, os, sys, threading
sys.path.insert(0, os.path.join(os.environ['OMEGA_WORK_DIR'], 'sdk', 'python'))
from bunqueue import Queue, Worker

port = int(os.environ['OMEGA_TCP_PORT'])
token = os.environ['OMEGA_TOKEN']
q2 = Queue('poly-s2', host='127.0.0.1', port=port, token=token)
lock = threading.Lock()
seen = set()
decoys = 0
done_ev = threading.Event()

def proc(job):
    global decoys
    d = job.data
    if d.get('origin') == 'decoy':
        with lock:
            decoys += 1
        return {'bad': True}
    oid = int(d['orderId'])
    seed = d['seed']
    py_hash = hashlib.sha256(f"py:{oid}:{seed}".encode('utf-8')).hexdigest()
    job.stream({'stage': 'py', 'orderId': oid, 'hash': py_hash[:12]})
    q2.add(
        'enriched',
        {'orderId': oid, 'origin': d['origin'], 'seed': seed, 'pyHash': py_hash, 'pyWorker': 'py-enricher'},
        tags=['stage:rust'],
        deduplication={'id': f'poly-s2-{oid}'},
    )
    with lock:
        seen.add(oid)
        if len(seen) >= 300:
            done_ev.set()
    return {'enriched': True}

w = Worker(
    'poly-s1', proc, host='127.0.0.1', port=port, token=token,
    name='py-enricher', tags=['stage:py'], concurrency=12, batch_size=20,
    ack_batch={'enabled': True, 'max_size': 20, 'max_delay_ms': 5}, autorun=False,
)
w.start()
assert done_ev.wait(timeout=30), f"Python worker timed out at {len(seen)}/300"
w.close()
q2.close()
assert decoys == 0, f"Python worker pulled {decoys} decoy jobs!"
print(json.dumps({'stage': 'python', 'processed': len(seen), 'decoys': decoys}))
PYEOF
python3 "$ACT1_TMP/omega_py.py"

# 1D. Rust --release Worker in isolated temp crate (zero tracked-repo writes, bounded 30s timeout)
mkdir -p "$ACT1_TMP/omega_rust/src"
cat > "$ACT1_TMP/omega_rust/Cargo.toml" <<TOMLEOF
[package]
name = "omega_rust"
version = "0.1.0"
edition = "2021"

[dependencies]
bunqueue-client = { path = "${WORK_DIR}/sdk/rust" }
serde_json = "1"
TOMLEOF

cat > "$ACT1_TMP/omega_rust/src/main.rs" <<'RSEOF'
use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use bunqueue_client::{ConnectionOptions, JobOptions, ProcessError, Queue, Worker, WorkerOptions, json_to_value, value_to_json};
use serde_json::json;

fn fnv1a_hex(input: &str) -> String {
    let mut h: u64 = 0xcbf29ce484222325;
    for b in input.as_bytes() {
        h ^= *b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    format!("{:016x}", h)
}

fn main() -> bunqueue_client::Result<()> {
    let port: u16 = std::env::var("OMEGA_TCP_PORT").expect("OMEGA_TCP_PORT").parse().expect("port");
    let token = std::env::var("OMEGA_TOKEN").expect("OMEGA_TOKEN");
    let opts = ConnectionOptions { host: "127.0.0.1".into(), port, token: Some(token), ..Default::default() };
    let q3 = Queue::new("poly-s3", opts.clone());
    let seen = Arc::new(Mutex::new(HashSet::<i64>::new()));
    let seen_c = Arc::clone(&seen);
    let q3_c = q3.clone();
    let w_opts = WorkerOptions {
        connection: opts,
        concurrency: 12,
        batch_size: 20,
        name: Some("rust-scorer".into()),
        tags: vec!["stage:rust".into()],
        ..Default::default()
    };
    let worker = Worker::new(
        "poly-s2",
        move |job| {
            let raw_data = job.data();
            let jv = value_to_json(&raw_data);
            let oid = jv["orderId"].as_i64().ok_or_else(|| ProcessError::unrecoverable("missing orderId"))?;
            let origin = jv["origin"].as_str().unwrap_or("");
            let seed = jv["seed"].as_str().unwrap_or("");
            let py_hash = jv["pyHash"].as_str().unwrap_or("");
            let rust_sig = fnv1a_hex(&format!("rust:{}:{}:{}", oid, seed, py_hash));
            q3_c.add(
                "scored",
                json_to_value(json!({
                    "orderId": oid, "origin": origin, "seed": seed,
                    "pyHash": py_hash, "rustSig": rust_sig, "rustWorker": "rust-scorer"
                })),
                JobOptions::default(),
            ).map_err(|e| ProcessError::retryable(e.to_string()))?;
            seen_c.lock().expect("seen lock").insert(oid);
            Ok(json_to_value(json!({"scored": true})))
        },
        w_opts,
    );
    let w_stop = worker.clone();
    let seen_w = Arc::clone(&seen);
    let waiter = std::thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(30);
        while seen_w.lock().expect("seen lock").len() < 300 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        w_stop.stop();
    });
    worker.run()?;
    let _ = waiter.join();
    worker.close();
    q3.close();
    let total = seen.lock().expect("seen lock").len();
    if total != 300 {
        return Err(bunqueue_client::Error::Timeout(format!("Rust worker processed {total}/300 unique orders")));
    }
    println!("{{\"stage\":\"rust\",\"processed\":{total}}}");
    Ok(())
}
RSEOF
(cd "$ACT1_TMP/omega_rust" && cargo build --release)
"$ACT1_TMP/omega_rust/target/release/omega_rust"

# 1E. Bun SandboxedWorker(process) verifies every SHA-256 + FNV-1a chain across 4 OS PIDs
cat > "$ACT1_TMP/omega_s3_proc.ts" <<'S3PROC'
import { createHash } from 'node:crypto';
interface ScoredPayload {
  orderId: number;
  origin: string;
  seed: string;
  pyHash: string;
  rustSig: string;
}
function fnv1aHex(input: string): string {
  let h = 0xcbf29ce484222325n;
  for (const b of Buffer.from(input, 'utf8')) {
    h ^= BigInt(b);
    h = (h * 0x100000001b3n) & 0xffffffffffffffffn;
  }
  return h.toString(16).padStart(16, '0');
}
export default async function (job: { data: ScoredPayload }) {
  const { orderId, origin, seed, pyHash, rustSig } = job.data;
  const expectedSeed = origin === 'go' ? `go-seed-${orderId}-🔥` : `node-seed-${orderId}-🚀`;
  if (seed !== expectedSeed) throw new Error(`Seed corruption for ${orderId}: ${seed}`);
  const expectedPy = createHash('sha256').update(`py:${orderId}:${seed}`).digest('hex');
  if (pyHash !== expectedPy) throw new Error(`Python SHA-256 mismatch for ${orderId}`);
  const expectedRust = fnv1aHex(`rust:${orderId}:${seed}:${pyHash}`);
  if (rustSig !== expectedRust) throw new Error(`Rust FNV-1a mismatch for ${orderId}`);
  return { orderId, verified: true, pid: process.pid };
}
S3PROC

cat > "$ACT1_TMP/omega_s3_verify.ts" <<'S3VER'
import { writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';

interface VerifyResult {
  orderId: number;
  verified: boolean;
  pid: number;
}
const workDir = process.env.OMEGA_WORK_DIR!;
const outDir = process.env.OMEGA_OUT_DIR!;
const tmpDir = process.env.OMEGA_ACT1_TMP!;
const clientMod = await import(pathToFileURL(join(workDir, 'src/client/index.ts')).href);
const { Queue, SandboxedWorker } = clientMod;
const conn = {
  host: '127.0.0.1',
  port: Number(process.env.OMEGA_TCP_PORT),
  token: process.env.OMEGA_TOKEN,
  poolSize: 4,
};
const verified = new Set<number>();
const pids = new Set<number>();
const sw = new SandboxedWorker('poly-s3', {
  processor: join(tmpDir, 'omega_s3_proc.ts'),
  isolation: 'process',
  concurrency: 4,
  embedded: false,
  connection: conn,
});
sw.on('completed', (_job: unknown, res: VerifyResult) => {
  if (res?.verified) {
    verified.add(res.orderId);
    pids.add(res.pid);
  }
});
sw.on('failed', (_job: unknown, err: Error) => {
  console.error('ACT 1 VERIFICATION FAILURE:', err);
  process.exit(2);
});
await sw.start();
const deadline = Date.now() + 20_000;
while (verified.size < 300 && Date.now() < deadline) await Bun.sleep(20);
if (verified.size !== 300) throw new Error(`Only ${verified.size}/300 verified`);
const q1 = new Queue('poly-s1', { embedded: false, connection: conn });
const q1Counts = await q1.getJobCountsAsync('waiting');
if (q1Counts.waiting !== 10) throw new Error(`Expected 10 untouched decoy jobs, got ${q1Counts.waiting}`);
await sw.close();
await q1.disconnect();
const out = {
  status: 'PASS',
  verifiedOrders: verified.size,
  goOrders: 200,
  nodeOrders: 100,
  untouchedDecoys: q1Counts.waiting,
  sandboxedOsPids: pids.size,
};
writeFileSync(join(outDir, 'omega-act1.json'), JSON.stringify(out, null, 2));
console.log('ACT 1 PASS:', JSON.stringify(out));
process.exit(0);
S3VER
bun "$ACT1_TMP/omega_s3_verify.ts"
