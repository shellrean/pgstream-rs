# pgstream Benchmarks

All numbers below are reproducible `--release` measurements collected using the built-in benchmark suite (`crates/pgstream-client/examples/benchmark.rs`) over real TCP sockets.

## Test Environment

- **Machine**: Apple M5 (`aarch64-apple-darwin`), macOS
- **Database**: PostgreSQL 18.3 (Postgres.app, local loopback, default durability settings)
- **Rust**: `rustc 1.100.1` (`--release` profile)
- **Payload**: `256` bytes per message

### Reproducing Locally

```bash
# Real PostgreSQL benchmark (embedded PgStreamServer<PostgresStorage> over TCP)
cargo run --release -p pgstream-client --example benchmark -- \
  --database-url postgres://user@localhost:5432/pgstream_bench

# Pure wire-protocol & broker baseline (embedded PgStreamServer<MemoryStorage> over TCP)
cargo run --release -p pgstream-client --example benchmark -- --memory
```

---

## Results — PostgreSQL 18.3 (`PostgresStorage`, embedded TCP)

| Scenario | Messages | Throughput (msg/s) | Payload (MB/s) | p50 (ms) | p95 (ms) | p99 (ms) | Total (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Single publish (1 topic, 1 producer) | 500 | 1,941.1 | 0.47 | 0.48 | 0.84 | 1.04 | 257.6 |
| Concurrent publish (1 topic, 8 producers) | 800 | 2,657.2 | 0.65 | 2.34 | 6.70 | 9.44 | 301.1 |
| Concurrent publish (4 topics, 8 producers) | 800 | 6,467.1 | 1.58 | 1.02 | 1.79 | 2.61 | 123.7 |
| Batched publish (batch=100 × 50) | 5,000 | 60,160.0 | 14.69 | 1.56 | 2.62 | 3.16 | 83.1 |
| Batched publish (batch=500 × 20) | 10,000 | 80,380.6 | 19.62 | 5.66 | 7.99 | 8.11 | 124.4 |
| E2E Publish -> Long-Poll Wakeup (200 RT) | 200 | 482.4 | 0.12 | 1.81 | 3.93 | 7.49 | 414.6 |
| Consumer catch-up read (10k msgs, batch=500) | 10,000 | 288,932.1 | 70.54 | 1.60 | 2.23 | 2.35 | 34.6 |

---

## Results — Wire/Broker Baseline (`MemoryStorage`, embedded TCP)

Isolates the custom 12-byte binary TCP protocol, framing codec, multiplexed client, and `TopicNotifier` overhead without PostgreSQL disk/WAL I/O:

| Scenario | Messages | Throughput (msg/s) | Payload (MB/s) | p50 (ms) | p95 (ms) | p99 (ms) | Total (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Single publish (1 topic, 1 producer) | 500 | 13,295.0 | 3.25 | 0.07 | 0.11 | 0.14 | 37.6 |
| Concurrent publish (1 topic, 8 producers) | 800 | 82,276.7 | 20.09 | 0.08 | 0.17 | 0.29 | 9.7 |
| Concurrent publish (4 topics, 8 producers) | 800 | 74,396.4 | 18.16 | 0.09 | 0.19 | 0.30 | 10.8 |
| Batched publish (batch=100 × 50) | 5,000 | 1,903,101.0 | 464.62 | 0.05 | 0.06 | 0.08 | 2.6 |
| Batched publish (batch=500 × 20) | 10,000 | 4,960,932.7 | 1,211.17 | 0.09 | 0.16 | 0.17 | 2.0 |
| E2E Publish -> Long-Poll Wakeup (200 RT) | 200 | 6,676.6 | 1.63 | 0.14 | 0.27 | 0.32 | 30.0 |
| Consumer catch-up read (10k msgs, batch=500) | 10,000 | 2,021,222.8 | 493.46 | 0.23 | 0.40 | 0.48 | 4.9 |

---

## Key Takeaways

1. **Multi-topic parallelism scales cleanly (2.4× speedup)**: Spreading 8 concurrent producers across 4 topics jumps from **2,657.2 msg/s** (p50 `2.34 ms`) to **6,467.1 msg/s** (p50 `1.02 ms`). Each topic acquires its own row-level `SELECT next_offset ... FOR UPDATE` lock, so independent topics execute in full parallel while preserving strictly gap-free offsets within every topic.
2. **Batching unlocks ~80k msg/s durable writes**: Using `publish_batch` amortizes the per-topic row lock, transaction commit/WAL flush, and `pg_notify` across an entire chunked `UNNEST` insert — scaling from **1,941.1 msg/s** (single message) to **60,160.0 msg/s** (`batch=100`) and **80,380.6 msg/s** (`batch=500`, `19.62 MB/s`).
3. **Sub-2ms median end-to-end delivery via `LISTEN/NOTIFY`**: Producer-call-start to long-polling consumer-receive latency across two independent TCP connections achieves **1.81 ms p50** (`3.93 ms` p95, `7.49 ms` p99) with zero DB polling loops.
4. **Fast catch-up reads (~289k msg/s)**: Draining 10,000 persisted messages from PostgreSQL in batches of 500 completes in **34.6 ms** (**288,932.1 msg/s**, `70.54 MB/s`) thanks to the clustered `(topic, msg_offset)` B-tree primary key.
5. **Minimal broker & protocol overhead (~0.1 ms)**: Comparing `MemoryStorage` vs `PostgresStorage` shows the TCP framing, multiplexing, and `TopicNotifier` layer adds only **0.07 ms p50** on single publishes and **0.14 ms p50** on end-to-end wakeups — nearly all latency in production is PostgreSQL WAL/network I/O.

---

## Honest Caveats

- **Local loopback only**: Client, broker, and PostgreSQL all ran on the same machine over loopback (`127.0.0.1`), with no cross-AZ or WAN network RTT.
- **Single local NVMe SSD & default Postgres durability**: Local Apple Silicon NVMe fsync latency is much lower than networked cloud storage (EBS/RDS/Aurora). On managed cloud databases with 0.5–2 ms broker-to-DB RTT, single-message publish throughput per producer will be bounded by RTT + fsync.
- **Small 256-byte payloads**: Larger JSON/binary payloads increase serialization and WAL write bandwidth proportionally.
- **Production guidance**: For high-throughput production workloads on RDS/Aurora/Cloud SQL, prefer `publish_batch` to amortize transaction + network round-trips and split unrelated event streams across distinct topics.
