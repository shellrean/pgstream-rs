use std::env;
use std::process;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use pgstream_client::prelude::*;
use pgstream_server::{
    MemoryStorage, PgStreamServer, PostgresStorage, RunningServer, ServerConfig,
};
use tokio::net::TcpListener;
use tokio::sync::{Barrier, mpsc, watch};

type BoxError = Box<dyn std::error::Error + Send + Sync>;

#[derive(Debug, Clone)]
enum TargetMode {
    Postgres(String),
    ExternalAddr(String),
    Memory,
}

#[derive(Debug, Clone)]
struct BenchArgs {
    mode: TargetMode,
    payload_bytes: usize,
}

struct BenchResult {
    name: &'static str,
    unit: &'static str,
    total_messages: usize,
    payload_bytes: usize,
    total_elapsed: Duration,
    p50: Duration,
    p95: Duration,
    p99: Duration,
}

impl BenchResult {
    fn msg_per_sec(&self) -> f64 {
        let secs = self.total_elapsed.as_secs_f64();
        if secs <= 0.0 {
            0.0
        } else {
            self.total_messages as f64 / secs
        }
    }

    fn mb_per_sec(&self) -> f64 {
        let secs = self.total_elapsed.as_secs_f64();
        if secs <= 0.0 {
            0.0
        } else {
            (self.total_messages * self.payload_bytes) as f64 / secs / (1024.0 * 1024.0)
        }
    }
}

enum EmbeddedBroker {
    Memory(RunningServer),
    Postgres {
        shutdown_tx: watch::Sender<bool>,
        handle: tokio::task::JoinHandle<Result<(), pgstream_server::ServerError>>,
    },
    External,
}

impl EmbeddedBroker {
    async fn shutdown(self) -> Result<(), BoxError> {
        match self {
            Self::Memory(server) => {
                server.shutdown().await?;
            }
            Self::Postgres {
                shutdown_tx,
                handle,
            } => {
                let _ = shutdown_tx.send(true);
                handle.await??;
            }
            Self::External => {}
        }
        Ok(())
    }
}

fn print_usage() {
    eprintln!(
        "pgstream benchmark suite\n\n\
         USAGE:\n\
         \tcargo run --release -p pgstream-client --example benchmark -- [OPTIONS]\n\n\
         TARGET MODE (choose one):\n\
         \t--database-url <URL>   Start embedded PgStreamServer<PostgresStorage> (or set DATABASE_URL)\n\
         \t--addr <HOST:PORT>     Connect to an already-running external pgstream-server\n\
         \t--memory               Start embedded PgStreamServer<MemoryStorage> (pure broker overhead)\n\n\
         OPTIONS:\n\
         \t--payload-bytes <N>    Message payload size in bytes (default: 256)\n\
         \t-h, --help             Print this help message"
    );
}

fn parse_args() -> BenchArgs {
    let mut database_url: Option<String> = None;
    let mut addr: Option<String> = None;
    let mut memory = false;
    let mut payload_bytes: usize = 256;

    let mut args = env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "-h" | "--help" => {
                print_usage();
                process::exit(0);
            }
            "--memory" => {
                memory = true;
            }
            "--database-url" => {
                let val = args.next().unwrap_or_else(|| {
                    eprintln!("error: --database-url requires a value\n");
                    print_usage();
                    process::exit(2);
                });
                database_url = Some(val);
            }
            "--addr" => {
                let val = args.next().unwrap_or_else(|| {
                    eprintln!("error: --addr requires a value\n");
                    print_usage();
                    process::exit(2);
                });
                addr = Some(val);
            }
            "--payload-bytes" => {
                let val = args.next().unwrap_or_else(|| {
                    eprintln!("error: --payload-bytes requires a value\n");
                    print_usage();
                    process::exit(2);
                });
                payload_bytes = parse_payload_bytes(&val);
            }
            other => {
                if let Some(val) = other.strip_prefix("--database-url=") {
                    database_url = Some(val.to_string());
                } else if let Some(val) = other.strip_prefix("--addr=") {
                    addr = Some(val.to_string());
                } else if let Some(val) = other.strip_prefix("--payload-bytes=") {
                    payload_bytes = parse_payload_bytes(val);
                } else {
                    eprintln!("error: unknown argument `{other}`\n");
                    print_usage();
                    process::exit(2);
                }
            }
        }
    }

    let explicit_modes =
        usize::from(database_url.is_some()) + usize::from(addr.is_some()) + usize::from(memory);
    if explicit_modes > 1 {
        eprintln!("error: specify only one of --database-url, --addr, or --memory\n");
        print_usage();
        process::exit(2);
    }

    let mode = if let Some(url) = database_url {
        TargetMode::Postgres(url)
    } else if let Some(a) = addr {
        TargetMode::ExternalAddr(a)
    } else if memory {
        TargetMode::Memory
    } else if let Ok(env_url) = env::var("DATABASE_URL")
        && !env_url.trim().is_empty()
    {
        TargetMode::Postgres(env_url)
    } else {
        eprintln!("error: specify --database-url (or DATABASE_URL), --addr, or --memory\n");
        print_usage();
        process::exit(2);
    };

    BenchArgs {
        mode,
        payload_bytes,
    }
}

fn parse_payload_bytes(raw: &str) -> usize {
    match raw.parse::<usize>() {
        Ok(n) if n > 0 => n,
        _ => {
            eprintln!("error: --payload-bytes must be a positive integer, got `{raw}`\n");
            print_usage();
            process::exit(2);
        }
    }
}

fn percentile(sorted: &[Duration], p: f64) -> Duration {
    if sorted.is_empty() {
        return Duration::ZERO;
    }
    let rank = ((p * sorted.len() as f64).ceil() as usize).saturating_sub(1);
    sorted[rank.min(sorted.len() - 1)]
}

fn summarize(
    name: &'static str,
    unit: &'static str,
    total_messages: usize,
    payload_bytes: usize,
    total_elapsed: Duration,
    mut samples: Vec<Duration>,
) -> BenchResult {
    samples.sort_unstable();
    BenchResult {
        name,
        unit,
        total_messages,
        payload_bytes,
        total_elapsed,
        p50: percentile(&samples, 0.50),
        p95: percentile(&samples, 0.95),
        p99: percentile(&samples, 0.99),
    }
}

fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1_000.0
}

fn print_progress(res: &BenchResult) {
    println!(
        "  -> {:>10.1} msg/s | {:>6.2} MB/s | {} p50={:.2}ms p95={:.2}ms p99={:.2}ms | total={:.1}ms",
        res.msg_per_sec(),
        res.mb_per_sec(),
        res.unit,
        ms(res.p50),
        ms(res.p95),
        ms(res.p99),
        ms(res.total_elapsed),
    );
}

async fn start_broker(
    mode: &TargetMode,
) -> Result<(String, EmbeddedBroker, &'static str), BoxError> {
    match mode {
        TargetMode::Memory => {
            let config = ServerConfig {
                listen_addr: "127.0.0.1:0".to_string(),
                retention_interval: Duration::from_secs(3600),
                ..ServerConfig::default()
            };
            let server = PgStreamServer::new(MemoryStorage::new(), config)
                .spawn()
                .await?;
            let addr = server.addr().to_string();
            Ok((
                addr,
                EmbeddedBroker::Memory(server),
                "MemoryStorage (embedded TCP)",
            ))
        }
        TargetMode::Postgres(db_url) => {
            let storage = PostgresStorage::connect(db_url, 20).await?;
            storage.migrate().await?;

            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let addr = listener.local_addr()?.to_string();
            let config = ServerConfig {
                listen_addr: addr.clone(),
                retention_interval: Duration::from_secs(3600),
                ..ServerConfig::default()
            };
            let server = PgStreamServer::new(storage, config);
            let (shutdown_tx, shutdown_rx) = watch::channel(false);

            // Subscribe before spawning PgListener so we can wait deterministically for
            // `LISTEN pgstream_events` readiness (`notify_all()` fires right after connect).
            let mut ready_rx = server.notifier().subscribe("__bench_listener_ready");
            let pg_listener_handle = server
                .storage()
                .spawn_listener(server.notifier(), shutdown_rx.clone());
            let _ = tokio::time::timeout(Duration::from_secs(5), ready_rx.recv()).await;

            let handle = tokio::spawn(async move {
                let res = server.serve_with_listener(listener, shutdown_rx).await;
                let _ = pg_listener_handle.await;
                res
            });

            Ok((
                addr,
                EmbeddedBroker::Postgres {
                    shutdown_tx,
                    handle,
                },
                "PostgresStorage (embedded TCP)",
            ))
        }
        TargetMode::ExternalAddr(addr) => Ok((
            addr.clone(),
            EmbeddedBroker::External,
            "External pgstream-server (TCP)",
        )),
    }
}

async fn run_benchmarks(
    addr: &str,
    payload_bytes: usize,
    created_topics: &mut Vec<String>,
) -> Result<Vec<BenchResult>, BoxError> {
    let run_id = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    let prefix = format!("bench-{run_id}");
    let payload = Bytes::from(vec![b'x'; payload_bytes]);

    let admin = PgStreamClient::connect(addr).await?;
    let version = admin.ping().await?;
    println!("Connected to pgstream-server v{version} at {addr} (payload={payload_bytes} B)\n");

    let mut results = Vec::with_capacity(7);

    // -------------------------------------------------------------------------
    // Scenario 1: Single-message publish (1 topic, 1 producer)
    // -------------------------------------------------------------------------
    {
        const WARMUP: usize = 20;
        const COUNT: usize = 500;
        let topic = format!("{prefix}-s1-single");
        admin.create_topic_if_not_exists(&topic, None).await?;
        created_topics.push(topic.clone());

        println!("[1/6] Single-message publish (1 topic, 1 producer, {COUNT} msgs)...");
        for _ in 0..WARMUP {
            admin
                .publish(&topic, PublishMessage::new(payload.clone()))
                .await?;
        }

        let mut samples = Vec::with_capacity(COUNT);
        let wall_start = Instant::now();
        for _ in 0..COUNT {
            let t0 = Instant::now();
            admin
                .publish(&topic, PublishMessage::new(payload.clone()))
                .await?;
            samples.push(t0.elapsed());
        }
        let wall_elapsed = wall_start.elapsed();
        let res = summarize(
            "Single publish (1 topic, 1 producer)",
            "publish",
            COUNT,
            payload_bytes,
            wall_elapsed,
            samples,
        );
        print_progress(&res);
        results.push(res);
    }

    // -------------------------------------------------------------------------
    // Scenario 2: Concurrent publish (1 topic, 8 producers)
    // -------------------------------------------------------------------------
    {
        const PRODUCERS: usize = 8;
        const PER_PRODUCER: usize = 100;
        const TOTAL: usize = PRODUCERS * PER_PRODUCER;
        let topic = format!("{prefix}-s2-conc-1t");
        admin.create_topic_if_not_exists(&topic, None).await?;
        created_topics.push(topic.clone());

        println!(
            "[2/6] Concurrent publish (1 topic, {PRODUCERS} producers × {PER_PRODUCER} = {TOTAL} msgs)..."
        );
        let barrier = Arc::new(Barrier::new(PRODUCERS + 1));
        let mut handles = Vec::with_capacity(PRODUCERS);

        for _ in 0..PRODUCERS {
            let client = PgStreamClient::connect(addr).await?;
            let topic = topic.clone();
            let payload = payload.clone();
            let barrier = Arc::clone(&barrier);
            handles.push(tokio::spawn(async move {
                // Warmup on this connection
                client
                    .publish(&topic, PublishMessage::new(payload.clone()))
                    .await?;
                barrier.wait().await;

                let mut local = Vec::with_capacity(PER_PRODUCER);
                for _ in 0..PER_PRODUCER {
                    let t0 = Instant::now();
                    client
                        .publish(&topic, PublishMessage::new(payload.clone()))
                        .await?;
                    local.push(t0.elapsed());
                }
                Ok::<Vec<Duration>, ClientError>(local)
            }));
        }

        barrier.wait().await;
        let wall_start = Instant::now();
        let mut samples = Vec::with_capacity(TOTAL);
        for h in handles {
            samples.extend(h.await??);
        }
        let wall_elapsed = wall_start.elapsed();

        let res = summarize(
            "Concurrent publish (1 topic, 8 producers)",
            "publish",
            TOTAL,
            payload_bytes,
            wall_elapsed,
            samples,
        );
        print_progress(&res);
        results.push(res);
    }

    // -------------------------------------------------------------------------
    // Scenario 3: Concurrent publish (4 topics, 8 producers)
    // -------------------------------------------------------------------------
    {
        const TOPICS: usize = 4;
        const PRODUCERS: usize = 8;
        const PER_PRODUCER: usize = 100;
        const TOTAL: usize = PRODUCERS * PER_PRODUCER;
        let mut topics = Vec::with_capacity(TOPICS);
        for i in 0..TOPICS {
            let t = format!("{prefix}-s3-conc-4t-{i}");
            admin.create_topic_if_not_exists(&t, None).await?;
            created_topics.push(t.clone());
            topics.push(t);
        }

        println!(
            "[3/6] Concurrent publish ({TOPICS} topics, {PRODUCERS} producers × {PER_PRODUCER} = {TOTAL} msgs)..."
        );
        let barrier = Arc::new(Barrier::new(PRODUCERS + 1));
        let mut handles = Vec::with_capacity(PRODUCERS);

        for i in 0..PRODUCERS {
            let client = PgStreamClient::connect(addr).await?;
            let topic = topics[i % TOPICS].clone();
            let payload = payload.clone();
            let barrier = Arc::clone(&barrier);
            handles.push(tokio::spawn(async move {
                client
                    .publish(&topic, PublishMessage::new(payload.clone()))
                    .await?;
                barrier.wait().await;

                let mut local = Vec::with_capacity(PER_PRODUCER);
                for _ in 0..PER_PRODUCER {
                    let t0 = Instant::now();
                    client
                        .publish(&topic, PublishMessage::new(payload.clone()))
                        .await?;
                    local.push(t0.elapsed());
                }
                Ok::<Vec<Duration>, ClientError>(local)
            }));
        }

        barrier.wait().await;
        let wall_start = Instant::now();
        let mut samples = Vec::with_capacity(TOTAL);
        for h in handles {
            samples.extend(h.await??);
        }
        let wall_elapsed = wall_start.elapsed();

        let res = summarize(
            "Concurrent publish (4 topics, 8 producers)",
            "publish",
            TOTAL,
            payload_bytes,
            wall_elapsed,
            samples,
        );
        print_progress(&res);
        results.push(res);
    }

    // -------------------------------------------------------------------------
    // Scenario 4a: Batched publish (100 × 50 = 5,000 msgs)
    // -------------------------------------------------------------------------
    {
        const BATCH_SIZE: usize = 100;
        const BATCHES: usize = 50;
        const TOTAL: usize = BATCH_SIZE * BATCHES;
        let topic = format!("{prefix}-s4a-batch100");
        admin.create_topic_if_not_exists(&topic, None).await?;
        created_topics.push(topic.clone());

        let template: Vec<PublishMessage> = (0..BATCH_SIZE)
            .map(|_| PublishMessage::new(payload.clone()))
            .collect();

        println!("[4a/6] Batched publish (batch={BATCH_SIZE} × {BATCHES} = {TOTAL} msgs)...");
        for _ in 0..2 {
            admin.publish_batch(&topic, template.clone()).await?;
        }

        let mut samples = Vec::with_capacity(BATCHES);
        let wall_start = Instant::now();
        for _ in 0..BATCHES {
            let batch = template.clone();
            let t0 = Instant::now();
            admin.publish_batch(&topic, batch).await?;
            samples.push(t0.elapsed());
        }
        let wall_elapsed = wall_start.elapsed();

        let res = summarize(
            "Batched publish (batch=100 × 50)",
            "batch",
            TOTAL,
            payload_bytes,
            wall_elapsed,
            samples,
        );
        print_progress(&res);
        results.push(res);
    }

    // -------------------------------------------------------------------------
    // Scenario 4b: Batched publish (500 × 20 = 10,000 msgs) — reused by Scenario 6
    // -------------------------------------------------------------------------
    let topic_4b = format!("{prefix}-s4b-batch500");
    const S4B_BATCH_SIZE: usize = 500;
    const S4B_BATCHES: usize = 20;
    const S4B_TOTAL: usize = S4B_BATCH_SIZE * S4B_BATCHES;
    {
        let warmup_topic = format!("{prefix}-s4b-warmup");
        admin
            .create_topic_if_not_exists(&warmup_topic, None)
            .await?;
        created_topics.push(warmup_topic.clone());

        admin.create_topic_if_not_exists(&topic_4b, None).await?;
        created_topics.push(topic_4b.clone());

        let template: Vec<PublishMessage> = (0..S4B_BATCH_SIZE)
            .map(|_| PublishMessage::new(payload.clone()))
            .collect();

        println!(
            "[4b/6] Batched publish (batch={S4B_BATCH_SIZE} × {S4B_BATCHES} = {S4B_TOTAL} msgs)..."
        );
        // Warmup on separate topic so `topic_4b` contains exactly 10,000 records at offsets 0..10_000.
        admin.publish_batch(&warmup_topic, template.clone()).await?;

        let mut samples = Vec::with_capacity(S4B_BATCHES);
        let wall_start = Instant::now();
        for _ in 0..S4B_BATCHES {
            let batch = template.clone();
            let t0 = Instant::now();
            admin.publish_batch(&topic_4b, batch).await?;
            samples.push(t0.elapsed());
        }
        let wall_elapsed = wall_start.elapsed();

        let res = summarize(
            "Batched publish (batch=500 × 20)",
            "batch",
            S4B_TOTAL,
            payload_bytes,
            wall_elapsed,
            samples,
        );
        print_progress(&res);
        results.push(res);
    }

    // -------------------------------------------------------------------------
    // Scenario 5: End-to-End Publish -> Long-Poll Consumer wakeup (LISTEN/NOTIFY)
    // -------------------------------------------------------------------------
    {
        const WARMUP: u64 = 10;
        const ITERS: u64 = 200;
        const TOTAL_ROUNDS: u64 = WARMUP + ITERS;

        let topic = format!("{prefix}-s5-e2e-wakeup");
        admin.create_topic_if_not_exists(&topic, None).await?;
        created_topics.push(topic.clone());

        println!(
            "[5/6] End-to-end Publish -> Long-Poll Consumer wakeup ({ITERS} round-trips, 2 TCP clients)..."
        );

        let producer_client = PgStreamClient::connect(addr).await?;
        let consumer_client = PgStreamClient::connect(addr).await?;

        let (ready_tx, mut ready_rx) = mpsc::channel::<u64>(1);
        let (done_tx, mut done_rx) = mpsc::channel::<(u64, Instant)>(1);

        let consumer_topic = topic.clone();
        let consumer_task = tokio::spawn(async move {
            for expected_offset in 0..TOTAL_ROUNDS {
                ready_tx
                    .send(expected_offset)
                    .await
                    .map_err(|_| ClientError::ConnectionClosed)?;
                let batch = consumer_client
                    .fetch(&consumer_topic, expected_offset, 1, Duration::from_secs(5))
                    .await?;
                let received_at = Instant::now();
                if batch.records.len() != 1 || batch.records[0].offset != expected_offset {
                    return Err(ClientError::InvalidArgument(format!(
                        "expected offset {expected_offset}, got {} records",
                        batch.records.len()
                    )));
                }
                done_tx
                    .send((expected_offset, received_at))
                    .await
                    .map_err(|_| ClientError::ConnectionClosed)?;
            }
            Ok::<(), ClientError>(())
        });

        let mut samples = Vec::with_capacity(ITERS as usize);

        for round in 0..TOTAL_ROUNDS {
            let expected = ready_rx
                .recv()
                .await
                .ok_or("consumer task stopped unexpectedly")?;
            assert_eq!(expected, round);

            // Brief pause so the consumer's Fetch frame arrives at the broker and parks on
            // `TopicNotifier` before the producer publishes.
            tokio::time::sleep(Duration::from_millis(2)).await;

            let pub_start = Instant::now();
            producer_client
                .publish(&topic, PublishMessage::new(payload.clone()))
                .await?;
            let (got_offset, received_at) = done_rx
                .recv()
                .await
                .ok_or("consumer task exited before delivering record")?;
            assert_eq!(got_offset, round);

            if round >= WARMUP {
                samples.push(received_at.saturating_duration_since(pub_start));
            }
        }

        consumer_task.await??;
        let active_elapsed: Duration = samples.iter().copied().sum();

        let res = summarize(
            "E2E Publish -> Long-Poll Wakeup (200 RT)",
            "e2e",
            ITERS as usize,
            payload_bytes,
            active_elapsed,
            samples,
        );
        print_progress(&res);
        results.push(res);
    }

    // -------------------------------------------------------------------------
    // Scenario 6: Consumer catch-up read throughput (drain 10,000 msgs in batches of 500)
    // -------------------------------------------------------------------------
    {
        const READ_BATCH: u32 = 500;
        let reader = PgStreamClient::connect(addr).await?;

        println!(
            "[6/6] Consumer catch-up read throughput ({S4B_TOTAL} msgs, batch={READ_BATCH})..."
        );

        // Warmup fetch (1 record, discarded)
        let _ = reader.fetch(&topic_4b, 0, 1, Duration::ZERO).await?;

        let mut samples = Vec::with_capacity(S4B_BATCHES);
        let mut offset = 0u64;
        let mut total_read = 0usize;
        let wall_start = Instant::now();

        while total_read < S4B_TOTAL {
            let t0 = Instant::now();
            let batch = reader
                .fetch(&topic_4b, offset, READ_BATCH, Duration::ZERO)
                .await?;
            samples.push(t0.elapsed());

            if batch.records.is_empty() {
                return Err(format!(
                    "catch-up read stopped early at {total_read}/{S4B_TOTAL} records"
                )
                .into());
            }
            total_read += batch.records.len();
            offset = batch.records.last().unwrap().offset + 1;
        }
        let wall_elapsed = wall_start.elapsed();

        let res = summarize(
            "Consumer catch-up read (10k msgs, batch=500)",
            "fetch",
            total_read,
            payload_bytes,
            wall_elapsed,
            samples,
        );
        print_progress(&res);
        results.push(res);
    }

    Ok(results)
}

fn print_markdown_table(mode_label: &str, payload_bytes: usize, results: &[BenchResult]) {
    println!("\n### Benchmark Summary ({mode_label}, payload = {payload_bytes} B)\n");
    println!(
        "| Scenario | Messages | Throughput (msg/s) | Payload (MB/s) | p50 (ms) | p95 (ms) | p99 (ms) | Total (ms) |"
    );
    println!("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |");
    for r in results {
        println!(
            "| {} | {} | {:.1} | {:.2} | {:.2} | {:.2} | {:.2} | {:.1} |",
            r.name,
            r.total_messages,
            r.msg_per_sec(),
            r.mb_per_sec(),
            ms(r.p50),
            ms(r.p95),
            ms(r.p99),
            ms(r.total_elapsed),
        );
    }
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let args = parse_args();
    let (addr, broker, mode_label) = start_broker(&args.mode).await?;

    let mut created_topics = Vec::new();
    let run_result = run_benchmarks(&addr, args.payload_bytes, &mut created_topics).await;

    // Always clean up every temporary benchmark topic before shutting down the broker.
    if !created_topics.is_empty()
        && let Ok(cleanup_client) = PgStreamClient::connect(&addr).await
    {
        for topic in &created_topics {
            let _ = cleanup_client.delete_topic(topic).await;
        }
    }

    let shutdown_res = broker.shutdown().await;
    let results = run_result?;
    shutdown_res?;

    print_markdown_table(mode_label, args.payload_bytes, &results);
    Ok(())
}
