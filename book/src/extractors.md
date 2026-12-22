# Extractors & Dependency Injection

Every parameter of a `#[listen(...)]` handler is extracted automatically via the `FromRecord` trait — in any order, with zero boilerplate.

## Built-In Extractors

| Extractor | Type | Behavior |
| --- | --- | --- |
| `Json<T>` | `T: serde::de::DeserializeOwned` | Parses `record.payload` with `serde_json::from_slice`. Implements `Deref`/`DerefMut` and `.into_inner()`. Invalid JSON returns `HandlerError::Deserialization`. |
| `Text` | `Text(pub String)` | Parses `record.payload` as UTF-8. Implements `Deref<Target = String>`, `AsRef<str>`, `Display`, `.into_inner()`. Invalid UTF-8 returns `HandlerError::Deserialization`. |
| `RawBytes` | `RawBytes(pub bytes::Bytes)` | Zero-copy clone of `record.payload`. Implements `Deref<Target = Bytes>`, `AsRef<[u8]>`, `.into_inner()`. |
| `Record` | `pgstream_client::Record` | Full protocol record (`offset`, `timestamp_ms`, `key`, `payload`, `headers`). |
| `MessageContext` | `pgstream_client::MessageContext` | Per-delivery metadata: `topic`, `group_id`, `offset`, `timestamp_ms`, `key`, `headers`, `attempt` (`0`-based retry counter), plus `.header(name)` and `.key_str()`. |
| `State<T>` | `T: Clone + Send + Sync + 'static` | Clones the typed value registered on `PgStreamApp::with_state`. Implements `Deref<Target = T>` and `.into_inner()`. Missing state fails fast with `HandlerError::MissingState`. |
| `Producer` | `pgstream_client::Producer` | Lightweight producer sharing the app's connection — ideal for chaining downstream events. |
| `PgStreamClient` | `pgstream_client::PgStreamClient` | Full underlying client for topic admin, custom `publish_batch`, or `fetch` operations. |

## Pattern Destructuring

`#[listen(...)]` preserves full Rust parameter patterns in the generated handler, so idiomatic tuple-struct destructuring works just like Axum:

```rust
use std::sync::Arc;
use pgstream_client::prelude::*;
use serde::Deserialize;

#[derive(Deserialize)]
struct PaymentEvent {
    payment_id: String,
    amount_cents: u64,
}

#[derive(Clone)]
struct AppConfig {
    region: String,
}

#[derive(Clone)]
struct LedgerPool;

#[listen("payments", group = "ledger")]
async fn record_payment(
    Json(event): Json<PaymentEvent>,
    State(cfg): State<AppConfig>,
    State(_pool): State<Arc<LedgerPool>>,
    ctx: MessageContext,
    producer: Producer,
) -> ListenerResult {
    let trace_id = ctx.header("x-trace-id").unwrap_or("none");
    println!(
        "[{}] payment={} amount={} trace={} offset={}",
        cfg.region, event.payment_id, event.amount_cents, trace_id, ctx.offset
    );

    producer
        .send_text("ledger-audit", format!("recorded:{}", event.payment_id))
        .await?;
    Ok(())
}
```

## Multi-Type Dependency Injection (`with_state`)

Call `.with_state(value)` as many times as you need with distinct concrete types:

```rust
use std::sync::Arc;
use pgstream_client::prelude::*;

async fn build_app(client: PgStreamClient) -> PgStreamApp {
    PgStreamApp::from_client(client)
        .with_state(AppConfig { region: "ap-southeast-1".to_string() })
        .with_state(Arc::new(LedgerPool))
        .listener(record_payment)
}
```

> **Note**: State is keyed by `std::any::TypeId`. If a handler extracts `State<Arc<MyDb>>`, register `Arc<MyDb>` (not bare `MyDb`). If a required state type was forgotten, `PgStreamApp::run` fails fast with a clear `ClientError::InvalidArgument` error naming the missing Rust type rather than silently retrying or losing messages.

## Return Types (`IntoHandlerResult`)

Handlers can return:
- `()` — always succeeds.
- `ListenerResult` (`Result<(), Box<dyn std::error::Error + Send + Sync>>`) — works with `?` on almost any Rust error type.
- `Result<(), E>` for **any** `E: std::fmt::Display` (such as `Result<(), ClientError>`, `Result<(), String>`, `Result<(), &'static str>`, or `anyhow::Result<()>`).

## Custom Extractors

You can implement `pgstream_client::FromRecord` for your own types (e.g., an authenticated tenant header or MessagePack/Protobuf decoder):

```rust
use pgstream_client::listener::{FromRecord, HandlerContext, HandlerError};

pub struct TraceId(pub String);

impl FromRecord for TraceId {
    fn from_record(ctx: &HandlerContext) -> Result<Self, HandlerError> {
        ctx.context()
            .header("x-trace-id")
            .map(|v| TraceId(v.to_string()))
            .ok_or_else(|| HandlerError::Deserialization("missing x-trace-id header".to_string()))
    }
}
```
