//! Procedural macros for [`pgstream`](https://github.com/shellrean/pgstream-rs).
//!
//! This crate provides the [`#[listen(...)]`](listen) attribute macro — inspired by Spring Boot's
//! `@KafkaListener` — which turns a plain `async fn` into a declarative message listener
//! registered with `pgstream_client::PgStreamApp`.
//!
//! > **Note:** Most applications should depend on `pgstream-client` rather than importing
//! > `pgstream-macros` directly. `pgstream-client` re-exports `#[listen]` at the crate root
//! > (`pgstream_client::listen`) and inside `pgstream_client::prelude::*`.
//!
//! # Option Reference
//!
//! The topic may be supplied either as the first positional string literal
//! (`#[listen("orders", ...)]`) or as a named option (`#[listen(topic = "orders", ...)]`).
//! All other options are optional:
//!
//! | Option | Type | Default | Description |
//! | --- | --- | --- | --- |
//! | `topic` | `&str` | *(required)* | Topic to consume from (first positional string or `topic = "..."`; must be non-empty). |
//! | `group` | `&str` | function name | Consumer group ID (must be non-empty). |
//! | `auto_create` | `bool` | `true` | Auto-create the topic if it does not exist yet. |
//! | `offset_reset` | `"earliest" \| "latest"` | `"earliest"` | Where to start when the group has no committed offset. |
//! | `max_batch_size` | `u32` | `100` | Maximum records fetched per poll (must be `> 0`). |
//! | `wait_timeout_ms` | `u32` | `5000` | Long-poll wait timeout in milliseconds (`0` disables long-polling). |
//! | `max_retries` | `u32` | `3` | Retry attempts on handler error before routing to DLQ or halting. |
//! | `retry_backoff_ms` | `u64` | `250` | Initial exponential retry backoff in milliseconds. |
//! | `dlq` | `&str` | `None` | Dead-letter queue topic for permanently failed records (must be non-empty). |
//! | `retention_ms` | `i64` | `None` | Retention period in milliseconds for auto-created topics (must be `> 0`). |
//! | `concurrency` | `usize` | `1` | Maximum records processed concurrently per batch (must be `> 0`). |
//!
//! # Examples
//!
//! ## Minimal listener
//!
//! Uses `"log_event"` as the consumer group name, auto-creates `"events"`, starts from
//! `"earliest"`, and accepts either `()` or `Result<(), E>` as the return type:
//!
//! ```rust,ignore
//! use pgstream_client::prelude::*;
//!
//! #[listen("events")]
//! async fn log_event(Text(body): Text) {
//!     println!("received: {body}");
//! }
//! ```
//!
//! ## Full options with extractors
//!
//! Parameters are extracted from each record via `FromRecord` (`Json<T>`, `Text`, `RawBytes`,
//! `Record`, `MessageContext`, `State<T>`, `Producer`, `PgStreamClient`):
//!
//! ```rust,ignore
//! use std::sync::Arc;
//! use pgstream_client::prelude::*;
//!
//! #[listen(
//!     "orders",
//!     group = "billing",
//!     auto_create = true,
//!     offset_reset = "earliest",
//!     max_batch_size = 50,
//!     wait_timeout_ms = 2_000,
//!     max_retries = 5,
//!     retry_backoff_ms = 250,
//!     dlq = "orders.dlq",
//!     retention_ms = 604_800_000,
//!     concurrency = 4,
//! )]
//! async fn handle_order(
//!     Json(order): Json<OrderCreated>,
//!     State(db): State<Arc<Db>>,
//!     ctx: MessageContext,
//!     producer: Producer,
//! ) -> ListenerResult {
//!     db.save_order(&order, ctx.offset).await?;
//!     producer.send_json("invoices", &order).await?;
//!     Ok(())
//! }
//!
//! // Register on PgStreamApp by passing the unit struct generated for `handle_order`:
//! // PgStreamApp::connect("127.0.0.1:9092")
//! //     .await?
//! //     .with_state(db)
//! //     .listener(handle_order)
//! //     .run_until_ctrl_c()
//! //     .await?;
//! ```
//!
//! ## Direct unit testing with `::call(...)`
//!
//! `#[listen(...)]` preserves the original function body as an associated `async fn call(...)`
//! with the same visibility and parameter patterns, so handlers can be unit-tested without a
//! running broker:
//!
//! ```rust,ignore
//! # use std::sync::Arc;
//! # use pgstream_client::prelude::*;
//! #[tokio::test]
//! async fn processes_order_without_broker() {
//!     let db = Arc::new(Db::in_memory());
//!     let order = OrderCreated { id: 42 };
//!
//!     handle_order::call(Json(order), State(db.clone()), ctx, producer)
//!         .await
//!         .unwrap();
//!
//!     assert!(db.contains(42));
//! }
//! ```

use proc_macro::TokenStream;
use proc_macro2::{Span, TokenStream as TokenStream2};
use quote::{format_ident, quote};
use syn::parse::{Parse, ParseStream};
use syn::{Attribute, FnArg, Ident, ItemFn, LitBool, LitInt, LitStr, Token, Type};

/// Marks an `async fn` as a `pgstream` message listener, inspired by Spring Boot's
/// `@KafkaListener`.
///
/// The macro transforms the annotated `async fn` into a unit struct of the same name and
/// visibility that implements `pgstream_client::listener::IntoListener` and exposes the
/// original function body as `Self::call(...)` for direct unit testing.
///
/// # Supported options
///
/// - Positional topic shorthand: `#[listen("orders")]` or `#[listen("orders", group = "billing")]`
/// - `topic = "..."`: Topic name (required either positionally or as a named option).
/// - `group = "..."`: Consumer group ID (defaults to the function name).
/// - `auto_create = true | false`: Automatically create the topic if missing (default: `true`).
/// - `offset_reset = "earliest" | "latest"`: Initial offset policy (default: `"earliest"`).
/// - `max_batch_size = 100`: Maximum records per fetch batch, must be `> 0` (default: `100`).
/// - `wait_timeout_ms = 5000`: Long-poll wait timeout in milliseconds (default: `5000`).
/// - `max_retries = 3`: Retry attempts on handler failure before DLQ/error (default: `3`).
/// - `retry_backoff_ms = 250`: Initial exponential retry backoff in milliseconds (default: `250`).
/// - `dlq = "orders.dlq"`: Optional dead-letter queue topic name (default: `None`).
/// - `retention_ms = 604_800_000`: Optional retention in milliseconds for auto-created topics,
///   must be `> 0` (default: `None`).
/// - `concurrency = 1`: Number of concurrent worker tasks, must be `> 0` (default: `1`).
///
/// # Example
///
/// ```rust,ignore
/// use pgstream_client::prelude::*;
///
/// #[listen("orders", group = "billing", dlq = "orders.dlq")]
/// async fn handle_order(
///     Json(order): Json<OrderCreated>,
///     State(db): State<Arc<Db>>,
///     ctx: MessageContext,
/// ) -> ListenerResult {
///     db.save_order(&order, ctx.offset).await?;
///     Ok(())
/// }
/// ```
#[proc_macro_attribute]
pub fn listen(attr: TokenStream, item: TokenStream) -> TokenStream {
    match expand_listen(attr.into(), item.into()) {
        Ok(tokens) => tokens.into(),
        Err(err) => err.to_compile_error().into(),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OffsetResetArg {
    Earliest,
    Latest,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ListenArgs {
    topic: String,
    group: Option<String>,
    auto_create: bool,
    offset_reset: OffsetResetArg,
    max_batch_size: u32,
    wait_timeout_ms: u32,
    max_retries: u32,
    retry_backoff_ms: u64,
    dlq: Option<String>,
    retention_ms: Option<i64>,
    concurrency: usize,
}

impl Parse for ListenArgs {
    fn parse(input: ParseStream<'_>) -> syn::Result<Self> {
        let mut topic: Option<String> = None;
        let mut group: Option<String> = None;
        let mut auto_create: Option<bool> = None;
        let mut offset_reset: Option<OffsetResetArg> = None;
        let mut max_batch_size: Option<u32> = None;
        let mut wait_timeout_ms: Option<u32> = None;
        let mut max_retries: Option<u32> = None;
        let mut retry_backoff_ms: Option<u64> = None;
        let mut dlq: Option<String> = None;
        let mut retention_ms: Option<i64> = None;
        let mut concurrency: Option<usize> = None;

        // Optional first positional string literal for topic.
        if input.peek(LitStr) {
            let lit: LitStr = input.parse()?;
            let val = lit.value();
            if val.trim().is_empty() {
                return Err(syn::Error::new_spanned(lit, "`topic` must not be empty"));
            }
            topic = Some(val);
            if !input.is_empty() {
                input.parse::<Token![,]>()?;
            }
        }

        while !input.is_empty() {
            if input.peek(LitStr) {
                let lit: LitStr = input.parse()?;
                return Err(syn::Error::new_spanned(
                    lit,
                    "unexpected positional string literal; only the first argument may be a \
                     positional topic, subsequent arguments must use `key = value` syntax",
                ));
            }

            let key: Ident = input.parse().map_err(|err| {
                syn::Error::new(
                    err.span(),
                    "expected a topic string literal (as first argument) or a `key = value` option",
                )
            })?;
            input.parse::<Token![=]>()?;

            match key.to_string().as_str() {
                "topic" => {
                    if topic.is_some() {
                        return Err(syn::Error::new_spanned(key, "duplicate `topic` attribute"));
                    }
                    let lit: LitStr = input.parse()?;
                    let val = lit.value();
                    if val.trim().is_empty() {
                        return Err(syn::Error::new_spanned(lit, "`topic` must not be empty"));
                    }
                    topic = Some(val);
                }
                "group" => {
                    if group.is_some() {
                        return Err(syn::Error::new_spanned(key, "duplicate `group` attribute"));
                    }
                    let lit: LitStr = input.parse()?;
                    let val = lit.value();
                    if val.trim().is_empty() {
                        return Err(syn::Error::new_spanned(lit, "`group` must not be empty"));
                    }
                    group = Some(val);
                }
                "auto_create" => {
                    if auto_create.is_some() {
                        return Err(syn::Error::new_spanned(
                            key,
                            "duplicate `auto_create` attribute",
                        ));
                    }
                    let lit: LitBool = input.parse()?;
                    auto_create = Some(lit.value());
                }
                "offset_reset" => {
                    if offset_reset.is_some() {
                        return Err(syn::Error::new_spanned(
                            key,
                            "duplicate `offset_reset` attribute",
                        ));
                    }
                    let lit: LitStr = input.parse()?;
                    offset_reset = Some(match lit.value().as_str() {
                        "earliest" => OffsetResetArg::Earliest,
                        "latest" => OffsetResetArg::Latest,
                        other => {
                            return Err(syn::Error::new_spanned(
                                lit,
                                format!(
                                    "invalid `offset_reset` value \"{other}\"; expected \
                                     \"earliest\" or \"latest\""
                                ),
                            ));
                        }
                    });
                }
                "max_batch_size" => {
                    if max_batch_size.is_some() {
                        return Err(syn::Error::new_spanned(
                            key,
                            "duplicate `max_batch_size` attribute",
                        ));
                    }
                    let lit: LitInt = input.parse()?;
                    let val = lit.base10_parse::<u32>()?;
                    if val == 0 {
                        return Err(syn::Error::new_spanned(
                            lit,
                            "`max_batch_size` must be greater than 0",
                        ));
                    }
                    max_batch_size = Some(val);
                }
                "wait_timeout_ms" => {
                    if wait_timeout_ms.is_some() {
                        return Err(syn::Error::new_spanned(
                            key,
                            "duplicate `wait_timeout_ms` attribute",
                        ));
                    }
                    let lit: LitInt = input.parse()?;
                    wait_timeout_ms = Some(lit.base10_parse::<u32>()?);
                }
                "max_retries" => {
                    if max_retries.is_some() {
                        return Err(syn::Error::new_spanned(
                            key,
                            "duplicate `max_retries` attribute",
                        ));
                    }
                    let lit: LitInt = input.parse()?;
                    max_retries = Some(lit.base10_parse::<u32>()?);
                }
                "retry_backoff_ms" => {
                    if retry_backoff_ms.is_some() {
                        return Err(syn::Error::new_spanned(
                            key,
                            "duplicate `retry_backoff_ms` attribute",
                        ));
                    }
                    let lit: LitInt = input.parse()?;
                    retry_backoff_ms = Some(lit.base10_parse::<u64>()?);
                }
                "dlq" => {
                    if dlq.is_some() {
                        return Err(syn::Error::new_spanned(key, "duplicate `dlq` attribute"));
                    }
                    let lit: LitStr = input.parse()?;
                    let val = lit.value();
                    if val.trim().is_empty() {
                        return Err(syn::Error::new_spanned(lit, "`dlq` must not be empty"));
                    }
                    dlq = Some(val);
                }
                "retention_ms" => {
                    if retention_ms.is_some() {
                        return Err(syn::Error::new_spanned(
                            key,
                            "duplicate `retention_ms` attribute",
                        ));
                    }
                    if input.peek(Token![-]) {
                        let minus: Token![-] = input.parse()?;
                        let _lit: LitInt = input.parse()?;
                        return Err(syn::Error::new_spanned(
                            minus,
                            "`retention_ms` must be greater than 0",
                        ));
                    }
                    let lit: LitInt = input.parse()?;
                    let val = lit.base10_parse::<i64>()?;
                    if val <= 0 {
                        return Err(syn::Error::new_spanned(
                            lit,
                            "`retention_ms` must be greater than 0",
                        ));
                    }
                    retention_ms = Some(val);
                }
                "concurrency" => {
                    if concurrency.is_some() {
                        return Err(syn::Error::new_spanned(
                            key,
                            "duplicate `concurrency` attribute",
                        ));
                    }
                    let lit: LitInt = input.parse()?;
                    let val = lit.base10_parse::<usize>()?;
                    if val == 0 {
                        return Err(syn::Error::new_spanned(
                            lit,
                            "`concurrency` must be greater than 0",
                        ));
                    }
                    concurrency = Some(val);
                }
                unknown => {
                    return Err(syn::Error::new_spanned(
                        key,
                        format!(
                            "unknown #[listen] attribute `{unknown}`; supported attributes are: \
                             topic, group, auto_create, offset_reset, max_batch_size, \
                             wait_timeout_ms, max_retries, retry_backoff_ms, dlq, retention_ms, \
                             concurrency"
                        ),
                    ));
                }
            }

            if !input.is_empty() {
                input.parse::<Token![,]>()?;
            }
        }

        let topic = topic.ok_or_else(|| {
            syn::Error::new(
                Span::call_site(),
                "#[listen] requires a topic, e.g. `#[listen(\"orders\")]` or \
                 `#[listen(topic = \"orders\")]`",
            )
        })?;

        Ok(Self {
            topic,
            group,
            auto_create: auto_create.unwrap_or(true),
            offset_reset: offset_reset.unwrap_or(OffsetResetArg::Earliest),
            max_batch_size: max_batch_size.unwrap_or(100),
            wait_timeout_ms: wait_timeout_ms.unwrap_or(5000),
            max_retries: max_retries.unwrap_or(3),
            retry_backoff_ms: retry_backoff_ms.unwrap_or(250),
            dlq,
            retention_ms,
            concurrency: concurrency.unwrap_or(1),
        })
    }
}

fn validate_fn(func: &ItemFn) -> syn::Result<Vec<&Type>> {
    if func.sig.asyncness.is_none() {
        return Err(syn::Error::new_spanned(
            func.sig.fn_token,
            "#[listen] handler must be an `async fn`",
        ));
    }

    if let Some(constness) = &func.sig.constness {
        return Err(syn::Error::new_spanned(
            constness,
            "#[listen] handler cannot be `const`",
        ));
    }

    if let Some(unsafety) = &func.sig.unsafety {
        return Err(syn::Error::new_spanned(
            unsafety,
            "#[listen] handler cannot be `unsafe`",
        ));
    }

    if let Some(abi) = &func.sig.abi {
        return Err(syn::Error::new_spanned(
            abi,
            "#[listen] handler cannot specify an explicit ABI",
        ));
    }

    if !func.sig.generics.params.is_empty() || func.sig.generics.where_clause.is_some() {
        return Err(syn::Error::new_spanned(
            &func.sig.generics,
            "#[listen] handler cannot have generic parameters",
        ));
    }

    if let Some(variadic) = &func.sig.variadic {
        return Err(syn::Error::new_spanned(
            variadic,
            "#[listen] handler cannot be variadic",
        ));
    }

    let mut param_types = Vec::with_capacity(func.sig.inputs.len());
    for input in &func.sig.inputs {
        match input {
            FnArg::Receiver(recv) => {
                return Err(syn::Error::new_spanned(
                    recv,
                    "#[listen] handler cannot take a `self` receiver; use a free `async fn`",
                ));
            }
            FnArg::Typed(pat_type) => {
                if matches!(pat_type.ty.as_ref(), Type::ImplTrait(_)) {
                    return Err(syn::Error::new_spanned(
                        &pat_type.ty,
                        "#[listen] handler parameters must use concrete types (cannot use `impl Trait`)",
                    ));
                }
                param_types.push(pat_type.ty.as_ref());
            }
        }
    }

    Ok(param_types)
}

fn partition_attrs(attrs: &[Attribute]) -> (Vec<&Attribute>, Vec<&Attribute>, Vec<&Attribute>) {
    let mut cfg_attrs = Vec::new();
    let mut struct_attrs = Vec::new();
    let mut fn_attrs = Vec::new();

    for attr in attrs {
        if attr.path().is_ident("cfg") {
            cfg_attrs.push(attr);
        } else if attr.path().is_ident("doc") || attr.path().is_ident("deprecated") {
            struct_attrs.push(attr);
        } else if attr.path().is_ident("allow") {
            struct_attrs.push(attr);
            fn_attrs.push(attr);
        } else {
            fn_attrs.push(attr);
        }
    }

    (cfg_attrs, struct_attrs, fn_attrs)
}

fn expand_listen(attr: TokenStream2, item: TokenStream2) -> syn::Result<TokenStream2> {
    let args: ListenArgs = syn::parse2(attr)?;
    let func: ItemFn = syn::parse2(item)?;
    let param_types = validate_fn(&func)?;

    let vis = &func.vis;
    let fn_name = &func.sig.ident;
    let fn_inputs = &func.sig.inputs;
    let fn_output = &func.sig.output;
    let fn_body = &func.block;

    let (cfg_attrs, struct_attrs, fn_attrs) = partition_attrs(&func.attrs);

    let topic = &args.topic;
    let raw_ident = fn_name.to_string();
    let default_group = raw_ident.trim_start_matches("r#");
    let group_id = args.group.as_deref().unwrap_or(default_group);
    let auto_create_topic = args.auto_create;
    let topic_retention_ms = match args.retention_ms {
        Some(ms) => quote! { ::std::option::Option::Some(#ms) },
        None => quote! { ::std::option::Option::None },
    };
    let offset_reset = match args.offset_reset {
        OffsetResetArg::Earliest => quote! { ::pgstream_client::OffsetReset::Earliest },
        OffsetResetArg::Latest => quote! { ::pgstream_client::OffsetReset::Latest },
    };
    let max_batch_size = args.max_batch_size;
    let wait_timeout_ms = args.wait_timeout_ms;
    let max_retries = args.max_retries;
    let retry_backoff_ms = args.retry_backoff_ms;
    let dlq_topic = match &args.dlq {
        Some(dlq) => quote! { ::std::option::Option::Some(::std::string::String::from(#dlq)) },
        None => quote! { ::std::option::Option::None },
    };
    let concurrency = args.concurrency;

    let arg_idents: Vec<Ident> = (0..param_types.len())
        .map(|i| format_ident!("__arg_{i}"))
        .collect();

    let extractions = arg_idents
        .iter()
        .zip(param_types.iter())
        .map(|(ident, ty)| {
            quote! {
                let #ident = <#ty as ::pgstream_client::listener::FromRecord>::from_record(&__ctx)?;
            }
        });

    let handler_closure = if arg_idents.is_empty() {
        quote! {
            ::std::sync::Arc::new(|_: ::pgstream_client::listener::HandlerContext| {
                ::std::boxed::Box::pin(async move {
                    ::pgstream_client::listener::IntoHandlerResult::into_handler_result(
                        Self::call().await,
                    )
                })
            })
        }
    } else {
        quote! {
            ::std::sync::Arc::new(|__ctx: ::pgstream_client::listener::HandlerContext| {
                ::std::boxed::Box::pin(async move {
                    #(#extractions)*
                    ::std::mem::drop(__ctx);
                    ::pgstream_client::listener::IntoHandlerResult::into_handler_result(
                        Self::call(#(#arg_idents),*).await,
                    )
                })
            })
        }
    };

    Ok(quote! {
        #(#cfg_attrs)*
        #(#struct_attrs)*
        #[allow(non_camel_case_types)]
        #vis struct #fn_name;

        #(#cfg_attrs)*
        impl #fn_name {
            #(#fn_attrs)*
            #vis async fn call(#fn_inputs) #fn_output #fn_body
        }

        #(#cfg_attrs)*
        impl ::pgstream_client::listener::IntoListener for #fn_name {
            fn into_listener(self) -> ::pgstream_client::listener::ListenerRegistration {
                let spec = ::pgstream_client::listener::ListenerSpec {
                    topic: ::std::string::String::from(#topic),
                    group_id: ::std::string::String::from(#group_id),
                    auto_create_topic: #auto_create_topic,
                    topic_retention_ms: #topic_retention_ms,
                    offset_reset: #offset_reset,
                    max_batch_size: #max_batch_size,
                    wait_timeout_ms: #wait_timeout_ms,
                    max_retries: #max_retries,
                    retry_backoff_ms: #retry_backoff_ms,
                    dlq_topic: #dlq_topic,
                    concurrency: #concurrency,
                };
                ::pgstream_client::listener::ListenerRegistration::new(spec, #handler_closure)
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_positional_topic_defaults() {
        let args: ListenArgs = syn::parse2(quote! { "orders" }).unwrap();
        assert_eq!(args.topic, "orders");
        assert_eq!(args.group, None);
        assert!(args.auto_create);
        assert_eq!(args.offset_reset, OffsetResetArg::Earliest);
        assert_eq!(args.max_batch_size, 100);
        assert_eq!(args.wait_timeout_ms, 5000);
        assert_eq!(args.max_retries, 3);
        assert_eq!(args.retry_backoff_ms, 250);
        assert_eq!(args.dlq, None);
        assert_eq!(args.retention_ms, None);
        assert_eq!(args.concurrency, 1);
    }

    #[test]
    fn parse_positional_topic_with_trailing_comma() {
        let args: ListenArgs = syn::parse2(quote! { "orders", }).unwrap();
        assert_eq!(args.topic, "orders");
    }

    #[test]
    fn parse_positional_topic_with_all_options() {
        let args: ListenArgs = syn::parse2(quote! {
            "orders",
            group = "billing",
            auto_create = false,
            offset_reset = "latest",
            max_batch_size = 50,
            wait_timeout_ms = 1000,
            max_retries = 5,
            retry_backoff_ms = 500,
            dlq = "orders.dlq",
            retention_ms = 604_800_000,
            concurrency = 4,
        })
        .unwrap();

        assert_eq!(args.topic, "orders");
        assert_eq!(args.group.as_deref(), Some("billing"));
        assert!(!args.auto_create);
        assert_eq!(args.offset_reset, OffsetResetArg::Latest);
        assert_eq!(args.max_batch_size, 50);
        assert_eq!(args.wait_timeout_ms, 1000);
        assert_eq!(args.max_retries, 5);
        assert_eq!(args.retry_backoff_ms, 500);
        assert_eq!(args.dlq.as_deref(), Some("orders.dlq"));
        assert_eq!(args.retention_ms, Some(604_800_000));
        assert_eq!(args.concurrency, 4);
    }

    #[test]
    fn parse_named_topic_in_any_order() {
        let args: ListenArgs = syn::parse2(quote! {
            group = "billing",
            topic = "orders",
            wait_timeout_ms = 0,
            max_retries = 0,
            retry_backoff_ms = 0,
        })
        .unwrap();

        assert_eq!(args.topic, "orders");
        assert_eq!(args.group.as_deref(), Some("billing"));
        assert_eq!(args.wait_timeout_ms, 0);
        assert_eq!(args.max_retries, 0);
        assert_eq!(args.retry_backoff_ms, 0);
    }

    #[test]
    fn error_on_missing_topic() {
        let err = syn::parse2::<ListenArgs>(quote! {}).unwrap_err();
        assert!(err.to_string().contains("requires a topic"));

        let err = syn::parse2::<ListenArgs>(quote! { group = "billing" }).unwrap_err();
        assert!(err.to_string().contains("requires a topic"));
    }

    #[test]
    fn error_on_empty_string_fields() {
        let err = syn::parse2::<ListenArgs>(quote! { "" }).unwrap_err();
        assert!(err.to_string().contains("`topic` must not be empty"));

        let err = syn::parse2::<ListenArgs>(quote! { topic = "   " }).unwrap_err();
        assert!(err.to_string().contains("`topic` must not be empty"));

        let err = syn::parse2::<ListenArgs>(quote! { "orders", group = "" }).unwrap_err();
        assert!(err.to_string().contains("`group` must not be empty"));

        let err = syn::parse2::<ListenArgs>(quote! { "orders", dlq = " " }).unwrap_err();
        assert!(err.to_string().contains("`dlq` must not be empty"));
    }

    #[test]
    fn error_on_duplicate_keys() {
        let err = syn::parse2::<ListenArgs>(quote! { "orders", topic = "other" }).unwrap_err();
        assert!(err.to_string().contains("duplicate `topic`"));

        let err =
            syn::parse2::<ListenArgs>(quote! { "orders", group = "a", group = "b" }).unwrap_err();
        assert!(err.to_string().contains("duplicate `group`"));

        let err =
            syn::parse2::<ListenArgs>(quote! { "orders", auto_create = true, auto_create = false })
                .unwrap_err();
        assert!(err.to_string().contains("duplicate `auto_create`"));

        let err = syn::parse2::<ListenArgs>(quote! { "orders", concurrency = 1, concurrency = 2 })
            .unwrap_err();
        assert!(err.to_string().contains("duplicate `concurrency`"));
    }

    #[test]
    fn error_on_unknown_key() {
        let err = syn::parse2::<ListenArgs>(quote! { "orders", partitions = 3 }).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("unknown #[listen] attribute `partitions`"));
        assert!(msg.contains("supported attributes"));
    }

    #[test]
    fn error_on_second_positional_argument() {
        let err = syn::parse2::<ListenArgs>(quote! { "orders", "billing" }).unwrap_err();
        assert!(
            err.to_string()
                .contains("unexpected positional string literal")
        );
    }

    #[test]
    fn error_on_invalid_offset_reset() {
        let err =
            syn::parse2::<ListenArgs>(quote! { "orders", offset_reset = "beginning" }).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("invalid `offset_reset`"));
        assert!(msg.contains("earliest"));
        assert!(msg.contains("latest"));
    }

    #[test]
    fn error_on_zero_concurrency_or_batch_size() {
        let err = syn::parse2::<ListenArgs>(quote! { "orders", concurrency = 0 }).unwrap_err();
        assert!(
            err.to_string()
                .contains("`concurrency` must be greater than 0")
        );

        let err = syn::parse2::<ListenArgs>(quote! { "orders", max_batch_size = 0 }).unwrap_err();
        assert!(
            err.to_string()
                .contains("`max_batch_size` must be greater than 0")
        );
    }

    #[test]
    fn error_on_non_positive_retention_ms() {
        let err = syn::parse2::<ListenArgs>(quote! { "orders", retention_ms = 0 }).unwrap_err();
        assert!(
            err.to_string()
                .contains("`retention_ms` must be greater than 0")
        );

        let err = syn::parse2::<ListenArgs>(quote! { "orders", retention_ms = -1000 }).unwrap_err();
        assert!(
            err.to_string()
                .contains("`retention_ms` must be greater than 0")
        );
    }

    #[test]
    fn error_on_non_async_fn() {
        let err = expand_listen(
            quote! { "orders" },
            quote! {
                fn handle_order() {}
            },
        )
        .unwrap_err();
        assert!(err.to_string().contains("must be an `async fn`"));
    }

    #[test]
    fn error_on_self_receiver() {
        let err = expand_listen(
            quote! { "orders" },
            quote! {
                async fn handle_order(&self, record: Record) {}
            },
        )
        .unwrap_err();
        assert!(err.to_string().contains("cannot take a `self` receiver"));
    }

    #[test]
    fn error_on_generic_params() {
        let err = expand_listen(
            quote! { "orders" },
            quote! {
                async fn handle_order<T>(payload: Json<T>) {}
            },
        )
        .unwrap_err();
        assert!(err.to_string().contains("cannot have generic parameters"));
    }

    #[test]
    fn error_on_where_clause() {
        let err = expand_listen(
            quote! { "orders" },
            quote! {
                async fn handle_order() where (): Send {}
            },
        )
        .unwrap_err();
        assert!(err.to_string().contains("cannot have generic parameters"));
    }

    #[test]
    fn error_on_impl_trait_param() {
        let err = expand_listen(
            quote! { "orders" },
            quote! {
                async fn handle_order(x: impl Clone) {}
            },
        )
        .unwrap_err();
        assert!(err.to_string().contains("concrete types"));
    }

    #[test]
    fn expand_zero_params_unit_return_defaults_group_to_fn_name() {
        let out = expand_listen(
            quote! { "ticks" },
            quote! {
                /// Handles periodic ticks.
                async fn on_tick() {
                    println!("tick");
                }
            },
        )
        .unwrap();

        let rendered = out.to_string();
        assert!(rendered.contains("struct on_tick ;"));
        assert!(rendered.contains("async fn call ()"));
        assert!(rendered.contains("topic : :: std :: string :: String :: from (\"ticks\")"));
        assert!(rendered.contains("group_id : :: std :: string :: String :: from (\"on_tick\")"));
        assert!(rendered.contains("auto_create_topic : true"));
        assert!(rendered.contains("topic_retention_ms : :: std :: option :: Option :: None"));
        assert!(rendered.contains("offset_reset : :: pgstream_client :: OffsetReset :: Earliest"));
        assert!(rendered.contains("dlq_topic : :: std :: option :: Option :: None"));
        assert!(rendered.contains("Self :: call () . await"));
        assert!(rendered.contains("IntoHandlerResult :: into_handler_result"));
    }

    #[test]
    fn expand_pattern_params_and_all_options() {
        let out = expand_listen(
            quote! {
                "orders",
                group = "billing",
                auto_create = false,
                offset_reset = "latest",
                max_batch_size = 25,
                wait_timeout_ms = 2000,
                max_retries = 4,
                retry_backoff_ms = 100,
                dlq = "orders.dlq",
                retention_ms = 86_400_000,
                concurrency = 3
            },
            quote! {
                /// Processes orders.
                #[cfg(feature = "orders")]
                #[allow(unused_variables)]
                pub async fn handle_order(
                    Json(order): Json<OrderCreated>,
                    State(db): State<Arc<Db>>,
                    _ctx: MessageContext,
                ) -> ListenerResult {
                    Ok(())
                }
            },
        )
        .unwrap();

        // Ensure generated tokens parse cleanly as a valid Rust file!
        let parsed: syn::File = syn::parse2(out.clone()).expect("expanded code must be valid Rust");
        assert_eq!(parsed.items.len(), 3);

        let rendered = out.to_string();
        assert!(rendered.contains("pub struct handle_order ;"));
        assert!(rendered.contains("pub async fn call (Json (order) : Json < OrderCreated > , State (db) : State < Arc < Db > > , _ctx : MessageContext ,) -> ListenerResult"));
        assert!(rendered.contains("let __arg_0 = < Json < OrderCreated > as :: pgstream_client :: listener :: FromRecord > :: from_record (& __ctx) ? ;"));
        assert!(rendered.contains("let __arg_1 = < State < Arc < Db > > as :: pgstream_client :: listener :: FromRecord > :: from_record (& __ctx) ? ;"));
        assert!(rendered.contains("let __arg_2 = < MessageContext as :: pgstream_client :: listener :: FromRecord > :: from_record (& __ctx) ? ;"));
        assert!(rendered.contains("Self :: call (__arg_0 , __arg_1 , __arg_2) . await"));
        assert!(rendered.contains("offset_reset : :: pgstream_client :: OffsetReset :: Latest"));
        assert!(rendered.contains("dlq_topic : :: std :: option :: Option :: Some (:: std :: string :: String :: from (\"orders.dlq\"))"));
        assert!(
            rendered
                .contains("topic_retention_ms : :: std :: option :: Option :: Some (86400000i64)")
        );
        assert!(rendered.contains("concurrency : 3usize"));

        // `#[cfg(...)]` must be propagated to all 3 generated items.
        assert_eq!(
            rendered.matches("# [cfg (feature = \"orders\")]").count(),
            3
        );
    }

    #[test]
    fn expand_raw_ident_and_non_fn_error() {
        let out = expand_listen(
            quote! { "events" },
            quote! {
                pub(crate) async fn r#match() {}
            },
        )
        .unwrap();
        let rendered = out.to_string();
        assert!(rendered.contains("pub (crate) struct r#match ;"));
        assert!(rendered.contains("group_id : :: std :: string :: String :: from (\"match\")"));

        let err = expand_listen(quote! { "events" }, quote! { struct NotAFn; }).unwrap_err();
        assert!(err.to_string().contains("expected `fn`"));
    }
}
