# Contributing to pgstream

Thanks for taking the time to contribute to `pgstream`!

Contributions of all kinds are welcome — bug reports, documentation improvements, tests, client ergonomics, and broker/storage enhancements.

## Code of Conduct

This project follows the [Rust Code of Conduct](https://www.rust-lang.org/policies/code-of-conduct). Please be respectful and constructive in issues, pull requests, and reviews.

## Opening Issues

- **Bug reports**: Please include a minimal reproduction or failing test case, your Rust version (`rustc --version`), PostgreSQL version (if applicable), and whether you used `PostgresStorage` or `MemoryStorage`.
- **Feature requests and protocol changes**: Open an issue before writing a large patch so we can discuss wire protocol backwards compatibility (`pgstream-protocol` v1) and API design.

## Submitting Pull Requests

1. Fork the repository and create a branch from `main`.
2. Keep changes focused on a single topic.
3. Read [ARCHITECTURE.md](ARCHITECTURE.md) before modifying wire framing, offset locking (`FOR UPDATE`), `LISTEN/NOTIFY` long-polling, or client offset commit logic.
4. Add unit and/or integration tests for new behavior and bug fixes.
5. Run the local formatting, lint, test, and package checks before pushing:

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace --all-targets
cargo test --workspace --doc
```

### Running PostgreSQL Integration Tests Locally

If your changes touch `crates/pgstream-server/src/storage/postgres.rs` or `migrations/`, run the live PostgreSQL integration test suite:

```bash
DATABASE_URL="postgres://postgres:postgres@localhost:5432/postgres" \
  cargo test -p pgstream-server --test postgres_integration -- --nocapture
```

### Verifying Crate Packaging

Verify that all 4 workspace crates list their expected files (including `README.md`, `LICENSE-MIT`, `LICENSE-APACHE`, and `migrations/0001_init.sql` in `pgstream-server`):

```bash
for pkg in pgstream-protocol pgstream-macros pgstream-server pgstream-client; do
  cargo package --list --allow-dirty -p "$pkg"
done
```

## Licensing

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in this project by you, as defined in the Apache-2.0 license, shall be dual-licensed under MIT and Apache-2.0, without any additional terms or conditions.
