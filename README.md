# reth-ext

Simulating against the head of the chain usually costs an RPC round trip for
every account, slot and contract you touch, and hands back an answer that was
stale before it arrived. **reth-ext moves the state into your process instead:**
an ExEx streams every canonical-state notification out of a
[reth](https://github.com/paradigmxyz/reth) node over gRPC, and a
`revm::DatabaseRef` applies the diffs in memory — so `basic_ref` and
`storage_ref` become hash-map reads at the current block, with no network on the
hot path. You see the tip move the instant the node commits it, reorgs revert and
re-apply cleanly, and when the sim cannot prove which block it is standing on it
errors instead of handing you a plausible wrong number.

Nothing here is chain-strategy code — it is the plumbing under it.

```
               reth node                                     your process
  ┌───────────────────────────────┐               ┌────────────────────────────────┐
  │ EthereumNode::default()       │               │ rex-cons                       │
  │   └ ExEx "reth-rex-ext"       │               │   reconnect + rex-wire decode  │
  │       canonical_state_stream  │───── :10000 ─►│              │                 │
  │                               │               │              ▼                 │
  │                               │               │ rex-sim                        │
  │ http rpc                      │               │   StateSnapshot @ tip          │
  │                               │◄──── :8545 ───│   impl revm::DatabaseRef       │
  │                               │               │              │                 │
  └───────────────────────────────┘               │              ▼                 │
                                                  │            revm                │
                                                  └────────────────────────────────┘
```

The `:8545` arrow is the cold path. It fires once per account, slot or bytecode
the sim has never seen, and never again while that entry stays live — everything
after that comes from the stream.

## The crates

| crate | what it is |
| --- | --- |
| [`reth-rex`](crates/reth-rex) | A reth node binary — stock `EthereumNode`, plus one ExEx that forwards every `CanonStateNotification` (commit and reorg) as a `rex-wire` frame over a gRPC stream on `:10000`; `REX_LISTEN` moves the port. A second call, `SubscribeExecuted`, sends each block earlier and promises less, see [docs/DESIGN.md](docs/DESIGN.md). |
| [`exex-proto`](crates/exex-proto) | The protobuf service both sides speak. Two rpcs, one message, one `bytes` field. |
| [`rex-cons`](crates/rex-cons) | The client. `subscribe(endpoint, handle) -> mpsc::Receiver<ExExNotification>` on a dedicated thread, with exponential-backoff reconnect and mid-stream decode-error recovery. `subscribe_executed` reads `SubscribeExecuted` the same way: each block once the node has executed it on top of its head, which it may never become. |
| [`rex-sim`](crates/rex-sim) | The state layer. Keeps a `StateSnapshot` at chain tip by applying each notification's `ExecutionOutcome`, hydrates whatever it has never seen from the node's RPC, and exposes it as a `revm::DatabaseRef`. |
| [`provider-ext`](crates/provider-ext) | Small alloy conveniences used alongside the above: `call_sol` / `call_raw` on any `Provider`, plus two async cache helpers. Independent of the rest. |

| [`rex-wire`](crates/rex-wire) | The stream format since 0.2: blocks (header RLP, raw transactions with sender, receipts) and the account, storage and code changes, in a layout built only from `alloy-primitives`. A `u32` format tag leads every frame. |
| [`rex-bridge`](crates/rex-bridge) | Reads the bincode stream of a `reth-rex` built on reth v2.3.0 and re-serves it as `rex-wire` frames on another port. `reth-rex` emits `rex-wire` itself since 0.4, so only a node still on the older build needs the bridge. |

`reth-rex` and `rex-cons` are deliberately tiny and boring. The substance is in
`rex-sim` — see [docs/DESIGN.md](docs/DESIGN.md).

## Why 0.2 changed the stream

Up to 0.1 the stream was reth's own `ExExNotification`, bincode-encoded. That
layout follows reth's internal types, so it changes when reth changes them: none
of 60 notifications captured from a v2.3.0 node decode with the types of reth
v2.12.1. A consumer left on the old build logs the decode error, skips the
message, and keeps serving the state of the last block it understood. Upgrading
the node therefore meant rebuilding and restarting every consumer at the same
moment.

`rex-wire` carries what `rex-sim` reads and nothing else, and none of it is a
reth type. On the same 60 notifications every account, slot, code, header,
transaction hash, sender, receipt and log is identical to the bincode stream;
frames are a third of the size and decode in 0.5 ms instead of 6 ms. From 0.2
`rex-cons` and `rex-sim` have no reth dependency at all, so the node's reth
version and a consumer's EVM version move independently.

```bash
cd crates/rex-bridge && cargo run --release -- http://127.0.0.1:10000 127.0.0.1:10011
```

`reth-rex` 0.4 sends these frames itself: point consumers straight at its port.
The bridge above is for a node that still runs the older build; behind it, point
them at the bridge's port. A consumer of 0.1 does not stop when it meets a 0.4
node, it logs the decode error and goes stale, so move the last one off before
the node is upgraded.

`rex-sim` needs exactly one of the
features `revm-40` and `revm-43`, matching the consumer's revm. A consumer that
stays on revm 40 because it also depends on reth v2.3.0 crates must keep its own
`alloy-rpc-types = "=2.0.5"` pin: 0.2 no longer carries it.

## Why not just use the RPC

You can, and `rex-sim` still does for cold state. The difference is what happens
per simulation:

- **State is local.** Once an account/slot has been touched it stays in the
  snapshot and is updated from execution outcomes, not re-fetched. A hot
  simulation does zero network I/O. Diffs for accounts and slots that were
  never touched are dropped, so the snapshot holds what you read, not
  everything the chain wrote since you attached; those are fetched at the
  snapshot's block on first touch.
- **You know when the ground moved.** Every applied notification bumps a
  generation counter. `StaticState::guard()` / `check_guard()` let you detect
  that the block changed underneath a simulation that was already in flight, so
  you can discard the result rather than act on a torn read.
- **Reorgs are events, not surprises.** `ChainReorged` drops what the old chain
  changed, applies the new one, and truncates receipt history. Everything neither
  chain touched stays in memory, up to a limit you can set (`most_accounts_kept`,
  `most_slots_kept`), so the next simulation does not start cold.
  A gap or a hash mismatch marks the snapshot `stale` and every read errors with
  `SimError::StaleState` until a clean commit re-establishes the tip — it never
  serves state it cannot prove.

## Quick start

### 1. Run the node

You need a synced execution client. `deploy/` builds reth-rex plus a Lighthouse
v8.3.2 beacon node sharing one engine-API JWT:

```bash
./deploy/setup.sh                                     # data dirs + JWT + deploy/.env
docker compose -f deploy/docker-compose.yml up -d --build
```

Exposed on loopback: `8545` (http rpc), `8546` (ws), `10000` (the ExEx stream),
`9001` (Reth metrics), `5052` (Beacon API), and `5054` (Lighthouse metrics).
Both metrics endpoints serve Prometheus data at `/metrics`.
`30303` and the Lighthouse p2p ports are the only public ones. Initial sync is
the usual multi-day affair. `deploy/reth.toml` prunes to what `rex-sim` actually
reads: sender recovery, transaction lookup, account/storage/bodies history all
keep a 10,064-block window, and receipts are dropped below the beacon deposit
contract's deployment block (11,052,984), keeping that contract's own logs.

The execution service has a 24-CPU quota. Reth uses the quota when sizing its
CPU-derived thread pools at startup; fixed-size pools retain their own limits.
Its RPC caches retain up to 1,000 blocks and 500 blocks' receipts, and the
cross-block execution cache has a 2 GiB budget. These defaults reduce retained
memory at the cost of more database reads on cache misses and less peak CPU
capacity. Use the metrics to assess memory and block-processing latency for
your workload. Docker allows three minutes for a graceful execution-node stop.

Reth 2.12 by default keeps up to 50 blocks in memory and writes the state trie
of the last 30 written blocks later, and it does not make up for that when it
stops: a clean restart then unwinds and re-executes for minutes. The three
`--engine.persistence-threshold`, `--engine.memory-block-buffer-target` and
`--engine.num-state-masking-blocks` settings in `deploy/reth.sh` write blocks at
once, as earlier versions did, and a restart at the tip takes seconds.

Upgrading Lighthouse from v8.2.x automatically migrates its database from schema
29 to 32. Preserve a recoverable database backup before upgrading; rolling back
requires an explicit database downgrade before switching binaries. See the
[Lighthouse upgrade notes](https://github.com/sigp/lighthouse/releases/tag/v8.3.0)
and [database migration guide](https://lighthouse-book.sigmaprime.io/advanced_database_migrations.html#how-to-apply-a-database-downgrade).

The bundled Lighthouse configuration uses `--disable-get-blobs` because the
current Reth pairing reports an unsupported fork for optional execution-layer
blob fetching. Lighthouse continues to retrieve data columns through consensus
P2P for data availability. This trades the execution-layer shortcut for network
traffic and potentially later data arrival.

It also passes `--hot-hdiff-buffer-cache-size=8`. At the default of 1 Lighthouse
rebuilds the base of each epoch's state diff from disk while it imports the first
block of the epoch, and the execution client gets its new head only afterwards.
Eight buffers hold the whole chain of bases, at roughly 350 MB each.

To point the ExEx at an existing node instead, `reth-rex` takes the same CLI as
`reth` — see `deploy/reth.sh`.

### 2. Consume the stream

```bash
cd crates/rex-cons
cargo run --release --example subscribe -- http://127.0.0.1:10000
```

Writes each notification to `artifacts/` as a `rex-wire` frame. Those files are the input
to `rex-sim`'s offline replay tests, so capture a few hundred blocks once and you
can iterate on state-transition logic with no node running.

### 3. Simulate against tip

```rust
use rex_sim::RexSim;
use rex_sim::state::StateValidity;
use revm::{Context, DatabaseRef, MainBuilder, MainContext};

let handle = tokio::runtime::Handle::current();
let canon_rx = rex_cons::subscribe("http://127.0.0.1:10000", &handle);

let mut sim = RexSim::builder()
    .rpc_endpoint("http://127.0.0.1:8545")
    .build();

// `ready` fires on the first notification applied; `updates` is a watch channel
// carrying (block, block_hash, generation) after every applied notification.
let (state, ready, mut updates) = sim.spawn(canon_rx);
let first_block = ready.await?;

loop {
    updates.changed().await?;
    let guard = state.guard();

    // `state` is a revm DatabaseRef. Read it directly, or hand it to revm.
    // Cold entries are fetched from the node's RPC transparently.
    let info = state.basic_ref(some_address)?;

    let mut evm = Context::mainnet().with_ref_db(&*state).build_mainnet();
    // …simulate…

    if state.check_guard(&guard) != StateValidity::Valid {
        continue; // tip moved mid-simulation; the result is stale
    }
}
```

Live version: [`crates/rex-sim/examples/live_update.rs`](crates/rex-sim/examples/live_update.rs).

## Examples

Run from inside the crate directory.

**rex-sim**

| example | what it does |
| --- | --- |
| `live_update` | Minimal loop: subscribe, spawn, print each tip advance. Start here. |
| `verify_changed_accounts` | Cross-checks the accounts the notification says changed against what the snapshot holds. |
| `parity` | **The correctness harness.** Re-executes every transaction of each incoming block against the snapshot with revm and diffs the outputs against the node's own `eth_call` and/or `eth_simulateV1` at that block. Writes a report with per-mode parity rates. `cargo run --release --example parity -- <rex> <rpc> [call\|simulate\|both]`. |
| `reorg_kept` | Compares every account and slot that survived a reorg with the node at the new tip. Reads what each block touched to fill the snapshot, and can rehearse a reorg on every nth block instead of waiting for one: that block and the one before it are replaced by the one before it alone, so whatever only the nth block changed has to be gone. `cargo run --release --example reorg_kept -- <rex> <rpc> <most slots> <rehearse every n blocks>`. |
| `bench_db` | Randomised read load over known mainnet contracts; reports hit rates and latency for the account/storage/code paths. |
| `test_artifacts` | Replays captured `artifacts/` notifications — commits and reorgs — through the changeset manager with no node attached. |

**rex-cons**

| example | what it does |
| --- | --- |
| `subscribe` | Connects and writes every notification to `artifacts/` as a `rex-wire` frame. |

## Building

Each crate is a **standalone cargo project with its own `Cargo.lock`**, not a
workspace member. That is deliberate: `reth-rex` pulls the entire reth node dep
tree, while `rex-sim` needs only revm and the
primitives. Keeping them separate stops one from dragging the other's resolution
around, and lets the Docker build copy two directories instead of the repo.

```bash
cd crates/rex-sim && cargo build --release --locked
```

The locks are committed and `--locked` is the intended way to build. Only
`reth-rex` and `rex-bridge` depend on reth, each by a **git tag pin**: `reth-rex`
on `v2.12.1`, `rex-bridge` on `v2.3.0`, the version whose stream it reads.
`rex-bridge` pins `alloy-rpc-types` and `alloy-rpc-types-engine` at `=2.0.5`
because reth v2.3.0 does not compile against a newer alloy. Bumping reth means
bumping the tag in `reth-rex` and nothing else: consumers see the same frames.

`reth-rex` takes reth's default features without `jit`, which needs LLVM 23 at
build time.

`rex-sim`'s own lock builds the `revm-43` feature. `revm-40` builds from a
consumer whose lock holds `alloy-eip7928` at 0.4.5 or older, which is what a
reth v2.3.0 tree resolves to.

Tests are offline and fast:

```bash
cd crates/rex-sim && cargo test --features revm-43    # 69 tests, no node required
```

Requirements: Rust 1.85+ (edition 2024), 1.100+ for `reth-rex`;
`protobuf-compiler` for `exex-proto`'s build script, and `libclang-dev` +
`pkg-config` + `libssl-dev` + `m4` + `cmake` for reth's native deps.

Dependency edges are the only thing tying the crates together:

```
exex-proto ──┬──► reth-rex   ◄── rex-wire     (node binary)
             ├──► rex-bridge ◄── rex-wire
             └──► rex-cons   ◄── rex-wire ──► rex-sim
provider-ext (independent)
```

## Other chains

The stream is only `CanonStateSubscriptions` plus `rex-wire`, so the node side ports
to a reth fork by installing the same ExEx there — we have run it against a BSC
node this way and the **consumer side needed no changes at all**, because
`ExecutionOutcome`, the payload `rex-sim` actually consumes, is the same type
regardless of the chain's primitives. Only the Ethereum node binary ships here;
the fork does not.

What does need attention on a faster chain is the tuning. `RECEIPTS_HISTORY_DEPTH`
and the node-side broadcast channel are sized in *blocks*, so a 3-second block
time cuts the wall-clock slack they buy you by 4×. See
[docs/DESIGN.md](docs/DESIGN.md#7-tuning).

## License

Dual-licensed under [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your
option.
