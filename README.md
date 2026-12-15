# Celestia Adapter Evaluator

A tool for exercising the Sovereign SDK's Celestia adapter. It has two modes:

- **`submit-and-read`** — the original evaluator: submits random blobs to a Celestia node while also reading them back, and reports throughput / success rates. Requires a funded Celestia account.
- **`sync-and-read`** — read-only: pulls blobs for a given namespace starting at a given height and reports read stats. Needs only an RPC endpoint — no signer, no gRPC.

## Prerequisites

- Rust (edition 2024)
- Access to a Celestia node (RPC endpoint; gRPC only needed for `submit-and-read`)
- For `submit-and-read`: a funded Celestia account, supplied as either a hex-encoded private key (`--signer-private-key`) or a BIP39 mnemonic (`--signer-mnemonic`, 12 or 24 words, derived via `m/44'/118'/0'/0/0` — the same path used by `cel-key`, Keplr, Leap, and Cosmostation)

## Building

```bash
cargo build --release
```

## Docker

Alternatively, build and run the evaluator in a container. The binary is the image entrypoint, so the same subcommands / arguments apply:

```bash
docker build -t celestia-adapter-evaluator .

docker run --rm celestia-adapter-evaluator submit-and-read \
  --namespace "myrollup00" \
  --rpc-endpoint "https://<host>" \
  --grpc-endpoint "https://<host>:9090" \
  --grpc-token "<token>" \
  --signer-private-key "<hex-encoded-private-key>" \
  --run-for-seconds 60
```

Or with a BIP39 mnemonic instead of a hex key:

```bash
docker run --rm celestia-adapter-evaluator submit-and-read \
  --namespace "myrollup00" \
  --rpc-endpoint "https://<host>" \
  --grpc-endpoint "https://<host>:9090" \
  --grpc-token "<token>" \
  --signer-mnemonic "word1 word2 ... word24" \
  --run-for-seconds 60
```

Prebuilt multi-arch images (amd64, arm64) are published to `ghcr.io/sovereign-labs/celestia-adapter-evaluator`, tagged with the short revision of the pinned `sov-celestia-adapter`.

## Usage

### `submit-and-read`

Submits random blobs on an interval and reads blocks as they appear.

Local bridge + consensus nodes:

```bash
cargo run --release -- submit-and-read \
  --namespace "myrollup00" \
  --rpc-endpoint "http://localhost:26657" \
  --grpc-endpoint "http://localhost:9090" \
  --signer-private-key "<hex-encoded-private-key>" \
  --run-for-seconds 60
```

Equivalent run using a BIP39 mnemonic (exactly one signer flag must be provided):

```bash
cargo run --release -- submit-and-read \
  --namespace "myrollup00" \
  --rpc-endpoint "http://localhost:26657" \
  --grpc-endpoint "http://localhost:9090" \
  --signer-mnemonic "word1 word2 word3 ... word12" \
  --run-for-seconds 60
```

[QuickNode](https://www.quicknode.com/guides/infrastructure/node-setup/run-a-celestia-light-node) example, where:

* `foo-bar-baz.celestia-mocha.quiknode.pro` is your endpoint (host only)
* `TOKEN` is the authentication token

```bash
cargo run --release -- submit-and-read \
  --namespace "myrollup00" \
  --rpc-endpoint="https://foo-bar-baz.celestia-mocha.quiknode.pro/TOKEN" \
  --grpc-endpoint="https://foo-bar-baz.celestia-mocha.quiknode.pro:9090" \
  --grpc-token="TOKEN" \
  --signer-private-key "<hex-encoded-private-key>" \
  --run-for-seconds 60
```

#### `submit-and-read` arguments

| Argument               | Required      | Description                                                                     |
|------------------------|---------------|---------------------------------------------------------------------------------|
| `--namespace`          | yes           | 10-byte ASCII namespace for the rollup                                          |
| `--rpc-endpoint`       | yes           | Celestia node RPC endpoint URL                                                  |
| `--rpc-token`          | no            | Authentication token for the RPC endpoint                                       |
| `--grpc-endpoint`      | yes           | Celestia node gRPC endpoint URL                                                 |
| `--signer-private-key` | one of these* | Hex-encoded private key for signing submissions (unarmored hex, 64 chars)       |
| `--signer-mnemonic`    | one of these* | BIP39 mnemonic (12 or 24 words). Derived via `m/44'/118'/0'/0/0`                |
| `--run-for-seconds`    | yes           | Duration to run the evaluation                                                  |
| `--grpc-token`         | no            | Authentication token for the gRPC endpoint                                      |
| `--blob-size-min`      | no            | Minimum blob size in bytes (default 6 MiB)                                      |
| `--blob-size-max`      | no            | Maximum blob size in bytes (default 6 MiB)                                      |
| `--compression-chunk-size` | no        | Target uncompressed chunk size (bytes) for the LZ4 envelope; only affects `--compression lz4`. Range 1..=16384, default 482 |

\* Exactly one of `--signer-private-key` or `--signer-mnemonic` must be provided.

### `sync-and-read`

Read-only: fetches and verifies blocks in the given namespace starting at `--from-height`. Useful for monitoring a deployed rollup's DA layer without needing signer credentials.

Historical range — read 1000 blocks and exit:

```bash
cargo run --release -- sync-and-read \
  --namespace "myrollup00" \
  --rpc-endpoint "http://localhost:26657" \
  --from-height 1234567 \
  --until-height 1235567
```

Live tail — read from a height and keep going until stopped:

```bash
cargo run --release -- sync-and-read \
  --namespace "myrollup00" \
  --rpc-endpoint="https://foo-bar-baz.celestia-mocha.quiknode.pro/TOKEN" \
  --from-height 1234567
# Ctrl+C / SIGTERM to stop; final stats are printed on exit.
```

Fixed-duration run:

```bash
cargo run --release -- sync-and-read \
  --namespace "myrollup00" \
  --rpc-endpoint "http://localhost:26657" \
  --from-height 1234567 \
  --run-for-seconds 3600
```

Stop conditions (pick at most one of the flags — they are mutually exclusive):

- `--until-height <H>` — stop after reading height `H`.
- `--run-for-seconds <N>` — stop after `N` seconds of wall clock.
- neither — run until Ctrl+C / SIGTERM.

When caught up to the chain head the loop waits for new blocks via the sov-celestia-adapter's built-in backoff; Ctrl+C interrupts an in-flight fetch cleanly.

#### `sync-and-read` arguments

| Argument              | Required | Description                                                                    |
|-----------------------|----------|--------------------------------------------------------------------------------|
| `--namespace`         | yes      | 10-byte ASCII namespace for the rollup                                         |
| `--rpc-endpoint`      | yes      | Celestia node RPC endpoint URL                                                 |
| `--rpc-token`         | no       | Authentication token for the RPC endpoint                                      |
| `--from-height`       | yes      | First block height to read                                                     |
| `--until-height`      | no       | Stop after reading this height (inclusive). Mutually exclusive with `--run-for-seconds` |
| `--run-for-seconds`   | no       | Wall-clock deadline in seconds. Mutually exclusive with `--until-height`       |

### Bulk-sync mode (`--bulk-sync`)

By default, both subcommands read one block at a time at the tip, so there is never more than one block read in flight. `--bulk-sync` (accepted by `submit-and-read` and `sync-and-read`) replaces that reader with one that reads like a Sovereign SDK full node (for example Relay) syncing through a DA proxy:

- **Concurrent rounds.** Each round fetches up to `--bulk-size` blocks at the same time. Each block read is one `header.GetByHeight` and two `share.GetNamespaceData` requests, so a full round of 43 blocks sends up to 129 requests over the same client.
- **In-order processing with a pre-fetch buffer.** Blocks are verified in height order, whatever order their requests complete in. Up to `--prefetch-capacity` fetched blocks wait in a buffer ahead of verification. This copies the semantics of the SDK's `FinalizedBlocksBulkFetcher` (`sov-stf-runner`).
- **Per-request timeout, retries on the same client.** Each block-read attempt has `--read-timeout-ms`. The flag also sets the adapter's per-request client timeout (rounded up to whole seconds). A timed-out attempt is dropped, which cancels its HTTP/2 streams, and retried on the same client up to `--read-max-retries` times. If all retries fail, the block counts as a failed read and the next round starts again from that block.
- **Scheduled catch-up.** Every `--catch-up-every-secs`, the reader moves back to `--catch-up-depth` blocks behind the tip and reads forward again, like a backup node that has just started.
- When the reader is at the tip, it polls the head every second and reads new blocks as they appear.

Reproduce a Relay backup catching up through a DA proxy:

```bash
cargo run --release -- sync-and-read \
  --namespace "myrollup00" \
  --rpc-endpoint "https://<da-proxy-host>" \
  --rpc-token "<token>" \
  --from-height 1234567 \
  --bulk-sync \
  --bulk-size 43 \
  --read-timeout-ms 5000 \
  --catch-up-every-secs 300 \
  --catch-up-depth 13
```

#### Bulk-sync arguments

| Argument                 | Default            | Description                                                                                       |
|--------------------------|--------------------|---------------------------------------------------------------------------------------------------|
| `--bulk-sync`            | off                | Use the bulk-sync reader instead of the sequential tip reader                                     |
| `--bulk-size`            | 43                 | Blocks fetched concurrently per round (1..=1024)                                                  |
| `--read-timeout-ms`      | 5000               | Timeout for one block-read attempt; also the adapter's per-request client timeout, rounded up to whole seconds |
| `--read-max-retries`     | 10                 | Retries on the same client before a block read counts as failed                                   |
| `--prefetch-capacity`    | 2 × `--bulk-size`  | Fetched blocks buffered ahead of verification (never less than `--bulk-size`)                     |
| `--catch-up-every-secs`  | 600                | Seconds between catch-ups; `0` turns catch-up off                                                 |
| `--catch-up-depth`       | 13                 | Blocks behind the tip, including the tip, to read again on each catch-up                          |

The bulk-sync flags have no effect unless `--bulk-sync` is set.

#### Bulk-sync metrics

These go to Telegraf on the same path as the other evaluator metrics:

| Measurement                   | Tags                                  | Fields                                                              |
|-------------------------------|---------------------------------------|---------------------------------------------------------------------|
| `evaluator_bulk_read_attempt` | `outcome` = `success`/`timeout`/`error` | `response_time_us`, `height`, `attempt` (counts from 1; `> 1` is a retry) |
| `evaluator_bulk_read`         | `is_success` = `0`/`1`                | `response_time_us`, `height`, `attempts`, `timeouts`, `blob_count`  |
| `evaluator_bulk_sync_round`   | `catch_up` = `0`/`1`                  | `blocks_behind_tip`, `head`, `start_height`, `round_size`           |

The final report also prints the number of retries and timed-out attempts.

## Output

The evaluator logs progress during execution and prints final statistics on exit.

`submit-and-read` reports:
- Total running time
- Successful / failed submission counts + percentages
- Throughput in KiB/s
- Blocks read (success / error) and blobs read

`sync-and-read` reports:
- Total running time
- Blocks read (success / error) and blobs read

With `--bulk-sync`, both also report bulk-sync read retries and timed-out attempts.

## Real-time metrics

It is possible to use https://github.com/Sovereign-Labs/sov-observability to collect and visualize metrics from this tool.

Clone https://github.com/Sovereign-Labs/sov-observability and run it with `make start`.
Data from the tool will be visible in the "Sovereign Celestia Adapter" dashboard.

## License

Sovereign Permissionless Commercial License
