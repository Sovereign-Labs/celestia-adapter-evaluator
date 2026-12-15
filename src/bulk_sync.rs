//! Bulk-sync read mode: read blocks the way a Sovereign SDK full node (Relay)
//! reads them while it syncs through da-proxy.
//!
//! The sequential [`crate::core::run_reading_loop`] reads one block at a time
//! at the tip, so it never has more than one block request in flight. A
//! Sovereign SDK node that is behind the tip (for example a backup that has
//! just started) instead uses the SDK's `FinalizedBlocksBulkFetcher`
//! (`sov-stf-runner/src/da/bulk_finalized_blocks_fetcher.rs`). This module
//! copies that fetcher's semantics:
//!
//! - **Concurrent fetch:** each round fetches up to `bulk_size` blocks at the
//!   same time. Each block read is one `header.GetByHeight` and two
//!   `share.GetNamespaceData` calls through the adapter.
//! - **In-order processing:** a `FuturesOrdered` delivers blocks in height
//!   order, whatever order the requests complete in.
//! - **Pre-fetch buffer:** a bounded channel sits between the fetcher and the
//!   processor. The fetcher reserves channel space for the whole round before
//!   it sends requests, so a slow processor applies backpressure.
//!
//! It adds what the SDK fetcher leaves to the adapter or to the node, so that
//! the evaluator can measure it:
//!
//! - **Per-request timeout with retries on the same client:** each attempt has
//!   `--read-timeout-ms`. A timed-out attempt is dropped (which cancels its
//!   HTTP/2 streams) and retried on the same `CelestiaService`, as Relay does.
//! - **Scheduled catch-up:** every `--catch-up-every-secs` the cursor moves back
//!   to `--catch-up-depth` blocks behind the tip, as a restarted backup does.
//!
//! We copy the semantics instead of depending on `sov-stf-runner`: the SDK
//! fetcher only covers heights below the finalized head it saw at start-up,
//! stops on the first error, and has no per-request timeout to measure.

use std::future::Future;
use std::ops::RangeInclusive;
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use futures::stream::FuturesOrdered;
use sov_shutdown::SecondaryShutdownController;
use tokio::sync::mpsc;
use tokio::time::Instant;

use crate::core::{FinishCondition, ResultEvent};
use crate::metrics::{
    self, BulkReadAttemptMeasurement, BulkReadMeasurement, BulkSyncRoundMeasurement,
};

/// The DA operations the bulk-sync loop needs. Implemented for
/// `CelestiaService` in production and by a fake in tests.
pub trait BlockSource: Send + Sync + 'static {
    type Block: Send + 'static;
    /// Height of the current DA head.
    fn head_height(&self) -> impl Future<Output = anyhow::Result<u64>> + Send;
    /// Fetch the block at `height`.
    fn fetch_block(&self, height: u64) -> impl Future<Output = anyhow::Result<Self::Block>> + Send;
}

/// Per-request timeout and retry behavior for one block read.
#[derive(Debug, Clone, Copy)]
pub struct RetryPolicy {
    /// Deadline for one attempt.
    pub timeout: Duration,
    /// Attempts after the first one before the read is reported as failed.
    pub max_retries: u32,
    /// Pause between a failed attempt and the next one.
    pub backoff: Duration,
}

/// Scheduled rewind behind the tip, to mimic a backup node starting up.
#[derive(Debug, Clone, Copy)]
pub struct CatchUp {
    pub every: Duration,
    /// Number of blocks, up to and including the tip, to read again.
    pub depth: u64,
}

#[derive(Debug, Clone)]
pub struct BulkSyncConfig {
    /// If `None`, start from current chain head + 1.
    pub start_height: Option<u64>,
    pub finish: FinishCondition,
    /// Blocks fetched concurrently per round.
    pub bulk_size: usize,
    /// Fetched blocks buffered ahead of processing. At least `bulk_size`.
    pub prefetch_capacity: usize,
    pub retry: RetryPolicy,
    pub catch_up: Option<CatchUp>,
    /// How often to poll the head while caught up with it.
    pub tip_poll_interval: Duration,
}

/// The outcome of one block read, with every attempt it took.
pub struct Fetched<B> {
    pub height: u64,
    pub attempts: u32,
    pub timeouts: u32,
    pub elapsed: Duration,
    pub result: anyhow::Result<B>,
}

/// The heights of the next round: from `cursor`, at most `bulk_size` blocks,
/// never past `head` or `until`. `None` when there is nothing to read yet.
pub fn plan_round(
    cursor: u64,
    head: u64,
    bulk_size: usize,
    until: Option<u64>,
) -> Option<RangeInclusive<u64>> {
    let last = until.map_or(head, |until| until.min(head));
    if bulk_size == 0 || cursor > last {
        return None;
    }
    let end = cursor.saturating_add(bulk_size as u64 - 1).min(last);
    Some(cursor..=end)
}

/// First height of a catch-up that reads `depth` blocks up to and including
/// `head`.
pub fn catch_up_start(head: u64, depth: u64) -> u64 {
    head.saturating_sub(depth.saturating_sub(1)).max(1)
}

/// Read one block, giving each attempt `policy.timeout` and retrying failures
/// on the same `source` up to `policy.max_retries` times.
pub async fn fetch_with_retry<S: BlockSource>(
    source: &S,
    height: u64,
    policy: RetryPolicy,
) -> Fetched<S::Block> {
    let start = Instant::now();
    let mut attempts = 0;
    let mut timeouts = 0;
    loop {
        attempts += 1;
        let attempt_start = Instant::now();
        let outcome = tokio::time::timeout(policy.timeout, source.fetch_block(height)).await;
        let response_time_us = attempt_start.elapsed().as_micros();
        let (outcome_name, error) = match outcome {
            Ok(Ok(block)) => {
                metrics::emit(BulkReadAttemptMeasurement {
                    outcome: "success",
                    height,
                    attempt: attempts,
                    response_time_us,
                });
                return Fetched {
                    height,
                    attempts,
                    timeouts,
                    elapsed: start.elapsed(),
                    result: Ok(block),
                };
            }
            Ok(Err(error)) => ("error", error),
            Err(elapsed) => {
                timeouts += 1;
                let error = anyhow::Error::new(elapsed).context(format!(
                    "read at height {height} timed out after {:?}",
                    policy.timeout
                ));
                ("timeout", error)
            }
        };
        metrics::emit(BulkReadAttemptMeasurement {
            outcome: outcome_name,
            height,
            attempt: attempts,
            response_time_us,
        });
        if attempts > policy.max_retries {
            return Fetched {
                height,
                attempts,
                timeouts,
                elapsed: start.elapsed(),
                result: Err(error),
            };
        }
        tracing::debug!(
            height,
            attempts,
            outcome = outcome_name,
            ?error,
            "Retrying block read"
        );
        tokio::time::sleep(policy.backoff).await;
    }
}

/// Read blocks like a Sovereign SDK full node syncing through da-proxy. See the
/// module docs. `process` runs on each fetched block in height order and
/// returns the number of blobs read; it is not run for a read that failed.
pub async fn run_bulk_sync_loop<S, P, Fut>(
    source: Arc<S>,
    config: BulkSyncConfig,
    shutdown: SecondaryShutdownController,
    result_tx: mpsc::UnboundedSender<ResultEvent>,
    mut process: P,
) where
    S: BlockSource,
    P: FnMut(u64, S::Block) -> Fut + Send + 'static,
    Fut: Future<Output = anyhow::Result<usize>> + Send,
{
    let capacity = config.prefetch_capacity.max(config.bulk_size).max(1);
    let (fetched_tx, mut fetched_rx) = mpsc::channel(capacity);
    let fetcher = tokio::spawn(run_fetcher(
        source,
        config.clone(),
        shutdown.clone(),
        fetched_tx,
    ));

    loop {
        if let FinishCondition::AfterInstant(deadline) = config.finish
            && std::time::Instant::now() >= deadline
        {
            break;
        }
        let fetched = tokio::select! {
            biased;
            _ = shutdown.wait_for_shutdown() => break,
            fetched = fetched_rx.recv() => match fetched {
                Some(fetched) => fetched,
                None => break,
            },
        };

        let Fetched {
            height,
            attempts,
            timeouts,
            elapsed,
            result,
        } = fetched;
        if attempts > 1 {
            let _ = result_tx.send(ResultEvent::ReadRetries {
                retries: attempts - 1,
                timeouts,
            });
        }
        let process_start = Instant::now();
        let result = match result {
            Ok(block) => process(height, block).await,
            Err(error) => Err(error),
        };
        let (is_success, blob_count) = match &result {
            Ok(blobs) => (true, *blobs as u64),
            Err(_) => (false, 0),
        };
        metrics::emit(BulkReadMeasurement {
            is_success,
            height,
            response_time_us: (elapsed + process_start.elapsed()).as_micros(),
            attempts,
            timeouts,
            blob_count,
        });
        if let Err(error) = &result {
            tracing::warn!(
                height,
                attempts,
                timeouts,
                ?error,
                "Bulk-sync block read failed"
            );
        }
        let _ = result_tx.send(ResultEvent::Read(result));
    }

    // Nothing reads fetched blocks any more. Stop the fetcher now instead of
    // letting an in-flight round run through its retries (relevant when we
    // stopped on the deadline).
    drop(fetched_rx);
    fetcher.abort();
    let _ = fetcher.await;
}

/// The fetching half of [`run_bulk_sync_loop`]: plans rounds, fetches each
/// round concurrently, and sends blocks in height order.
async fn run_fetcher<S: BlockSource>(
    source: Arc<S>,
    config: BulkSyncConfig,
    shutdown: SecondaryShutdownController,
    fetched_tx: mpsc::Sender<Fetched<S::Block>>,
) {
    let until = match config.finish {
        FinishCondition::UntilHeight(until) => Some(until),
        _ => None,
    };
    let deadline = match config.finish {
        FinishCondition::AfterInstant(deadline) => Some(deadline),
        _ => None,
    };
    // Sleep for `duration`, or return `false` on shutdown.
    let pause = |duration| {
        let shutdown = shutdown.clone();
        async move {
            tokio::select! {
                _ = tokio::time::sleep(duration) => true,
                _ = shutdown.wait_for_shutdown() => false,
            }
        }
    };

    let mut cursor = match config.start_height {
        Some(height) => height,
        None => loop {
            match source.head_height().await {
                Ok(head) => break head + 1,
                Err(error) => {
                    tracing::warn!(?error, "Failed to read DA head; retrying");
                    if !pause(config.tip_poll_interval).await {
                        return;
                    }
                }
            }
        },
    };
    tracing::info!(
        start_height = cursor,
        bulk_size = config.bulk_size,
        prefetch_capacity = config.prefetch_capacity,
        retry = ?config.retry,
        catch_up = ?config.catch_up,
        finish = ?config.finish,
        "Starting bulk-sync reading loop"
    );

    let mut next_catch_up = config.catch_up.map(|c| Instant::now() + c.every);
    let mut catching_up = false;

    loop {
        if deadline.is_some_and(|d| std::time::Instant::now() >= d) {
            break;
        }
        if until.is_some_and(|until| cursor > until) {
            tracing::info!(cursor, "Reached until_height, stopping bulk-sync loop");
            break;
        }

        let head = tokio::select! {
            head = source.head_height() => head,
            _ = shutdown.wait_for_shutdown() => break,
        };
        let head = match head {
            Ok(head) => head,
            Err(error) => {
                tracing::warn!(?error, "Failed to read DA head; retrying");
                if !pause(config.tip_poll_interval).await {
                    break;
                }
                continue;
            }
        };

        if let (Some(catch_up), Some(at)) = (config.catch_up, next_catch_up)
            && Instant::now() >= at
        {
            let from = catch_up_start(head, catch_up.depth);
            tracing::info!(
                head,
                from,
                depth = catch_up.depth,
                "Catch-up: rewinding behind the tip"
            );
            cursor = from;
            catching_up = true;
            next_catch_up = Some(Instant::now() + catch_up.every);
        }

        let Some(round) = plan_round(cursor, head, config.bulk_size, until) else {
            catching_up = false;
            if !pause(config.tip_poll_interval).await {
                break;
            }
            continue;
        };
        let round_size = round.end() - round.start() + 1;
        metrics::emit(BulkSyncRoundMeasurement {
            catch_up: catching_up,
            head,
            start_height: cursor,
            round_size,
            blocks_behind_tip: head + 1 - cursor,
        });

        // Like the SDK fetcher: reserve space for the whole round before the
        // requests go out, so finished blocks never wait on a full buffer.
        let mut permits = tokio::select! {
            permits = fetched_tx.reserve_many(round_size as usize) => match permits {
                Ok(permits) => permits,
                Err(_) => break, // processor stopped
            },
            _ = shutdown.wait_for_shutdown() => break,
        };

        let mut blocks: FuturesOrdered<_> = round
            .map(|height| {
                let source = source.clone();
                let retry = config.retry;
                async move { fetch_with_retry(&*source, height, retry).await }
            })
            .collect();

        loop {
            let fetched = tokio::select! {
                biased;
                _ = shutdown.wait_for_shutdown() => return,
                fetched = blocks.next() => fetched,
            };
            let Some(fetched) = fetched else { break };
            let height = fetched.height;
            let ok = fetched.result.is_ok();
            permits
                .next()
                .expect("reserved one permit per block in the round")
                .send(fetched);
            if ok {
                cursor = height + 1;
            } else {
                // Give up on the rest of the round (dropping it cancels the
                // in-flight requests) and start the next round here.
                cursor = height;
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

    /// Scripted fake DA node. Each height answers after a height-dependent
    /// delay, so concurrent fetches complete out of order. A height listed in
    /// `hang` never answers for its first N attempts; one listed in `fail`
    /// returns an error for its first N attempts.
    struct FakeSource {
        head: AtomicU64,
        hang: Mutex<HashMap<u64, u32>>,
        fail: Mutex<HashMap<u64, u32>>,
        in_flight: AtomicUsize,
        max_in_flight: AtomicUsize,
        calls: AtomicUsize,
    }

    impl FakeSource {
        fn new(head: u64) -> Self {
            Self {
                head: AtomicU64::new(head),
                hang: Mutex::new(HashMap::new()),
                fail: Mutex::new(HashMap::new()),
                in_flight: AtomicUsize::new(0),
                max_in_flight: AtomicUsize::new(0),
                calls: AtomicUsize::new(0),
            }
        }

        fn take(map: &Mutex<HashMap<u64, u32>>, height: u64) -> bool {
            let mut map = map.lock().unwrap();
            match map.get_mut(&height) {
                Some(n) if *n > 0 => {
                    *n -= 1;
                    true
                }
                _ => false,
            }
        }
    }

    struct InFlight<'a>(&'a AtomicUsize);
    impl Drop for InFlight<'_> {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }

    impl BlockSource for FakeSource {
        type Block = u64;

        async fn head_height(&self) -> anyhow::Result<u64> {
            Ok(self.head.load(Ordering::SeqCst))
        }

        async fn fetch_block(&self, height: u64) -> anyhow::Result<u64> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_in_flight.fetch_max(now, Ordering::SeqCst);
            let _guard = InFlight(&self.in_flight);
            if Self::take(&self.hang, height) {
                std::future::pending::<()>().await;
            }
            if Self::take(&self.fail, height) {
                anyhow::bail!("injected failure at {height}");
            }
            // Later heights in a round finish first.
            tokio::time::sleep(Duration::from_millis(100 - height % 10 * 10)).await;
            Ok(height)
        }
    }

    fn policy(max_retries: u32) -> RetryPolicy {
        RetryPolicy {
            timeout: Duration::from_millis(5_000),
            max_retries,
            backoff: Duration::from_millis(100),
        }
    }

    fn config(start: u64, finish: FinishCondition, bulk_size: usize) -> BulkSyncConfig {
        BulkSyncConfig {
            start_height: Some(start),
            finish,
            bulk_size,
            prefetch_capacity: bulk_size * 2,
            retry: policy(3),
            catch_up: None,
            tip_poll_interval: Duration::from_secs(1),
        }
    }

    #[test]
    fn plan_round_caps_at_bulk_size() {
        assert_eq!(plan_round(1, 1_000, 43, None), Some(1..=43));
    }

    #[test]
    fn plan_round_caps_at_head() {
        assert_eq!(plan_round(95, 100, 43, None), Some(95..=100));
    }

    #[test]
    fn plan_round_caps_at_until_height() {
        assert_eq!(plan_round(1, 1_000, 43, Some(10)), Some(1..=10));
    }

    #[test]
    fn plan_round_is_empty_when_caught_up() {
        assert_eq!(plan_round(101, 100, 43, None), None);
    }

    #[test]
    fn plan_round_is_empty_past_until_height() {
        assert_eq!(plan_round(11, 1_000, 43, Some(10)), None);
    }

    #[test]
    fn catch_up_start_reads_depth_blocks_up_to_head() {
        // 13 blocks behind a tip at 100: re-read 88..=100.
        assert_eq!(catch_up_start(100, 13), 88);
    }

    #[test]
    fn catch_up_start_never_goes_below_height_one() {
        assert_eq!(catch_up_start(5, 13), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn fetch_with_retry_times_out_and_retries_on_the_same_source() {
        let source = FakeSource::new(100);
        source.hang.lock().unwrap().insert(7, 2);

        let fetched = fetch_with_retry(&source, 7, policy(3)).await;

        assert_eq!(fetched.result.unwrap(), 7);
        assert_eq!(fetched.attempts, 3);
        assert_eq!(fetched.timeouts, 2);
        assert_eq!(source.calls.load(Ordering::SeqCst), 3);
        // Two 5s timeouts plus backoff before the successful attempt.
        assert!(fetched.elapsed >= Duration::from_secs(10));
    }

    #[tokio::test(start_paused = true)]
    async fn fetch_with_retry_retries_errors_without_counting_timeouts() {
        let source = FakeSource::new(100);
        source.fail.lock().unwrap().insert(7, 1);

        let fetched = fetch_with_retry(&source, 7, policy(3)).await;

        assert_eq!(fetched.result.unwrap(), 7);
        assert_eq!(fetched.attempts, 2);
        assert_eq!(fetched.timeouts, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn fetch_with_retry_gives_up_after_max_retries() {
        let source = FakeSource::new(100);
        source.hang.lock().unwrap().insert(7, 100);

        let fetched = fetch_with_retry(&source, 7, policy(2)).await;

        assert!(fetched.result.is_err());
        assert_eq!(fetched.attempts, 3);
        assert_eq!(fetched.timeouts, 3);
    }

    /// Run the loop until `want` blocks are processed, then shut it down.
    /// Returns processed heights (in processing order) and the result events.
    async fn run_until(
        source: Arc<FakeSource>,
        config: BulkSyncConfig,
        want: usize,
    ) -> (Vec<u64>, Vec<ResultEvent>) {
        let shutdown = SecondaryShutdownController::new();
        let (result_tx, mut result_rx) = mpsc::unbounded_channel();
        let processed = Arc::new(Mutex::new(Vec::new()));

        let handle = {
            let processed = processed.clone();
            let shutdown = shutdown.clone();
            tokio::spawn(run_bulk_sync_loop(
                source,
                config,
                shutdown.clone(),
                result_tx,
                move |height, block: u64| {
                    assert_eq!(height, block);
                    let processed = processed.clone();
                    let shutdown = shutdown.clone();
                    async move {
                        let mut p = processed.lock().unwrap();
                        p.push(height);
                        if p.len() >= want {
                            shutdown.shutdown();
                        }
                        Ok(1)
                    }
                },
            ))
        };
        tokio::time::timeout(Duration::from_secs(3_600), handle)
            .await
            .expect("bulk sync loop did not stop")
            .unwrap();

        let mut events = Vec::new();
        while let Ok(event) = result_rx.try_recv() {
            events.push(event);
        }
        let processed = processed.lock().unwrap().clone();
        (processed, events)
    }

    #[tokio::test(start_paused = true)]
    async fn bulk_sync_processes_in_order_with_bulk_size_concurrency() {
        let source = Arc::new(FakeSource::new(1_000));

        let (processed, events) = run_until(
            source.clone(),
            config(1, FinishCondition::UntilHeight(100), 10),
            usize::MAX,
        )
        .await;

        assert_eq!(processed, (1..=100).collect::<Vec<_>>());
        assert_eq!(source.max_in_flight.load(Ordering::SeqCst), 10);
        let reads_ok = events
            .iter()
            .filter(|e| matches!(e, ResultEvent::Read(Ok(1))))
            .count();
        assert_eq!(reads_ok, 100);
    }

    #[tokio::test(start_paused = true)]
    async fn bulk_sync_reports_timeouts_and_retries() {
        let source = Arc::new(FakeSource::new(1_000));
        source.hang.lock().unwrap().insert(5, 2);

        let (processed, events) = run_until(
            source,
            config(1, FinishCondition::UntilHeight(10), 10),
            usize::MAX,
        )
        .await;

        assert_eq!(processed, (1..=10).collect::<Vec<_>>());
        let (retries, timeouts) = events.iter().fold((0, 0), |acc, e| match e {
            ResultEvent::ReadRetries { retries, timeouts } => (acc.0 + retries, acc.1 + timeouts),
            _ => acc,
        });
        assert_eq!((retries, timeouts), (2, 2));
    }

    #[tokio::test(start_paused = true)]
    async fn bulk_sync_refetches_from_a_block_that_exhausted_retries() {
        let source = Arc::new(FakeSource::new(1_000));
        // Fails 4 times: the first round gives up on it (1 + 3 retries), the
        // next round starts again at height 5 and succeeds.
        source.fail.lock().unwrap().insert(5, 4);

        let (processed, events) = run_until(
            source,
            config(1, FinishCondition::UntilHeight(10), 10),
            usize::MAX,
        )
        .await;

        assert_eq!(processed, (1..=10).collect::<Vec<_>>());
        let read_errors = events
            .iter()
            .filter(|e| matches!(e, ResultEvent::Read(Err(_))))
            .count();
        assert_eq!(read_errors, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn bulk_sync_waits_at_the_tip_then_catches_up_from_behind() {
        let source = Arc::new(FakeSource::new(50));
        let mut cfg = config(45, FinishCondition::Forever, 43);
        cfg.catch_up = Some(CatchUp {
            every: Duration::from_secs(60),
            depth: 13,
        });

        let (processed, _) = run_until(source, cfg, 6 + 13).await;

        let mut expected: Vec<u64> = (45..=50).collect();
        expected.extend(38..=50);
        assert_eq!(processed, expected);
    }

    #[tokio::test(start_paused = true)]
    async fn bulk_sync_follows_a_growing_tip() {
        let source = Arc::new(FakeSource::new(10));
        let grower = {
            let source = source.clone();
            tokio::spawn(async move {
                for _ in 0..5 {
                    tokio::time::sleep(Duration::from_secs(6)).await;
                    source.head.fetch_add(1, Ordering::SeqCst);
                }
            })
        };

        let (processed, _) = run_until(
            source,
            config(1, FinishCondition::UntilHeight(15), 43),
            usize::MAX,
        )
        .await;
        grower.await.unwrap();

        assert_eq!(processed, (1..=15).collect::<Vec<_>>());
    }
}
