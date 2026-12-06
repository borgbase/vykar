//! Runs an iterator on its own thread and yields its items, in order, on
//! the caller's thread. Used to take readdir/stat/filter off the backup walk
//! thread (see `walk_source_inode_sorted`).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use crossbeam_channel::Receiver;
use vykar_types::error::{Result, VykarError};

use crate::commands::backup::finish::panic_message;

/// A partial batch is sent once this long has passed since the last send.
/// The consumer only sees items, and so only notices cancellation, when a
/// batch arrives; on a slow tree (cold disk, NFS, FUSE) waiting for a full
/// batch would delay both. On fast trees a full batch is always first.
/// The interval is checked only when an item is produced, so it is not a
/// hard bound: buffered items also wait out the inner iterator's next call
/// (one directory read), as the walk thread itself did before the split.
const FLUSH_INTERVAL: Duration = Duration::from_millis(25);

/// The items of an iterator produced on a helper thread, in production
/// order. At most `depth` batches wait in the channel, plus one batch
/// being filled and one being drained, so memory is bounded by
/// `(depth + 2) * batch` items.
///
/// - The inner iterator's items are yielded in order up to and including
///   its first `Err`; then the iterator ends and the inner iterator is not
///   advanced again (the only consumer stops at the first error).
/// - A batch is sent as soon as it holds an `Err`, or once
///   [`FLUSH_INTERVAL`] has passed since the last send, so an item is not
///   held back waiting for `batch - 1` more.
/// - A panic on the helper thread is yielded as one `Err` after the items
///   sent before it, then the iterator ends.
/// - Dropping the iterator stops the helper before its next item and joins
///   it, so no helper outlives its iterator.
pub(super) struct PrefetchIter<T> {
    rx: Option<Receiver<Vec<Result<T>>>>,
    current: std::vec::IntoIter<Result<T>>,
    handle: Option<JoinHandle<()>>,
    stop: Arc<AtomicBool>,
    name: &'static str,
}

impl<T: Send + 'static> PrefetchIter<T> {
    /// Spawn the thread `name` running `inner`. `batch` and `depth` must
    /// be non-zero. A failed spawn is an error (not unit-tested: it cannot be
    /// provoked portably).
    pub(super) fn spawn<I>(name: &'static str, inner: I, batch: usize, depth: usize) -> Result<Self>
    where
        I: Iterator<Item = Result<T>> + Send + 'static,
    {
        debug_assert!(batch > 0 && depth > 0);
        let (tx, rx) = crossbeam_channel::bounded::<Vec<Result<T>>>(depth);
        let stop = Arc::new(AtomicBool::new(false));
        let thread_stop = Arc::clone(&stop);
        let parent = tracing::Span::current();
        let handle = std::thread::Builder::new()
            .name(name.into())
            .spawn(move || {
                let _span = tracing::debug_span!(parent: &parent, "backup_walk_stat").entered();
                let mut inner = inner;
                let mut buf = Vec::with_capacity(batch);
                let mut last_send = Instant::now();
                // The flag is read before each inner.next(): one next() can
                // read and stat a whole directory.
                while !thread_stop.load(Ordering::Relaxed) {
                    let Some(item) = inner.next() else { break };
                    let is_err = item.is_err();
                    buf.push(item);
                    if buf.len() >= batch || is_err || last_send.elapsed() >= FLUSH_INTERVAL {
                        let full = std::mem::replace(&mut buf, Vec::with_capacity(batch));
                        if tx.send(full).is_err() || is_err {
                            return; // consumer gone, or the batch ends in an error
                        }
                        last_send = Instant::now();
                    }
                }
                if !buf.is_empty() {
                    let _ = tx.send(buf); // fails harmlessly if the consumer is gone
                }
            })
            .map_err(|e| VykarError::Other(format!("starting the {name} thread: {e}")))?;
        Ok(Self {
            rx: Some(rx),
            current: Vec::new().into_iter(),
            handle: Some(handle),
            stop,
            name,
        })
    }
}

impl<T> Iterator for PrefetchIter<T> {
    type Item = Result<T>;

    fn next(&mut self) -> Option<Result<T>> {
        loop {
            if let Some(item) = self.current.next() {
                return Some(item);
            }
            let rx = self.rx.as_ref()?;
            match rx.recv() {
                Ok(batch) => self.current = batch.into_iter(),
                Err(_) => {
                    // Disconnected: every batch sent has been delivered.
                    self.rx = None;
                    let handle = self.handle.take()?;
                    return match handle.join() {
                        Ok(()) => None,
                        Err(payload) => Some(Err(VykarError::Other(format!(
                            "the {} thread panicked: {}",
                            self.name,
                            panic_message(payload.as_ref())
                        )))),
                    };
                }
            }
        }
    }
}

impl<T> Drop for PrefetchIter<T> {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        // Dropping the receiver first unblocks a helper waiting on a full
        // channel; the join then waits at most for its current inner.next().
        self.rx = None;
        if let Some(handle) = self.handle.take() {
            // A panic nobody asks about any more: nothing to report to, and
            // Drop must not panic.
            let _ = handle.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use super::*;

    /// An item as a comparable value: the Ok value or the error text.
    fn key(item: Result<u32>) -> std::result::Result<u32, String> {
        item.map_err(|e| e.to_string())
    }

    fn collect_keys(it: &mut PrefetchIter<u32>) -> Vec<std::result::Result<u32, String>> {
        it.by_ref().map(key).collect()
    }

    /// Counts `next()` calls on the wrapped iterator.
    struct Counted<I> {
        inner: I,
        calls: Arc<AtomicUsize>,
    }

    impl<I: Iterator> Iterator for Counted<I> {
        type Item = I::Item;
        fn next(&mut self) -> Option<I::Item> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.inner.next()
        }
    }

    #[test]
    fn prefetch_keeps_order_and_errors() {
        // Errors at 500 and 999: the output is the prefix up to and
        // including the first one, and the inner iterator is not advanced
        // past it.
        let input = |i: u32| -> Result<u32> {
            if i == 500 || i == 999 {
                Err(VykarError::Other(format!("e{i}")))
            } else {
                Ok(i)
            }
        };
        let calls = Arc::new(AtomicUsize::new(0));
        let inner = Counted {
            inner: (0..1000).map(input),
            calls: Arc::clone(&calls),
        };
        let mut it = PrefetchIter::spawn("test-prefetch", inner, 7, 2).unwrap();
        let got = collect_keys(&mut it);
        let want: Vec<_> = (0..=500).map(|i| key(input(i))).collect();
        assert_eq!(got, want);
        assert!(it.next().is_none(), "stays exhausted");
        assert_eq!(calls.load(Ordering::SeqCst), 501);

        // No error: every item, in order.
        let mut it = PrefetchIter::spawn("test-prefetch", (0..1000).map(Ok), 7, 2).unwrap();
        assert_eq!(collect_keys(&mut it), (0..1000).map(Ok).collect::<Vec<_>>());
        assert!(it.next().is_none());

        // Empty inner.
        let mut it = PrefetchIter::spawn("test-prefetch", std::iter::empty(), 7, 2).unwrap();
        assert!(collect_keys(&mut it).is_empty());
        assert!(it.next().is_none());

        // A length that is an exact multiple of the batch.
        let mut it = PrefetchIter::spawn("test-prefetch", (0..21).map(Ok), 7, 2).unwrap();
        assert_eq!(collect_keys(&mut it), (0..21).map(Ok).collect::<Vec<_>>());
        assert!(it.next().is_none());
    }

    /// Yields `Ok(0..10)`, then panics.
    struct PanicsAt10(u32);

    impl Iterator for PanicsAt10 {
        type Item = Result<u32>;
        fn next(&mut self) -> Option<Result<u32>> {
            assert!(self.0 != 10, "inner exploded");
            self.0 += 1;
            Some(Ok(self.0 - 1))
        }
    }

    #[test]
    fn prefetch_reports_panic_after_prior_items() {
        let mut it = PrefetchIter::spawn("test-prefetch", PanicsAt10(0), 4, 2).unwrap();
        let got = collect_keys(&mut it);
        let (last, oks) = got.split_last().unwrap();
        // The Oks sent before the panic arrive in order; the unsent rest of
        // the buffer is lost (a timed flush can make the batches partial).
        assert!(oks.len() <= 10);
        let want: Vec<_> = (0..oks.len() as u32).map(Ok).collect();
        assert_eq!(oks, want.as_slice());
        let err = last.as_ref().unwrap_err();
        assert!(err.contains("panicked"), "{err}");
        assert!(err.contains("inner exploded"), "{err}");
        assert!(it.next().is_none());
    }

    /// Endless; counts items and records its drop.
    struct Endless {
        produced: Arc<AtomicUsize>,
        dropped: Arc<AtomicBool>,
    }

    impl Iterator for Endless {
        type Item = Result<u32>;
        fn next(&mut self) -> Option<Result<u32>> {
            Some(Ok(self.produced.fetch_add(1, Ordering::SeqCst) as u32))
        }
    }

    impl Drop for Endless {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::SeqCst);
        }
    }

    #[test]
    fn prefetch_drop_stops_and_joins_producer() {
        let produced = Arc::new(AtomicUsize::new(0));
        let dropped = Arc::new(AtomicBool::new(false));
        let inner = Endless {
            produced: Arc::clone(&produced),
            dropped: Arc::clone(&dropped),
        };
        let (batch, depth) = (4, 2);
        let mut it = PrefetchIter::spawn("test-prefetch", inner, batch, depth).unwrap();
        assert_eq!(key(it.next().unwrap()), Ok(0));
        drop(it);
        assert!(
            dropped.load(Ordering::SeqCst),
            "helper ended and was joined"
        );
        let n = produced.load(Ordering::SeqCst);
        assert!(n <= (depth + 2) * batch + 1, "produced {n}");
        assert_eq!(produced.load(Ordering::SeqCst), n);
    }

    /// Pulls items from a channel the test holds the sender of.
    struct FromChannel(crossbeam_channel::Receiver<Result<u32>>);

    impl Iterator for FromChannel {
        type Item = Result<u32>;
        fn next(&mut self) -> Option<Result<u32>> {
            self.0.recv().ok()
        }
    }

    #[test]
    fn prefetch_flushes_error_without_waiting_for_batch() {
        let (in_tx, in_rx) = crossbeam_channel::unbounded();
        let it = PrefetchIter::spawn("test-prefetch", FromChannel(in_rx), 256, 2).unwrap();
        in_tx.send(Ok(1)).unwrap();
        in_tx.send(Err(VykarError::Other("boom".into()))).unwrap();
        let (out_tx, out_rx) = crossbeam_channel::bounded(1);
        let reader = std::thread::spawn(move || {
            let mut it = it;
            let got: Vec<_> = it.by_ref().take(2).map(key).collect();
            out_tx.send(got).unwrap();
            it
        });
        let got = out_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        assert_eq!(got, vec![Ok(1), Err("boom".to_string())]);
        // The helper stops after the error without another inner.next(), but
        // drop the sender before the iterator anyway: a helper blocked in
        // recv would make the join in Drop wait forever.
        drop(in_tx);
        drop(reader.join().unwrap());
    }

    /// Yields `Ok(1)` after more than [`FLUSH_INTERVAL`], then blocks in
    /// the channel until the test drops the sender.
    struct OneThenBlock {
        first: bool,
        block: crossbeam_channel::Receiver<Result<u32>>,
        calls: Arc<AtomicUsize>,
    }

    impl Iterator for OneThenBlock {
        type Item = Result<u32>;
        fn next(&mut self) -> Option<Result<u32>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.first {
                self.first = false;
                std::thread::sleep(FLUSH_INTERVAL * 2);
                return Some(Ok(1));
            }
            self.block.recv().ok()
        }
    }

    #[test]
    fn prefetch_flushes_partial_batch_after_interval() {
        let (block_tx, block_rx) = crossbeam_channel::bounded::<Result<u32>>(0);
        let calls = Arc::new(AtomicUsize::new(0));
        let inner = OneThenBlock {
            first: true,
            block: block_rx,
            calls: Arc::clone(&calls),
        };
        let it = PrefetchIter::spawn("test-prefetch", inner, 256, 2).unwrap();
        let (out_tx, out_rx) = crossbeam_channel::bounded(1);
        let reader = std::thread::spawn(move || {
            let mut it = it;
            let first = it.next().map(key);
            out_tx.send(first).unwrap();
            it
        });
        let first = out_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        assert_eq!(first, Some(Ok(1)));
        // The helper is (about to be) blocked in the second next(): no
        // second item was produced.
        assert!(calls.load(Ordering::SeqCst) <= 2);
        // Unblock the inner iterator before the join in Drop waits on it.
        drop(block_tx);
        drop(reader.join().unwrap());
    }
}
