//! Request bodies to files without copying them.
//!
//! The body's frames (hyper's own receive buffers) are queued as they arrive
//! and written in arrival order, about [`WRITE_BATCH_BYTES`] at a time, by one
//! vectored write loop on the blocking pool. One write is in flight at a
//! time and is awaited before the next frame is read, so writes keep the
//! body's order and the request applies backpressure to its client while a
//! write runs. The file is written through its own cursor: the caller
//! positions it once (part uploads seek to their offset), and each request
//! opens its own handle, so concurrent requests on one file never share a
//! position. Only `std` file I/O, the same on every platform.

use std::io::{IoSlice, Write};

use axum::body::Bytes;

/// Body bytes queued before one write on the blocking pool. Approximate: a
/// batch is written once it reaches this size, so it holds up to one frame
/// (of up to ~408 KiB) more.
///
/// 256 KiB keeps the number of blocking-pool round trips and write syscalls
/// per uploaded byte what the tokio `BufWriter` + `File` path had (one per
/// 256 KiB), and keeps the memory one upload pins (the queued frames plus
/// at most one more hyper frame) at or below the 768 KiB of buffers that
/// path allocated per upload. The copies, not the batch size, were the cost.
pub(crate) const WRITE_BATCH_BYTES: usize = 256 * 1024;

/// Frames queued before one write, whatever their size: a client sending
/// tiny frames must not make a request pin an unbounded number of `Bytes`
/// handles. It matches `IOV_MAX` on Linux and macOS, so a batch stays one
/// `writev` there.
pub(crate) const MAX_QUEUED_FRAMES: usize = 1024;

/// Writes body frames to a file in order; see the module docs.
///
/// `guard` travels with the file: both move into every write task as one
/// pair and come back with its result. A caller whose future is dropped
/// mid-write (the client disconnected) therefore keeps whatever `guard`
/// guards alive until the last write has returned and the file is closed
/// (the pair's fields drop in order, file first, whether the task returns,
/// its result is discarded or it panics). Part uploads pass their
/// `Arc<PartUpload>`, so a completion cannot take the upload while a write
/// to it is still running or its handle still open.
pub(crate) struct BodyFileWriter<W: Write + Send + 'static, K: Send + 'static> {
    /// The file and its guard. `None` while a write task holds them, and for
    /// good after a write task failed to return them (a panic, or the
    /// request's future dropped mid-write).
    out: Option<(W, K)>,
    queued: Vec<Bytes>,
    queued_len: usize,
}

impl<W: Write + Send + 'static, K: Send + 'static> BodyFileWriter<W, K> {
    pub(crate) fn new(file: W, guard: K) -> Self {
        Self {
            out: Some((file, guard)),
            queued: Vec::new(),
            queued_len: 0,
        }
    }

    /// Queue `frame`; once [`WRITE_BATCH_BYTES`] or [`MAX_QUEUED_FRAMES`] are
    /// queued, write them and wait for the write. An error leaves the file in
    /// an unspecified state.
    pub(crate) async fn push(&mut self, frame: Bytes) -> std::io::Result<()> {
        if frame.is_empty() {
            return Ok(());
        }
        self.queued_len += frame.len();
        self.queued.push(frame);
        if self.queued_len >= WRITE_BATCH_BYTES || self.queued.len() >= MAX_QUEUED_FRAMES {
            self.write_queued().await?;
        }
        Ok(())
    }

    /// Write what is still queued and hand back the file (for fdatasync, or
    /// to drop it). Nothing is synced here. The guard is released when this
    /// returns: no write is in flight then, and the caller decides what
    /// happens to the file next.
    pub(crate) async fn finish(mut self) -> std::io::Result<W> {
        if !self.queued.is_empty() {
            self.write_queued().await?;
        }
        let (file, _guard) = self.out.take().ok_or_else(no_file)?;
        Ok(file)
    }

    async fn write_queued(&mut self) -> std::io::Result<()> {
        let mut out = self.out.take().ok_or_else(no_file)?;
        let frames = std::mem::take(&mut self.queued);
        self.queued_len = 0;
        // `out` stays one tuple inside the task, so however the task ends
        // the file is dropped before the guard.
        let (out, result) = tokio::task::spawn_blocking(move || {
            let result = write_all_frames(&mut out.0, &frames);
            drop(frames);
            (out, result)
        })
        .await
        .map_err(|e| std::io::Error::other(e.to_string()))?;
        self.out = Some(out);
        result
    }
}

fn no_file() -> std::io::Error {
    std::io::Error::other("body file writer lost its file to a failed write task")
}

/// `write_all` over several buffers: `Write::write_all_vectored` is not stable.
/// Platforms without a vectored file write (Windows) write one buffer per
/// call; the loop covers that and every short write.
fn write_all_frames(out: &mut impl Write, frames: &[Bytes]) -> std::io::Result<()> {
    let mut slices: Vec<IoSlice<'_>> = frames.iter().map(|f| IoSlice::new(f)).collect();
    let mut rest: &mut [IoSlice<'_>] = &mut slices;
    IoSlice::advance_slices(&mut rest, 0); // skip leading empty buffers
    while !rest.is_empty() {
        match out.write_vectored(rest) {
            Ok(0) => return Err(std::io::ErrorKind::WriteZero.into()),
            Ok(n) => IoSlice::advance_slices(&mut rest, n),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Seek, SeekFrom, Write};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex, mpsc};
    use std::time::{Duration, Instant};

    use axum::body::Bytes;

    use super::{BodyFileWriter, MAX_QUEUED_FRAMES, WRITE_BATCH_BYTES, write_all_frames};

    /// Accepts at most 7 bytes per call and fails every third call with
    /// `Interrupted`. The default `write_vectored` writes the first
    /// non-empty slice only, as on Windows.
    struct Choppy {
        out: Vec<u8>,
        calls: usize,
    }

    impl Write for Choppy {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.calls += 1;
            if self.calls.is_multiple_of(3) {
                return Err(std::io::ErrorKind::Interrupted.into());
            }
            let n = buf.len().min(7);
            self.out.extend_from_slice(&buf[..n]);
            Ok(n)
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn frames_are_written_in_order_across_short_and_interrupted_writes() {
        let mut frames = vec![Bytes::new()];
        for (i, len) in [1usize, 7, 8, 1000, 3].into_iter().enumerate() {
            frames.push(Bytes::from(vec![i as u8 + 1; len]));
            if i == 2 {
                frames.push(Bytes::new());
            }
        }
        let expected: Vec<u8> = frames.iter().flat_map(|f| f.iter().copied()).collect();
        let mut out = Choppy {
            out: Vec::new(),
            calls: 0,
        };
        write_all_frames(&mut out, &frames).unwrap();
        assert_eq!(out.out, expected);
    }

    struct Zero;

    impl Write for Zero {
        fn write(&mut self, _buf: &[u8]) -> std::io::Result<usize> {
            Ok(0)
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn zero_length_write_is_write_zero() {
        let err = write_all_frames(&mut Zero, &[Bytes::from_static(b"abc")]).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::WriteZero);
    }

    #[tokio::test]
    async fn writer_batches_frames_in_order_after_the_files_position() {
        let mut file = tempfile::tempfile().unwrap();
        file.write_all(&[0xFF; 100]).unwrap();
        let guard = Arc::new(());
        let mut writer = BodyFileWriter::new(file.try_clone().unwrap(), Arc::clone(&guard));

        let mut expected = Vec::new();
        let mut i = 0usize;
        while expected.len() <= 3 * WRITE_BATCH_BYTES + 777 {
            let len = (i * 7919) % 70_000;
            let frame: Vec<u8> = (0..len).map(|j| ((i * 13 + j * 7) % 253) as u8).collect();
            expected.extend_from_slice(&frame);
            writer.push(Bytes::from(frame)).await.unwrap();
            i += 1;
        }
        drop(writer.finish().await.unwrap());
        assert_eq!(Arc::strong_count(&guard), 1, "no guard lingers");

        let mut back = Vec::new();
        file.seek(SeekFrom::Start(0)).unwrap();
        file.read_to_end(&mut back).unwrap();
        assert_eq!(back[..100], [0xFF; 100]);
        assert!(back[100..] == expected[..], "body bytes differ");
    }

    /// Records every call, so the test sees how frames were batched.
    struct Recording {
        out: Vec<u8>,
        calls: usize,
    }

    impl Write for Recording {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.calls += 1;
            self.out.extend_from_slice(buf);
            Ok(buf.len())
        }

        fn write_vectored(&mut self, bufs: &[std::io::IoSlice<'_>]) -> std::io::Result<usize> {
            self.calls += 1;
            let mut n = 0;
            for b in bufs {
                self.out.extend_from_slice(b);
                n += b.len();
            }
            Ok(n)
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// Tiny frames are written once `MAX_QUEUED_FRAMES` are queued, long
    /// before the byte threshold, each batch in one vectored call.
    #[tokio::test]
    async fn many_tiny_frames_are_written_per_frame_count() {
        let mut writer = BodyFileWriter::new(
            Recording {
                out: Vec::new(),
                calls: 0,
            },
            (),
        );
        let n = 3 * MAX_QUEUED_FRAMES + 5;
        let expected: Vec<u8> = (0..n).map(|i| (i % 251) as u8).collect();
        for (i, b) in expected.iter().enumerate() {
            writer.push(Bytes::from(vec![*b])).await.unwrap();
            if i + 1 == MAX_QUEUED_FRAMES {
                assert!(writer.queued.is_empty(), "a full frame count is written");
            }
        }
        assert_eq!(writer.queued.len(), 5);
        let out = writer.finish().await.unwrap();
        assert_eq!(out.out, expected);
        assert_eq!(out.calls, 4, "three full batches and the rest");
    }

    /// Blocks its first write until released; records that it was dropped.
    struct Gated {
        gate: Option<mpsc::Receiver<()>>,
        out: Arc<Mutex<Vec<u8>>>,
        dropped: Arc<AtomicBool>,
    }

    impl Write for Gated {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            if let Some(gate) = self.gate.take() {
                let _ = gate.recv();
            }
            self.out.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl Drop for Gated {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::SeqCst);
        }
    }

    /// A request dropped while its write runs keeps the guard until that
    /// write has returned and the file is closed.
    #[tokio::test]
    async fn a_dropped_push_keeps_the_guard_until_its_write_has_returned() {
        let (release, gate) = mpsc::channel();
        let out = Arc::new(Mutex::new(Vec::new()));
        let dropped = Arc::new(AtomicBool::new(false));
        let guard = Arc::new(());
        let mut writer = BodyFileWriter::new(
            Gated {
                gate: Some(gate),
                out: Arc::clone(&out),
                dropped: Arc::clone(&dropped),
            },
            Arc::clone(&guard),
        );
        let data: Vec<u8> = (0..WRITE_BATCH_BYTES).map(|i| (i % 249) as u8).collect();

        let push = writer.push(Bytes::from(data.clone()));
        assert!(
            tokio::time::timeout(Duration::from_millis(50), push)
                .await
                .is_err(),
            "the write is held at its gate"
        );
        // The push future is gone (the request was cancelled); its write is not.
        drop(writer);
        assert_eq!(
            Arc::strong_count(&guard),
            2,
            "the write task holds the guard"
        );
        assert!(!dropped.load(Ordering::SeqCst));

        release.send(()).unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        while Arc::strong_count(&guard) > 1 {
            assert!(Instant::now() < deadline, "the guard was never released");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert!(
            dropped.load(Ordering::SeqCst),
            "file closed before the guard"
        );
        assert!(*out.lock().unwrap() == data, "the write landed whole");
    }
}
