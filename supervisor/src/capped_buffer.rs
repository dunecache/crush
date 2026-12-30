//! Bounded output buffer keeping the head and tail of a stream.
//!
//! Port of Go's `internal/shell/capped_buffer.go`: the first `limit / 2`
//! bytes are kept verbatim, and a ring holds the latest `limit / 2` bytes,
//! so a command that never stops writing cannot exhaust memory. Safe for
//! concurrent use; share between reader tasks and readers via `Arc`.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard};

/// Per-stream retention cap in bytes (Go `maxKeptOutput`).
pub const MAX_KEPT_OUTPUT: usize = 1 << 20;

/// Go `utf8.UTFMax`.
const UTF_MAX: usize = 4;

struct Inner {
    half: usize,
    head: Vec<u8>,
    /// Latest bytes past the head; oldest byte at `next` once full.
    ring: Vec<u8>,
    next: usize,
    dropped: i64,
}

/// Fixed-memory output buffer: first and last `limit / 2` bytes of a stream.
pub struct CappedBuffer {
    inner: Mutex<Inner>,
    seq: AtomicU64,
}

impl std::fmt::Debug for CappedBuffer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CappedBuffer")
            .field("seq", &self.seq())
            .field("dropped", &self.dropped())
            .finish()
    }
}

impl CappedBuffer {
    /// Creates an empty buffer keeping at most `limit` bytes of content.
    pub fn new(limit: usize) -> Self {
        CappedBuffer {
            inner: Mutex::new(Inner {
                half: limit / 2,
                head: Vec::new(),
                ring: Vec::new(),
                next: 0,
                dropped: 0,
            }),
            seq: AtomicU64::new(0),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Appends one chunk; increments the sequence counter once per
    /// non-empty write.
    pub fn write(&self, p: &[u8]) {
        if p.is_empty() {
            return;
        }
        let mut inner = self.lock();
        let half = inner.half;
        let mut rest = p;

        let take = half.saturating_sub(inner.head.len()).min(rest.len());
        inner.head.extend_from_slice(&rest[..take]);
        rest = &rest[take..];

        if half == 0 {
            inner.dropped += rest.len() as i64;
        } else {
            let fill = half.saturating_sub(inner.ring.len()).min(rest.len());
            inner.ring.extend_from_slice(&rest[..fill]);
            rest = &rest[fill..];

            if rest.len() > half {
                inner.dropped += (rest.len() - half) as i64;
                rest = &rest[rest.len() - half..];
            }
            // `rest` non-empty here implies the ring is full.
            while !rest.is_empty() {
                let count = (half - inner.next).min(rest.len());
                let next = inner.next;
                inner.ring[next..next + count].copy_from_slice(&rest[..count]);
                inner.dropped += count as i64;
                inner.next = (inner.next + count) % half;
                rest = &rest[count..];
            }
        }
        self.seq.fetch_add(1, Ordering::SeqCst);
    }

    /// Number of non-empty writes so far.
    pub fn seq(&self) -> u64 {
        self.seq.load(Ordering::SeqCst)
    }

    /// Bytes discarded because the buffer overflowed.
    pub fn dropped(&self) -> i64 {
        self.lock().dropped
    }

    /// Returns the retained head and tail, with a
    /// `"\n\n... [<n> bytes truncated] ...\n\n"` marker between them when
    /// bytes were dropped (Go `String()`). Partial UTF-8 runes at the
    /// seams are trimmed, at most `UTFMax` bytes, so binary output
    /// survives; the result is lossy UTF-8 as Rust `String` requires.
    pub fn string(&self) -> String {
        let inner = self.lock();
        let (older, newer) = ring_parts(&inner);
        if inner.dropped == 0 {
            let mut out = Vec::with_capacity(inner.head.len() + inner.ring.len());
            out.extend_from_slice(&inner.head);
            out.extend_from_slice(older);
            out.extend_from_slice(newer);
            return String::from_utf8_lossy(&out).into_owned();
        }

        let mut head: &[u8] = &inner.head;
        if !head.is_empty() {
            let mut start = head.len() - 1;
            while start > 0 && head.len() - start < UTF_MAX && !is_rune_start(head[start]) {
                start -= 1;
            }
            if !is_full_rune(&head[start..]) {
                head = &head[..start];
            }
        }
        let mut skip = 0;
        while skip < inner.ring.len()
            && skip < UTF_MAX - 1
            && !is_rune_start(ring_byte(older, newer, skip))
        {
            skip += 1;
        }
        let dropped = inner.dropped + (inner.head.len() - head.len() + skip) as i64;
        let (older, newer) = advance(older, newer, skip);

        let mut out = Vec::with_capacity(head.len() + older.len() + newer.len() + 32);
        out.extend_from_slice(head);
        out.extend_from_slice(b"\n\n... [");
        out.extend_from_slice(dropped.to_string().as_bytes());
        out.extend_from_slice(b" bytes truncated] ...\n\n");
        out.extend_from_slice(older);
        out.extend_from_slice(newer);
        String::from_utf8_lossy(&out).into_owned()
    }

    /// Returns at most the last `max_bytes` of retained output without
    /// copying the whole buffer. When bytes were cut from the front,
    /// leading partial UTF-8 bytes are skipped so valid UTF-8 stays valid.
    pub fn tail(&self, max_bytes: usize) -> String {
        if max_bytes == 0 {
            return String::new();
        }
        let inner = self.lock();
        let (mut older, mut newer) = ring_parts(&inner);
        let mut head: &[u8] = &[];
        let mut cut = inner.dropped > 0;

        if inner.ring.len() >= max_bytes {
            let skip = inner.ring.len() - max_bytes;
            if skip > 0 {
                cut = true;
            }
            let advanced = advance(older, newer, skip);
            older = advanced.0;
            newer = advanced.1;
        } else if inner.dropped == 0 {
            let need_head = max_bytes - inner.ring.len();
            if need_head < inner.head.len() {
                head = &inner.head[inner.head.len() - need_head..];
                cut = true;
            } else {
                head = &inner.head;
            }
        }

        let mut out = Vec::with_capacity(head.len() + older.len() + newer.len());
        out.extend_from_slice(head);
        out.extend_from_slice(older);
        out.extend_from_slice(newer);
        if cut {
            let mut skip = 0;
            while skip < out.len() && skip < UTF_MAX - 1 && !is_rune_start(out[skip]) {
                skip += 1;
            }
            out.drain(..skip);
        }
        String::from_utf8_lossy(&out).into_owned()
    }
}

/// Splits the ring into `older` (from `next` to the end) then `newer`.
fn ring_parts(inner: &Inner) -> (&[u8], &[u8]) {
    (&inner.ring[inner.next..], &inner.ring[..inner.next])
}

/// Byte `i` of the tail, which is `older` followed by `newer`.
fn ring_byte(older: &[u8], newer: &[u8], i: usize) -> u8 {
    if i < older.len() {
        older[i]
    } else {
        newer[i - older.len()]
    }
}

/// Drops the first `skip` bytes from `older` then `newer`.
fn advance<'a>(older: &'a [u8], newer: &'a [u8], skip: usize) -> (&'a [u8], &'a [u8]) {
    if skip < older.len() {
        (&older[skip..], newer)
    } else {
        (&[], &newer[skip - older.len()..])
    }
}

/// Go `utf8.RuneStart`: true when `b` is not a continuation byte.
fn is_rune_start(b: u8) -> bool {
    b & 0b1100_0000 != 0b1000_0000
}

/// Go `utf8.FullRune`: an invalid encoding counts as a full (width-1
/// error) rune; only an incomplete valid prefix at the end is not full.
fn is_full_rune(bytes: &[u8]) -> bool {
    match std::str::from_utf8(bytes) {
        Ok(_) => true,
        Err(e) => e.error_len().is_some(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn under_cap_writes_round_trip() {
        let buffer = CappedBuffer::new(64);
        buffer.write(b"hello ");
        buffer.write(b"world");
        assert_eq!(buffer.string(), "hello world");
        assert_eq!(buffer.dropped(), 0);
        assert_eq!(buffer.seq(), 2);
    }

    #[test]
    fn empty_write_does_not_advance_seq() {
        let buffer = CappedBuffer::new(64);
        buffer.write(b"");
        buffer.write(b"x");
        assert_eq!(buffer.seq(), 1);
    }

    #[test]
    fn over_cap_keeps_head_and_tail_with_marker() {
        // Six 10-byte blocks into a 20-byte buffer (half = 10): head keeps
        // the first block, the ring ends holding the last block, and the
        // four middle blocks are counted as dropped.
        let buffer = CappedBuffer::new(20);
        for block in [b"A", b"B", b"C", b"D", b"E", b"F"] {
            let chunk = [block[0]; 10];
            buffer.write(&chunk);
        }
        let text = buffer.string();
        assert_eq!(
            text,
            "AAAAAAAAAA\n\n... [40 bytes truncated] ...\n\nFFFFFFFFFF"
        );
        assert!(
            text.len() <= 20 + 32,
            "len {} exceeds cap + marker",
            text.len()
        );
        assert!(buffer.dropped() > 0);
        assert_eq!(buffer.seq(), 6);
    }

    #[test]
    fn tail_returns_last_bytes() {
        let buffer = CappedBuffer::new(20);
        for block in [b"A", b"B", b"C", b"D", b"E", b"F"] {
            buffer.write(&[block[0]; 10]);
        }
        assert_eq!(buffer.tail(5), "FFFFF");
        assert_eq!(buffer.tail(0), "");
    }

    #[test]
    fn tail_under_cap_returns_suffix() {
        let buffer = CappedBuffer::new(64);
        buffer.write(b"hello world");
        assert_eq!(buffer.tail(5), "world");
        assert_eq!(buffer.tail(64), "hello world");
    }

    #[test]
    fn multibyte_round_trip() {
        let buffer = CappedBuffer::new(64);
        buffer.write("héllo→".as_bytes());
        assert_eq!(buffer.string(), "héllo→");
    }

    #[test]
    fn shared_across_threads() {
        let buffer = std::sync::Arc::new(CappedBuffer::new(1 << 20));
        let mut handles = Vec::new();
        for _ in 0..4 {
            let shared = buffer.clone();
            handles.push(std::thread::spawn(move || {
                for _ in 0..100 {
                    shared.write(b"chunk;");
                }
            }));
        }
        for handle in handles {
            handle.join().expect("writer thread panics");
        }
        assert_eq!(buffer.seq(), 400);
        assert_eq!(buffer.string().len(), 400 * 6);
    }
}
