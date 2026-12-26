//! Buffers for what a program is given and says, which may be a secret: every block is wiped before
//! the allocator has it back, also the one left behind when a buffer grows.

use alloc::vec::Vec;

use zeroize::Zeroizing;

/// Adds `more` to `bytes`, growing into a new block and wiping the old one: `Vec` alone would free
/// it as it is.
pub(super) fn append(bytes: &mut Zeroizing<Vec<u8>>, more: &[u8]) {
    let needed = bytes.len() + more.len();
    if needed > bytes.capacity() {
        let capacity = needed.max(bytes.capacity().saturating_mul(2));
        let mut larger = Zeroizing::new(Vec::with_capacity(capacity));
        larger.extend_from_slice(bytes);
        *bytes = larger;
    }
    bytes.extend_from_slice(more);
}

/// The most recent bytes of a stream, at most `limit`.
pub(super) struct Tail {
    limit: usize,
    /// Grows to `limit` bytes and is then written round.
    ring: Zeroizing<Vec<u8>>,
    /// Where the oldest byte is, once the ring is full; 0 before.
    oldest: usize,
}

impl Tail {
    pub(super) fn new(limit: usize) -> Self {
        Self {
            limit,
            ring: Zeroizing::default(),
            oldest: 0,
        }
    }

    pub(super) fn push(&mut self, more: &[u8]) {
        let more = &more[more.len().saturating_sub(self.limit)..];
        let (fill, over) = more.split_at(more.len().min(self.limit - self.ring.len()));
        append(&mut self.ring, fill);
        if over.is_empty() {
            return;
        }
        let (to_end, from_start) = over.split_at(over.len().min(self.limit - self.oldest));
        self.ring[self.oldest..][..to_end.len()].copy_from_slice(to_end);
        self.ring[..from_start.len()].copy_from_slice(from_start);
        self.oldest = (self.oldest + over.len()) % self.limit;
    }

    pub(super) fn len(&self) -> usize {
        self.ring.len()
    }

    /// The bytes held, the oldest first.
    pub(super) fn bytes(&self) -> Zeroizing<Vec<u8>> {
        let mut bytes = Zeroizing::new(Vec::with_capacity(self.ring.len()));
        bytes.extend_from_slice(&self.ring[self.oldest..]);
        bytes.extend_from_slice(&self.ring[..self.oldest]);
        bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_buffer_grows_only_into_a_block_of_ours() {
        let mut bytes = Zeroizing::<Vec<u8>>::default();
        let mut expected = Vec::new();
        for step in 0..200_u8 {
            let more = alloc::vec![step; usize::from(step) * 7 % 90];
            let room = bytes.capacity() - bytes.len();
            let before = bytes.as_ptr();
            append(&mut bytes, &more);
            assert_eq!(before == bytes.as_ptr(), more.len() <= room);
            expected.extend_from_slice(&more);
            assert_eq!(*bytes, expected);
        }
    }

    #[test]
    fn a_tail_holds_the_newest_bytes_in_order() {
        for limit in [0, 1, 2, 5, 64, 1000] {
            let mut tail = Tail::new(limit);
            let mut all: Vec<u8> = Vec::new();
            for step in 0..300_usize {
                let more: Vec<u8> = (0..step * 13 % 23)
                    .map(|at| ((step + at) % 251) as u8)
                    .collect();
                tail.push(&more);
                all.extend_from_slice(&more);
                assert_eq!(*tail.bytes(), all[all.len().saturating_sub(limit)..]);
            }
        }
    }
}
