//! A lock-free bounded ring buffer designed to live in shared memory.
//!
//! The buffer is a fixed-capacity queue coordinated purely through atomics on a
//! per-slot sequence number, so producer and consumer never take a lock on the
//! hot path. The layout is `#[repr(C)]` throughout so the same bytes can be
//! mapped into two processes and interpreted identically on both sides.
//!
//! The design follows the classic bounded-queue scheme popularised by Dmitry
//! Vyukov: each slot carries a sequence counter that encodes whose turn it is
//! to touch the slot, which lets `push` and `pop` detect "full" and "empty"
//! without a shared size field.

use std::{
    cell::UnsafeCell,
    hint::spin_loop,
    sync::atomic::{AtomicUsize, Ordering},
};

/// A fixed-size message moved through the ring.
///
/// `#[repr(C)]` keeps the field order stable across processes. The payload is a
/// fixed 245-byte buffer, which keeps a packet small enough to copy cheaply
/// while still carrying a useful message.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct Packet {
    pub message_type: u8,
    pub payload: [u8; 245],
    pub payload_len: u16,
}

/// One cell of the ring: the payload plus the sequence number that guards it.
#[repr(C)]
pub struct Slot {
    pub sequence: AtomicUsize,
    pub data: UnsafeCell<Packet>,
}

/// A bounded, lock-free ring buffer with `N` slots.
///
/// `N` must be a power of two so the index can wrap with a bitmask instead of a
/// modulo. `head` is the read cursor, `tail` the write cursor; both grow
/// monotonically and are mapped into the slot array by [`wrap_index`].
///
/// [`wrap_index`]: SharedRingBuffer::wrap_index
#[repr(C)]
pub struct SharedRingBuffer<const N: usize> {
    pub head: AtomicUsize, // read cursor
    pub tail: AtomicUsize, // write cursor
    pub buffer: [Slot; N],
}

impl<const N: usize> Default for SharedRingBuffer<N> {
    fn default() -> Self {
        Self::new()
    }
}

impl<const N: usize> SharedRingBuffer<N> {
    /// Creates an empty ring.
    ///
    /// # Panics
    ///
    /// Panics if `N` is not a power of two.
    pub fn new() -> Self {
        assert!(N & (N - 1) == 0, "ring capacity N must be a power of two");

        SharedRingBuffer {
            head: AtomicUsize::new(0),
            tail: AtomicUsize::new(0),
            buffer: std::array::from_fn(|i| Slot {
                sequence: AtomicUsize::new(i),
                data: UnsafeCell::new(Packet {
                    message_type: 0,
                    payload: [0; 245],
                    payload_len: 0,
                }),
            }),
        }
    }

    /// Maps a monotonically growing cursor onto a slot index.
    #[inline]
    pub fn wrap_index(index: usize) -> usize {
        index & (N - 1)
    }

    /// Publishes one packet into the ring.
    ///
    /// Returns `Err` when the ring is full. Reserves a slot with a CAS on
    /// `tail`, writes the payload, then releases the slot by advancing its
    /// sequence - the matching `Acquire` load in [`pop`] guarantees the reader
    /// observes the payload before the sequence bump.
    ///
    /// [`pop`]: SharedRingBuffer::pop
    pub fn push(&self, packet: Packet) -> Result<(), &'static str> {
        let mut slot: &Slot;
        let mut tail: usize = self.tail.load(Ordering::Relaxed);

        loop {
            slot = &self.buffer[Self::wrap_index(tail)];

            let seq = slot.sequence.load(Ordering::Acquire);
            let dif = (seq.wrapping_sub(tail)) as isize;

            if dif == 0 {
                match &self.tail.compare_exchange_weak(
                    tail,
                    tail + 1,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => break,
                    Err(cur_t) => tail = *cur_t,
                }
            } else if dif < 0 {
                return Err("the buffer is full");
            } else {
                tail = self.tail.load(Ordering::Relaxed);
            }
        }

        unsafe {
            *slot.data.get() = packet;
        }

        slot.sequence.store(tail + 1, Ordering::Release);

        Ok(())
    }

    /// Removes one packet from the ring, spinning until one is available.
    ///
    /// Reserves a slot with a CAS on `head`, reads the payload, then frees the
    /// slot for the next lap by advancing its sequence to `head + N`.
    pub fn pop(&self) -> Packet {
        let mut slot: &Slot;
        let mut head: usize = self.head.load(Ordering::Relaxed);

        loop {
            slot = &self.buffer[Self::wrap_index(head)];

            let seq = slot.sequence.load(Ordering::Acquire);
            let dif = (seq.wrapping_sub(head + 1)) as isize;

            if dif == 0 {
                match &self.head.compare_exchange_weak(
                    head,
                    head + 1,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => break,
                    Err(cur_h) => head = *cur_h,
                }
            } else if dif < 0 {
                spin_loop();
            } else {
                head = self.head.load(Ordering::Relaxed);
            }
        }

        let data: Packet;

        unsafe {
            data = *slot.data.get();
        }

        slot.sequence.store(head + N, Ordering::Release);

        data
    }
}

// SAFETY: access to each slot's payload is serialised by its atomic sequence
// number - a slot is only written after a producer wins the CAS on `tail`, and
// only read after a consumer wins the CAS on `head`, so the `UnsafeCell` is
// never touched by two threads at once.
unsafe impl<const N: usize> Sync for SharedRingBuffer<N> {}
unsafe impl<const N: usize> Send for SharedRingBuffer<N> {}

#[cfg(test)]
mod tests {
    use super::*;
    use std::hint::spin_loop;
    use std::sync::Arc;
    use std::thread;

    fn packet_with(i: u32) -> Packet {
        let mut packet = Packet {
            message_type: 1,
            payload: [0; 245],
            payload_len: 4,
        };
        packet.payload[0..4].copy_from_slice(&i.to_le_bytes());
        packet
    }

    fn index_of(p: &Packet) -> u32 {
        u32::from_le_bytes(p.payload[0..4].try_into().unwrap())
    }

    #[test]
    fn push_then_pop_roundtrip() {
        let ring = SharedRingBuffer::<8>::new();
        ring.push(packet_with(42)).unwrap();
        assert_eq!(index_of(&ring.pop()), 42);
    }

    #[test]
    fn reports_full_at_capacity() {
        let ring = SharedRingBuffer::<4>::new();
        for i in 0..4 {
            ring.push(packet_with(i)).unwrap();
        }
        assert_eq!(ring.push(packet_with(99)), Err("the buffer is full"));
    }

    #[test]
    fn wraps_around_many_times() {
        // Capacity 4, but push/pop far more than that to exercise wrap-around.
        let ring = SharedRingBuffer::<4>::new();
        for i in 0..1000 {
            ring.push(packet_with(i)).unwrap();
            assert_eq!(index_of(&ring.pop()), i);
        }
    }

    /// Cross-thread SPSC with a modest packet count - small enough to run
    /// under ThreadSanitizer/Miri in reasonable time, still exercising the real
    /// producer/consumer handshake and payload ordering.
    #[test]
    fn concurrent_spsc_no_races() {
        // Miri emulates every operation, so keep the count small there; native
        // and sanitizer runs use the full million.
        #[cfg(miri)]
        const TOTAL: u32 = 2_000;
        #[cfg(not(miri))]
        const TOTAL: u32 = 1_000_000;

        let buffer = Arc::new(SharedRingBuffer::<1024>::new());
        let producer_buf = buffer.clone();

        let producer = thread::spawn(move || {
            for i in 0..TOTAL {
                let packet = packet_with(i);
                while producer_buf.push(packet).is_err() {
                    spin_loop();
                }
            }
        });

        let mut expected = 0;
        while expected < TOTAL {
            assert_eq!(index_of(&buffer.pop()), expected);
            expected += 1;
        }

        producer.join().unwrap();
        assert_eq!(expected, TOTAL);
    }

    #[cfg(not(miri))]
    #[test]
    fn test_high_frequency_spsc() {
        const TOTAL_PACKETS: u32 = 100_000_000;

        let buffer = Arc::new(SharedRingBuffer::<1024>::new());
        let producer_buf = buffer.clone();

        let producer_handle = thread::spawn(move || {
            for i in 0..TOTAL_PACKETS {
                let packet = packet_with(i);
                while producer_buf.push(packet).is_err() {
                    spin_loop();
                }
            }
        });

        let mut expected_index = 0;
        while expected_index < TOTAL_PACKETS {
            let p = buffer.pop();
            assert_eq!(index_of(&p), expected_index);
            expected_index += 1;
        }

        producer_handle.join().unwrap();
        assert_eq!(expected_index, TOTAL_PACKETS);
    }
}
