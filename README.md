# shm-spsc-ring

[![CI](https://github.com/Chthonic-Galaxy/shm-spsc-ring/actions/workflows/ci.yml/badge.svg)](https://github.com/Chthonic-Galaxy/shm-spsc-ring/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

A lock-free bounded ring buffer for **inter-process communication over shared
memory**, written in Rust. Two processes map the same buffer and exchange
fixed-size packets with no locks on the hot path — coordination is done entirely
through atomic sequence numbers per slot.

The queue follows the classic bounded-queue design popularised by Dmitry
Vyukov: every slot carries a sequence counter that encodes whose turn it is to
touch it, so `push` and `pop` can detect *full* and *empty* without a shared
size field and without a mutex.

## Why it exists

Shared memory is the fastest IPC transport available — no syscall per message,
no kernel copy. But a shared buffer needs concurrency control that works across
*process* boundaries, where you cannot use a normal `Mutex`. This crate puts the
whole synchronisation protocol into the buffer's own bytes: an atomic `head`, an
atomic `tail`, and a per-slot atomic `sequence`.

## Design

- **Lock-free hot path.** `push` reserves a slot with a `compare_exchange` on
  `tail`, writes the payload, then publishes it with a `Release` store on the
  slot's sequence. `pop` mirrors it on `head` with an `Acquire` load. The
  Acquire/Release pair is what guarantees a reader sees the payload *before* it
  sees the sequence bump.
- **`#[repr(C)]` throughout.** The buffer, its slots and the packet all have a
  stable, process-independent layout, so the same mapped bytes are valid in
  both processes.
- **Power-of-two capacity.** The cursor wraps with a bitmask (`index & (N-1)`)
  instead of a modulo.
- **Fixed 248-byte packet.** A one-byte type tag, a 245-byte payload and a
  two-byte length — small enough to copy cheaply.

## Correctness

The concurrency is checked. All three pass clean:

| Tool | What it proves | Workload |
|------|----------------|----------|
| **ThreadSanitizer** | no data races | 1,000,000 packets, producer + consumer threads |
| **Miri** (single-thread) | no undefined behaviour in the `unsafe` blocks | round-trip / full / wrap-around |
| **Miri** (concurrent) | ordering holds under a weak-memory model | 2,000 packets, two threads |

```bash
# data-race detector
RUSTFLAGS="-Zsanitizer=thread" cargo +nightly test -Zbuild-std \
  --target x86_64-unknown-linux-gnu --lib concurrent_spsc_no_races

# UB + weak-memory model
cargo +nightly miri test
```

A stress test also streams 100,000,000 packets through the ring on the stable
toolchain and asserts every payload arrives exactly once, in order.

## Benchmarks

Measured with [criterion](https://github.com/criterion-rs/criterion.rs) on an
**Intel Core i7-7700HQ @ 2.80 GHz** (stable toolchain, release profile with LTO,
100 samples). Numbers are medians; reproduce with `cargo bench`.

| Workload | Latency | Throughput | Byte rate |
|----------|---------|------------|-----------|
| single-thread `push`+`pop`, capacity 64 | 42.3 ns / pair | 23.7 Melem/s | ~5.9 GB/s |
| single-thread `push`+`pop`, capacity 1024 | 46.2 ns / pair | 21.6 Melem/s | ~5.4 GB/s |
| cross-thread SPSC, capacity 1024 | — | 6.85 Melem/s | ~1.7 GB/s |

The cross-thread number is lower than the single-thread one because the two
cursors then live on different cores and the cache line bounces between them —
`head` and `tail` currently share a cache line, so this is a known false-sharing
hot spot and the obvious next optimisation (64-byte padding between the two
cursors).

## Usage

```rust
use shm_spsc_ring::{Packet, SharedRingBuffer};

// Capacity must be a power of two.
let ring = SharedRingBuffer::<1024>::new();

let mut packet = Packet { message_type: 1, payload: [0; 245], payload_len: 4 };
packet.payload[..4].copy_from_slice(&42u32.to_le_bytes());

ring.push(packet).expect("ring not full");
let got = ring.pop();
assert_eq!(&got.payload[..4], &42u32.to_le_bytes());
```

The `producer` and `consumer` binaries show the cross-process case: the consumer
creates the shared-memory mapping and drains it, the producer opens the same
mapping and fills it.

```bash
cargo run --release --bin consumer   # creates the mapping, prints what it reads
cargo run --release --bin producer   # opens the mapping, streams packets in
```

## Layout

```
src/lib.rs            the ring buffer (push / pop / sequence protocol)
src/bin/consumer.rs   creates the shared-memory mapping, drains packets
src/bin/producer.rs   opens the mapping, streams packets in
benches/ring_buffer.rs criterion throughput benchmarks
```

## License

MIT
