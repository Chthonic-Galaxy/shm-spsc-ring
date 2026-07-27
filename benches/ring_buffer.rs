//! Throughput benchmarks for the lock-free ring buffer.
//!
//! Two workloads:
//!   * `single_thread` - a `push` immediately followed by a `pop` on one
//!     thread, isolating the raw per-operation cost with no contention.
//!   * `spsc_cross_thread` - a dedicated producer thread and a consumer thread,
//!     measuring end-to-end throughput under real cross-core cache traffic.
//!
//! Throughput is reported in elements/s; multiply by 248 B (packet size) for
//! the byte rate.

use std::hint::{black_box, spin_loop};
use std::sync::Arc;
use std::thread;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};

use shm_spsc_ring::{Packet, SharedRingBuffer};

fn make_packet(i: u32) -> Packet {
    let mut packet = Packet {
        message_type: 1,
        payload: [0; 245],
        payload_len: 4,
    };
    packet.payload[0..4].copy_from_slice(&i.to_le_bytes());
    packet
}

/// One `push` + `pop` on a single thread, across a few ring capacities.
fn bench_single_thread(c: &mut Criterion) {
    let mut group = c.benchmark_group("single_thread_push_pop");
    group.throughput(Throughput::Elements(1));

    // A fresh ring per capacity. N is a const generic, so enumerate explicitly.
    // Boxed so a larger ring lands on the heap rather than the bench thread's
    // stack (in real use the buffer lives in a shared-memory mapping, not on
    // the stack).
    let ring64 = Box::new(SharedRingBuffer::<64>::new());
    let ring1k = Box::new(SharedRingBuffer::<1024>::new());

    group.bench_with_input(BenchmarkId::from_parameter(64), &ring64, |b, ring| {
        let mut i = 0u32;
        b.iter(|| {
            ring.push(black_box(make_packet(i))).unwrap();
            let p = ring.pop();
            i = i.wrapping_add(1);
            black_box(p);
        });
    });
    group.bench_with_input(BenchmarkId::from_parameter(1024), &ring1k, |b, ring| {
        let mut i = 0u32;
        b.iter(|| {
            ring.push(black_box(make_packet(i))).unwrap();
            let p = ring.pop();
            i = i.wrapping_add(1);
            black_box(p);
        });
    });

    group.finish();
}

/// End-to-end SPSC: producer thread streams N packets, consumer drains them.
fn bench_spsc_cross_thread(c: &mut Criterion) {
    const BATCH: u32 = 1_000_000;

    let mut group = c.benchmark_group("spsc_cross_thread");
    group.throughput(Throughput::Elements(u64::from(BATCH)));
    group.sample_size(20);

    group.bench_function("capacity_1024", |b| {
        b.iter(|| {
            let buffer = Arc::new(SharedRingBuffer::<1024>::new());
            let producer_buf = buffer.clone();

            let producer = thread::spawn(move || {
                for i in 0..BATCH {
                    let packet = make_packet(i);
                    while producer_buf.push(packet).is_err() {
                        spin_loop();
                    }
                }
            });

            let mut received = 0u32;
            while received < BATCH {
                black_box(buffer.pop());
                received += 1;
            }

            producer.join().unwrap();
        });
    });

    group.finish();
}

criterion_group!(benches, bench_single_thread, bench_spsc_cross_thread);
criterion_main!(benches);
