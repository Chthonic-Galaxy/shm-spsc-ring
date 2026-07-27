use std::hint::spin_loop;

use shared_memory::{Shmem, ShmemConf};

use shm_spsc_ring::{Packet, SharedRingBuffer};

const N: usize = 1024;
const SHM_ID: &str = "shm_spsc_ring_demo";

fn main() {
    let size_of = std::mem::size_of::<SharedRingBuffer<N>>();

    let shmem_config = ShmemConf::new().os_id(SHM_ID).size(size_of);
    let shmem: Shmem = match shmem_config.open() {
        Ok(shmem) => shmem,
        Err(err) => {
            eprintln!("failed to open shared memory (start the consumer first): {err}");
            std::process::exit(1);
        }
    };

    let buf_ptr = unsafe { &*(shmem.as_ptr() as *const SharedRingBuffer<N>) };

    for i in 1..=10_000_000u32 {
        let data = format!("demo message ({i})");
        let payload = data.as_bytes();
        let payload_len = payload.len().min(245);
        let mut packet = Packet {
            message_type: 1,
            payload: [0; 245],
            payload_len: payload_len as u16,
        };

        packet.payload[..payload_len].copy_from_slice(&payload[..payload_len]);

        while buf_ptr.push(packet).is_err() {
            spin_loop();
        }
    }
}
