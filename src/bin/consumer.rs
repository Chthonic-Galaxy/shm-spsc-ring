use shared_memory::{Shmem, ShmemConf, ShmemError};

use shm_spsc_ring::{Packet, SharedRingBuffer};

const N: usize = 1024;
const SHM_ID: &str = "shm_spsc_ring_demo";

fn main() {
    let size_of = std::mem::size_of::<SharedRingBuffer<N>>();

    let shmem_config = ShmemConf::new().os_id(SHM_ID).size(size_of);
    let shmem: Shmem = match shmem_config.clone().create() {
        Ok(shmem) => shmem,
        Err(ShmemError::MapCreateFailed(_)) | Err(ShmemError::MappingIdExists) => {
            match shmem_config.open() {
                Ok(shmem) => shmem,
                Err(err) => {
                    eprintln!("failed to open shared memory: {err}");
                    std::process::exit(1);
                }
            }
        }
        Err(err) => {
            eprintln!("failed to create shared memory: {err}");
            std::process::exit(1);
        }
    };

    //FIX: This may possibly overwrite existing data on an existing shmem
    let buf_ptr = unsafe { &*(shmem.as_ptr() as *const SharedRingBuffer<N>) };
    unsafe {
        std::ptr::write(
            shmem.as_ptr() as *mut SharedRingBuffer<N>,
            SharedRingBuffer::new(),
        );
    }

    loop {
        let packet: Packet = buf_ptr.pop();
        let payload = &packet.payload[..packet.payload_len as usize];

        match str::from_utf8(payload) {
            Ok(data) => println!(
                "consumer received data of type({}): '{}'",
                packet.message_type, data
            ),
            Err(_) => println!("consumer received binary data that is not a string"),
        }
    }
}
