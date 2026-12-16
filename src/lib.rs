pub mod archive;
pub mod collector;
pub mod compat;
pub mod config;
pub mod journal;
pub mod model;
pub mod monitoring;
pub mod poll_pressure;
pub mod raw;
pub mod reporting;
pub mod static_gtfs;
pub mod storage;
pub mod supervisor;
pub mod worker_benchmark;

/// Let Linux reclaim clean pages after a bulk pass over immutable archive data.
/// The filesystem may ignore this hint. Durability and verification are independent of it.
#[cfg(target_os = "linux")]
fn release_file_cache(file: &impl std::os::fd::AsFd) {
    use nix::fcntl::{PosixFadviseAdvice::POSIX_FADV_DONTNEED, posix_fadvise};
    let _ = posix_fadvise(file, 0, 0, POSIX_FADV_DONTNEED);
}

#[cfg(not(target_os = "linux"))]
fn release_file_cache<T>(_file: &T) {}

pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/protos/mod.rs"));
}
