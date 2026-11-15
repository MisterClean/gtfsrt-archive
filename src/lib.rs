pub mod archive;
pub mod collector;
pub mod compat;
pub mod config;
pub mod journal;
pub mod model;
pub mod monitoring;
pub mod raw;
pub mod reporting;
pub mod static_gtfs;
pub mod storage;
pub mod supervisor;
pub mod worker_benchmark;

pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/protos/mod.rs"));
}
