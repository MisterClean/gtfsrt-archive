pub mod archive;
pub mod collector;
pub mod config;
pub mod journal;
pub mod model;
pub mod raw;
pub mod static_gtfs;
pub mod storage;

pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/protos/mod.rs"));
}
