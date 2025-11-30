use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::{Arc, Mutex};
use lazy_static::lazy_static;

#[derive(Clone)]
pub struct LogSegment {
    pub log_path: String,
    pub size: u64,
    pub start: u64,
    pub end: u64,
}

#[derive(Clone)]
pub struct LogFile_Registry {
    pub file_id: u64,
    pub segment: Vec<LogSegment>,
}

lazy_static! {
    pub static ref LOG_FILE_REGISTRY_MAP: Arc<Mutex<HashMap<u64, LogFile_Registry>>> =
        Arc::new(Mutex::new(HashMap::new()));
}

pub fn generate_file_id(path: &str) -> u64 {
    let mut h = std::collections::hash_map::DefaultHasher::new();
    path.hash(&mut h);
    h.finish()
}

pub fn update_file_registry(path: &str, size: u64, end_offset: u64,file_id:u64) {
    let segment = LogSegment {
        log_path: path.to_string(),
        size:size,
        start: 0,
        end: end_offset,
    };

    let mut map = LOG_FILE_REGISTRY_MAP.lock().unwrap();

    map.entry(file_id)
        .and_modify(|e| {
            e.segment.clear();
            e.segment.push(segment.clone());
        })
        .or_insert(LogFile_Registry {
            file_id,
            segment: vec![segment],
        });
}
