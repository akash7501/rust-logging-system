use axum::{Json, extract::Query};
use serde::{Deserialize, Serialize};
use xxhash_rust::xxh3::xxh3_64;
use crate::tree_manager::GLOBAL_TREE_INDEX_MANAGER;
use crate::log_path::LOG_FILE_REGISTRY_MAP;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};

#[derive(Deserialize)]
pub struct SearchQuery {
    pub service: String,
    pub keys: String,
}

#[derive(Serialize)]
pub struct Resp {
    pub logs: Vec<String>,
}

pub async fn search(query: Query<SearchQuery>) -> Json<Resp> {
    let raw_keys: Vec<String> = query
        .keys
        .split(',')
        .map(|s| s.trim().to_string())
        .collect();

    let mut index = GLOBAL_TREE_INDEX_MANAGER.lock().unwrap();
    let  path_map = LOG_FILE_REGISTRY_MAP.lock().unwrap();
    let tree = index.get_tree(&query.service);
    let mut logs = Vec::new();
    for raw_key in raw_keys {
    let hashed_key = xxh3_64(raw_key.as_bytes());
    let rp = match tree.search(hashed_key) {
        Some(rp) => rp,
        None => continue,  
    };

    let reg = match path_map.get(&rp.file_id) {
        Some(reg) => reg,
        None => continue,
    };
    let seg = match reg.segment
        .iter()
        .find(|s| rp.offset >= s.start && rp.offset <= s.end)
    {
        Some(seg) => seg,
        None => continue,
    };
    let mut file = match File::open(&seg.log_path) {
        Ok(f) => f,
        Err(_) => continue,
    };
    if file.seek(SeekFrom::Start(rp.offset)).is_err() {
        continue;
    }

    let mut buffer = vec![0u8; rp.length as usize];
    if file.read_exact(&mut buffer).is_err() {
        continue;
    }
    logs.push(String::from_utf8_lossy(&buffer).to_string());
}

    Json(Resp { logs })
}
 // for raw_key in raw_keys {
    //     let hashed_key = xxh3_64(raw_key.as_bytes());
    //     if let Some(rp) = tree.search(hashed_key) {
    //         if let Some(reg) = path_map.get(&rp.file_id) {
    //             if let Some(seg) = reg.segment.iter().find(|s| rp.offset >= s.start && rp.offset <= s.end){
    //                 if let Ok(mut file) = File::open(&seg.log_path) {
    //                     if file.seek(SeekFrom::Start(rp.offset)).is_ok() {
    //                         let mut buffer = vec![0u8; rp.length as usize];
    //                         if file.read_exact(&mut buffer).is_ok() {
    //                             logs.push(String::from_utf8_lossy(&buffer).to_string());
    //                             continue;
    //                         }
    //                     }
    //                 }
    //             }
    //         }
    //         logs.push("error".to_string());
    //         continue;
    //     }

    //     logs.push("error".to_string());
    // }