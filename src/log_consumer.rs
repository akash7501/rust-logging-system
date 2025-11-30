use std::collections::HashMap;
use std::collections::HashMap;
use std::io::{ Seek, SeekFrom,Read};
use crate::tree_manager::GLOBAL_TREE_INDEX_MANAGER;
use crate::log_path::{generate_file_id, update_file_registry};
use xxhash_rust::xxh3::xxh3_64;
use std::sync::{Arc, Mutex};
use std::fs::File;
use std::path::{Path};
use crate::btree_node::{RecordPointer};

fn hash_key(msg: &str) -> u64 {
    xxh3_64(msg.as_bytes())
}

pub fn process( path: &Path, offsets: Arc<Mutex<HashMap<String, u64>>>) -> std::io::Result<()> {
    let full_path = path.to_string_lossy().to_string();
    let file_id = generate_file_id(full_path.as_str());
    let mut offsets_map = offsets.lock().unwrap();
    let start_offset = offsets_map.get(&full_path).cloned().unwrap_or(0);
    let mut file = File::open(&path)?;
    file.seek(SeekFrom::Start(start_offset))?;
    let mut buf = String::new();
    let bytes = file.read_to_string(&mut buf)?;
    if bytes == 0 {
        return Ok(());
    }
    let lines: Vec<&str> = buf.lines().collect();
    let mut current_offset = start_offset;
    for line in lines {
        let length = line.len() as u32;
        let (service_opt, msg_opt) = extract_service_and_msg(line);
        if let (Some(service), Some(msg)) = (service_opt, msg_opt) {
            let rp = RecordPointer {
                file_id,
                offset: current_offset,
                length,
            };
            let mut mgr = GLOBAL_TREE_INDEX_MANAGER.lock().unwrap();
            let tree = mgr.get_tree(&service);
            let key_hash = hash_key(&msg);
            tree.insert(key_hash, rp);
            println!(
                "INSERT → service={} | key={} | offset={} | len={}",
                service, key_hash, current_offset, length
            );
        }
        current_offset += length as u64 + 1;
    }
    offsets_map.insert(full_path.clone(), start_offset + bytes as u64);
    update_file_registry(full_path.as_str(),bytes as u64,start_offset + bytes as u64,file_id);
    Ok(())
}


pub fn extract_service_and_msg(line: &str) -> (Option<String>, Option<String>) {
    let mut service = None;
    let mut msg = None;

    if let Some(start) = line.find("\"service\":\"") {
        let rest = &line[start + 11..];
        if let Some(end) = rest.find('"') {
            service = Some(rest[..end].to_string());
        }
    }

    if let Some(start) = line.find("\"msg\":\"") {
        let rest = &line[start + 7..];
        if let Some(end) = rest.find('"') {
            msg = Some(rest[..end].to_string());
        }
    }

    (service, msg)
}