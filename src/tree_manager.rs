use std::collections::HashMap;
use std::path::Path;
use lazy_static::lazy_static;
use std::sync::{Arc, Mutex};



use crate::btree_node::BTree;


pub struct IndexManager {
    trees: HashMap<String, BTree>,
}

impl IndexManager {
    pub fn new() -> Self {
        Self {
            trees: HashMap::new(),
        }
    }

    pub fn get_tree(&mut self,service:&str)->&mut BTree {
        if self.trees.contains_key(service){
            return self.trees.get_mut(service).unwrap();
        }
        
        let file_path =format!("/data/index_{}.idx",service);
        let tree = BTree::open(Path::new(&file_path));
        self.trees.insert(service.to_string(),tree);
        self.trees.get_mut(service).unwrap()

    }

    pub fn flush_all(&mut self) {
        for tree in self.trees.values_mut() {
            tree.flush();
        }
    }
}

lazy_static! {
    pub static ref GLOBAL_TREE_INDEX_MANAGER: Arc<Mutex<IndexManager>> =
        Arc::new(Mutex::new(IndexManager::new()));
}
