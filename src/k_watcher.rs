use kube::{Api, Client, runtime::{watcher, WatchStreamExt}};
use k8s_openapi::api::core::v1::Pod;
use anyhow::Result;
use futures_util::TryStreamExt;
use futures_util::stream::StreamExt;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc::{UnboundedSender, UnboundedReceiver, unbounded_channel};
use notify::{ RecommendedWatcher, RecursiveMode, EventKind, Watcher, Config,};
use crate::log_consumer::process;
use lazy_static::lazy_static;
use std::env;

lazy_static! {
    static ref SELF_POD_NAME: String =
        env::var("AGENT_POD_NAME").unwrap_or_default();

    static ref SELF_NAMESPACE: String =
        env::var("AGENT_POD_NAMESPACE").unwrap_or_default();

     static ref WATCHERMAP: Arc<Mutex<HashMap<String, RecommendedWatcher>>> =
        Arc::new(Mutex::new(HashMap::new()));
}


pub async fn start() -> Result<()> {
    let offsets_map = Arc::new(Mutex::new(HashMap::<String, u64>::new()));
    let offsets_clone = offsets_map.clone();
    let (tx,rx) = unbounded_channel::<PathBuf>();
     tokio::spawn(async move {
        deque_worker(rx,offsets_clone).await;
    });
    let client = Client::try_default().await?;
    let pods: Api<Pod> = Api::all(client);
    let mut stream = watcher(pods, Default::default())
        .applied_objects()
        .boxed();
    while let Some(pod) = stream.try_next().await? {
        let tx_clone = tx.clone();
        tokio::spawn(async move {
            handle_pod_event(pod,tx_clone).await;
        });
    }
    Ok(())
}



async fn handle_pod_event(pod: Pod,tx: UnboundedSender<PathBuf>) {
    let name = pod.metadata.name.clone().unwrap_or_default();
    let ns = pod.metadata.namespace.clone().unwrap_or_default();
    if ns == "kube-system" && name.contains("coredns") {
    println!("Skipping CoreDNS pod: {}", name);
    return;
    }
    if name == *SELF_POD_NAME && ns == *SELF_NAMESPACE {
        println!("Skipping self pod: {}", name);
        return;
    }
    println!("\n==============================");
    println!("POD EVENT: {}/{}", ns, name);
    let uid = pod.metadata.uid.clone().expect("UID missing from pod");
    if let Some(status) = pod.status {
        if let Some(container_statuses) = status.container_statuses {
            for cs in container_statuses {
                let cname = cs.name;
                let log_dir = build_log_dir(&ns, &name, &uid, &cname);
                println!("Container: {}", cname);
                println!("LogDir:   {}", log_dir);
                start_inotify_for_directory(PathBuf::from(log_dir.clone()),tx.clone());
            }
        }
    }
}

fn start_inotify_for_directory(path: PathBuf,tx: UnboundedSender<PathBuf>) {
    let dir_key = path.to_string_lossy().to_string();
    let mut map = WATCHERMAP.lock().unwrap();
    if map.contains_key(&dir_key){
        println!("already watching: {}",dir_key);
        return;
    };
    let mut watcher = RecommendedWatcher::new(
        move |res: notify::Result<notify::Event>| {
             match res {
            Ok(event) => {
                    for p in event.paths {
                        println!("FILE CHANGED: {}", p.display());
                        match event.kind{
                            EventKind::Modify(_)=>{
                               let _ = tx.send(p.clone());
                            }
                              _ => {} // forcing to use not igore other event
                        }
                    }
                }
                Err(e) => eprintln!("watch error: {:?}", e),
             }
        },
        Config::default(),
    ).expect("Failed to create watcher");
    watcher.watch(Path::new(&path), RecursiveMode::Recursive)
        .expect("Failed to watch directory");
    map.insert(dir_key.clone(), watcher);
    println!("added watcher for dir {} ",&dir_key);
}

async fn deque_worker(mut rx: UnboundedReceiver<PathBuf>,offsets_clone_map: Arc<Mutex<HashMap<String, u64>>>) {
    while let Some(path) = rx.recv().await {
        let offsets_for_task = offsets_clone_map.clone();
        tokio::task::spawn_blocking(move || {
    match process(&path, offsets_for_task) {
        Ok(_) => println!("Processed {}", path.display()),
        Err(err) => eprintln!("Error processing {}: {:#?}", path.display(), err),
    }
});
    }
}

fn build_log_dir(namespace: &str, pod_name: &str, uid: &str, container_name: &str) -> String {
    PathBuf::from("/var/log/pods")
        .join(format!("{}_{}_{}", namespace, pod_name, uid))
        .join(container_name)
        .to_string_lossy()
        .to_string()
}
