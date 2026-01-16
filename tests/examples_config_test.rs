use std::fs;
use std::path::{Path, PathBuf};

use pipeflow::config::Config;

fn collect_yaml_files(dir: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    for entry in fs::read_dir(dir).expect("Failed to read examples directory") {
        let entry = entry.expect("Failed to read directory entry");
        let path = entry.path();
        if path
            .extension()
            .and_then(|ext| ext.to_str())
            .map(|ext| ext == "yaml" || ext == "yml")
            .unwrap_or(false)
        {
            files.push(path);
        }
    }
    files.sort();
    files
}

#[test]
fn test_examples_configs_load() {
    let dir = Path::new("configs/examples");
    assert!(dir.is_dir(), "Missing configs/examples directory");

    let files = collect_yaml_files(dir);
    assert!(!files.is_empty(), "No example YAML files found");

    for path in files {
        Config::from_file(&path)
            .unwrap_or_else(|err| panic!("Failed to load example {:?}: {}", path, err));
    }
}

#[test]
fn test_crypto_redis_pg_directory_loads() {
    let dir = Path::new("configs/crypto_redis_pg");
    assert!(dir.is_dir(), "Missing configs/crypto_redis_pg directory");

    Config::from_file(dir).expect("Failed to load configs/crypto_redis_pg");
}
