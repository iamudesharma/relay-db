#![cfg(feature = "native-storage")]

use relay_core::{Database, Options};
use std::process::Command;

#[tokio::test]
async fn offline_cli_archives_and_restores_opt_in_native_catalog() {
    let dir = tempfile::tempdir().unwrap();
    let live = dir.path().join("live");
    let archive = dir.path().join("archive");
    let restored = dir.path().join("restore");
    let mut options = Options::new(&live);
    options.native_storage = true;
    let db = Database::open(options).await.unwrap();
    let (route, credential) = db.provision_tenant("catalog-tenant".into()).await.unwrap();
    db.close().await.unwrap();
    let invoke = |data: &std::path::Path, subcommand: &str, args: &[&std::ffi::OsStr]| {
        let output = Command::new(env!("CARGO_BIN_EXE_relaydb"))
            .arg("--data-dir")
            .arg(data)
            .arg(subcommand)
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    };
    invoke(
        &live,
        "backup",
        &["--native-storage".as_ref(), archive.as_os_str()],
    );
    invoke(&restored, "restore", &[archive.as_os_str()]);
    let mut options = Options::new(restored);
    options.native_storage = true;
    let db = Database::open(options).await.unwrap();
    assert_eq!(
        db.authenticate(&credential).await.unwrap().shard_id(),
        route
    );
    db.close().await.unwrap();
}
