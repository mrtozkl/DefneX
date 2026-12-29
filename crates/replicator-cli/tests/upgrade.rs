//! Frozen files from the pre-versioned console. Never regenerate these from
//! current structs: that would hide changes to defaults, wire names and CRCs.
use std::{
    fs,
    path::Path,
    process::{Command, Output},
};

const WORKSPACE: &str = include_str!("fixtures/workspace-c60018a.toml");
const CURSOR: &str = include_str!("fixtures/orders-v1.json");
const ENV: &str = "# external settings\nDEFNEX_DB_A_PASSWORD=demo-a\nDEFNEX_DB_B_PASSWORD=demo-b\n";
const PIPELINE: &str = r#"
pipeline_id = "orders"
[checkpoint]
path = "orders.json"
[source]
engine = "pg"
database = "a"
slot_name = "orders_slot"
publication_name = "orders_pub"
[target]
engine = "postgres"
database = "b"
[[mappings]]
source_name = "orders"
target_name = "sales"
key_columns = ["id"]
"#;

fn check(dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_defnex"))
        .current_dir(dir)
        .arg("upgrade-check")
        .args(args)
        .output()
        .unwrap()
}

#[test]
fn frozen_workspace_and_checkpoint_backup_are_byte_exact() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    for (path, bytes) in [
        ("old.toml", WORKSPACE),
        ("old.env", ENV),
        ("orders.json", CURSOR),
        ("orders.json.bak", CURSOR),
    ] {
        fs::write(dir.join(path), bytes).unwrap();
    }
    let args = [
        "--workspace",
        "old.toml",
        "--secrets",
        "old.env",
        "--require-checkpoints",
        "--backup-dir",
        "archive",
    ];
    let result = check(dir, &args);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let report: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(report["jobs"][0]["batch_seq"], 17);
    assert!(check(
        dir,
        &[
            "--workspace",
            "old.toml",
            "--secrets",
            "old.env",
            "--job",
            "orders",
            "--require-checkpoints"
        ]
    )
    .status
    .success());
    assert!(!check(
        dir,
        &[
            "--workspace",
            "old.toml",
            "--secrets",
            "old.env",
            "--job",
            "unknown"
        ]
    )
    .status
    .success());
    assert!(!report.to_string().contains("demo-a"));
    assert!(
        !check(dir, &args).status.success(),
        "never replace a previous backup"
    );
    let manifest: serde_json::Value =
        serde_json::from_slice(&fs::read(dir.join("archive/manifest.json")).unwrap()).unwrap();
    let files = manifest["files"].as_array().unwrap();
    assert_eq!(files.len(), 4);
    for entry in files {
        assert_eq!(
            fs::read(dir.join(entry["original"].as_str().unwrap())).unwrap(),
            fs::read(dir.join("archive").join(entry["file"].as_str().unwrap())).unwrap()
        );
    }
    assert_eq!(fs::read_to_string(dir.join("old.toml")).unwrap(), WORKSPACE);
    assert_eq!(fs::read_to_string(dir.join("old.env")).unwrap(), ENV);
    assert_eq!(fs::read_to_string(dir.join("orders.json")).unwrap(), CURSOR);
}

#[test]
fn legacy_pipeline_requires_matching_cursor_and_preserves_defaults() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let path = dir.join("pipeline.toml");
    fs::write(&path, PIPELINE).unwrap();
    let cfg = replicator_core::PipelineConfig::from_toml_file(&path).unwrap();
    assert_eq!(
        cfg.engine.snapshot_mode,
        replicator_core::SnapshotMode::CdcOnly
    );
    assert!(!cfg.engine.dlq.enabled);
    assert!(cfg.mappings[0].masking_rules.is_empty());
    let args = ["--config", "pipeline.toml", "--require-checkpoints"];
    assert!(check(dir, &args[..2]).status.success());
    assert!(!check(dir, &args).status.success());
    fs::write(dir.join("orders.json.bak"), CURSOR).unwrap();
    let result = check(dir, &args);
    assert!(result.status.success());
    assert!(String::from_utf8_lossy(&result.stdout).contains("backup"));
    fs::write(dir.join("orders.json"), CURSOR.replace("125004", "125005")).unwrap();
    assert!(!check(dir, &args).status.success());
    fs::write(dir.join("orders.json"), CURSOR).unwrap();
    assert!(check(dir, &args).status.success());
    for text in [
        PIPELINE.replace("orders_slot", "other_slot"),
        PIPELINE.replace("pipeline_id = \"orders\"", "pipeline_id = \"other\""),
        format!("schema_version = 2\n{PIPELINE}"),
    ] {
        fs::write(&path, text).unwrap();
        assert!(!check(dir, &args).status.success());
    }
}

#[test]
fn reject_wrong_document_and_unknown_options_before_backup() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    fs::write(dir.join("old.env"), ENV).unwrap();
    for text in [
        PIPELINE.into(),
        String::new(),
        format!("schema_version = 99\n{WORKSPACE}"),
        format!("{WORKSPACE}\nfuture_option = true\n"),
    ] {
        fs::write(dir.join("old.toml"), &text).unwrap();
        assert!(!check(
            dir,
            &[
                "--workspace",
                "old.toml",
                "--secrets",
                "old.env",
                "--backup-dir",
                "archive"
            ]
        )
        .status
        .success());
        assert!(!dir.join("archive").exists());
        assert_eq!(fs::read_to_string(dir.join("old.toml")).unwrap(), text);
    }
}
#[test]
fn ui_cannot_start_anonymous_even_on_loopback() {
    let temp = tempfile::tempdir().unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    for disabled in [None, Some("false"), Some("0"), Some("true")] {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_defnex"));
        for (key, _) in std::env::vars_os() {
            if key.to_string_lossy().starts_with("DEFNEX_") {
                cmd.env_remove(key);
            }
        }
        if let Some(value) = disabled {
            cmd.env("DEFNEX_AUTH_ENABLED", value)
                .env("DEFNEX_UI_PASSWORD", "test-only");
        }
        let output = cmd
            .current_dir(temp.path())
            .args(["ui", "--bind", &listener.local_addr().unwrap().to_string()])
            .output()
            .unwrap();
        assert!(!output.status.success());
        let reason = if disabled == Some("true") {
            "DEFNEX_UI_ROLES"
        } else {
            "authentication"
        };
        assert!(String::from_utf8_lossy(&output.stderr).contains(reason));
        assert!(!temp.path().join("defnex.toml").exists());
    }
}

#[test]
fn strict_ui_startup_never_seeds_a_missing_workspace() {
    let temp = tempfile::tempdir().unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_defnex"))
        .current_dir(temp.path())
        .env("DEFNEX_UI_PASSWORD", "only-for-this-test")
        .env("DEFNEX_UI_ROLES", r#"{"local:admin":"admin"}"#)
        .args([
            "ui",
            "--require-existing",
            "--bind",
            &listener.local_addr().unwrap().to_string(),
        ])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("defnex.toml"));
    assert!(!temp.path().join("defnex.toml").exists());
}
#[test]
fn old_helm_scientific_notation_is_accepted_without_rounding_fractional_limits() {
    let legacy = WORKSPACE.replace("8388608", "8.388608e+06");
    let ws = replicator_core::WorkspaceConfig::from_toml_str_unresolved(&legacy).unwrap();
    assert_eq!(ws.jobs[0].engine.max_batch_bytes, 8388608);
    assert!(replicator_core::WorkspaceConfig::from_toml_str_unresolved(
        &WORKSPACE.replace("8388608", "8388608.25")
    )
    .is_err());
}
