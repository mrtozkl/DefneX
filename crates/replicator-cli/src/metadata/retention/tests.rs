use super::*;

#[test]
fn policy_limits_and_storage_threshold() {
    let p = Policy {
        version: 1,
        enabled: false,
        audit_days: 90,
        run_days: 90,
        batch_size: 1000,
        interval_minutes: 60,
        warn_mib: 1024,
    };
    p.validate().unwrap();
    assert!(!p.warning((1 << 30) - 1));
    assert!(p.warning(1 << 30));
    for bad in [
        Policy { version: 0, ..p },
        Policy { audit_days: 0, ..p },
        Policy {
            run_days: 36501,
            ..p
        },
        Policy {
            batch_size: 10001,
            ..p
        },
        Policy {
            interval_minutes: 0,
            ..p
        },
        Policy {
            warn_mib: 1048577,
            ..p
        },
    ] {
        assert!(matches!(bad.validate(), Err(Error::Invalid(_))));
    }
}

/// Called only in the disposable database after the archive mover fixtures.
pub(crate) async fn live(db: &MetadataConfig) {
    let mut client = db.connect().await.unwrap();
    let initial = policy(&client).await.unwrap();
    assert_eq!(initial.version, 1);
    assert!(!initial.enabled);
    assert!(db.archive_logs(Trigger::Scheduled).await.unwrap().is_none());
    client
        .batch_execute(
            "INSERT INTO defnex.audit_events(recorded_at,payload)
         SELECT now()-interval '95 days',json_build_object('type','defnex.audit','test',i)::text
         FROM generate_series(1,3) i",
        )
        .await
        .unwrap();
    let draft = Policy {
        enabled: true,
        batch_size: 1,
        interval_minutes: 30,
        ..initial
    };
    assert_eq!(db.preview_retention(draft).await.unwrap(), counts((3, 0)));
    assert_eq!(policy(&client).await.unwrap(), initial);

    let (left, right) = tokio::join!(
        db.save_retention(draft, "cli"),
        db.save_retention(draft, "cli")
    );
    let saved = match (left, right) {
        (Ok(v), Err(Error::Conflict)) | (Err(Error::Conflict), Ok(v)) => v,
        _ => panic!("expected one committed policy change"),
    };
    assert_eq!(saved["policy"]["version"], 2);
    assert!(saved["next_run_at"].is_string());
    assert!(matches!(
        db.preview_retention(draft).await,
        Err(Error::Conflict)
    ));
    assert!(matches!(
        db.archive_logs(Trigger::Console(1)).await,
        Err(Error::Conflict)
    ));

    // A second console must skip a busy row, not wait for it and move a second batch.
    let lock = client.transaction().await.unwrap();
    lock.query_one(
        "SELECT version FROM defnex.retention_policy FOR UPDATE",
        &[],
    )
    .await
    .unwrap();
    assert!(db.archive_logs(Trigger::Scheduled).await.unwrap().is_none());
    assert!(matches!(
        db.archive_logs(Trigger::Cli(2)).await,
        Err(Error::Conflict)
    ));
    lock.rollback().await.unwrap();
    let tick = || db.archive_logs(Trigger::Scheduled);
    let (a, b) = tokio::join!(tick(), tick());
    assert_eq!(
        [a.unwrap(), b.unwrap()]
            .into_iter()
            .flatten()
            .collect::<Vec<_>>(),
        [counts((1, 0))]
    );
    assert!(tick().await.unwrap().is_none());
    let state = db.retention_status().await.unwrap();
    assert_eq!(state["last_audit"], 1);
    assert!(state["last_run_at"].is_string());
    assert!(state["last_error"].is_null());
    assert!(db.audit_snapshot().await.unwrap().contains("scheduler"));

    // A duplicate archive key aborts both moves, records the failure and leaves the
    // source available for a later retry. Only the intentionally duplicated test row is removed.
    let duplicate: i64 = client
        .query_one(
            "INSERT INTO defnex.audit_events_archive
         SELECT a.*, now() FROM defnex.audit_events a WHERE recorded_at < now()-interval '90 days'
         ORDER BY recorded_at,event_id LIMIT 1 RETURNING event_id",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert!(matches!(
        db.archive_logs(Trigger::Console(2)).await,
        Err(Error::Store(_))
    ));
    assert!(db.retention_status().await.unwrap()["last_error"].is_string());
    assert!(db
        .poll_retention()
        .await
        .unwrap()
        .contains("defnex_log_archive_failed 1\n"));
    assert_eq!(archive::preview(&client, 90, 90).await.unwrap(), (2, 0));
    client
        .execute(
            "DELETE FROM defnex.audit_events_archive WHERE event_id=$1",
            &[&duplicate],
        )
        .await
        .unwrap();
    let current = policy(&client).await.unwrap();
    let disabled = db
        .save_retention(
            Policy {
                enabled: false,
                ..current
            },
            "local:test",
        )
        .await
        .unwrap();
    assert!(disabled["next_run_at"].is_null());
    assert!(tick().await.unwrap().is_none());
    assert_eq!(
        db.archive_logs(Trigger::Cli(3)).await.unwrap(),
        Some(counts((1, 0)))
    );
    let state = db.retention_status().await.unwrap();
    assert!(state["last_error"].is_null());
    assert!(state["next_run_at"].is_null());
    assert_eq!(archive::preview(&client, 90, 90).await.unwrap(), (1, 0));
    let sample = db.poll_retention().await.unwrap();
    for expected in [
        "defnex_siem_pending 0\n",
        "defnex_siem_oldest_pending_seconds 0\n",
        "defnex_siem_paused 0\n",
        "defnex_siem_queue_bytes ",
        "defnex_log_archive_failed 0\n",
        "defnex_log_cleanup_failed 0\n",
        "defnex_log_monitor_up 1\n",
        "defnex_log_archive_overdue 0\n",
        "defnex_log_storage_bytes{store=\"archive\"}",
    ] {
        assert!(sample.contains(expected));
    }
}
