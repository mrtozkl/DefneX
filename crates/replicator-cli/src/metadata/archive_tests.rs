//! Runs inside the disposable live PostgreSQL suite, after the ordinary log tests.
use super::{archive, lock_job, Client, MetadataConfig};
use serde_json::Value;

const CHAIN: &str = "archive-test-chain";
const OPEN: &str = "archive-test-open";

fn rows(text: &str) -> Vec<Value> {
    serde_json::from_str(text).unwrap()
}

async fn seed(client: &Client) {
    lock_job(client, OPEN).await.unwrap();
    client.batch_execute(
        r#"INSERT INTO defnex.pipelines (pipeline_id) VALUES ('archive-test-chain'), ('archive-test-open');
           INSERT INTO defnex.checkpoints (pipeline_id, batch_seq, payload)
           VALUES ('archive-test-chain', 42, 'archive-test-cursor');
           INSERT INTO defnex.audit_events (recorded_at, payload) VALUES
             (now() - interval '220 days', '{ "type": "defnex.audit", "action": "archive-test-1" }'),
             (now() - interval '210 days', '{"type":"defnex.audit","action":"archive-test-2"}'),
             (now(), '{"type":"defnex.audit","action":"archive-test-recent"}');

           -- A long-running job finished recently and its successor is still running.
           INSERT INTO defnex.pipeline_runs
               (pipeline_id, source_engine, target_engine, started_at, finished_at, state) VALUES
             ('archive-test-open', 'postgres', 'postgres', now() - interval '240 days', now(), 'stopped'),
             ('archive-test-open', 'postgres', 'postgres', now(), NULL, 'running');"#,
    ).await.unwrap();

    // The newest run must stay visible even when the whole chain is old.
    let mut predecessor: Option<i64> = None;
    for age in [220_i32, 210, 200] {
        let run = client.query_one(
            "INSERT INTO defnex.pipeline_runs
                (pipeline_id, source_engine, target_engine, state, started_at, running_at,
                 heartbeat_at, finished_at, takeover_of, events_applied, batch_errors, batch_error_at)
             SELECT $1, 'postgres', 'postgres', 'interrupted', t - interval '2 hours',
                    t - interval '1 hour', t, t, $3, 27, 1, t - interval '30 minutes'
             FROM (SELECT now() - make_interval(days => $2) AS t) AS fixture
             RETURNING run_id",
            &[&CHAIN, &age, &predecessor],
        ).await.unwrap();
        predecessor = Some(run.get(0));
    }
}

pub(super) async fn live(db: &MetadataConfig) {
    let mut client = db.connect().await.unwrap();
    seed(&client).await;
    let original = rows(&db.history(CHAIN).await.unwrap());
    let open = rows(&db.history(OPEN).await.unwrap());
    assert_eq!(open[0]["state"], "running");
    let mut events = rows(&db.logs(Some(CHAIN)).await.unwrap());
    events.retain(|e| e["run_id"] != original[0]["run_id"]);
    assert!(events.iter().any(|e| e["event"] == "takeover"));
    let audits = client
        .query(
            "SELECT event_id, payload FROM defnex.audit_events
         WHERE recorded_at < now() - interval '90 days' ORDER BY event_id DESC",
            &[],
        )
        .await
        .unwrap();
    let before = archive::stats(&client).await.unwrap();

    let preview = client
        .build_transaction()
        .read_only(true)
        .start()
        .await
        .unwrap();
    assert_eq!(archive::preview(&preview, 90, 365).await.unwrap(), (2, 0));
    assert_eq!(archive::preview(&preview, 365, 90).await.unwrap(), (0, 2));
    preview.commit().await.unwrap();

    // A duplicate destination key must fail the whole batch, including audit moves.
    let tx = client.transaction().await.unwrap();
    tx.execute(
        "INSERT INTO defnex.pipeline_runs_archive
         SELECT r.*, now() FROM defnex.pipeline_runs r WHERE pipeline_id=$1 ORDER BY run_id LIMIT 1",
        &[&CHAIN],
    ).await.unwrap();
    assert!(archive::move_batch(&tx, 90, 90, 2).await.is_err());
    tx.rollback().await.unwrap();
    assert_eq!(archive::preview(&client, 90, 90).await.unwrap(), (2, 2));

    for (expected, remaining) in [(1, 1), (1, 0), (0, 0)] {
        let tx = client.transaction().await.unwrap();
        let moved = archive::move_batch(&tx, 90, 90, 1).await.unwrap();
        tx.commit().await.unwrap();
        let eligible = archive::preview(&client, 90, 90).await.unwrap();
        assert_eq!(eligible, (remaining, remaining));
        assert_eq!(moved, (expected, expected));
    }

    let history = rows(&db.archived_history(CHAIN).await.unwrap());
    assert_eq!(history.len(), 2);
    for (archived, old) in history.iter().zip(&original[1..]) {
        for (key, value) in old.as_object().unwrap() {
            assert_eq!(&archived[key], value, "lost run field {key}");
        }
    }
    assert_eq!(original[0]["takeover_of"], history[0]["run_id"]);
    assert_eq!(history[0]["takeover_of"], history[1]["run_id"]);
    assert_eq!(rows(&db.history(CHAIN).await.unwrap()), original[..1]);
    assert_eq!(rows(&db.history(OPEN).await.unwrap()), open);
    assert_eq!(rows(&db.archived_logs(Some(CHAIN)).await.unwrap()), events);
    assert_eq!(db.archived_logs(Some(OPEN)).await.unwrap(), "[]");

    let archived = rows(&db.archived_audit_snapshot().await.unwrap());
    assert_eq!(audits.len(), 2);
    for record in audits {
        let id: i64 = record.get(0);
        let payload: String = record.get(1);
        let copy = client.query_one(
            "SELECT payload FROM defnex.audit_events_archive WHERE event_id=$1 AND archived_at IS NOT NULL",
            &[&id],
        ).await.unwrap();
        assert_eq!(copy.get::<_, String>(0), payload);
        assert!(archived.contains(&serde_json::from_str(&payload).unwrap()));
    }
    assert!(db
        .audit_snapshot()
        .await
        .unwrap()
        .contains("archive-test-recent"));
    let cursor = client
        .query_one(
            "SELECT payload FROM defnex.checkpoints WHERE pipeline_id=$1 AND batch_seq=42",
            &[&CHAIN],
        )
        .await
        .unwrap();
    assert_eq!(cursor.get::<_, &str>(0), "archive-test-cursor");

    let after = archive::stats(&client).await.unwrap();
    for (key, delta) in [
        ("hot_audit", -2),
        ("hot_runs", -2),
        ("archive_audit", 2),
        ("archive_runs", 2),
    ] {
        assert_eq!(after[key], before[key].as_i64().unwrap() + delta, "{key}");
    }
    for key in ["hot_bytes", "archive_bytes"] {
        assert!(after[key].as_u64().unwrap() > 0, "{key}");
    }
}
