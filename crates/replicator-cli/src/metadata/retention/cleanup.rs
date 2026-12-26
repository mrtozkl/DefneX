//! Independent, default-off retention for PostgreSQL archive copies.
mod cli;
mod run;

use super::{external, journal, sql, Error, MetadataConfig, Result};
pub(super) use cli::{execute, Command};
use replicator_connectors::s3::archive::ArchiveStore;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio_postgres::GenericClient;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Settings {
    pub version: i64,
    pub enabled: bool,
    pub days: i32,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Confirmation {
    pub version: i64,
    pub batch_id: i64,
    pub records: i64,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Hold {
    pub version: i64,
    pub scope: String,
    pub job_id: Option<String>,
    pub case_ref: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Release {
    pub version: i64,
    pub id: i64,
}

pub(crate) enum Change {
    Configure(Settings),
    Hold(Hold),
    Release(Release),
}

fn validate_days(days: i32) -> Result<()> {
    if !(1..=36500).contains(&days) {
        return Err(Error::Invalid("Keep archived records for 1 to 36500 days."));
    }
    Ok(())
}

impl Hold {
    fn validate(&self) -> Result<()> {
        if !matches!(self.scope.as_str(), "all" | "audit" | "runs" | "job")
            || (self.scope == "job") != self.job_id.is_some()
            || self.job_id.as_ref().is_some_and(|s| {
                s.trim().is_empty() || s.trim() != s || s.chars().any(char::is_control)
            })
        {
            return Err(Error::Invalid(
                "Choose a hold scope and supply a pipeline ID only for a job hold.",
            ));
        }
        if !(1..=80).contains(&self.case_ref.len())
            || !self
                .case_ref
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
        {
            return Err(Error::Invalid(
                "Case reference must be 1 to 80 letters, digits, periods, underscores or hyphens.",
            ));
        }
        Ok(())
    }
}

pub(super) async fn status(client: &impl GenericClient) -> Result<Value> {
    // A misconfigured destination must not prevent adding a hold or disabling cleanup.
    let dest = ArchiveStore::from_env()
        .ok()
        .flatten()
        .map(|s| s.destination_id());
    let raw: String = sql(client.query_one(
        "SELECT ((to_jsonb(c)-'singleton'-'destination') || jsonb_build_object(
            'destination_matches', $1::text IS NOT NULL AND (c.destination IS NULL OR c.destination=$1),
            'holds', coalesce((SELECT jsonb_agg(to_jsonb(h)-'released_at'-'released_by' ORDER BY id DESC)
                              FROM defnex.archive_holds h WHERE released_at IS NULL),'[]'::jsonb)
         ))::text FROM defnex.cleanup_policy c WHERE singleton",
        &[&dest],
    ))
    .await?
    .get(0);
    serde_json::from_str(&raw).map_err(|_| Error::Invalid("Invalid cleanup policy."))
}

impl MetadataConfig {
    pub(crate) async fn change_cleanup(&self, change: Change, actor: &str) -> Result<Value> {
        let mut client = self.connect().await?;
        let tx = sql(client.transaction()).await?;
        let expected = match &change {
            Change::Configure(input) => {
                validate_days(input.days)?;
                // Lock in parent -> child order, as in save_retention and run.
                if input.enabled
                    && !sql(tx.query_one(
                        "SELECT enabled FROM defnex.retention_policy WHERE singleton FOR SHARE",
                        &[],
                    ))
                    .await?
                    .get::<_, bool>(0)
                {
                    return Err(Error::Invalid(
                        "Enable scheduled archiving before automatic cleanup.",
                    ));
                }
                input.version
            }
            Change::Hold(input) => {
                input.validate()?;
                input.version
            }
            Change::Release(input) => input.version,
        };
        let row = sql(tx.query_opt(
            "UPDATE defnex.cleanup_policy SET version=version+1 WHERE singleton AND version=$1 RETURNING destination",
            &[&expected],
        ))
        .await?
        .ok_or(Error::Conflict)?;
        let (action, details) = match change {
            Change::Configure(input) => {
                let dest = if input.enabled {
                    Some(external::store()?.destination_id())
                } else {
                    None
                };
                if let (Some(old), Some(new)) = (row.get::<_, Option<String>>(0), &dest) {
                    if &old != new {
                        return Err(Error::Invalid(
                            "Disable cleanup before switching archive destinations.",
                        ));
                    }
                }
                sql(tx.execute(
                    "UPDATE defnex.cleanup_policy SET enabled=$1, days=$2,destination=$3,
                     next_run_at=CASE WHEN $1 THEN clock_timestamp() END WHERE singleton",
                    &[&input.enabled, &input.days, &dest],
                ))
                .await?;
                ("cleanup.policy", json!(input))
            }
            Change::Hold(input) => {
                let id = sql(tx.query_opt(
                    "INSERT INTO defnex.archive_holds(scope,job_id,case_ref,created_by)
                     VALUES ($1,$2,$3,$4) ON CONFLICT DO NOTHING RETURNING id",
                    &[&input.scope, &input.job_id, &input.case_ref, &actor],
                ))
                .await?
                .ok_or(Error::Invalid("This hold already exists."))?
                .get::<_, i64>(0);
                let mut details = json!(input);
                details["id"] = json!(id);
                ("cleanup.hold", details)
            }
            Change::Release(input) => {
                let updated = sql(tx.execute(
                    "UPDATE defnex.archive_holds SET released_at=clock_timestamp(),released_by=$2
                     WHERE id=$1 AND released_at IS NULL",
                    &[&input.id, &actor],
                ))
                .await?;
                if updated != 1 {
                    return Err(Error::Conflict);
                }
                ("cleanup.release", json!(input))
            }
        };
        // Even direct CLI calls and changes made during a UI journal outage
        // must have a durable audit entry in the same transaction.
        journal(&tx, actor, action, details, false).await?;
        let result = status(&tx).await?;
        sql(tx.commit()).await?;
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn holds_require_precise_scope_and_opaque_case_reference() {
        let mut input = Hold {
            version: 1,
            scope: "job".into(),
            job_id: None,
            case_ref: "REF.1_2-3".into(),
        };
        assert!(input.validate().is_err());
        input.job_id = Some("orders".into());
        input.validate().unwrap();
        input.scope = "all".into();
        assert!(input.validate().is_err());
        input.job_id = None;
        input.validate().unwrap();
        for bad in ["", "case details", "\n", "a/b", &"x".repeat(81)] {
            input.case_ref = bad.into();
            assert!(input.validate().is_err());
        }
        assert!(validate_days(0).is_err());
        assert!(validate_days(36501).is_err());
    }
}
