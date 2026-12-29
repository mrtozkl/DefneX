use super::{sql, ReplicatorError, Result};
use replicator_core::{MaskingStrategy, TableMappingConfig};
use serde::Serialize;
use tokio_postgres::{GenericClient, Transaction};

#[derive(Serialize, Debug)]
pub(crate) struct Pending {
    pub id: String,
    pub requested_by: String,
    pub can_approve: bool,
}

pub(crate) enum Decision<T> {
    Applied(T),
    Pending(Pending),
}

pub(super) async fn review(
    tx: &Transaction<'_>,
    operation: &str,
    resource: &str,
    revision: &str,
    actor: &str,
    approval: Option<&str>,
) -> Result<Option<Pending>> {
    let enabled: bool = sql(tx.query_one(
        "SELECT dual_approval FROM defnex.governance_policy WHERE singleton FOR SHARE",
        &[],
    ))
    .await?
    .get(0);
    let stale = || {
        ReplicatorError::checkpoint(
            "Approval is stale or invalid. Reload and review the current state.",
        )
    };
    if !enabled {
        if approval.is_some() {
            return Err(stale());
        }
        return Ok(None);
    }
    if !matches!(actor.split_once(':'),Some(("local"|"ldap"|"oidc", name)) if !name.trim().is_empty())
    {
        return Err(ReplicatorError::config(
            "Two authorized console accounts must review this operation",
        ));
    }
    let same = |other: &str| actor.to_lowercase() == other.to_lowercase();
    if let Some(id) = approval {
        let row = sql(tx.query_opt(
            "DELETE FROM defnex.pending_approvals WHERE operation=$1 AND resource=$2
             AND revision=$3 AND request_id::text=$4 AND expires_at>clock_timestamp() RETURNING requested_by",
            &[&operation,&resource,&revision,&id])).await?.ok_or_else(stale)?;
        if same(row.get(0)) {
            return Err(ReplicatorError::checkpoint(
                "A different authorized account must approve",
            ));
        }
        return Ok(None);
    }
    // Database time and the primary key serialize concurrent first requests.
    sql(tx.execute(
        "INSERT INTO defnex.pending_approvals AS a (operation,resource,revision,requested_by)
         VALUES ($1,$2,$3,$4)
         ON CONFLICT (operation,resource) DO UPDATE SET
          revision=EXCLUDED.revision, request_id=EXCLUDED.request_id,
          requested_by=EXCLUDED.requested_by, expires_at=EXCLUDED.expires_at
         WHERE a.expires_at<=clock_timestamp() OR a.revision<>EXCLUDED.revision",
        &[&operation, &resource, &revision, &actor],
    ))
    .await?;
    let row = sql(tx.query_one(
        "SELECT request_id::text,requested_by FROM defnex.pending_approvals
         WHERE operation=$1 AND resource=$2 AND revision=$3 FOR UPDATE",
        &[&operation, &resource, &revision],
    ))
    .await?;
    let requested_by: String = row.get(1);
    Ok(Some(Pending {
        id: row.get(0),
        can_approve: !same(&requested_by),
        requested_by,
    }))
}

pub(super) async fn required_masks(client: &impl GenericClient) -> Result<Vec<String>> {
    Ok(sql(client.query_one(
        "SELECT required_masks FROM defnex.governance_policy WHERE singleton FOR SHARE",
        &[],
    ))
    .await?
    .get(0))
}

pub(super) fn enforce(mappings: &[TableMappingConfig], fields: &[String]) -> Result<()> {
    if fields.is_empty() {
        return Ok(());
    }
    if mappings.is_empty() {
        return Err(ReplicatorError::config(
            "Central masking requires explicit mappings",
        ));
    }
    for mapping in mappings {
        if mapping.overflow_json_column.is_some() {
            return Err(ReplicatorError::config(
                "Central masking forbids an unfiltered overflow column",
            ));
        }
        for column in fields {
            if column.trim().is_empty() || column.trim() != column {
                return Err(ReplicatorError::config("Invalid central masking column"));
            }
            let targets = std::iter::once(column).chain(
                mapping
                    .column_renames
                    .iter()
                    .filter(|(from, _)| from.eq_ignore_ascii_case(column))
                    .map(|(_, to)| to),
            );
            for target in targets {
                let includes =
                    |columns: &[String]| columns.iter().any(|s| s.eq_ignore_ascii_case(target));
                if includes(&mapping.key_columns) {
                    return Err(ReplicatorError::config(
                        "A protected column cannot be a replication key",
                    ));
                }
                if mapping.drop_unmapped_columns
                    && !mapping.mapped_columns.is_empty()
                    && !includes(&mapping.mapped_columns)
                {
                    continue;
                }
                let mut rules = mapping
                    .masking_rules
                    .iter()
                    .filter(|r| r.column.eq_ignore_ascii_case(target));
                if !rules.next().is_some_and(|r| {
                    matches!(
                        r.strategy,
                        MaskingStrategy::Null
                            | MaskingStrategy::Redact
                            | MaskingStrategy::HashSha256
                    )
                }) || rules.next().is_some()
                {
                    return Err(ReplicatorError::config(format!("Central policy requires one null, redact or hash mask on target field '{target}'")));
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn renamed_sensitive_fields_cannot_escape_the_policy() {
        let mut mapping = TableMappingConfig {
            column_renames: [("email".to_string(), "contact".to_string())].into(),
            mapped_columns: vec!["contact".into()],
            drop_unmapped_columns: true,
            ..Default::default()
        };
        let fields = vec!["EMAIL".to_owned()];
        let check = |m: &TableMappingConfig| enforce(std::slice::from_ref(m), &fields);
        assert!(check(&mapping).is_err());
        mapping.masking_rules =
            serde_json::from_str(r#"[{"column":"contact","strategy":"email"}]"#).unwrap();
        assert!(check(&mapping).is_err());
        mapping.masking_rules[0].strategy = MaskingStrategy::Redact;
        assert!(check(&mapping).is_ok());
        mapping.drop_unmapped_columns = false;
        assert!(check(&mapping).is_err());
        mapping.drop_unmapped_columns = true;
        mapping.key_columns.push("contact".into());
        assert!(check(&mapping).is_err());
        mapping.key_columns.clear();
        mapping.overflow_json_column = Some("extras".into());
        assert!(check(&mapping).is_err());
    }
}
