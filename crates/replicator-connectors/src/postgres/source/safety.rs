use super::*;
use sha2::{Digest, Sha256};

pub(super) fn signature(
    oid: u32,
    entity: &EntityRef,
    identity: u8,
    columns: &[PgRelationColumn],
) -> Result<RelationSignature> {
    let layout = columns
        .iter()
        .map(|c| (&c.name, c.flags, c.type_oid, c.type_modifier))
        .collect::<Vec<_>>();
    let digest = Sha256::digest(serde_json::to_vec(&(identity, layout))?).into();
    Ok(RelationSignature {
        oid,
        entity: entity.clone(),
        digest,
    })
}

pub(super) fn check_relation(
    entity: &EntityRef,
    identity: u8,
    columns: &[PgRelationColumn],
) -> Result<()> {
    if !matches!(identity, b'd' | b'i') || !columns.iter().any(PgRelationColumn::is_key) {
        return Err(ReplicatorError::fatal(format!(
            "{entity} requires a primary key or replica identity index for transaction mode"
        )));
    }
    for c in columns {
        if !matches!(
            c.type_oid,
            16 | 17
                | 19
                | 20
                | 21
                | 23
                | 25
                | 26
                | 114
                | 700
                | 701
                | 1042
                | 1043
                | 1082
                | 1114
                | 1184
                | 1700
                | 2950
                | 3802
        ) {
            return Err(ReplicatorError::fatal(format!(
                "unsupported pgoutput type OID {} for {entity}.{}",
                c.type_oid, c.name
            )));
        }
    }
    Ok(())
}

pub(super) fn check_tuple(rel: &RelationMeta, tuple: &PgTuple, keys_only: bool) -> Result<()> {
    let compact = keys_only && tuple.columns.len() != rel.columns.len();
    let columns = rel.columns.iter().filter(|c| !compact || c.is_key());
    if columns.clone().count() != tuple.columns.len() {
        return Err(ReplicatorError::protocol(format!(
            "pgoutput tuple width mismatch for {}",
            rel.entity
        )));
    }
    for (col, value) in columns.zip(&tuple.columns) {
        if col.is_key() && matches!(value, PgTupleCol::Null | PgTupleCol::UnchangedToast) {
            return Err(ReplicatorError::fatal(format!(
                "missing replica key for {}",
                rel.entity
            )));
        }
        if let PgTupleCol::Text(text) = value {
            if matches!(col.type_oid, 700 | 701) && !text.parse::<f64>().is_ok_and(f64::is_finite) {
                return Err(ReplicatorError::fatal(
                    "non-finite PostgreSQL float in transaction mode",
                ));
            }
        }
    }
    Ok(())
}

pub(super) fn old_row(
    rel: &RelationMeta,
    tuple: &PgTuple,
    keys_only: bool,
) -> Result<BTreeMap<String, CanonicalValue>> {
    check_tuple(rel, tuple, keys_only)?;
    if tuple.columns.len() == rel.columns.len() {
        let mut row = tuple_to_map(&rel.columns, tuple, None);
        if keys_only {
            row.retain(|name, _| rel.columns.iter().any(|c| c.is_key() && c.name == *name));
        }
        Ok(row)
    } else {
        let keys = rel
            .columns
            .iter()
            .filter(|c| c.is_key())
            .cloned()
            .collect::<Vec<_>>();
        Ok(tuple_to_map(&keys, tuple, None))
    }
}

pub(super) fn check_key_change(
    rel: &RelationMeta,
    old: &BTreeMap<String, CanonicalValue>,
    new: &BTreeMap<String, CanonicalValue>,
) -> Result<()> {
    for key in rel.columns.iter().filter(|c| c.is_key()) {
        if old.get(&key.name) != new.get(&key.name) {
            return Err(ReplicatorError::fatal(format!(
                "replica key changed for {}. Reconcile before resuming",
                rel.entity
            )));
        }
    }
    Ok(())
}
