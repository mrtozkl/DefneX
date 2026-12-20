use super::*;
use chrono::DateTime;
use rand::{rngs::StdRng, Rng, SeedableRng};
use serde_json::json;
use std::collections::{HashMap, HashSet};

fn token(mut n: usize) -> String {
    let mut out = String::new();
    loop {
        out.push(char::from_digit((n % 36) as u32, 36).unwrap());
        n /= 36;
        if n == 0 {
            return out;
        }
    }
}

fn text(
    table: &Table,
    col: &Column,
    sample: &Value,
    key: Option<usize>,
    seed: u32,
) -> Result<String> {
    let length = (sample[0].as_u64().unwrap_or(0) as usize).min(256);
    let limit = col.width.unwrap_or(256).min(256);
    let code = sample[1].as_i64().unwrap_or(0) as u64;
    let mut rng = StdRng::seed_from_u64(code ^ u64::from(seed));
    let mut out = String::new();
    if let Some(i) = key {
        out = token(i);
        if out.len() > limit {
            return Err(invalid("Too many rows for a short text key."));
        }
        // Keep the base-36 part unambiguous even when a later batch needs more digits.
        if out.len() < limit {
            out.push('_');
        }
    }
    if col.name.to_lowercase().contains("email") && limit >= 16 {
        let user = key.map_or_else(|| format!("{:08x}", rng.random::<u32>()), token);
        if key.is_some() && user.len() > limit - 13 {
            return Err(invalid("Too many rows for a short email key."));
        }
        return Ok(format!(
            "{}@example.test",
            &user[..user.len().min(limit - 13)]
        ));
    }
    if let Some(words) = table.words.get(&col.name) {
        let word = &words[code as usize % words.len()];
        out.extend(word.chars().take(limit - out.len()));
        if table.statistics[&col.name]["distinct"]
            .as_i64()
            .unwrap_or(0)
            > words.len() as i64
        {
            out.push_str(&format!("-{:04x}", rng.random::<u16>()));
        }
        return Ok(out.chars().take(limit).collect());
    }
    while out.len() < length.min(limit) {
        out.push(rng.random_range(b'a'..=b'z') as char);
    }
    Ok(out)
}

fn value(
    table: &Table,
    col: &Column,
    sample: &Value,
    index: usize,
    seed: u32,
    rng: &mut StdRng,
) -> Result<Value> {
    if sample.is_null() {
        if !col.nullable {
            return Err(invalid("Missing a required source value."));
        }
        return Ok(Value::Null);
    }
    let key = table.def.is_key(&col.name).then_some(index);
    if let Some(mask) = table.protected.get(&col.name) {
        return protection::placeholder(col, mask, index);
    }
    let stats = &table.statistics[&col.name];
    match col.kind.as_str() {
        "text" | "varchar" | "bpchar" => {
            return Ok(Value::String(text(table, col, sample, key, seed)?))
        }
        "blob" => {
            let mut bytes = vec![0u8; sample.as_u64().unwrap_or(0).min(256) as usize];
            rng.fill(bytes.as_mut_slice());
            return Ok(json!(hex::encode(bytes)));
        }
        "uuid" => {
            let mut bytes = rng.random::<[u8; 16]>();
            if let Some(i) = key {
                bytes[8..].copy_from_slice(&(i as u64).to_be_bytes());
            }
            bytes[6] = (bytes[6] & 15) | 64;
            bytes[8] = (bytes[8] & 63) | 128;
            let h = hex::encode(bytes);
            return Ok(json!(format!(
                "{}-{}-{}-{}-{}",
                &h[..8],
                &h[8..12],
                &h[12..16],
                &h[16..20],
                &h[20..]
            )));
        }
        "bool" => return Ok(json!(sample == 1)),
        _ => {}
    }
    let min = stats["min"]
        .as_f64()
        .ok_or_else(|| invalid("Non-finite values are unsupported."))?;
    let max = stats["max"]
        .as_f64()
        .ok_or_else(|| invalid("Non-finite values are unsupported."))?;
    let observed = sample
        .as_f64()
        .ok_or_else(|| invalid("Invalid numeric sample."))?;
    let mut x = observed;
    if stats["distinct"].as_i64().unwrap_or(0) > 8 {
        // Smoothed empirical bootstrap. Keep discrete low-cardinality codes unchanged.
        let spread = stats["stddev"].as_f64().unwrap_or(0.0);
        // Use less independent noise for tightly correlated pairs.
        let r = stats["strongest_correlation"]["pearson"]
            .as_f64()
            .unwrap_or(0.);
        let bandwidth =
            spread * (table.sample.len() as f64).powf(-0.2) * (1. - r * r).max(0.01).sqrt();
        x = (observed + bandwidth * (rng.random::<f64>() - rng.random::<f64>())).clamp(min, max);
    }
    match col.kind.as_str() {
        "date" | "timestamp" | "timestamptz" => {
            let date = col.kind == "date";
            let seconds = key.map_or(x, |i| min + i as f64 * if date { 86400.0 } else { 1.0 });
            let dt = DateTime::from_timestamp_micros((seconds * 1e6).round() as i64)
                .ok_or_else(|| invalid("Timestamp out of range."))?;
            Ok(json!(if date {
                dt.date_naive().to_string()
            } else {
                dt.to_rfc3339()
            }))
        }
        "int2" | "int4" | "int8" => {
            let max_key = match col.kind.as_str() {
                "int2" => i16::MAX as usize,
                "int4" => i32::MAX as usize,
                _ => i64::MAX as usize,
            };
            if key.is_some_and(|i| i >= max_key) {
                return Err(invalid(format!(
                    "Generated key exceeds the range of {}.",
                    col.data_type
                )));
            }
            Ok(json!(key.map_or_else(|| x.round() as i64, |i| i as i64 + 1)))
        }
        _ => {
            let factor = 10f64.powi(col.scale);
            let number = key.map_or_else(
                || (x * factor).round() / factor,
                |i| (i + 1) as f64 * 10f64.powi((-col.scale).max(0)),
            );
            if !number.is_finite() {
                return Err(invalid("Numeric precision out of range."));
            }
            Ok(json!(number))
        }
    }
}

// An edge always points to one complete parent row, never independent column draws.
struct Edge {
    child: usize,
    row: usize,
    fk: usize,
    parent: usize,
    target: usize,
}

pub(super) type BooleanKeys = HashSet<(usize, usize, Vec<bool>)>;

pub(super) fn populate(
    tables: &mut [Table],
    count: usize,
    seed: u32,
    rng: &mut StdRng,
    bool_keys: &mut BooleanKeys,
) -> Result<()> {
    let mut sizes = vec![0; tables.len()];
    sizes[0] = count;
    let mut identities = vec![HashMap::new(); tables.len()];
    let mut links = Vec::new();
    // Expand only referenced rows. Bound each pool by the requested size, including cycles.
    while let Some(id) = tables
        .iter()
        .enumerate()
        .position(|(i, t)| t.rows.len() < sizes[i])
    {
        let table = &tables[id];
        let row = table.rows.len();
        if table.sample.is_empty() {
            return Err(invalid(format!(
                "No visible source rows in {}.",
                table.def.name.sql()
            )));
        }
        let index = table.generated_rows + row;
        let sample = &table.sample[index % table.sample.len()];
        let mut values = Row::new();
        for (i, (col, observation)) in table.def.columns.iter().zip(sample).enumerate() {
            values.insert(
                col.name.clone(),
                value(
                    table,
                    col,
                    observation,
                    index,
                    seed.wrapping_add((id * 128 + i) as u32),
                    rng,
                )?,
            );
        }
        for (fk, relation) in table.def.foreign_keys.iter().enumerate() {
            let Some(group) = sample[table.def.columns.len() + fk].as_i64() else {
                continue;
            };
            let parent = tables
                .iter()
                .position(|t| t.def.name == relation.parent)
                .ok_or_else(|| invalid("Missing referenced table."))?;
            let pool = &mut identities[parent];
            let next = pool.len() % count;
            let target = *pool
                .entry((relation.references.clone(), group, row / table.sample.len()))
                .or_insert(next);
            sizes[parent] = sizes[parent].max(target + 1);
            links.push(Edge {
                child: id,
                row,
                fk,
                parent,
                target,
            });
        }
        tables[id].rows.push(values);
    }
    // Propagate shared keys through chains such as line -> order -> account.
    for _ in 0..tables.len() + 1 {
        let mut changed = false;
        for edge in links.iter().rev() {
            let fk = &tables[edge.child].def.foreign_keys[edge.fk];
            for (column, reference) in fk.columns.iter().zip(&fk.references) {
                let parent = tables[edge.parent].rows[edge.target][reference].clone();
                let current = tables[edge.child].rows[edge.row].get_mut(column).unwrap();
                if *current != parent {
                    *current = parent;
                    changed = true;
                }
            }
        }
        if !changed {
            break;
        }
    }
    for t in tables.iter_mut() {
        profile::restore_ranks(t);
        protection::validate(t)?;
    }
    validate(tables, bool_keys)
}

fn tuple<'a>(row: &'a Row, columns: &[String]) -> Vec<&'a Value> {
    columns.iter().map(|name| &row[name]).collect()
}

// Check final tuples independently of the planner. Overlapping foreign keys may
// have changed a column that was NULL when an earlier edge was planned.
fn validate(tables: &[Table], bool_keys: &mut BooleanKeys) -> Result<()> {
    for (id, t) in tables.iter().enumerate() {
        for fk in &t.def.foreign_keys {
            let parent = tables
                .iter()
                .find(|p| p.def.name == fk.parent)
                .ok_or_else(|| invalid("Missing referenced table."))?;
            let keys: HashSet<_> = parent
                .rows
                .iter()
                .map(|r| tuple(r, &fk.references))
                .collect();
            for row in &t.rows {
                let key = tuple(row, &fk.columns);
                let nulls = key.iter().filter(|v| v.is_null()).count();
                if nulls == key.len() || (nulls > 0 && !fk.match_full) {
                    continue;
                }
                if nulls > 0 || !keys.contains(&key) {
                    return Err(invalid(format!(
                        "Cannot satisfy related keys in {}.",
                        t.def.name.sql()
                    )));
                }
            }
        }
        for (k, key) in std::iter::once(&t.def.primary_key)
            .chain(&t.def.unique)
            .filter(|k| !k.is_empty())
            .enumerate()
        {
            let mut seen = HashSet::new();
            for row in &t.rows {
                let tuple = tuple(row, key);
                // Other keys use disjoint row indices. Boolean-only keys have
                // a finite domain, so check these across batch boundaries too.
                let duplicate = if let Some(bits) = tuple
                    .iter()
                    .map(|v| v.as_bool())
                    .collect::<Option<Vec<_>>>()
                {
                    !bool_keys.insert((id, k, bits))
                } else {
                    tuple.iter().all(|v| !v.is_null()) && !seen.insert(tuple)
                };
                if duplicate {
                    return Err(invalid(format!(
                        "Cannot generate unique keys in {}.",
                        t.def.name.sql()
                    )));
                }
            }
        }
    }
    Ok(())
}
