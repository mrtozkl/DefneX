use super::*;
use serde_json::json;
use std::collections::HashMap;

// Update both centered sums online using only rows where both values exist.
fn pearson(sample: &[Vec<Value>], a: usize, b: usize) -> Option<(f64, usize)> {
    let (mut mx, mut my, mut xx, mut yy, mut xy) = (0., 0., 0., 0., 0.);
    let mut n = 0;
    for row in sample {
        let (Some(x), Some(y)) = (row[a].as_f64(), row[b].as_f64()) else {
            continue;
        };
        n += 1;
        let dx = x - mx;
        let dy = y - my;
        mx += dx / n as f64;
        my += dy / n as f64;
        xx += dx * (x - mx);
        yy += dy * (y - my);
        xy += dx * (y - my);
    }
    let r = xy / (xx.sqrt() * yy.sqrt());
    (n >= 8 && r.is_finite()).then_some((r.clamp(-1., 1.), n))
}

pub(super) fn analyze(table: &mut Table) {
    let mut numeric = Vec::new();
    for (i, col) in table.def.columns.iter().enumerate() {
        if matches!(col.kind.as_str(), "text" | "varchar" | "bpchar") {
            let mut classes = HashMap::new();
            let mut counts = Vec::new();
            for row in &mut table.sample {
                if let Some(hash) = row[i][1].as_i64() {
                    let class = *classes.entry(hash).or_insert_with(|| {
                        counts.push(0usize);
                        counts.len() - 1
                    });
                    counts[class] += 1;
                    // Replace fingerprints with sample-local category IDs before generation.
                    row[i][1] = json!(class);
                }
            }
            counts.sort_unstable_by(|a, b| b.cmp(a));
            counts.truncate(10);
            table.statistics.get_mut(&col.name).unwrap()["sample_top_counts"] = json!(counts);
        } else if !matches!(col.kind.as_str(), "uuid" | "bool" | "blob")
            && !table.protected.contains_key(&col.name)
            && !table.def.is_key(&col.name)
            && !table.def.is_foreign(&col.name)
        {
            numeric.push((i, &col.name));
        }
    }
    for (pos, &(a, left)) in numeric.iter().enumerate() {
        for &(b, right) in &numeric[pos + 1..] {
            let Some((r, n)) = pearson(&table.sample, a, b) else {
                continue;
            };
            for (name, other) in [(left, right), (right, left)] {
                let stats = table.statistics.get_mut(name).unwrap();
                if stats["strongest_correlation"]["pearson"]
                    .as_f64()
                    .is_none_or(|p| p.abs() < r.abs())
                {
                    stats["strongest_correlation"] = json!({"column":other,"pearson":r,"pairs":n});
                }
            }
        }
    }
}

// Empirical copula: restore observed joint ranks after marginal smoothing.
// Leave missing positions, keys and protected placeholders untouched.
pub(super) fn restore_ranks(t: &mut Table) {
    if t.rows.is_empty() {
        return;
    }
    for (i, c) in t.def.columns.iter().enumerate() {
        if t.def.is_key(&c.name)
            || t.def.is_foreign(&c.name)
            || t.protected.contains_key(&c.name)
            || matches!(
                c.kind.as_str(),
                "text" | "varchar" | "bpchar" | "bool" | "uuid" | "blob"
            )
            || t.statistics[&c.name]["distinct"]
                .as_i64()
                .unwrap_or_default()
                <= 8
        {
            continue;
        }
        let mut positions = Vec::new();
        let mut generated = Vec::new();
        for (j, row) in t.rows.iter().enumerate() {
            if let (Some(x), Some(y)) = (
                t.sample[(t.generated_rows + j) % t.sample.len()][i].as_f64(),
                quality::measure(&row[&c.name], &c.kind),
            ) {
                positions.push((x, j));
                generated.push((y, row[&c.name].clone()));
            }
        }
        positions.sort_by(|a, b| a.0.total_cmp(&b.0));
        generated.sort_by(|a, b| a.0.total_cmp(&b.0));
        for ((_, j), (_, v)) in positions.into_iter().zip(generated) {
            *t.rows[j].get_mut(&c.name).unwrap() = v;
        }
    }
}
