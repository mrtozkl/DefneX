//! Compare all generated rows with the source before committing the destination.
use super::*;
use serde_json::json;

pub(super) fn measure(v: &Value, kind: &str) -> Option<f64> {
    match kind {
        "date" | "timestamp" | "timestamptz" => {
            let s = v.as_str()?;
            chrono::DateTime::parse_from_rfc3339(s)
                .ok()
                .map(|d| d.timestamp_micros() as f64 / 1e6)
                .or_else(|| {
                    chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d")
                        .ok()?
                        .and_hms_opt(0, 0, 0)
                        .map(|d| d.and_utc().timestamp() as f64)
                })
        }
        "varchar" | "bpchar" | "text" => Some(v.as_str()?.chars().count() as f64),
        "blob" => Some((v.as_str()?.len() / 2) as f64),
        "bool" => Some(u8::from(v.as_bool()?) as f64),
        _ => v.as_f64(),
    }
}

#[derive(Default)]
struct Metric {
    nulls: usize,
    n: usize,
    mean: f64,
    m2: f64,
    bins: [usize; 4],
    pairs: usize,
    x: f64,
    y: f64,
    xx: f64,
    yy: f64,
    xy: f64,
}
fn bin(v: f64, stats: &Value) -> usize {
    stats["quartiles"].as_array().map_or(0, |qs| {
        qs.iter()
            .take(3)
            .filter(|q| q.as_f64().is_some_and(|n| v > n))
            .count()
    })
}

#[derive(Default)]
pub(super) struct Report(BTreeMap<String, Metric>);
impl Report {
    pub(super) fn record(&mut self, t: &Table) {
        for c in &t.def.columns {
            if t.protected.contains_key(&c.name)
                || t.def.is_key(&c.name)
                || t.def.is_foreign(&c.name)
            {
                continue;
            }
            let m = self.0.entry(c.name.clone()).or_default();
            let s = &t.statistics[&c.name];
            let pair = s["strongest_correlation"]["column"]
                .as_str()
                .and_then(|k| t.def.columns.iter().find(|p| p.name == k));
            for row in &t.rows {
                let value = &row[&c.name];
                if value.is_null() {
                    m.nulls += 1;
                    continue;
                }
                let Some(x) = measure(value, &c.kind) else {
                    continue;
                };
                m.n += 1;
                let d = x - m.mean;
                m.mean += d / m.n as f64;
                m.m2 += d * (x - m.mean);
                m.bins[bin(x, s)] += 1;
                if let Some(y) = pair.and_then(|p| measure(&row[&p.name], &p.kind)) {
                    m.pairs += 1;
                    let (dx, dy) = (x - m.x, y - m.y);
                    m.x += dx / m.pairs as f64;
                    m.y += dy / m.pairs as f64;
                    m.xx += dx * (x - m.x);
                    m.yy += dy * (y - m.y);
                    m.xy += dx * (y - m.y);
                }
            }
        }
    }
    pub(super) fn finish(self, t: &mut Table) {
        let mut columns = BTreeMap::new();
        let mut total = 0.;
        for (i, c) in t.def.columns.iter().enumerate() {
            if t.protected.contains_key(&c.name) {
                t.statistics
                    .insert(c.name.clone(), json!({"protected":true}));
                continue;
            }
            let Some(m) = self.0.get(&c.name) else {
                continue;
            };
            if t.generated_rows == 0 || t.source_rows == 0 {
                continue;
            }
            let s = &t.statistics[&c.name];
            let null_rate = m.nulls as f64 / t.generated_rows as f64;
            let null_delta =
                (null_rate - s["nulls"].as_f64().unwrap_or(0.) / t.source_rows as f64).abs();
            let mut parts = vec![1. - null_delta];
            let mut summary = json!({"null_rate":null_rate,"null_delta":null_delta});
            if m.n > 0 {
                summary["mean"] = json!(m.mean);
                summary["stddev"] = json!((m.m2.max(0.) / m.n as f64).sqrt());
                if let (Some(avg), Some(lo), Some(hi)) =
                    (s["mean"].as_f64(), s["min"].as_f64(), s["max"].as_f64())
                {
                    let error = (m.mean - avg).abs();
                    parts.push(if hi > lo {
                        1. - (error / (hi - lo)).min(1.)
                    } else if error < 1e-9 {
                        1.
                    } else {
                        0.
                    });
                }
                let mut reference = [0usize; 4];
                for row in &t.sample {
                    if let Some(v) = row[i].as_f64().or_else(|| row[i][0].as_f64()) {
                        reference[bin(v, s)] += 1;
                    }
                }
                let count = reference.iter().sum::<usize>();
                if count > 0 && s["quartiles"].is_array() {
                    let tv = reference
                        .iter()
                        .zip(m.bins)
                        .map(|(&a, b)| (a as f64 / count as f64 - b as f64 / m.n as f64).abs())
                        .sum::<f64>()
                        / 2.;
                    summary["distribution_similarity"] = json!(1. - tv);
                    parts.push(1. - tv);
                }
            }
            if let Some(r) = s["strongest_correlation"]["pearson"].as_f64() {
                let actual = m.xy / (m.xx * m.yy).sqrt();
                if m.pairs >= 2 && actual.is_finite() {
                    summary["pearson"] = json!(actual);
                    parts.push(1. - (actual - r).abs() / 2.);
                } else {
                    parts.push(0.);
                }
            }
            if parts.len() == 1 && m.n == 0 && m.nulls != t.generated_rows {
                continue;
            }
            let score = 100. * parts.iter().sum::<f64>() / parts.len() as f64;
            total += score;
            summary["score"] = json!(score);
            columns.insert(&c.name, summary);
        }
        t.quality = json!({"score":(!columns.is_empty()).then(||total/columns.len() as f64),"columns":columns,
            "sample_rows":t.sample.len(),"protected_columns":t.protected.keys().collect::<Vec<_>>()});
    }
}
