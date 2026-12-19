//! Whitelisted comparisons. No expression is evaluated as SQL.
use super::*;
use serde_json::json;

pub(super) struct Rule {
    left: String,
    right: String,
    kind: String,
    literal: Option<f64>,
    op: String,
    scale: i32,
}
fn family(kind: &str) -> &str {
    match kind {
        "int2" | "int4" | "int8" | "numeric" | "float4" | "float8" => "number",
        "timestamp" | "timestamptz" => "time",
        "date" => "date",
        _ => "",
    }
}
pub(super) fn parse(t: &Table, lines: &[String]) -> Result<Vec<Rule>> {
    let mut rules = vec![];
    let field = |name: &str| t.def.columns.iter().find(|c| c.name == name);
    for line in lines {
        let parts = line.split_whitespace().collect::<Vec<_>>();
        let [a, op, b] = parts.as_slice() else {
            return Err(invalid(
                "Use a comparison with spaces, such as amount >= 0.",
            ));
        };
        let left = field(a).ok_or_else(|| invalid("Unknown rule column."))?;
        let literal = b.parse::<f64>().ok().filter(|n| n.is_finite());
        let right = if literal.is_some() {
            left
        } else {
            field(b).ok_or_else(|| invalid("Unknown comparison column."))?
        };
        let f = family(&left.kind);
        if !matches!(*op, "<" | "<=" | ">" | ">=" | "=")
            || f.is_empty()
            || f != family(&right.kind)
            || (literal.is_some() && f != "number")
            || a == b
            || [*a, *b]
                .iter()
                .any(|&k| t.def.is_key(k) || t.def.is_foreign(k) || t.protected.contains_key(k))
        {
            return Err(invalid(
                "Rules require compatible numeric or temporal non-key, unprotected fields.",
            ));
        }
        rules.push(Rule {
            left: a.to_string(),
            right: b.to_string(),
            op: op.to_string(),
            literal,
            kind: left.kind.clone(),
            scale: left.scale,
        });
    }
    Ok(rules)
}
impl Rule {
    fn values(&self, row: &Row) -> Option<(f64, f64)> {
        let a = quality::measure(&row[&self.left], &self.kind)?;
        let b = self
            .literal
            .or_else(|| quality::measure(&row[&self.right], &self.kind))?;
        Some((a, b))
    }
    fn valid(&self, a: f64, b: f64) -> bool {
        match self.op.as_str() {
            "<" => a < b,
            "<=" => a <= b,
            ">" => a > b,
            ">=" => a >= b,
            _ => a == b,
        }
    }
    fn adjust(&self, row: &mut Row) -> Result<()> {
        let Some((a, b)) = self.values(row) else {
            return Ok(());
        };
        if self.valid(a, b) {
            return Ok(());
        }
        let int = self.kind.starts_with("int");
        let step = match family(&self.kind) {
            "time" => 1.,
            "date" => 86400.,
            _ if int => 1.,
            _ => 10f64.powi(-self.scale.clamp(-12, 12)),
        };
        let units = b / step;
        let x = match self.op.as_str() {
            "<" => (units.ceil() - 1.) * step,
            "<=" => units.floor() * step,
            ">" => (units.floor() + 1.) * step,
            ">=" => units.ceil() * step,
            _ => units.round() * step,
        };
        if !x.is_finite() {
            return Err(invalid("Rule value is out of range."));
        }
        let v = if int {
            let (lo, hi) = match self.kind.as_str() {
                "int2" => (i16::MIN as f64, i16::MAX as f64),
                "int4" => (i32::MIN as f64, i32::MAX as f64),
                _ => (i64::MIN as f64, i64::MAX as f64),
            };
            if x < lo || x > hi {
                return Err(invalid("Rule exceeds integer range."));
            }
            json!(x as i64)
        } else if family(&self.kind) == "number" {
            json!(x)
        } else {
            let dt = chrono::DateTime::from_timestamp_micros((x * 1e6).round() as i64)
                .ok_or_else(|| invalid("Rule timestamp out of range."))?;
            if self.kind == "date" {
                json!(dt.date_naive().to_string())
            } else {
                json!(dt.to_rfc3339())
            }
        };
        row.insert(self.left.clone(), v);
        Ok(())
    }
}
pub(super) fn apply(t: &mut Table, rules: &[Rule]) -> Result<()> {
    if rules.is_empty() {
        return Ok(());
    }
    for row in &mut t.rows {
        let satisfied = |r: &Rule, row: &Row| r.values(row).is_none_or(|(a, b)| r.valid(a, b));
        for _ in 0..rules.len() {
            for rule in rules {
                rule.adjust(row)?;
            }
            if rules.iter().all(|r| satisfied(r, row)) {
                break;
            }
        }
        if !rules.iter().all(|r| satisfied(r, row)) {
            return Err(invalid("Conflicting or unrepresentable business rules."));
        }
    }
    Ok(())
}
