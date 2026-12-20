//! Classify potential personal data without fetching source text.
use super::*;
use serde_json::json;

#[derive(Clone, Debug)]
pub(super) enum Mask {
    Text(String),
    Number(f64),
    Time(f64),
    Uuid(String),
    Binary(String),
}

pub(super) fn marker(seed: u32) -> String {
    format!("sx{:06x}", seed & 0xffffff)
}
pub(super) const PATTERN:&str = "(@[^ ]+[.][[:alpha:]]{2,}|[[:digit:]]{10,19}|[[:alpha:]]{2}[[:digit:]]{2}[[:alnum:]]{11,30}|[+][[:digit:] ()-]{9,})";

fn personal(name: &str) -> bool {
    let key = name
        .to_lowercase()
        .replace(['_', '-', ' ', '.', '\u{307}'], "")
        .replace('ğ', "g")
        .replace('ı', "i")
        .replace('ş', "s")
        .replace('ü', "u")
        .replace('ç', "c")
        .replace('ö', "o");
    [
        "email",
        "eposta",
        "phone",
        "mobile",
        "telefon",
        "gsm",
        "address",
        "adres",
        "fullname",
        "firstname",
        "lastname",
        "surname",
        "soyad",
        "adsoyad",
        "birth",
        "dogum",
        "tckn",
        "kimlik",
        "passport",
        "ssn",
        "taxid",
        "vergino",
        "iban",
        "creditcard",
        "cardnumber",
        "kartno",
        "password",
        "parola",
        "apikey",
        "secret",
        "accesstoken",
        "ipaddress",
        "dogumtarihi",
        "nationalid",
        "taxnumber",
        "personname",
        "customername",
        "musteriadi",
        "sifre",
        "kartnumara",
        "cepno",
        "pasaport",
    ]
    .iter()
    .any(|s| key.contains(s))
        || matches!(
            key.as_str(),
            "dob" | "ad" | "isim" | "name" | "tcno" | "tel" | "vkn" | "tckimlikno"
        )
}

pub(super) fn configure(tables: &mut [Table], req: &Request) -> Result<()> {
    use std::collections::BTreeSet;
    let mut protected = BTreeSet::new();
    let mut links = Vec::new();
    for name in &req.sensitive {
        if !tables
            .iter()
            .any(|t| t.def.columns.iter().any(|c| &c.name == name))
        {
            return Err(invalid(format!(
                "Unknown sensitive column {}.",
                quote(name)
            )));
        }
    }
    for (i, t) in tables.iter().enumerate() {
        for c in &t.def.columns {
            if personal(&c.name)
                || req.sensitive.contains(&c.name)
                || t.statistics[&c.name]["pii"] == true
            {
                protected.insert((i, c.name.clone()));
            }
        }
        for fk in &t.def.foreign_keys {
            let parent = tables
                .iter()
                .position(|t| t.def.name == fk.parent)
                .ok_or_else(|| invalid("Missing parent."))?;
            for (a, b) in fk.columns.iter().zip(&fk.references) {
                links.push(((i, a.clone()), (parent, b.clone())));
            }
        }
    }
    loop {
        let before = protected.len();
        for (a, b) in &links {
            if protected.contains(a) || protected.contains(b) {
                protected.insert(a.clone());
                protected.insert(b.clone());
            }
        }
        if protected.len() == before {
            break;
        }
    }
    let marker = marker(req.seed);
    for (i, t) in tables.iter_mut().enumerate() {
        for c in &t.def.columns {
            let stats = t.statistics.get_mut(&c.name).unwrap();
            let conflict = stats["reserved"] == true;
            if let Some(obj) = stats.as_object_mut() {
                obj.remove("reserved");
                obj.remove("pii");
            }
            if !protected.contains(&(i, c.name.clone())) {
                continue;
            }
            let top = stats["max"].as_f64().unwrap_or_default().max(0.);
            if conflict {
                return Err(invalid(
                    "Sensitive placeholder prefix already exists. Choose a different seed.",
                ));
            }
            let mask = match c.kind.as_str() {
                "varchar" | "text" | "bpchar" => Mask::Text(marker.clone()),
                "blob" => Mask::Binary(format!("{:08x}", req.seed)),
                "uuid" => Mask::Uuid(format!("{:08x}", req.seed)),
                "bool" => {
                    return Err(invalid(
                        "Cannot guarantee distinct sensitive boolean values.",
                    ))
                }
                "date" | "timestamp" | "timestamptz" => Mask::Time(top),
                _ => Mask::Number(top),
            };
            t.protected.insert(c.name.clone(), mask);
        }
    }
    Ok(())
}

pub(super) fn placeholder(c: &Column, mask: &Mask, index: usize) -> Result<Value> {
    let n = index + 1;
    Ok(match mask {
        Mask::Text(prefix) => {
            let width = c.width.unwrap_or(256).min(256);
            let mut text = format!("{prefix}{n:x}");
            if c.name.to_ascii_lowercase().contains("email") && width >= text.len() + 13 {
                text.push_str("@example.test");
            }
            if text.len() > width {
                return Err(invalid(format!(
                    "Sensitive placeholder does not fit {}.",
                    quote(&c.name)
                )));
            }
            json!(text)
        }
        Mask::Number(max) => {
            let step = 10f64.powi((-c.scale).max(0));
            let x = ((max / step).ceil() + n as f64) * step;
            if x <= *max || !x.is_finite() || x > 9_007_199_254_740_991. {
                return Err(invalid(
                    "No exact numeric placeholder above the sensitive range.",
                ));
            }
            json!(x as i64)
        }
        Mask::Time(max) => {
            let dt = chrono::DateTime::from_timestamp(*max as i64, 0)
                .and_then(|d| d.checked_add_days(chrono::Days::new(n as u64)))
                .ok_or_else(|| invalid("Protected date out of range."))?;
            if c.kind == "date" {
                json!(dt.date_naive().to_string())
            } else {
                json!(dt.to_rfc3339())
            }
        }
        Mask::Uuid(prefix) => json!(format!(
            "{prefix}-0000-4000-8{:03x}-{:012x}",
            (n as u64 >> 48) & 0xfff,
            n as u64 & 0xffffffffffff
        )),
        Mask::Binary(prefix) => json!(format!("{prefix}{n:016x}")),
    })
}

pub(super) fn validate(t: &Table) -> Result<()> {
    for (name, mask) in &t.protected {
        for row in &t.rows {
            let v = &row[name];
            if v.is_null() {
                continue;
            }
            let ok = match mask {
                Mask::Text(prefix) => v.as_str().is_some_and(|s| s.starts_with(prefix)),
                Mask::Number(max) => v.as_f64().is_some_and(|n| n > *max),
                Mask::Time(max) => quality::measure(v, "timestamp").is_some_and(|n| n > *max),
                Mask::Uuid(prefix) | Mask::Binary(prefix) => {
                    v.as_str().is_some_and(|s| s.starts_with(prefix))
                }
            };
            if !ok {
                return Err(invalid(
                    "A related key conflicts with a protected source range.",
                ));
            }
        }
    }
    Ok(())
}
