use axum::{
    extract::{ConnectInfo, Request},
    http::HeaderMap,
};
use ipnet::IpNet;
use replicator_core::{ReplicatorError, Result};
use std::net::{IpAddr, SocketAddr};

#[derive(Debug, Clone)]
pub(crate) struct Network {
    allow: Vec<IpNet>,
    deny: Vec<IpNet>,
    proxies: Vec<IpNet>,
    pub per_ip: i32,
    pub per_user: i32,
}

impl Default for Network {
    fn default() -> Self {
        Self {
            allow: vec![],
            deny: vec![],
            proxies: vec![],
            per_ip: 60,
            per_user: 10,
        }
    }
}

fn read(name: &str) -> Result<Option<String>> {
    std::env::var_os(name)
        .map(|v| {
            v.into_string()
                .map_err(|_| ReplicatorError::config(format!("invalid {name}")))
        })
        .transpose()
}

fn networks(name: &str) -> Result<Vec<IpNet>> {
    let Some(raw) = read(name)? else {
        return Ok(vec![]);
    };
    raw.split(',')
        .map(|s| {
            s.trim()
                .parse::<IpNet>()
                .or_else(|_| s.trim().parse::<IpAddr>().map(IpNet::from))
                .map_err(|_| ReplicatorError::config(format!("invalid address or CIDR in {name}")))
        })
        .collect()
}

fn limit(name: &str, default: i32) -> Result<i32> {
    let Some(raw) = read(name)? else {
        return Ok(default);
    };
    raw.parse()
        .ok()
        .filter(|n| (1..=100000).contains(n))
        .ok_or_else(|| ReplicatorError::config(format!("{name} must be 1 to 100000")))
}

impl Network {
    pub fn from_env() -> Result<Self> {
        Ok(Self {
            allow: networks("DEFNEX_UI_ALLOWED_NETWORKS")?,
            deny: networks("DEFNEX_UI_DENIED_NETWORKS")?,
            proxies: networks("DEFNEX_UI_TRUSTED_PROXIES")?,
            per_ip: limit("DEFNEX_LOGIN_LIMIT_IP", 60)?,
            per_user: limit("DEFNEX_LOGIN_LIMIT_USER", 10)?,
        })
    }

    pub fn peer(&self, req: &Request) -> Option<String> {
        let addr = req
            .extensions()
            .get::<ConnectInfo<SocketAddr>>()
            .map(|a| a.0.ip());
        match addr {
            Some(ip) => self.effective(ip, req.headers()).map(|p| p.to_string()),
            None if self.allow.is_empty() && self.deny.is_empty() && self.proxies.is_empty() => {
                Some("in-process".into())
            }
            _ => None,
        }
    }

    fn effective(&self, peer: IpAddr, headers: &HeaderMap) -> Option<IpAddr> {
        let mut ip = peer.to_canonical();
        let trusted = |addr: &IpAddr| self.proxies.iter().any(|net| net.contains(addr));
        // Stop at the first untrusted hop. Never use a user-supplied leftmost
        // address when a downstream proxy has appended the real client.
        if trusted(&ip) {
            let mut values = headers.get_all("x-forwarded-for").iter();
            let raw = values.next()?.to_str().ok()?;
            if values.next().is_some() || raw.len() > 1024 {
                return None;
            }
            for part in raw.rsplit(',') {
                ip = part.trim().parse::<IpAddr>().ok()?.to_canonical();
                if !trusted(&ip) {
                    break;
                }
            }
            if trusted(&ip) {
                return None;
            }
        }
        if self.deny.iter().any(|n| n.contains(&ip))
            || (!self.allow.is_empty() && !self.allow.iter().any(|n| n.contains(&ip)))
        {
            return None;
        }
        Some(ip)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_trust_known_hops_and_apply_denials_first() {
        let rules = Network {
            allow: vec![
                "192.0.2.0/24".parse().unwrap(),
                "2001:db8::/32".parse().unwrap(),
            ],
            deny: vec!["192.0.2.9/32".parse().unwrap()],
            proxies: vec!["10.0.0.0/8".parse().unwrap()],
            ..Network::default()
        };
        let mut h = HeaderMap::new();
        let proxy = "10.0.0.1".parse().unwrap();
        assert!(rules.effective(proxy, &h).is_none());
        h.insert(
            "x-forwarded-for",
            "192.0.2.1, 192.0.2.9, 10.0.0.2".parse().unwrap(),
        );
        assert!(rules.effective(proxy, &h).is_none());
        assert!(rules
            .effective("203.0.113.1".parse().unwrap(), &h)
            .is_none());
        assert!(rules
            .effective("::ffff:192.0.2.9".parse().unwrap(), &h)
            .is_none());
        h.insert(
            "x-forwarded-for",
            "192.0.2.1, 2001:db8::1, 10.0.0.2".parse().unwrap(),
        );
        assert_eq!(
            rules.effective(proxy, &h),
            Some("2001:db8::1".parse().unwrap())
        );
        h.append("x-forwarded-for", "192.0.2.1".parse().unwrap());
        assert!(rules.effective(proxy, &h).is_none());
    }
}
