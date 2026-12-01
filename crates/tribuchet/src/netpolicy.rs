//! Flow policy for the fixed-output build network (`[fod-network]` in
//! worker.toml): an ordered rule list matched against the destination
//! of each new outbound flow, first match wins, plus a default action
//! for public destinations. A destination that is not public, or that
//! lies on a network one of the worker's interfaces is on, is refused
//! unless a rule allows it.
//!
//! The worker itself is refused before any rule: loopback, unspecified
//! and every address on its interfaces. presto-pasta's sockets live in
//! the worker's network namespace, and its own loopback refusal applies
//! only to a datapath that is given no filter.
//!
//! Only destinations are matched (the sandbox is the only source), and
//! rules are IP-based on purpose: hostname rules would be enforced on
//! whatever the name resolves to at connect time and are trivially
//! bypassed by a build resolving names itself. DNS forwarding to the
//! host resolver is handled separately by presto-pasta and is not
//! affected by these rules.

use std::fmt;
use std::net::IpAddr;
use std::str::FromStr;
#[cfg(target_os = "linux")]
use std::sync::Arc;

#[cfg(target_os = "linux")]
use nix::ifaddrs::getifaddrs;
#[cfg(target_os = "linux")]
use nix::sys::socket::SockaddrStorage;
#[cfg(target_os = "linux")]
use presto_pasta::{FlowDst, FlowFilter};
use serde::{Deserialize, Serialize};

/// `[fod-network]` section of worker.toml.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct NetPolicy {
    /// Action when no rule matches a public destination.
    #[serde(default)]
    pub default: Action,
    #[serde(default)]
    pub rules: Vec<Rule>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Action {
    #[default]
    Allow,
    Deny,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Proto {
    #[default]
    Any,
    Tcp,
    Udp,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct Rule {
    pub action: Action,
    #[serde(default)]
    pub proto: Proto,
    /// Destination match, required: "any", "private", a single IP, or
    /// CIDR ("192.0.2.0/24", "2001:db8::/32"). A rule that opens ports
    /// opens them to the LAN, the tailnet and metadata services too only
    /// where it says "any". The worker itself is unreachable regardless.
    pub dst: Dst,
    /// Destination ports: single ("443") or range ("8000-8999");
    /// empty means any port.
    #[serde(default)]
    pub ports: Vec<PortRange>,
}

impl NetPolicy {
    /// Decide a new flow to `ip:port` with IP protocol number `proto`
    /// from a worker whose interfaces carry the addresses `own`, each
    /// with its network's prefix length.
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    pub fn allows(&self, own: &[(IpAddr, u8)], proto: u8, ip: IpAddr, port: u16) -> bool {
        // ::ffff:a.b.c.d reaches a.b.c.d through a host socket.
        let ip = ip.to_canonical();
        if ip.is_loopback() || ip.is_unspecified() || own.iter().any(|&(a, _)| a == ip) {
            return false;
        }
        match self.rules.iter().find(|r| r.matches(own, proto, ip, port)) {
            Some(r) => r.action == Action::Allow,
            None => self.default == Action::Allow && is_public(ip) && !on_link(own, ip),
        }
    }

    /// The filter handed to presto-pasta, which calls it for every new
    /// flow except DNS to its gateway. `own` is read per flow (SLAAC and
    /// DHCP change addresses while a build runs); unreadable, the flow
    /// is refused.
    #[cfg(target_os = "linux")]
    pub fn flow_filter(
        self,
        own: impl Fn() -> Option<Vec<(IpAddr, u8)>> + Send + Sync + 'static,
    ) -> FlowFilter {
        Arc::new(move |d: &FlowDst| {
            own().is_some_and(|own| self.allows(&own, d.proto, d.ip, d.port))
        })
    }
}

/// Addresses on the interfaces of this network namespace with their
/// netmasks' prefix lengths (a full-length prefix without a netmask).
#[cfg(target_os = "linux")]
pub fn own_addresses() -> Option<Vec<(IpAddr, u8)>> {
    let ip = |s: &SockaddrStorage| match (s.as_sockaddr_in(), s.as_sockaddr_in6()) {
        (Some(a), _) => Some(IpAddr::V4(a.ip())),
        (_, Some(a)) => Some(IpAddr::V6(a.ip())),
        _ => None,
    };
    let own = getifaddrs().ok()?.filter_map(|i| {
        let addr = ip(i.address.as_ref()?)?;
        let prefix = prefix_len(addr, i.netmask.as_ref().and_then(ip));
        Some((addr, u8::try_from(prefix).ok()?))
    });
    Some(own.collect())
}

/// Prefix length of a netmask; a full-length prefix without one.
#[cfg(target_os = "linux")]
fn prefix_len(addr: IpAddr, netmask: Option<IpAddr>) -> u32 {
    match netmask {
        Some(IpAddr::V4(m)) => u32::from(m).count_ones(),
        Some(IpAddr::V6(m)) => u128::from(m).count_ones(),
        None if addr.is_ipv4() => 32,
        None => 128,
    }
}

/// On a network one of the worker's interfaces is on: a LAN peer or a
/// router, also where its address is globally routable.
fn on_link(own: &[(IpAddr, u8)], ip: IpAddr) -> bool {
    own.iter().any(|&(net, len)| cidr_contains(net, len, ip))
}

impl Rule {
    fn matches(&self, own: &[(IpAddr, u8)], proto: u8, ip: IpAddr, port: u16) -> bool {
        let proto_ok = match self.proto {
            Proto::Any => true,
            Proto::Tcp => proto == 6,
            Proto::Udp => proto == 17,
        };
        proto_ok
            && self.dst.matches(own, ip)
            && (self.ports.is_empty() || self.ports.iter().any(|r| r.contains(port)))
    }
}

/// Destination address matcher.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Dst {
    Any,
    /// Non-public destinations: loopback, RFC 1918, link-local, ULA,
    /// CGNAT, multicast, ..., and any on a network the worker is on.
    Private,
    Cidr {
        ip: IpAddr,
        prefix: u8,
    },
}

impl Dst {
    fn matches(self, own: &[(IpAddr, u8)], ip: IpAddr) -> bool {
        // ::ffff:a.b.c.d is a.b.c.d for `private` and IPv4 CIDRs.
        let ip = ip.to_canonical();
        match self {
            Self::Any => true,
            Self::Private => !is_public(ip) || on_link(own, ip),
            Self::Cidr { ip: net, prefix } => cidr_contains(net, prefix, ip),
        }
    }
}

/// Same classification as `presto_pasta::FlowDst::is_public`,
/// duplicated here so the policy stays testable on non-Linux hosts.
fn is_public(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            !(ip.is_loopback()
                || ip.is_private()
                || ip.is_link_local()
                || ip.is_multicast()
                || ip.is_broadcast()
                || ip.is_unspecified()
                // 100.64.0.0/10, RFC 6598 shared address space.
                || (ip.octets()[0] == 100 && ip.octets()[1] & 0xc0 == 64))
        }
        IpAddr::V6(ip) => {
            let seg0 = ip.segments()[0];
            !(ip.is_loopback()
                || ip.is_multicast()
                || ip.is_unspecified()
                // fc00::/7 unique local, fe80::/10 link-local.
                || seg0 & 0xfe00 == 0xfc00
                || seg0 & 0xffc0 == 0xfe80)
        }
    }
}

fn cidr_contains(net: IpAddr, prefix: u8, ip: IpAddr) -> bool {
    fn masked(ip: u128, bits: u32, prefix: u8) -> u128 {
        let shift = bits - u32::from(prefix);
        // prefix == 0 would shift by the full width; that means "match all".
        if shift >= bits { 0 } else { ip >> shift }
    }
    match (net, ip) {
        (IpAddr::V4(net), IpAddr::V4(ip)) => {
            masked(u32::from(net).into(), 32, prefix) == masked(u32::from(ip).into(), 32, prefix)
        }
        (IpAddr::V6(net), IpAddr::V6(ip)) => {
            masked(net.into(), 128, prefix) == masked(ip.into(), 128, prefix)
        }
        _ => false,
    }
}

impl FromStr for Dst {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "any" => return Ok(Self::Any),
            "private" => return Ok(Self::Private),
            _ => {}
        }
        let (addr, prefix) = match s.split_once('/') {
            Some((addr, prefix)) => (addr, Some(prefix)),
            None => (s, None),
        };
        let ip: IpAddr = addr
            .parse()
            .map_err(|e| format!("bad destination {s:?}: {e}"))?;
        let max = if ip.is_ipv4() { 32 } else { 128 };
        let prefix = match prefix {
            None => max,
            Some(p) => match p.parse::<u8>() {
                Ok(p) if p <= max => p,
                _ => return Err(format!("bad prefix length in {s:?}")),
            },
        };
        Ok(Self::Cidr { ip, prefix })
    }
}

impl fmt::Display for Dst {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Any => f.write_str("any"),
            Self::Private => f.write_str("private"),
            Self::Cidr { ip, prefix } => write!(f, "{ip}/{prefix}"),
        }
    }
}

/// Inclusive destination port range, written as "443" or "8000-8999".
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PortRange {
    start: u16,
    end: u16,
}

impl PortRange {
    fn contains(self, port: u16) -> bool {
        (self.start..=self.end).contains(&port)
    }
}

impl FromStr for PortRange {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let (start, end) = match s.split_once('-') {
            Some((a, b)) => (a, b),
            None => (s, s),
        };
        let parse = |p: &str| {
            p.trim()
                .parse::<u16>()
                .map_err(|e| format!("bad port range {s:?}: {e}"))
        };
        let (start, end) = (parse(start)?, parse(end)?);
        if start > end {
            return Err(format!("bad port range {s:?}: start > end"));
        }
        Ok(Self { start, end })
    }
}

impl fmt::Display for PortRange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.start == self.end {
            write!(f, "{}", self.start)
        } else {
            write!(f, "{}-{}", self.start, self.end)
        }
    }
}

// TOML representation of Dst and PortRange is their string form.
macro_rules! serde_via_str {
    ($ty:ty, $expecting:literal) => {
        impl Serialize for $ty {
            fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                s.collect_str(self)
            }
        }
        impl<'de> Deserialize<'de> for $ty {
            fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
                let s = String::deserialize(d)?;
                s.parse().map_err(|e| {
                    serde::de::Error::invalid_value(
                        serde::de::Unexpected::Str(&s),
                        &format!("{}: {e}", $expecting).as_str(),
                    )
                })
            }
        }
    };
}
serde_via_str!(Dst, "a destination matcher");
serde_via_str!(PortRange, "a port or port range");

#[cfg(test)]
mod tests {
    #[cfg(target_os = "linux")]
    use std::sync::Mutex;

    use super::*;

    fn policy(toml: &str) -> NetPolicy {
        toml::from_str(toml).unwrap()
    }

    /// A worker at 10.0.0.5/24, 203.0.113.5/24 and 2001:db8:1::5/64.
    fn own() -> Vec<(IpAddr, u8)> {
        vec![
            ("10.0.0.5".parse().unwrap(), 24),
            ("203.0.113.5".parse().unwrap(), 24),
            ("2001:db8:1::5".parse().unwrap(), 64),
        ]
    }

    fn allows(p: &NetPolicy, ip: &str) -> bool {
        p.allows(&own(), 6, ip.parse().unwrap(), 443)
    }

    #[test]
    fn the_worker_itself_is_refused_whatever_the_rules_say() {
        let p = policy(
            r#"
            [[rules]]
            action = "allow"
            dst = "any"
            "#,
        );
        for ip in [
            "127.0.0.1",
            "127.9.9.9",
            "::1",
            "::ffff:127.0.0.1",
            "0.0.0.0",
            "::",
            "10.0.0.5",
            "::ffff:10.0.0.5",
            "203.0.113.5",
            "2001:db8:1::5",
        ] {
            assert!(!allows(&p, ip), "{ip}");
        }
        // its neighbours are the rule's to decide
        for ip in ["10.0.0.6", "203.0.113.6", "2001:db8:1::6"] {
            assert!(allows(&p, ip), "{ip}");
        }
    }

    #[test]
    fn without_a_rule_only_a_public_destination_gets_the_default() {
        let p = NetPolicy::default();
        for ip in ["93.184.216.34", "2606:4700::1111"] {
            assert!(allows(&p, ip), "{ip}");
        }
        for ip in [
            "10.1.2.3",
            "::ffff:10.1.2.3",
            "192.168.1.1",
            "169.254.169.254",
            "100.64.0.1",
            "224.0.0.1",
            "fd00::1",
            "fe80::1",
        ] {
            assert!(!allows(&p, ip), "{ip}");
        }
        // public by class, but on a network the worker is on
        for ip in ["203.0.113.6", "2001:db8:1::6"] {
            assert!(!allows(&p, ip), "{ip}");
        }
        let deny = policy(r#"default = "deny""#);
        assert!(!allows(&deny, "93.184.216.34"));
    }

    #[test]
    fn a_rule_opens_what_the_default_refuses() {
        let p = policy(
            r#"
            [[rules]]
            action = "allow"
            dst = "private"

            [[rules]]
            action = "allow"
            dst = "203.0.113.0/24"
            "#,
        );
        assert!(allows(&p, "10.1.2.3"));
        assert!(allows(&p, "203.0.113.6"));
        // `private` takes in the worker's own networks, public ones too
        assert!(allows(&p, "2001:db8:1::6"));
    }

    #[test]
    fn a_private_rule_takes_in_the_workers_own_networks() {
        let p = policy(
            r#"
            [[rules]]
            action = "deny"
            dst = "private"

            [[rules]]
            action = "allow"
            dst = "any"
            "#,
        );
        for ip in ["10.1.2.3", "203.0.113.6", "2001:db8:1::6"] {
            assert!(!allows(&p, ip), "{ip} passed the private deny");
        }
        for ip in ["93.184.216.34", "203.0.114.6", "2001:db8:2::6"] {
            assert!(allows(&p, ip), "{ip}");
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn the_filter_reads_the_workers_addresses_for_every_flow() {
        let p = policy(
            r#"
            [[rules]]
            action = "allow"
            dst = "any"
            "#,
        );
        let own = Arc::new(Mutex::new(Some(Vec::new())));
        let read = Arc::clone(&own);
        let filter = p.flow_filter(move || read.lock().unwrap().clone());
        let flow = |ip: &str| FlowDst {
            proto: 6,
            ip: ip.parse().unwrap(),
            port: 443,
        };
        assert!(filter(&flow("10.0.0.5")));
        *own.lock().unwrap() = Some(vec![("10.0.0.5".parse().unwrap(), 24)]);
        assert!(!filter(&flow("10.0.0.5")));
        assert!(filter(&flow("93.184.216.34")));
        // addresses that cannot be read refuse every flow
        *own.lock().unwrap() = None;
        assert!(!filter(&flow("93.184.216.34")));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn own_addresses_carry_their_prefix_lengths() {
        let own = own_addresses().unwrap();
        let lo = ("127.0.0.1".parse().unwrap(), 8);
        assert!(own.contains(&lo), "{own:?}");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_netmask_gives_its_prefix_length() {
        let ip = |s: &str| s.parse::<IpAddr>().unwrap();
        let (v4, v6) = (ip("10.0.0.5"), ip("2001:db8:1::5"));
        assert_eq!(prefix_len(v4, Some(ip("255.255.255.0"))), 24);
        assert_eq!(prefix_len(v6, Some(ip("ffff:ffff:ffff:ffff::"))), 64);
        assert_eq!(prefix_len(v4, None), 32);
        assert_eq!(prefix_len(v6, None), 128);
    }

    #[test]
    fn first_match_wins_and_default_applies() {
        let p = policy(
            r#"
            default = "deny"

            [[rules]]
            action = "allow"
            proto = "tcp"
            dst = "192.0.2.0/24"
            ports = ["443", "8000-8999"]

            [[rules]]
            action = "deny"
            dst = "192.0.2.7"
            "#,
        );
        let ip: IpAddr = "192.0.2.7".parse().unwrap();
        // first rule matches before the specific deny
        assert!(p.allows(&[], 6, ip, 443));
        assert!(p.allows(&[], 6, ip, 8500));
        // wrong port, wrong proto, or outside the CIDR fall through
        assert!(!p.allows(&[], 6, ip, 80));
        assert!(!p.allows(&[], 17, ip, 443));
        assert!(!p.allows(&[], 6, "192.0.3.1".parse().unwrap(), 443));
    }

    #[test]
    fn keywords_and_v6_cidrs() {
        let p = policy(
            r#"
            [[rules]]
            action = "deny"
            dst = "private"

            [[rules]]
            action = "deny"
            proto = "tcp"
            dst = "2001:db8::/32"
            ports = ["25"]
            "#,
        );
        assert!(!p.allows(&[], 6, "10.1.2.3".parse().unwrap(), 80));
        assert!(!p.allows(&[], 6, "127.0.0.1".parse().unwrap(), 80));
        assert!(!p.allows(&[], 6, "fd00::1".parse().unwrap(), 80));
        // IPv4-mapped IPv6 addresses classify by their embedded IPv4.
        assert!(!p.allows(&[], 6, "::ffff:10.1.2.3".parse().unwrap(), 80));
        assert!(!p.allows(&[], 6, "::ffff:127.0.0.1".parse().unwrap(), 80));
        assert!(p.allows(&[], 6, "::ffff:93.184.216.34".parse().unwrap(), 80));
        assert!(!p.allows(&[], 6, "2001:db8::5".parse().unwrap(), 25));
        assert!(p.allows(&[], 6, "2001:db8::5".parse().unwrap(), 443));
        assert!(p.allows(&[], 6, "93.184.216.34".parse().unwrap(), 80));
    }

    #[test]
    fn bad_values_are_rejected() {
        for toml in [
            r#"[[rules]]
               action = "deny"
               dst = "not-an-ip""#,
            r#"[[rules]]
               action = "deny"
               dst = "10.0.0.0/33""#,
            r#"[[rules]]
               action = "deny"
               dst = "any"
               ports = ["80-70"]"#,
            // no dst: it once meant "any", opening ports to the LAN too
            r#"[[rules]]
               action = "allow"
               ports = ["80", "443"]"#,
        ] {
            assert!(toml::from_str::<NetPolicy>(toml).is_err(), "{toml}");
        }
    }
}
