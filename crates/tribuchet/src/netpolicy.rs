//! Flow policy for the fixed-output build network (`[fod-network]` in
//! worker.toml): an ordered rule list matched against the destination
//! of each new outbound flow, first match wins, plus a default action
//! for public destinations. The worker itself is refused before any rule.
//!
//! Only destinations are matched (the sandbox is the only source), and
//! rules are IP-based on purpose: hostname rules would be enforced on
//! whatever the name resolves to at connect time and are trivially
//! bypassed by a build resolving names itself. DNS forwarding to the
//! host resolver is handled separately by presto-pasta and is not
//! affected by these rules.

use std::fmt;
#[cfg(target_os = "linux")]
use std::io;
use std::net::IpAddr;
use std::str::FromStr;

use nix::ifaddrs::getifaddrs;
use nix::sys::socket::SockaddrStorage;
#[cfg(target_os = "linux")]
use rustix::net::{
    AddressFamily, RecvFlags, SendFlags, SocketFlags, SocketType, recv, send, socket_with,
};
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
    /// Destination match: "any", "private", a single IP, or CIDR
    /// ("192.0.2.0/24", "2001:db8::/32").
    /// The worker itself is unreachable regardless.
    #[serde(default)]
    pub dst: Dst,
    /// Destination ports: single ("443") or range ("8000-8999");
    /// empty means any port.
    #[serde(default)]
    pub ports: Vec<PortRange>,
}

impl NetPolicy {
    /// Decide a new flow to `ip:port` with IP protocol number `proto`.
    #[cfg(target_os = "linux")]
    pub fn permits(&self, proto: u8, ip: IpAddr, port: u16) -> io::Result<bool> {
        let ip = ip.to_canonical();
        // connect() takes the unspecified address for loopback, and older
        // kernels call the route of an IPv6 multicast address unicast.
        if ip.is_unspecified() || ip.is_multicast() || route_type(ip)? != libc::RTN_UNICAST {
            return Ok(false);
        }
        Ok(self.allows(&Link::all()?, proto, ip, port))
    }

    /// What the rules and the default say, for a destination that is
    /// not the worker.
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    fn allows(&self, links: &[Link], proto: u8, ip: IpAddr, port: u16) -> bool {
        let ip = ip.to_canonical();
        let on_link = |l: &Link| cidr_contains(l.net, l.prefix, ip);
        let public = is_public(ip) && !links.iter().any(on_link);
        let mut rules = self.rules.iter();
        match rules.find(|r| r.matches(proto, ip, public, port)) {
            Some(rule) => rule.action == Action::Allow,
            None => public && self.default == Action::Allow,
        }
    }
}

/// The network behind one address of the worker's interfaces.
struct Link {
    net: IpAddr,
    prefix: u32,
}

impl Link {
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    fn all() -> nix::Result<Vec<Self>> {
        let ip = |s: Option<SockaddrStorage>| {
            let s = s?;
            let v4 = s.as_sockaddr_in().map(|a| IpAddr::V4(a.ip()));
            v4.or_else(|| s.as_sockaddr_in6().map(|a| IpAddr::V6(a.ip())))
        };
        let links = getifaddrs()?.filter_map(|i| {
            Some(Self {
                // The peer's address on a point-to-point link.
                net: ip(i.destination).or(ip(i.address))?,
                prefix: match ip(i.netmask)? {
                    IpAddr::V4(mask) => mask.to_bits().count_ones(),
                    IpAddr::V6(mask) => mask.to_bits().count_ones(),
                },
            })
        });
        Ok(links.collect())
    }
}

/// The type of the kernel's route to `ip` (`rtm_type`): local also where
/// no interface has the address. Asks for the address alone, for IPv4 the
/// kernel then asks as UDP, so a routing rule by port is not seen.
#[cfg(target_os = "linux")]
fn route_type(ip: IpAddr) -> io::Result<u8> {
    // AF_INET and AF_INET6
    let (family, size, dst) = match ip {
        IpAddr::V4(ip) => (2, 4, ip.octets().to_vec()),
        IpAddr::V6(ip) => (10, 16, ip.octets().to_vec()),
    };
    // struct nlmsghdr with NLM_F_REQUEST, struct rtmsg, RTA_DST
    let mut request = u32::from(32u8 + size).to_ne_bytes().to_vec();
    request.extend(libc::RTM_GETROUTE.to_ne_bytes());
    request.extend(1u16.to_ne_bytes());
    request.extend([0; 8]);
    request.extend([family, 8 * size, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
    request.extend(u16::from(4 + size).to_ne_bytes());
    request.extend(libc::RTA_DST.to_ne_bytes());
    request.extend(dst);

    let (family, flags) = (AddressFamily::NETLINK, SocketFlags::CLOEXEC);
    let socket = socket_with(family, SocketType::RAW, flags, None)?;
    send(&socket, &request, SendFlags::empty())?;
    let mut reply = [0; 1024];
    recv(&socket, &mut reply[..], RecvFlags::empty())?;
    if reply[4..6] == libc::RTM_NEWROUTE.to_ne_bytes() {
        return Ok(reply[16 + 7]);
    }
    let errno = i32::from_ne_bytes([reply[16], reply[17], reply[18], reply[19]]);
    Err(io::Error::from_raw_os_error(-errno))
}

impl Rule {
    fn matches(&self, proto: u8, ip: IpAddr, public: bool, port: u16) -> bool {
        let proto_ok = match self.proto {
            Proto::Any => true,
            Proto::Tcp => proto == 6,
            Proto::Udp => proto == 17,
        };
        proto_ok
            && self.dst.matches(ip, public)
            && (self.ports.is_empty() || self.ports.iter().any(|r| r.contains(port)))
    }
}

/// Destination address matcher.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Dst {
    #[default]
    Any,
    /// Non-public destinations: loopback, RFC 1918, link-local, ULA,
    /// CGNAT, multicast, ..., and the networks of the worker's interfaces.
    Private,
    Cidr {
        ip: IpAddr,
        prefix: u8,
    },
}

impl Dst {
    fn matches(self, ip: IpAddr, public: bool) -> bool {
        match self {
            Self::Any => true,
            Self::Private => !public,
            Self::Cidr { ip: net, prefix } => cidr_contains(net, prefix.into(), ip),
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

fn cidr_contains(net: IpAddr, prefix: u32, ip: IpAddr) -> bool {
    fn masked(ip: u128, bits: u32, prefix: u32) -> u128 {
        let shift = bits - prefix;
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
    use super::*;

    fn policy(toml: &str) -> NetPolicy {
        toml::from_str(toml).unwrap()
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn no_rule_opens_the_worker() {
        let any = policy("rules = [{ action = 'allow', dst = 'any' }]");
        for ip in [
            "127.0.0.1",
            "::ffff:127.0.0.1",
            "::1",
            "0.0.0.0",
            "::",
            "ff0e::1",
        ] {
            let permitted = any.permits(6, ip.parse().unwrap(), 443);
            assert!(!matches!(permitted, Ok(true)), "{ip}: {permitted:?}");
        }
    }

    #[test]
    fn default_covers_public_destinations_only() {
        let links = [("203.0.113.5", 24), ("2001:db8:1::5", 64)].map(|(net, prefix)| Link {
            net: net.parse().unwrap(),
            prefix,
        });
        let none = NetPolicy::default();
        let any = policy("rules = [{ action = 'allow', dst = 'any' }]");
        let private = policy("default = 'deny'\nrules = [{ action = 'allow', dst = 'private' }]");
        for (ip, public) in [
            ("93.184.216.34", true),
            ("2606:4700::1111", true),
            ("10.1.2.3", false),
            ("::ffff:10.1.2.3", false),
            ("169.254.169.254", false),
            ("fd00::1", false),
            ("203.0.113.6", false),
            ("2001:db8:1::6", false),
        ] {
            let allows = |p: &NetPolicy| p.allows(&links, 6, ip.parse().unwrap(), 443);
            assert_eq!(allows(&none), public, "{ip} without a rule");
            assert_eq!(allows(&private), !public, "{ip} with private allowed");
            assert!(allows(&any), "{ip} with a rule");
        }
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
               ports = ["80-70"]"#,
        ] {
            assert!(toml::from_str::<NetPolicy>(toml).is_err(), "{toml}");
        }
    }
}
