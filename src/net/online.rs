//! Port of the connectivity probe in ui/utils.py. Gio.NetworkMonitor is fast
//! but noisy, so it only triggers a probe. A TCP connect to music.youtube.com
//! decides, and listeners hear about real transitions once each.
//!
//! GTK-thread only: the probe runs on tokio, the bookkeeping does not.

use std::cell::{Cell, RefCell};
use std::collections::HashSet;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::{Duration, Instant};

use gtk::glib;
use tokio::task::JoinSet;

use crate::net::NetHandle;
use crate::paths::Paths;

/// How stale the cached answer is allowed to get before is_online re-probes.
const PROBE_INTERVAL: Duration = Duration::from_secs(15);
/// The force_offline pref is read from disk at most this often.
const FORCE_OFFLINE_TTL: Duration = Duration::from_secs(10);
/// Mobile data waking from sleep can take a few seconds to connect, and a
/// false "offline" drops taps on songs that need the network.
const PROBE_TIMEOUT: Duration = Duration::from_secs(5);
/// How long one address may take to accept a connection. Other addresses run alongside it.
const PROBE_ADDR_TIMEOUT: Duration = Duration::from_secs(2);
/// Happy Eyeballs delay before trying the other address family.
const PROBE_STAGGER: Duration = Duration::from_millis(250);
/// Consecutive failures before a working connection is called offline.
const FAILURES_BEFORE_OFFLINE: u8 = 2;
/// Both hosts the app depends on: one route stalling is not the whole network gone.
const PROBE_HOSTS: [(&str, u16); 2] = [("music.youtube.com", 443), ("www.youtube.com", 443)];

/// Whether YouTube answers a TCP connect. Resolves every address of both hosts
/// and races them with a Happy Eyeballs stagger, so a stalled IPv6 address or
/// one bad host cannot declare the whole app offline. Runs on tokio.
pub async fn reachable() -> bool {
    match tokio::time::timeout(PROBE_TIMEOUT, probe_once()).await {
        Ok(Ok(())) => true,
        Ok(Err(err)) => {
            tracing::debug!(%err, "connectivity probe failed");
            false
        }
        Err(_) => {
            tracing::debug!(timeout_ms = PROBE_TIMEOUT.as_millis() as u64, "connectivity probe timed out");
            false
        }
    }
}

async fn probe_once() -> Result<(), String> {
    let mut probes = JoinSet::new();
    for (host, port) in PROBE_HOSTS {
        probes.spawn(async move { probe_host(host, port).await });
    }
    let mut errors = Vec::new();
    while let Some(result) = probes.join_next().await {
        match result {
            Ok(Ok(())) => {
                probes.abort_all();
                return Ok(());
            }
            Ok(Err(err)) => errors.push(err),
            Err(err) => errors.push(err.to_string()),
        }
    }
    Err(if errors.is_empty() { "no probe host answered".to_owned() } else { errors.join("; ") })
}

async fn probe_host(host: &'static str, port: u16) -> Result<(), String> {
    let mut addrs = Vec::new();
    let mut seen = HashSet::new();
    for addr in tokio::net::lookup_host((host, port)).await.map_err(|err| format!("resolve {host}: {err}"))? {
        if seen.insert(addr) {
            addrs.push(addr);
        }
    }
    if addrs.is_empty() {
        return Err(format!("resolve {host}: no addresses"));
    }
    connect_any(&addrs, PROBE_STAGGER, PROBE_ADDR_TIMEOUT).await.map_err(|err| format!("{host}: {err}"))
}

/// Connect to every address, preferring the family the system resolver listed
/// first and starting the other family after `stagger`. Each attempt has its
/// own timeout; the first connection wins and the rest are dropped.
async fn connect_any(addrs: &[SocketAddr], stagger: Duration, per_addr: Duration) -> Result<(), String> {
    let Some(first) = addrs.first().copied() else { return Err("no addresses".to_owned()) };
    let (preferred, fallback) = split_by_family(addrs);
    let mut tasks: JoinSet<Result<(), (SocketAddr, String)>> = JoinSet::new();
    for addr in preferred {
        spawn_probe(&mut tasks, addr, per_addr);
    }
    let fallback_delay = tokio::time::sleep(stagger);
    tokio::pin!(fallback_delay);
    let mut fallback_pending = !fallback.is_empty();
    let mut last_error: Option<(SocketAddr, String)> = None;

    loop {
        tokio::select! {
            result = tasks.join_next(), if !tasks.is_empty() => {
                match result {
                    Some(Ok(Ok(()))) => {
                        tasks.abort_all();
                        return Ok(());
                    }
                    Some(Ok(Err((addr, err)))) => last_error = Some((addr, err)),
                    Some(Err(err)) => last_error = Some((first, err.to_string())),
                    None => {}
                }
                if tasks.is_empty() && !fallback_pending {
                    let (addr, err) = last_error.unwrap_or((first, "connect failed".to_owned()));
                    return Err(format!("{addr}: {err}"));
                }
            }
            _ = &mut fallback_delay, if fallback_pending => {
                fallback_pending = false;
                for &addr in &fallback {
                    spawn_probe(&mut tasks, addr, per_addr);
                }
            }
        }
    }
}

fn split_by_family(addrs: &[SocketAddr]) -> (Vec<SocketAddr>, Vec<SocketAddr>) {
    let prefer_v6 = addrs.first().is_some_and(SocketAddr::is_ipv6);
    addrs.iter().copied().partition(|addr| addr.is_ipv6() == prefer_v6)
}

fn spawn_probe(tasks: &mut JoinSet<Result<(), (SocketAddr, String)>>, addr: SocketAddr, timeout: Duration) {
    tasks.spawn(async move {
        match tokio::time::timeout(timeout, tokio::net::TcpStream::connect(addr)).await {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(err)) => Err((addr, err.to_string())),
            Err(_) => Err((addr, format!("timed out after {}ms", timeout.as_millis()))),
        }
    });
}

type Listener = Rc<dyn Fn(bool)>;
type Waiter = Box<dyn FnOnce(bool)>;

pub struct Online {
    net: NetHandle,
    paths: Paths,
    /// Optimistic until the first probe lands, like the Python default.
    value: Cell<bool>,
    last_probe: Cell<Option<Instant>>,
    in_flight: Cell<bool>,
    /// Consecutive failed probes. One failure is a blip, not an outage.
    failures: Cell<u8>,
    /// The last value handed to listeners.
    notified: Cell<bool>,
    listeners: RefCell<Vec<Listener>>,
    waiters: RefCell<Vec<Waiter>>,
    force_offline: Cell<(bool, Option<Instant>)>,
}

impl Online {
    pub fn new(net: NetHandle, paths: Paths) -> Rc<Self> {
        Rc::new(Self {
            net,
            paths,
            value: Cell::new(true),
            last_probe: Cell::new(None),
            in_flight: Cell::new(false),
            failures: Cell::new(0),
            notified: Cell::new(true),
            listeners: RefCell::new(Vec::new()),
            waiters: RefCell::new(Vec::new()),
            force_offline: Cell::new((false, None)),
        })
    }

    /// The force_offline pref, cached so bind paths do not hit the disk.
    fn force_offline(&self) -> bool {
        let (value, expires) = self.force_offline.get();
        if expires.is_some_and(|t| Instant::now() < t) {
            return value;
        }
        let value = self.paths.read_prefs().get("force_offline").and_then(|v| v.as_bool()).unwrap_or(false);
        // The pref is the truth, and the seal under every request follows it.
        crate::net::offline::set_sealed(value);
        self.force_offline.set((value, Some(Instant::now() + FORCE_OFFLINE_TTL)));
        value
    }

    /// `listener(online)` runs on the GTK thread each time a probe flips the state.
    pub fn add_listener(&self, listener: impl Fn(bool) + 'static) {
        self.listeners.borrow_mut().push(Rc::new(listener));
    }

    /// The last observed state. Never blocks; kicks a background probe when stale.
    pub fn is_online(self: &Rc<Self>) -> bool {
        if self.force_offline() {
            return false;
        }
        self.kick();
        self.value.get()
    }

    fn kick(self: &Rc<Self>) {
        if self.in_flight.get() {
            return;
        }
        if self.last_probe.get().is_some_and(|t| t.elapsed() < PROBE_INTERVAL) {
            return;
        }
        self.start_probe();
    }

    /// Probe at once, ignoring staleness, and hand the fresh answer to `callback`.
    /// A probe already in flight is joined rather than duplicated.
    pub fn probe_now(self: &Rc<Self>, callback: Option<Waiter>) {
        if let Some(cb) = callback {
            self.waiters.borrow_mut().push(cb);
        }
        if self.in_flight.get() {
            return;
        }
        self.start_probe();
    }

    /// Force the next is_online to re-probe and re-read force_offline.
    pub fn invalidate(&self) {
        self.force_offline.set((false, None));
        self.last_probe.set(None);
    }

    fn start_probe(self: &Rc<Self>) {
        self.in_flight.set(true);
        // In offline mode the answer is known, and asking would open a connection.
        let forced = self.force_offline();
        let handle = self.net.spawn(async move {
            if forced {
                return false;
            }
            reachable().await
        });
        let weak = Rc::downgrade(self);
        glib::spawn_future_local(async move {
            let reachable = handle.await.unwrap_or(false);
            let Some(this) = weak.upgrade() else { return };
            let forced = this.force_offline();
            this.last_probe.set(Some(Instant::now()));
            this.in_flight.set(false);
            let online = if forced {
                this.failures.set(0);
                false
            } else if reachable {
                this.failures.set(0);
                true
            } else {
                let failures = this.failures.get().saturating_add(1);
                this.failures.set(failures);
                if this.value.get() && failures < FAILURES_BEFORE_OFFLINE {
                    tracing::debug!(failures, threshold = FAILURES_BEFORE_OFFLINE, "connectivity probe failed, keeping online");
                    true
                } else {
                    false
                }
            };
            this.value.set(online);
            let waiters: Vec<Waiter> = std::mem::take(&mut *this.waiters.borrow_mut());
            if this.notified.replace(online) != online {
                tracing::info!(online, failures = this.failures.get(), "connectivity changed");
                let listeners: Vec<Listener> = this.listeners.borrow().clone();
                for listener in listeners {
                    listener(online);
                }
            }
            for waiter in waiters {
                waiter(online);
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{IpAddr, Ipv4Addr};

    #[tokio::test]
    async fn a_listening_address_answers_the_probe() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        assert!(connect_any(&[addr], Duration::from_millis(50), Duration::from_millis(500)).await.is_ok());
    }

    #[tokio::test]
    async fn unreachable_addresses_fail_within_the_budget() {
        let addrs = [
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1)), 9),
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 0, 2, 2)), 9),
        ];
        let started = Instant::now();
        assert!(connect_any(&addrs, Duration::from_millis(10), Duration::from_millis(100)).await.is_err());
        assert!(started.elapsed() < Duration::from_secs(1));
    }

    #[test]
    fn the_first_family_is_preferred() {
        let v6: SocketAddr = "[2001:db8::1]:443".parse().unwrap();
        let v6b: SocketAddr = "[2001:db8::2]:443".parse().unwrap();
        let v4: SocketAddr = "192.0.2.1:443".parse().unwrap();
        let (preferred, fallback) = split_by_family(&[v6, v4, v6b]);
        assert_eq!(preferred, vec![v6, v6b]);
        assert_eq!(fallback, vec![v4]);
        let (preferred, fallback) = split_by_family(&[v4, v6]);
        assert_eq!(preferred, vec![v4]);
        assert_eq!(fallback, vec![v6]);
    }
}
