//! A minimal Semtech GWMP (UDP packet forwarder) client.
//!
//! Each virtual gateway runs as a single tokio task that owns its UDP socket, so aborting the
//! task (which happens when the `GatewayHandle` is dropped) stops all of its traffic.
use crate::virtual_device::IntermediateEvent;
use crate::{settings::PacketForwarder, Error, Result};
use log::{debug, info, warn};
use semtech_udp::{pull_data, push_data, tx_ack, Down, MacAddress, Packet, SerializablePacket, Up};
use std::{
    collections::{HashMap, VecDeque},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{net::UdpSocket, sync::mpsc, task::JoinHandle, time};

const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);
const STAT_INTERVAL: Duration = Duration::from_secs(30);
/// Downlinks are handed to devices slightly after their scheduled transmit time so that
/// they land inside the device's (virtual) receive window
const DOWNLINK_DELIVERY_OFFSET: Duration = Duration::from_millis(50);

/// How long uplink timestamps are remembered for routing downlinks
const UPLINK_MEMORY: Duration = Duration::from_secs(20);

/// An uplink "transmitted" by a device
#[derive(Debug)]
pub struct UplinkFrame {
    pub device: String,
    pub tmst: u32,
    pub packet: push_data::Packet,
}

pub type UplinkSender = mpsc::Sender<UplinkFrame>;
pub type DeviceRegistry = Arc<Mutex<HashMap<String, mpsc::Sender<IntermediateEvent>>>>;

/// A downlink as "received over the air" by a device
#[derive(Debug)]
pub struct Downlink {
    pub data: Vec<u8>,
    pub freq: f64,
}

#[derive(Debug, Default)]
pub struct GatewayStats {
    pub last_ack: Option<Instant>,
    pub uplinks: u64,
    pub downlinks: u64,
    pub downlinks_sent: u64,
    pub downlinks_late: u64,
    pub last_error: Option<String>,
}

impl GatewayStats {
    pub fn connected(&self) -> bool {
        self.last_ack
            .is_some_and(|t| t.elapsed() < KEEPALIVE_INTERVAL * 3)
    }
}

pub struct GatewayHandle {
    pub config: PacketForwarder,
    pub uplink_tx: UplinkSender,
    pub devices: DeviceRegistry,
    pub stats: Arc<Mutex<GatewayStats>>,
    /// See `PacketForwarder::uplink_only`; shared with the gateway task and device radios
    pub uplink_only: Arc<AtomicBool>,
    control: mpsc::Sender<Reconnect>,
    task: JoinHandle<()>,
}

/// Point a running gateway at a new server and/or MAC, keeping its devices
struct Reconnect {
    label: String,
    mac: MacAddress,
    socket: UdpSocket,
}

/// A UDP socket "connected" to the server, so it only receives frames from the server
async fn connect(host: &str) -> Result<UdpSocket> {
    let invalid =
        |e: std::io::Error| Error::InvalidSetting(format!("unable to use host {host:?}: {e}"));
    // prefer IPv4: packet forwarder servers usually listen there, and "localhost" often
    // resolves to ::1 first
    let addrs: Vec<_> = tokio::net::lookup_host(host)
        .await
        .map_err(invalid)?
        .collect();
    let addr = addrs
        .iter()
        .find(|a| a.is_ipv4())
        .or_else(|| addrs.first())
        .copied()
        .ok_or_else(|| Error::InvalidSetting(format!("host {host:?} has no addresses")))?;
    // bind a socket of the same family (IPv4 or IPv6) as the server
    let local: std::net::SocketAddr = if addr.is_ipv6() {
        (std::net::Ipv6Addr::UNSPECIFIED, 0).into()
    } else {
        (std::net::Ipv4Addr::UNSPECIFIED, 0).into()
    };
    let socket = UdpSocket::bind(local).await?;
    socket.connect(addr).await.map_err(invalid)?;
    Ok(socket)
}

impl Drop for GatewayHandle {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl GatewayHandle {
    pub async fn spawn(label: String, config: PacketForwarder, instant: Instant) -> Result<Self> {
        let mac = MacAddress::from(config.mac_cloned_into_buf()?);
        let socket = connect(&config.host).await?;
        info!(
            "Gateway {label} ({mac}) connecting to {} from {}",
            config.host,
            socket.local_addr()?
        );

        let (uplink_tx, uplink_rx) = mpsc::channel(100);
        let devices = DeviceRegistry::default();
        let stats = Arc::new(Mutex::new(GatewayStats::default()));
        let uplink_only = Arc::new(AtomicBool::new(config.uplink_only));
        let runtime = Runtime {
            uplink_only: uplink_only.clone(),
            label,
            mac,
            socket,
            instant,
            devices: devices.clone(),
            stats: stats.clone(),
            buf: vec![0; 4096],
            recent_uplinks: VecDeque::new(),
        };
        let (control, control_rx) = mpsc::channel(4);
        let task = tokio::spawn(runtime.run(uplink_rx, control_rx));
        Ok(GatewayHandle {
            config,
            uplink_tx,
            devices,
            stats,
            uplink_only,
            control,
            task,
        })
    }

    /// Change the gateway's name (for logs), server and/or MAC while it keeps running.
    /// Nothing changes if the new host can't be used.
    pub async fn reconfigure(&mut self, label: String, config: PacketForwarder) -> Result {
        let mac = MacAddress::from(config.mac_cloned_into_buf()?);
        let socket = connect(&config.host).await?;
        info!(
            "Gateway {label} ({mac}) now connecting to {} from {}",
            config.host,
            socket.local_addr()?
        );
        self.uplink_only
            .store(config.uplink_only, Ordering::Relaxed);
        self.control
            .send(Reconnect { label, mac, socket })
            .await
            .map_err(|_| Error::InvalidSetting("gateway is not running".into()))?;
        self.config = config;
        Ok(())
    }
}

struct Runtime {
    label: String,
    mac: MacAddress,
    socket: UdpSocket,
    instant: Instant,
    devices: DeviceRegistry,
    stats: Arc<Mutex<GatewayStats>>,
    buf: Vec<u8>,
    /// (received at, tmst, device) of recent uplinks
    recent_uplinks: VecDeque<(Instant, u32, String)>,
    uplink_only: Arc<AtomicBool>,
}

impl Runtime {
    async fn run(
        mut self,
        mut uplink_rx: mpsc::Receiver<UplinkFrame>,
        mut control_rx: mpsc::Receiver<Reconnect>,
    ) {
        let mut keepalive = time::interval(KEEPALIVE_INTERVAL);
        let mut stat = time::interval(STAT_INTERVAL);
        let mut recv_buf = vec![0u8; 4096];
        let mut was_connected = false;
        loop {
            tokio::select! {
                _ = keepalive.tick() => {
                    let connected = self.stats.lock().unwrap().connected();
                    if was_connected && !connected {
                        warn!("Gateway {} lost connection (no PULL_ACK)", self.label);
                    }
                    was_connected = connected;
                    if self.uplink_only.load(Ordering::Relaxed) {
                        // a stat packet gets a PUSH_ACK (so we know the server is there)
                        // without registering us for the server's downlinks
                        let stat = self.stat();
                        self.send(Up::PushData(push_data::Packet::from_stat(self.mac, stat))).await;
                    } else {
                        self.send(Up::PullData(pull_data::Packet::new(rand::random()))).await;
                    }
                }
                _ = stat.tick() => {
                    let stat = self.stat();
                    self.send(Up::PushData(push_data::Packet::from_stat(self.mac, stat))).await;
                }
                Some(UplinkFrame { device, tmst, mut packet }) = uplink_rx.recv() => {
                    while self
                        .recent_uplinks
                        .front()
                        .is_some_and(|(at, _, _)| at.elapsed() > UPLINK_MEMORY)
                    {
                        self.recent_uplinks.pop_front();
                    }
                    self.recent_uplinks.push_back((Instant::now(), tmst, device));
                    packet.random_token = rand::random();
                    self.stats.lock().unwrap().uplinks += 1;
                    self.send(Up::PushData(packet)).await;
                }
                Some(Reconnect { label, mac, socket }) = control_rx.recv() => {
                    self.label = label;
                    self.mac = mac;
                    self.socket = socket;
                    {
                        let mut stats = self.stats.lock().unwrap();
                        stats.last_ack = None;
                        stats.last_error = None;
                    }
                    was_connected = false;
                    // say hello to the (new) server straight away
                    keepalive.reset_immediately();
                    stat.reset_immediately();
                }
                res = self.socket.recv(&mut recv_buf) => match res {
                    Ok(n) => {
                        let frame = recv_buf[..n].to_vec();
                        self.handle_frame(&frame).await;
                    }
                    Err(e) => {
                        // typically ICMP port unreachable: the host isn't listening
                        self.stats.lock().unwrap().last_error = Some(e.to_string());
                        time::sleep(Duration::from_millis(100)).await;
                    }
                }
            }
        }
    }

    async fn send(&mut self, mut up: Up) {
        up.set_gateway_mac(self.mac);
        let packet = Packet::Up(up);
        let n = match packet.serialize(&mut self.buf) {
            Ok(n) => n as usize,
            Err(e) => {
                warn!("Gateway {} unable to serialize packet: {e}", self.label);
                return;
            }
        };
        if let Err(e) = self.socket.send(&self.buf[..n]).await {
            debug!("Gateway {} send error: {e}", self.label);
            self.stats.lock().unwrap().last_error = Some(e.to_string());
        }
    }

    async fn handle_frame(&mut self, frame: &[u8]) {
        let down = match Packet::parse_downlink(frame) {
            Ok(down) => down,
            Err(e) => {
                warn!("Gateway {} unable to parse UDP frame: {e}", self.label);
                return;
            }
        };
        let pull_resp = match down {
            Down::PullAck(_) | Down::PushAck(_) => {
                let mut stats = self.stats.lock().unwrap();
                if !stats.connected() {
                    info!("Gateway {} connected", self.label);
                }
                stats.last_ack = Some(Instant::now());
                stats.last_error = None;
                return;
            }
            Down::PullResp(pull_resp) => pull_resp,
        };
        self.stats.lock().unwrap().downlinks += 1;

        let txpk = &pull_resp.data.txpk;
        let downlink = Arc::new(Downlink {
            data: txpk.data.as_ref().to_vec(),
            freq: txpk.freq,
        });
        // tmst is a free running 32-bit microsecond counter: it wraps every ~71 minutes
        let now = self.instant.elapsed().as_micros() as u32;
        let result = if let Some(tmst) = txpk.time.tmst() {
            match schedule_delay(tmst, now) {
                Ok(delay) => {
                    debug!(
                        "Gateway {} downlink scheduled in {} ms on {} MHz",
                        self.label,
                        delay / 1000,
                        downlink.freq
                    );
                    let target = answered_device(&self.recent_uplinks, tmst);
                    self.deliver(downlink, delay, target);
                    Ok(())
                }
                Err(late) => {
                    self.stats.lock().unwrap().downlinks_late += 1;
                    if late > 1000 {
                        warn!(
                            "{} UDP packet received after tx time by {} ms",
                            self.label,
                            late / 1000
                        );
                    } else {
                        warn!(
                            "{} UDP packet received after tx time by {late} μs",
                            self.label
                        );
                    }
                    Err(tx_ack::Error::TooLate)
                }
            }
        } else if txpk.time.is_immediate() {
            debug!("Gateway {} downlink for immediate transmission", self.label);
            self.deliver(downlink, 0, None);
            Ok(())
        } else {
            // GPS (tmms) scheduling: we have no GPS
            Err(tx_ack::Error::GpsUnlocked)
        };

        let ack = match result {
            Ok(()) => {
                self.stats.lock().unwrap().downlinks_sent += 1;
                pull_resp.into_ack_for_gateway(self.mac)
            }
            Err(e) => pull_resp.into_nack_with_error_for_gateway(e, self.mac),
        };
        self.send(Up::TxAck(ack)).await;
    }

    /// "Transmit" a downlink to the device it answers or, if unknown, to every device attached
    /// to this gateway (each device's LoRaWAN stack discards frames not addressed to it).
    fn deliver(&self, downlink: Arc<Downlink>, delay_us: u32, target: Option<String>) {
        let devices = self.devices.lock().unwrap();
        let senders: Vec<_> = match target.as_ref().and_then(|t| devices.get(t)) {
            Some(sender) => vec![sender.clone()],
            None => devices.values().cloned().collect(),
        };
        drop(devices);
        tokio::spawn(async move {
            time::sleep(Duration::from_micros(delay_us as u64) + DOWNLINK_DELIVERY_OFFSET).await;
            for sender in senders {
                // a device may have been removed in the meantime
                let _ = sender
                    .send(IntermediateEvent::RadioEvent(
                        downlink.clone(),
                        delay_us as u64,
                    ))
                    .await;
            }
        });
    }

    fn stat(&self) -> push_data::Stat {
        let stats = self.stats.lock().unwrap();
        push_data::Stat {
            time: gmt_time_string(SystemTime::now()),
            lati: None,
            long: None,
            alti: None,
            rxnb: stats.uplinks,
            rxok: stats.uplinks,
            rxfw: stats.uplinks,
            ackr: Some(100.0),
            dwnb: stats.downlinks,
            txnb: stats.downlinks_sent,
            temp: None,
        }
    }
}

/// Network servers schedule class A downlinks (join accepts included) exactly a whole number of
/// seconds (the RX1/RX2 delay) after the uplink's tmst. Find the device whose uplink this
/// downlink answers, so that only it receives the downlink: otherwise devices sharing an AppKey
/// could accept each other's join accepts.
fn answered_device(recent: &VecDeque<(Instant, u32, String)>, tmst: u32) -> Option<String> {
    recent
        .iter()
        .rev()
        .find(|(_, uplink_tmst, _)| {
            let delta = tmst.wrapping_sub(*uplink_tmst);
            delta.is_multiple_of(1_000_000) && (1..=16).contains(&(delta / 1_000_000))
        })
        .map(|(_, _, device)| device.clone())
}

/// Given a downlink's scheduled tmst and the current tmst, returns the delay until transmission
/// (Ok) or how late it is (Err), both in microseconds. Wrap-around safe.
pub fn schedule_delay(tmst: u32, now: u32) -> std::result::Result<u32, u32> {
    let delta = tmst.wrapping_sub(now) as i32;
    if delta > 0 {
        Ok(delta as u32)
    } else {
        Err(delta.unsigned_abs())
    }
}

/// Format a time as GWMP expects for `stat.time`, e.g. "2014-01-12 08:59:28 GMT"
pub fn gmt_time_string(time: SystemTime) -> String {
    let secs = time
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64;
    let (days, rem) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    // civil-from-days (Howard Hinnant)
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02} {:02}:{:02}:{:02} GMT",
        rem / 3600,
        (rem % 3600) / 60,
        rem % 60
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schedule_delay_handles_wraparound() {
        assert_eq!(schedule_delay(2_000_000, 1_000_000), Ok(1_000_000));
        assert_eq!(schedule_delay(1_000_000, 2_000_000), Err(1_000_000));
        // counter about to wrap, downlink scheduled just after the wrap
        assert_eq!(schedule_delay(500_000, u32::MAX - 499_999), Ok(1_000_000));
        // counter just wrapped, downlink was scheduled just before the wrap
        assert_eq!(schedule_delay(u32::MAX - 99, 100), Err(200));
        assert_eq!(schedule_delay(5, 5), Err(0));
    }

    #[test]
    fn routes_downlinks_to_the_answered_uplink() {
        let now = Instant::now();
        let recent: VecDeque<_> = [
            (now, 10_000_000u32, "a".to_string()),
            (now, 10_200_000, "b".to_string()),
            (now, u32::MAX - 99, "c".to_string()),
        ]
        .into();
        // RX1 (1 s), RX2 (2 s) and join accept delay (5 s)
        assert_eq!(answered_device(&recent, 11_000_000).as_deref(), Some("a"));
        assert_eq!(answered_device(&recent, 12_200_000).as_deref(), Some("b"));
        assert_eq!(answered_device(&recent, 15_200_000).as_deref(), Some("b"));
        // across the tmst wrap
        assert_eq!(answered_device(&recent, 999_900).as_deref(), Some("c"));
        // no exact match
        assert_eq!(answered_device(&recent, 11_000_001), None);
        assert_eq!(answered_device(&recent, 10_000_000), None);
    }

    #[test]
    fn formats_gmt_time() {
        let t = UNIX_EPOCH + Duration::from_secs(1_389_517_168);
        assert_eq!(gmt_time_string(t), "2014-01-12 08:59:28 GMT");
        let t = UNIX_EPOCH + Duration::from_secs(1_709_208_000); // leap day
        assert_eq!(gmt_time_string(t), "2024-02-29 12:00:00 GMT");
    }
}
