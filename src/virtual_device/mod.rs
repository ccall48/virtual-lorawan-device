use crate::gateway::Downlink;
use crate::{metrics, settings, Result};
use log::{debug, info, warn};
use lorawan::default_crypto::DefaultFactory as LorawanCrypto;
use lorawan::parser::{DataHeader, FRMPayload};
use lorawan_device::region::{Configuration, DR};
use lorawan_device::{radio, Device, Event as LorawanEvent, JoinMode, Response as LorawanResponse};
use serde::Serialize;
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::{Instant, SystemTime, UNIX_EPOCH},
};
use tokio::time::{sleep, Duration};
pub(crate) use udp_radio::mpsc;
use udp_radio::UdpRadio;
pub use udp_radio::{GatewayLink, HeardBy};
mod class_c;
mod udp_radio;

const MAX_PENDING_UPLINKS: usize = 16;
const LOG_LINES: usize = 40;
/// The first periodic uplink of a session is sent at a random point within this many seconds
/// (or the uplink interval, if shorter), so devices that join together don't uplink together.
const MAX_UPLINK_STAGGER_SECS: u64 = 60;

#[derive(Debug)]
pub enum IntermediateEvent {
    /// A downlink delivered by the gateway, with the headroom (μs) the server left before the
    /// scheduled transmit time
    RadioEvent(Arc<Downlink>, u64),
    /// Start a new session (join), cancelling any pending join retry
    NewSession,
    /// Retry a join that got no accept; ignored if superseded by a newer join
    RetryJoin(u64),
    Timeout(usize),
    /// Queue an uplink (from the API)
    Uplink(Uplink),
    /// Time for a periodic uplink; ignored if superseded by a newer session
    PeriodicUplink(u64),
    /// Stop joining and sending uplinks
    Pause,
    /// Undo a pause: rejoin if there is no session, otherwise restart periodic uplinks
    Resume,
    /// New settings that don't need a new session (interval, payload, datarate, ...)
    Configure(Box<settings::Device>),
    /// A gateway this device uses was renamed
    GatewayRenamed {
        from: String,
        to: String,
    },
}

#[derive(Debug, Clone)]
pub struct Uplink {
    pub data: Vec<u8>,
    pub fport: u8,
    pub confirmed: bool,
    periodic: bool,
}

impl Uplink {
    pub fn new(data: Vec<u8>, fport: u8, confirmed: bool) -> Self {
        Uplink {
            data,
            fport,
            confirmed,
            periodic: false,
        }
    }
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[derive(Debug, Clone, Serialize)]
pub struct UplinkStatus {
    pub at: u64,
    pub fcnt: Option<u16>,
    pub fport: u8,
    pub payload: String,
    pub confirmed: bool,
    pub freq_mhz: Option<f64>,
    pub datr: Option<String>,
    pub heard_by: Vec<HeardBy>,
}

#[derive(Debug, Clone, Serialize)]
pub struct DownlinkStatus {
    pub at: u64,
    pub fcnt: u32,
    pub fport: Option<u8>,
    pub payload: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct LogLine {
    pub at: u64,
    pub msg: String,
}

/// Device status shared with the web UI
#[derive(Debug, Clone, Serialize)]
pub struct DeviceStatus {
    pub state: &'static str,
    pub dev_addr: Option<String>,
    pub fcnt_up: Option<u32>,
    pub joins: u64,
    pub join_failures: u64,
    pub uplinks: u64,
    pub downlinks: u64,
    pub no_acks: u64,
    pub pending_uplinks: usize,
    pub last_uplink: Option<UplinkStatus>,
    pub last_downlink: Option<DownlinkStatus>,
    pub log: VecDeque<LogLine>,
}

impl Default for DeviceStatus {
    fn default() -> Self {
        DeviceStatus {
            state: "starting",
            dev_addr: None,
            fcnt_up: None,
            joins: 0,
            join_failures: 0,
            uplinks: 0,
            downlinks: 0,
            no_acks: 0,
            pending_uplinks: 0,
            last_uplink: None,
            last_downlink: None,
            log: VecDeque::new(),
        }
    }
}

pub type SharedStatus = Arc<Mutex<DeviceStatus>>;

pub struct VirtualDevice {
    label: String,
    device: Device<UdpRadio, LorawanCrypto, rand::rngs::OsRng, 512>,
    receiver: mpsc::Receiver<IntermediateEvent>,
    sender: mpsc::Sender<IntermediateEvent>,
    metrics_sender: metrics::Sender,
    config: settings::Device,
    status: SharedStatus,
    pending: VecDeque<Uplink>,
    join_generation: u64,
    periodic_generation: u64,
    /// headroom of the downlink currently being processed, for metrics
    time_remaining: Option<i64>,
    paused: bool,
    /// periodic uplinks generated so far, for `confirmed_every`
    periodic_count: u64,
    /// The current session, for downlinks the Class A stack does not take
    session: Option<class_c::Session>,
}

fn datarate(dr: u8) -> DR {
    match dr {
        0 => DR::_0,
        1 => DR::_1,
        2 => DR::_2,
        3 => DR::_3,
        4 => DR::_4,
        5 => DR::_5,
        6 => DR::_6,
        7 => DR::_7,
        8 => DR::_8,
        9 => DR::_9,
        10 => DR::_10,
        11 => DR::_11,
        12 => DR::_12,
        13 => DR::_13,
        14 => DR::_14,
        _ => DR::_15,
    }
}

/// Update a device's references to a renamed gateway
pub fn rename_gateway(config: &mut settings::Device, from: &str, to: &str) -> bool {
    let mut changed = false;
    for name in config
        .packet_forwarder
        .iter_mut()
        .chain(config.extra_gateways.iter_mut())
    {
        if name == from {
            *name = to.to_string();
            changed = true;
        }
    }
    changed
}

fn heard_by_summary(heard_by: &[HeardBy]) -> String {
    if heard_by.is_empty() {
        return "no gateway".into();
    }
    heard_by
        .iter()
        .map(|h| format!("{} {} dBm", h.gateway, h.rssi))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Generate a payload according to a payload mode
pub fn generate_payload(mode: &settings::PayloadMode) -> Vec<u8> {
    match mode {
        settings::PayloadMode::Random(n) => (0..*n).map(|_| rand::random()).collect(),
        settings::PayloadMode::Fixed(bytes) => bytes.clone(),
        settings::PayloadMode::CayenneLpp => {
            // channel 1: temperature (0.1 °C, signed), channel 2: humidity (0.5 %),
            // channel 3: analog input / battery voltage (0.01 V, signed)
            let temperature = (180 + rand::random::<u16>() % 100) as i16; // 18.0 - 27.9 °C
            let humidity = 80 + rand::random::<u8>() % 60; // 40 - 69.5 %
            let voltage = (330 + rand::random::<u16>() % 90) as i16; // 3.30 - 4.19 V
            let mut payload = vec![0x01, 0x67];
            payload.extend_from_slice(&temperature.to_be_bytes());
            payload.extend_from_slice(&[0x02, 0x68, humidity, 0x03, 0x02]);
            payload.extend_from_slice(&voltage.to_be_bytes());
            payload
        }
    }
}

impl VirtualDevice {
    pub fn new(
        label: String,
        time: Instant,
        gateways: Vec<GatewayLink>,
        config: settings::Device,
        metrics_sender: metrics::Sender,
        status: SharedStatus,
    ) -> Result<(mpsc::Sender<IntermediateEvent>, SharedStatus, VirtualDevice)> {
        config.validate()?;
        let (radio, receiver, sender) = UdpRadio::new(
            label.clone(),
            time,
            gateways,
            config.max_gateways,
            config.freq_plan,
        );
        let credentials = &config.credentials;
        let mut device: Device<UdpRadio, LorawanCrypto, rand::rngs::OsRng, 512> = Device::new(
            Configuration::new(config.freq_plan.region),
            JoinMode::OTAA {
                deveui: credentials.deveui_cloned_into_buf()?,
                appeui: credentials.appeui_cloned_into_buf()?,
                appkey: credentials.appkey_cloned_into_buf()?,
            },
            radio,
            rand::rngs::OsRng,
        );
        if let Some(dr) = config.datarate {
            device.set_datarate(datarate(dr));
        }
        let paused = config.paused;

        Ok((
            sender.clone(),
            status.clone(),
            VirtualDevice {
                label,
                device,
                receiver,
                sender,
                metrics_sender,
                config,
                status,
                pending: VecDeque::new(),
                join_generation: 0,
                periodic_generation: 0,
                time_remaining: None,
                paused,
                periodic_count: 0,
                session: None,
            },
        ))
    }

    fn log(&self, msg: String) {
        let mut status = self.status.lock().unwrap();
        if status.log.len() >= LOG_LINES {
            status.log.pop_front();
        }
        status.log.push_back(LogLine {
            at: unix_now(),
            msg,
        });
    }

    fn schedule(&self, delay: Duration, event: IntermediateEvent) {
        let sender = self.sender.clone();
        tokio::spawn(async move {
            sleep(delay).await;
            // the device may have been removed in the meantime
            let _ = sender.send(event).await;
        });
    }

    fn periodic_uplink(&mut self) -> Uplink {
        self.periodic_count += 1;
        let fport = self
            .config
            .fport
            .unwrap_or_else(|| 1 + rand::random::<u8>() % 223);
        let confirmed = self.config.confirmed
            || self
                .config
                .confirmed_every
                .is_some_and(|n| n > 0 && self.periodic_count.is_multiple_of(n as u64));
        Uplink {
            data: generate_payload(&self.config.payload),
            fport,
            confirmed,
            periodic: true,
        }
    }

    /// Apply settings that don't need a new session
    fn configure(&mut self, config: settings::Device) {
        if config.datarate != self.config.datarate {
            self.device
                .set_datarate(datarate(config.datarate.unwrap_or_default()));
        }
        self.device.get_radio().max_gateways = config.max_gateways;
        let restart_periodic = config.secs_between_transmits != self.config.secs_between_transmits;
        self.config = config;
        self.log("settings updated".into());
        if restart_periodic && !self.paused && self.device.get_fcnt_up().is_some() {
            self.start_periodic_uplinks();
        }
    }

    fn queue(&mut self, uplink: Uplink) {
        if self.pending.len() >= MAX_PENDING_UPLINKS {
            warn!("{:8} uplink queue full, dropping uplink", self.label);
            self.log("uplink queue full, dropping uplink".into());
            return;
        }
        self.pending.push_back(uplink);
    }

    pub async fn run(mut self) -> Result<()> {
        // stagger the starts so that devices loaded together don't all join at once
        let random = rand::random::<u64>() % 3000;
        sleep(Duration::from_millis(random)).await;

        if self.paused {
            self.log("paused".into());
            self.update_status();
        } else {
            // Kickstart activity by trying to join
            self.handle_event(IntermediateEvent::NewSession).await?;
        }

        while let Some(event) = self.receiver.recv().await {
            self.handle_event(event).await?;
        }
        Ok(())
    }

    async fn handle_event(&mut self, event: IntermediateEvent) -> Result<()> {
        self.time_remaining = None;
        let response = match event {
            IntermediateEvent::Pause => {
                self.pause();
                None
            }
            IntermediateEvent::Resume => self.resume(),
            IntermediateEvent::Configure(config) => {
                self.configure(*config);
                None
            }
            IntermediateEvent::GatewayRenamed { from, to } => {
                self.device.get_radio().rename_gateway(&from, &to);
                rename_gateway(&mut self.config, &from, &to);
                None
            }
            IntermediateEvent::NewSession if self.paused => None,
            IntermediateEvent::Uplink(_) if self.paused => {
                self.log("device is paused, dropping uplink".into());
                None
            }
            IntermediateEvent::NewSession => Some(self.start_join()),
            IntermediateEvent::RetryJoin(generation) => {
                (generation == self.join_generation).then(|| self.send_join_request())
            }
            IntermediateEvent::Timeout(id) => self
                .device
                .get_radio()
                .most_recent_timeout(id)
                .then(|| self.device.handle_event(LorawanEvent::TimeoutFired)),
            IntermediateEvent::Uplink(uplink) => {
                self.queue(uplink);
                None
            }
            IntermediateEvent::PeriodicUplink(generation) => {
                if generation == self.periodic_generation {
                    if !self.pending.iter().any(|u| u.periodic) {
                        let uplink = self.periodic_uplink();
                        self.queue(uplink);
                    }
                    self.schedule(
                        Duration::from_secs(self.config.secs_between_transmits),
                        IntermediateEvent::PeriodicUplink(generation),
                    );
                }
                None
            }
            // at this level, the RadioEvent is being delivered in the appropriate window
            IntermediateEvent::RadioEvent(frame, time_remaining) => {
                self.time_remaining = Some(time_remaining as i64);
                let response =
                    self.device
                        .handle_event(LorawanEvent::RadioEvent(radio::Event::PhyEvent(
                            frame.clone(),
                        )));
                match &response {
                    Ok(LorawanResponse::JoinSuccess) => self.start_session(&frame),
                    // outside the Class A receive windows
                    Err(_) => self.receive_class_c(&frame),
                    _ => (),
                }
                Some(response)
            }
        };
        if let Some(response) = response {
            self.handle_response(response).await?;
        }
        self.send_pending().await?;
        self.update_status();
        Ok(())
    }

    /// Keep our own copy of the session the stack has just joined
    fn start_session(&mut self, accept: &Downlink) {
        let dev_nonce = self
            .device
            .get_radio()
            .last_tx
            .as_ref()
            .and_then(|tx| tx.dev_nonce);
        let app_key = self.config.credentials.appkey_cloned_into_buf().ok();
        self.session = dev_nonce
            .zip(app_key)
            .and_then(|(nonce, key)| class_c::Session::from_join_accept(&accept.data, nonce, key));
        if self.session.is_none() {
            warn!("{:8} no session for Class C downlinks", self.label);
        }
    }

    /// Class C devices listen on the RX2 frequency whenever they are not otherwise busy
    fn receive_class_c(&mut self, frame: &Downlink) {
        let joined = self.device.get_fcnt_up().is_some();
        if !self.config.class_c || !joined || !self.config.freq_plan.is_rx2(frame.freq) {
            return;
        }
        // frames for other devices are ignored silently
        let Some(received) = self.session.as_mut().and_then(|s| s.receive(&frame.data)) else {
            return;
        };
        info!(
            "{:8} Class C downlink received with fcnt = {}{}",
            self.label,
            received.fcnt,
            if received.confirmed {
                ", will acknowledge on the next uplink"
            } else {
                ""
            }
        );
        self.record_downlink(
            if received.confirmed {
                "Class C confirmed downlink"
            } else {
                "Class C downlink"
            },
            received.fcnt,
            received.fport,
            received.payload.map(hex::encode_upper),
        );
    }

    /// Show a downlink in the log and status
    fn record_downlink(&self, kind: &str, fcnt: u32, fport: Option<u8>, payload: Option<String>) {
        self.log(format!(
            "{kind} fcnt {fcnt}{}",
            match (&fport, &payload) {
                (Some(port), Some(p)) => format!(" fport {port}: {p}"),
                _ => " (ack/mac only)".to_string(),
            }
        ));
        let mut status = self.status.lock().unwrap();
        status.downlinks += 1;
        status.last_downlink = Some(DownlinkStatus {
            at: unix_now(),
            fcnt,
            fport,
            payload,
        });
    }

    fn pause(&mut self) {
        if self.paused {
            return;
        }
        self.paused = true;
        // invalidate pending join retries and periodic uplink timers
        self.join_generation += 1;
        self.periodic_generation += 1;
        self.pending.clear();
        info!("{:8} paused", self.label);
        self.log("paused".into());
    }

    fn resume(
        &mut self,
    ) -> Option<std::result::Result<LorawanResponse, lorawan_device::Error<udp_radio::Error>>> {
        if !self.paused {
            return None;
        }
        self.paused = false;
        info!("{:8} resumed", self.label);
        self.log("resumed".into());
        if self.device.get_fcnt_up().is_some() {
            self.status.lock().unwrap().state = "joined";
            self.start_periodic_uplinks();
            None
        } else {
            Some(self.start_join())
        }
    }

    /// Start periodic uplinks, the first at a random offset so devices stay staggered
    fn start_periodic_uplinks(&mut self) {
        self.periodic_generation += 1;
        let interval = self.config.secs_between_transmits;
        if interval == 0 {
            return;
        }
        let window_ms = interval.min(MAX_UPLINK_STAGGER_SECS) * 1000;
        let delay = Duration::from_millis(rand::random::<u64>() % window_ms);
        self.log(format!(
            "first uplink in {:.1} s, then every {interval} s",
            delay.as_secs_f32()
        ));
        self.schedule(
            delay,
            IntermediateEvent::PeriodicUplink(self.periodic_generation),
        );
    }

    fn start_join(
        &mut self,
    ) -> std::result::Result<LorawanResponse, lorawan_device::Error<udp_radio::Error>> {
        self.join_generation += 1;
        self.periodic_generation += 1;
        self.status.lock().unwrap().state = "joining";
        self.send_join_request()
    }

    /// Send a join request and log where it went (the stack answers with a timeout
    /// request for the receive window, not `JoinRequestSending`)
    fn send_join_request(
        &mut self,
    ) -> std::result::Result<LorawanResponse, lorawan_device::Error<udp_radio::Error>> {
        let response = self.device.handle_event(LorawanEvent::NewSessionRequest);
        if let Some(tx) = &self.device.get_radio().last_tx {
            let msg = format!(
                "join request on {} MHz {} (heard by {})",
                tx.freq_mhz,
                tx.datr,
                heard_by_summary(&tx.heard_by)
            );
            info!("{:8} {msg}", self.label);
            self.log(msg);
        }
        response
    }

    /// Send the next queued uplink if the stack is idle
    async fn send_pending(&mut self) -> Result<()> {
        if self.paused || !self.device.ready_to_send_data() || self.pending.is_empty() {
            return Ok(());
        }
        if let Some(fcnt_up) = self.device.get_fcnt_up() {
            if fcnt_up > self.config.rejoin_frames {
                info!("{:8} rejoining after {fcnt_up} frames", self.label);
                self.log(format!("rejoining after {fcnt_up} frames"));
                let response = self.start_join();
                return self.handle_response(response).await;
            }
        }
        let uplink = self.pending.pop_front().expect("pending is not empty");
        info!(
            "{:8} sending {} bytes on fport {} ({})",
            self.label,
            uplink.data.len(),
            uplink.fport,
            if uplink.confirmed {
                "confirmed"
            } else {
                "unconfirmed"
            }
        );
        let fcnt_up = self.device.get_fcnt_up().unwrap_or_default();
        self.device.get_radio().ack = self.session.as_ref().and_then(|s| s.ack(fcnt_up));
        let response = self
            .device
            .send(&uplink.data, uplink.fport, uplink.confirmed);
        let tx = self.device.get_radio().last_tx.clone();
        let acked = tx.as_ref().is_some_and(|tx| tx.acked);
        if let Some(session) = self.session.as_mut().filter(|_| acked) {
            session.ack_due = false;
        }
        {
            let mut status = self.status.lock().unwrap();
            status.uplinks += 1;
            status.last_uplink = Some(UplinkStatus {
                at: unix_now(),
                fcnt: tx.as_ref().and_then(|tx| tx.fcnt),
                fport: uplink.fport,
                payload: hex::encode_upper(&uplink.data),
                confirmed: uplink.confirmed,
                freq_mhz: tx.as_ref().map(|tx| tx.freq_mhz),
                datr: tx.as_ref().map(|tx| tx.datr.clone()),
                heard_by: tx
                    .as_ref()
                    .map(|tx| tx.heard_by.clone())
                    .unwrap_or_default(),
            });
        }
        if let Some(tx) = &tx {
            self.log(format!(
                "uplink fcnt {} fport {} {}{} on {} MHz {}: {} (heard by {})",
                tx.fcnt.unwrap_or_default(),
                uplink.fport,
                if uplink.confirmed {
                    "confirmed"
                } else {
                    "unconfirmed"
                },
                if acked { " with ACK" } else { "" },
                tx.freq_mhz,
                tx.datr,
                hex::encode_upper(&uplink.data),
                heard_by_summary(&tx.heard_by)
            ));
        }
        self.handle_response(response).await
    }

    async fn handle_response(
        &mut self,
        response: std::result::Result<LorawanResponse, lorawan_device::Error<udp_radio::Error>>,
    ) -> Result<()> {
        let response = match response {
            Ok(response) => response,
            // silent errors since we receive radio frames for other devices
            Err(_err) => return Ok(()),
        };
        match response {
            LorawanResponse::TimeoutRequest(ms) => {
                self.device.get_radio().timer(ms);
                debug!("{:8} TimeoutRequest: {:?}", self.label, ms)
            }
            LorawanResponse::JoinSuccess => {
                if let Some(time_remaining) = self.time_remaining.take() {
                    self.metrics_sender
                        .send(metrics::Message::JoinSuccess(time_remaining))
                        .await?;
                    info!(
                        "{:8} join success, time remaining: {:4} ms",
                        self.label,
                        time_remaining / 1000,
                    );
                }
                self.status.lock().unwrap().joins += 1;
                self.log("join success".into());
                // a join that was in flight when the device was paused still completes, but
                // periodic uplinks only start once it is resumed
                if !self.paused {
                    self.start_periodic_uplinks();
                }
            }
            LorawanResponse::ReadyToSend => {
                debug!("{:8} ready to send", self.label)
            }
            LorawanResponse::DownlinkReceived(fcnt_down) => {
                if let Some(session) = &mut self.session {
                    session.heard(fcnt_down);
                }
                if let Some(time_remaining) = self.time_remaining.take() {
                    self.metrics_sender
                        .send(metrics::Message::DataSuccess(time_remaining))
                        .await?;
                    info!(
                        "{:8} downlink received with fcnt = {}, time remaining: {:4} ms",
                        self.label,
                        fcnt_down,
                        time_remaining / 1000
                    )
                }
                let (fport, payload) = match self.device.take_data_downlink() {
                    Some(downlink) => {
                        let payload = match downlink.frm_payload() {
                            Ok(FRMPayload::Data(data)) if !data.is_empty() => {
                                Some(hex::encode_upper(data))
                            }
                            _ => None,
                        };
                        (downlink.f_port(), payload)
                    }
                    None => (None, None),
                };
                self.record_downlink("downlink", fcnt_down, fport, payload);
            }
            LorawanResponse::NoAck => {
                self.metrics_sender.send(metrics::Message::DataFail).await?;
                self.status.lock().unwrap().no_acks += 1;
                self.log("no ACK received for confirmed uplink".into());
                warn!(
                    "{:8} RxWindow expired, expected ACK to confirmed uplink not received",
                    self.label
                )
            }
            LorawanResponse::NoJoinAccept => {
                self.metrics_sender.send(metrics::Message::JoinFail).await?;
                self.status.lock().unwrap().join_failures += 1;
                if self.paused {
                    self.log("no join accept (paused, not retrying)".into());
                    return Ok(());
                }
                // up to 20% jitter so devices that failed together don't retry in lockstep
                let base_ms = self.config.secs_between_join_transmits * 1000;
                let jitter_ms = rand::random::<u64>() % (base_ms / 5 + 1);
                let duration = Duration::from_millis(base_ms + jitter_ms);
                self.schedule(duration, IntermediateEvent::RetryJoin(self.join_generation));
                self.log(format!(
                    "no join accept, retrying in {:.1} s",
                    duration.as_secs_f32()
                ));
                warn!(
                    "{:8} No Join Accept Received, sending again in: {} ms",
                    self.label,
                    duration.as_millis()
                )
            }
            LorawanResponse::SessionExpired => {
                debug!("{:8} SessionExpired. Creating new Session", self.label);
                self.log("session expired, rejoining".into());
                self.schedule(Duration::ZERO, IntermediateEvent::NewSession);
            }
            LorawanResponse::NoUpdate => {
                debug!("{:8} NoUpdate", self.label)
            }
            LorawanResponse::UplinkSending(fcnt_up) => {
                debug!("{:8} Uplink with FCnt {}", self.label, fcnt_up)
            }
            LorawanResponse::JoinRequestSending => {
                debug!("{:8} Join Request Sending", self.label)
            }
        }
        Ok(())
    }

    fn update_status(&mut self) {
        let fcnt_up = self.device.get_fcnt_up();
        let dev_addr = self
            .device
            .get_radio()
            .last_tx
            .as_ref()
            .and_then(|tx| tx.dev_addr);
        let mut status = self.status.lock().unwrap();
        status.fcnt_up = fcnt_up;
        status.pending_uplinks = self.pending.len();
        if self.paused {
            status.state = "paused";
        } else if fcnt_up.is_some() {
            status.state = "joined";
        }
        if fcnt_up.is_some() {
            if let Some(dev_addr) = dev_addr {
                status.dev_addr = Some(format!("{dev_addr:08X}"));
            }
        } else {
            status.dev_addr = None;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lpp_payload_is_well_formed() {
        let payload = generate_payload(&settings::PayloadMode::CayenneLpp);
        assert_eq!(payload.len(), 11);
        assert_eq!(&payload[0..2], &[0x01, 0x67]);
        let temp = i16::from_be_bytes([payload[2], payload[3]]);
        assert!((180..280).contains(&temp));
        assert_eq!(&payload[4..6], &[0x02, 0x68]);
        assert_eq!(&payload[7..9], &[0x03, 0x02]);
    }

    #[test]
    fn random_and_fixed_payloads() {
        assert_eq!(generate_payload(&settings::PayloadMode::Random(7)).len(), 7);
        assert_eq!(
            generate_payload(&settings::PayloadMode::Fixed(vec![1, 2, 3])),
            vec![1, 2, 3]
        );
    }
}
