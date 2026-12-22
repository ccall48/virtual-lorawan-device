use super::{class_c, IntermediateEvent};
use crate::gateway::{Downlink, UplinkFrame, UplinkSender};
use crate::settings::FrequencyPlan;
use log::{debug, warn};
use lorawan_device::{radio, Timings};
use semtech_udp::{Bandwidth, CodingRate, DataRate, MacAddress, SpreadingFactor};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::time::{Duration, Instant};
pub use tokio::sync::mpsc;
use tokio::time::sleep;

#[derive(Debug)]
pub enum Response {}

#[derive(Debug)]
pub enum Error {}

/// A gateway that heard an uplink, and how well
#[derive(Debug, Clone, serde::Serialize)]
pub struct HeardBy {
    pub gateway: String,
    pub rssi: i32,
    pub snr: f32,
}

/// Details of the most recent transmission, for status reporting
#[derive(Debug, Clone)]
pub struct TxInfo {
    pub freq_mhz: f64,
    pub datr: String,
    /// DevAddr and FCnt, if the frame was a data uplink
    pub dev_addr: Option<u32>,
    pub fcnt: Option<u16>,
    /// DevNonce as sent, if the frame was a join request
    pub dev_nonce: Option<[u8; 2]>,
    /// Whether the frame acknowledged a Class C downlink
    pub acked: bool,
    pub heard_by: Vec<HeardBy>,
}

/// A gateway that can hear a device
#[derive(Debug)]
pub struct GatewayLink {
    pub name: String,
    pub sender: UplinkSender,
    /// uplink-only gateways report a weaker signal so the network server prefers others
    /// for downlinks
    pub uplink_only: Arc<AtomicBool>,
}

/// Made-up signal quality (RSSI dBm, SNR dB) for a gateway hearing an uplink. Gateways
/// that take downlinks always look better than uplink-only ones.
fn signal(uplink_only: bool) -> (i32, f32) {
    // random value in lo..=hi
    let between = |lo: i32, hi: i32| lo + (rand::random::<u32>() % (hi - lo + 1) as u32) as i32;
    let (rssi, snr_tenths) = if uplink_only {
        (between(-120, -101), between(-120, -21))
    } else {
        (between(-95, -60), between(20, 100))
    };
    (rssi, snr_tenths as f32 / 10.0)
}

/// Indices of the gateways that may hear a frame: all of them, except that join requests
/// skip uplink-only gateways (unless every gateway is uplink-only)
fn join_candidates(gateways: &[GatewayLink], is_join_request: bool) -> Vec<usize> {
    let all = (0..gateways.len()).collect::<Vec<_>>();
    if !is_join_request {
        return all;
    }
    let downlink: Vec<usize> = all
        .iter()
        .copied()
        .filter(|i| !gateways[*i].uplink_only.load(Ordering::Relaxed))
        .collect();
    if downlink.is_empty() {
        all
    } else {
        downlink
    }
}

/// Pick which of `n` gateways hear an uplink: all of them, or a random 1..=max of them
fn pick_gateways(n: usize, max: Option<u8>) -> Vec<usize> {
    let mut indices: Vec<usize> = (0..n).collect();
    let Some(max) = max else {
        return indices;
    };
    let count = 1 + rand::random::<usize>() % (max as usize).min(n).max(1);
    // partial Fisher-Yates shuffle
    for i in 0..count.min(n) {
        let j = i + rand::random::<usize>() % (n - i);
        indices.swap(i, j);
    }
    indices.truncate(count.min(n));
    indices.sort_unstable();
    indices
}

#[derive(Debug)]
pub struct UdpRadio {
    label: String,
    /// Gateways that can hear this device
    gateways: Vec<GatewayLink>,
    pub max_gateways: Option<u8>,
    lorawan_sender: mpsc::Sender<IntermediateEvent>,
    time: Instant,
    freq_plan: FrequencyPlan,
    timeout_id: usize,
    rx_buffer: [u8; 512],
    pos: usize,
    pub last_tx: Option<TxInfo>,
    /// Acknowledgement of a Class C downlink to add to the next uplink
    pub ack: Option<class_c::Ack>,
}

impl UdpRadio {
    pub fn new(
        label: String,
        time: Instant,
        gateways: Vec<GatewayLink>,
        max_gateways: Option<u8>,
        freq_plan: FrequencyPlan,
    ) -> (
        UdpRadio,
        mpsc::Receiver<IntermediateEvent>,
        mpsc::Sender<IntermediateEvent>,
    ) {
        let (lorawan_sender, lorawan_receiver) = mpsc::channel(100);
        (
            UdpRadio {
                label,
                time,
                gateways,
                max_gateways,
                freq_plan,
                timeout_id: 0,
                lorawan_sender: lorawan_sender.clone(),
                rx_buffer: [0; 512],
                pos: 0,
                last_tx: None,
                ack: None,
            },
            lorawan_receiver,
            lorawan_sender,
        )
    }

    /// Fire a timeout at `future_time` (ms since `time`). Only the most recent timer counts.
    pub fn timer(&mut self, future_time: u32) {
        let timeout_id = rand::random::<usize>();
        self.timeout_id = timeout_id;
        // units are in millis here because the lorawan device stack operates in millis
        let elapsed = self.time.elapsed().as_millis() as u32;
        // wrap-safe; if we are already late, fire immediately rather than never
        let delay = (future_time.wrapping_sub(elapsed) as i32).max(0) as u64;
        let sender = self.lorawan_sender.clone();
        tokio::spawn(async move {
            sleep(Duration::from_millis(delay)).await;
            // the device may have been removed in the meantime
            let _ = sender.send(IntermediateEvent::Timeout(timeout_id)).await;
        });
    }

    /// A gateway this device uses was renamed
    pub fn rename_gateway(&mut self, from: &str, to: &str) {
        for gateway in &mut self.gateways {
            if gateway.name == from {
                gateway.name = to.to_string();
            }
        }
    }

    pub fn most_recent_timeout(&mut self, timeout_id: usize) -> bool {
        self.timeout_id == timeout_id
    }
}

use lorawan_device::radio::{Event as LoraEvent, Response as LoraResponse, RxQuality};

impl radio::PhyRxTx for UdpRadio {
    type PhyError = Error;
    type PhyResponse = Response;
    type PhyEvent = Arc<Downlink>;

    fn get_mut_radio(&mut self) -> &mut Self {
        self
    }

    fn get_received_packet(&mut self) -> &mut [u8] {
        &mut self.rx_buffer[0..self.pos]
    }

    fn handle_event(
        &mut self,
        event: LoraEvent<Self>,
    ) -> Result<LoraResponse<Self>, radio::Error<Error>> {
        use semtech_udp::push_data::*;
        match event {
            radio::Event::TxRequest(tx_config, buffer) => {
                let mut buffer = buffer.to_vec();
                let acked = self.ack.take().is_some_and(|ack| ack.apply(&mut buffer));
                let tmst = self.time.elapsed().as_micros() as u32;
                let rf = tx_config.rf;
                let freq_hz = self.freq_plan.remap_uplink_frequency(rf.frequency);
                let datr = get_datr(&rf);
                let datr_str = datr.to_string();
                let freq = freq_hz as f64 / 1_000_000.0;
                debug!("Transmit @ {tmst} on {freq} MHz {datr_str}");

                // Join requests only go to gateways that take downlinks, so the join accept
                // can't be sent through an uplink-only gateway (e.g. another Helium hotspot,
                // whose real radio would transmit it into thin air)
                let is_join_request = buffer.first().is_some_and(|b| b >> 5 == 0b000);
                let candidates = join_candidates(&self.gateways, is_join_request);
                let mut heard_by = Vec::new();
                for i in pick_gateways(candidates.len(), self.max_gateways)
                    .into_iter()
                    .map(|i| candidates[i])
                {
                    // each gateway hears the device at its own signal strength, so the
                    // network server can pick the best one for the downlink
                    let gateway = &self.gateways[i];
                    let (rssi, snr) = signal(gateway.uplink_only.load(Ordering::Relaxed));
                    let rxpk = RxPkV1 {
                        chan: 0,
                        codr: get_codr(&rf),
                        data: buffer.clone(),
                        datr: datr.clone(),
                        freq,
                        lsnr: snr,
                        modu: semtech_udp::Modulation::LORA,
                        rfch: 0,
                        rssi,
                        rssis: None,
                        size: buffer.len() as u64,
                        stat: CRC::OK,
                        tmst,
                        time: None,
                    };
                    // the gateway runtime fills in its own MAC
                    let packet = Packet::from_rxpk(MacAddress::from([0; 8]), RxPk::V1(rxpk));
                    let frame = UplinkFrame {
                        device: self.label.clone(),
                        tmst,
                        packet,
                    };
                    let name = &gateway.name;
                    match gateway.sender.try_send(frame) {
                        Ok(()) => heard_by.push(HeardBy {
                            gateway: name.clone(),
                            rssi,
                            snr,
                        }),
                        // the gateway was removed
                        Err(mpsc::error::TrySendError::Closed(_)) => {
                            debug!("{} gateway {name} is gone", self.label)
                        }
                        Err(e) => warn!("Unable to queue uplink to gateway {name}: {e}"),
                    }
                }
                // forget gateways that have been removed
                self.gateways.retain(|gateway| !gateway.sender.is_closed());

                // MType 010 (unconfirmed) or 100 (confirmed) data up: DevAddr and FCnt
                // are at fixed offsets in the (unencrypted) frame header
                let is_data_up = buffer.len() >= 8 && matches!(buffer[0] >> 5, 0b010 | 0b100);
                self.last_tx = Some(TxInfo {
                    freq_mhz: freq,
                    datr: datr_str,
                    dev_addr: is_data_up
                        .then(|| u32::from_le_bytes([buffer[1], buffer[2], buffer[3], buffer[4]])),
                    fcnt: is_data_up.then(|| u16::from_le_bytes([buffer[6], buffer[7]])),
                    dev_nonce: (is_join_request && buffer.len() == 23)
                        .then(|| [buffer[17], buffer[18]]),
                    acked,
                    heard_by,
                });

                // units are in millis here because
                // the lorawan device stack operates in millis
                Ok(radio::Response::TxDone(
                    self.time.elapsed().as_millis() as u32
                ))
            }
            radio::Event::RxRequest(_config) => Ok(radio::Response::Idle),
            radio::Event::CancelRx => Ok(radio::Response::Idle),
            radio::Event::PhyEvent(downlink) => {
                let len = downlink.data.len().min(self.rx_buffer.len());
                self.rx_buffer[..len].copy_from_slice(&downlink.data[..len]);
                self.pos = len;
                Ok(LoraResponse::RxDone(RxQuality::new(-120, 5)))
            }
        }
    }
}

impl Timings for UdpRadio {
    fn get_rx_window_offset_ms(&self) -> i32 {
        20
    }
    fn get_rx_window_duration_ms(&self) -> u32 {
        100
    }
}

fn get_datr(rf: &radio::RfConfig) -> DataRate {
    DataRate::new(
        match rf.spreading_factor {
            radio::SpreadingFactor::_7 => SpreadingFactor::SF7,
            radio::SpreadingFactor::_8 => SpreadingFactor::SF8,
            radio::SpreadingFactor::_9 => SpreadingFactor::SF9,
            radio::SpreadingFactor::_10 => SpreadingFactor::SF10,
            radio::SpreadingFactor::_11 => SpreadingFactor::SF11,
            radio::SpreadingFactor::_12 => SpreadingFactor::SF12,
        },
        match rf.bandwidth {
            radio::Bandwidth::_125KHz => Bandwidth::BW125,
            radio::Bandwidth::_250KHz => Bandwidth::BW250,
            radio::Bandwidth::_500KHz => Bandwidth::BW500,
        },
    )
}

fn get_codr(rf: &radio::RfConfig) -> CodingRate {
    match rf.coding_rate {
        radio::CodingRate::_4_5 => CodingRate::_4_5,
        radio::CodingRate::_4_6 => CodingRate::_4_6,
        radio::CodingRate::_4_7 => CodingRate::_4_7,
        radio::CodingRate::_4_8 => CodingRate::_4_8,
    }
}

#[cfg(test)]
mod tests {
    use super::pick_gateways;

    #[test]
    fn picks_gateways() {
        assert_eq!(pick_gateways(3, None), vec![0, 1, 2]);
        assert_eq!(pick_gateways(0, None), Vec::<usize>::new());
        assert_eq!(pick_gateways(3, Some(1)).len(), 1);
        let mut sizes = [0; 3];
        for _ in 0..500 {
            let picked = pick_gateways(3, Some(2));
            assert!(picked.windows(2).all(|w| w[0] < w[1]) && picked.iter().all(|i| *i < 3));
            sizes[picked.len()] += 1;
        }
        // 1 or 2 gateways, never 0 or 3, and both happen
        assert!(sizes[0] == 0 && sizes[1] > 0 && sizes[2] > 0);
        // max larger than the number of gateways
        assert!((1..=2).contains(&pick_gateways(2, Some(5)).len()));
    }

    #[test]
    fn join_requests_skip_uplink_only_gateways() {
        use super::{join_candidates, GatewayLink};
        use std::sync::{atomic::AtomicBool, Arc};
        let link = |name: &str, uplink_only: bool| GatewayLink {
            name: name.into(),
            sender: tokio::sync::mpsc::channel(1).0,
            uplink_only: Arc::new(AtomicBool::new(uplink_only)),
        };
        let gws = vec![link("a", true), link("b", false), link("c", true)];
        assert_eq!(join_candidates(&gws, false), vec![0, 1, 2]);
        assert_eq!(join_candidates(&gws, true), vec![1]);
        let only_uplink = vec![link("a", true)];
        assert_eq!(join_candidates(&only_uplink, true), vec![0]);
    }

    #[test]
    fn uplink_only_gateways_sound_worse() {
        for _ in 0..500 {
            let (rssi, snr) = super::signal(false);
            let (weak_rssi, weak_snr) = super::signal(true);
            assert!((-95..=-60).contains(&rssi) && (2.0..=10.0).contains(&snr));
            assert!((-120..=-101).contains(&weak_rssi) && (-12.0..=-2.1).contains(&weak_snr));
        }
    }
}
