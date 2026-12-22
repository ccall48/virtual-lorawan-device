use super::{Error, Result};
use config::{Config, File};
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, fmt, path::Path, str::FromStr};

#[derive(Deserialize, Debug)]
pub struct Settings {
    pub default_server: String,
    #[serde(default)]
    pub device: HashMap<String, Device>,
    #[serde(default)]
    pub packet_forwarder: HashMap<String, PacketForwarder>,
    pub metrics_server: String,
    pub metrics_port: u16,
    #[serde(default = "default_webui_enabled")]
    pub webui_enabled: bool,
    #[serde(default = "default_webui_server")]
    pub webui_server: String,
    #[serde(default = "default_webui_port")]
    pub webui_port: u16,
}

fn default_webui_enabled() -> bool {
    true
}
fn default_webui_server() -> String {
    "127.0.0.1".to_string()
}
fn default_webui_port() -> u16 {
    8180
}

impl Settings {
    /// Load Settings from a given path. Settings are loaded from a default.toml
    /// file in the given path, followed by merging in an optional settings.toml
    /// in the same folder.
    pub fn new(path: &Path) -> Result<Settings> {
        let mut c = Config::new();
        let default_file = path.join("default.toml");
        // Load default config and merge in overrides
        c.merge(File::with_name(default_file.to_str().expect("file name")))?;
        let settings_file = path.join("settings.toml");
        if settings_file.exists() {
            c.merge(File::with_name(settings_file.to_str().expect("file name")))?;
        }
        c.try_into().map_err(|e| e.into())
    }

    pub fn get_servers(&self) -> Vec<&String> {
        let mut servers = vec![&self.default_server];
        for device in self.device.values() {
            if let Some(server) = &device.server {
                if !servers.contains(&server) {
                    servers.push(server);
                }
            }
        }
        servers
    }
}

#[derive(Clone, Deserialize, Serialize, Debug)]
pub struct Device {
    #[serde(default = "default_rejoin_frames")]
    pub rejoin_frames: u32,
    /// Seconds between periodic uplinks. 0 disables periodic uplinks.
    #[serde(default = "default_secs_between_transmits")]
    pub secs_between_transmits: u64,
    #[serde(default = "default_secs_between_join_transmits")]
    pub secs_between_join_transmits: u64,
    /// Frequency plan, e.g. "US915", "US915_2", "AU915_1", "EU868".
    /// `region` is accepted as an alias for backwards compatibility.
    #[serde(default, alias = "region")]
    pub freq_plan: FrequencyPlan,
    /// Uplink datarate index (defaults to DR0 of the region)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub datarate: Option<u8>,
    /// Payload for periodic uplinks: "random", "random:N", "lpp" or a hex string
    #[serde(default)]
    pub payload: PayloadMode,
    /// FPort for periodic uplinks. Random (1..=223) if not set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fport: Option<u8>,
    /// Whether periodic uplinks are confirmed
    #[serde(default = "default_confirmed")]
    pub confirmed: bool,
    /// Make every Nth periodic uplink confirmed (like devices that check their link now and
    /// then). Has no effect when `confirmed` is true.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confirmed_every: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub packet_forwarder: Option<String>,
    /// More gateways that also hear this device's uplinks
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_gateways: Vec<String>,
    /// If set, each uplink is heard by a random 1..=N of the device's gateways;
    /// otherwise by all of them
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_gateways: Option<u8>,
    /// Class C: also receive downlinks between uplinks, on the RX2 frequency
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub class_c: bool,
    /// Start paused: no joins or uplinks until resumed from the web UI
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub paused: bool,
    // keep tables last so that TOML serialization succeeds
    pub credentials: Credentials,
}

fn default_secs_between_transmits() -> u64 {
    5
}
fn default_secs_between_join_transmits() -> u64 {
    5
}
fn default_rejoin_frames() -> u32 {
    0xFFFF
}
fn default_confirmed() -> bool {
    true
}

impl Device {
    pub fn validate(&self) -> Result {
        self.credentials.validate()?;
        if let Some(dr) = self.datarate {
            let max = self.freq_plan.max_uplink_datarate();
            if dr > max {
                return Err(Error::InvalidSetting(format!(
                    "datarate DR{dr} is not supported for {} uplinks (max DR{max})",
                    self.freq_plan
                )));
            }
        }
        if self.fport == Some(0) || self.fport.is_some_and(|p| p > 223) {
            return Err(Error::InvalidSetting(
                "fport must be in the range 1..=223".to_string(),
            ));
        }
        if self.confirmed_every == Some(0) {
            return Err(Error::InvalidSetting(
                "confirmed_every must be at least 1".to_string(),
            ));
        }
        if self.max_gateways == Some(0) {
            return Err(Error::InvalidSetting(
                "max_gateways must be at least 1".to_string(),
            ));
        }
        let mut seen = std::collections::HashSet::new();
        for gw in self.packet_forwarder.iter().chain(&self.extra_gateways) {
            if !seen.insert(gw) {
                return Err(Error::InvalidSetting(format!(
                    "gateway {gw} is listed more than once"
                )));
            }
        }
        Ok(())
    }
}

/// A frequency plan: a LoRaWAN region plus, for the fixed channel plans
/// (US915/AU915), an optional sub-band of 8 channels.
///
/// Sub-bands are numbered from 0, like ChirpStack: `AU915_0` is channels 0-7 (sub-band 1),
/// `AU915_1` is channels 8-15 (sub-band 2) and so on. `AU915_SB1`..`AU915_SB8` (numbered
/// from 1) are also accepted.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct FrequencyPlan {
    pub region: lorawan_device::Region,
    /// Sub-band index, 0..=7
    pub subband: Option<u8>,
}

impl Default for FrequencyPlan {
    fn default() -> Self {
        FrequencyPlan {
            region: lorawan_device::Region::US915,
            subband: None,
        }
    }
}

/// Frequency plans offered to users (for the web UI)
pub fn frequency_plan_names() -> Vec<String> {
    let mut plans = Vec::new();
    for region in ["US915", "AU915"] {
        plans.push(region.to_string());
        for sb in 0..8 {
            plans.push(format!("{region}_{sb}"));
        }
    }
    for p in [
        "EU868", "EU433", "IN865", "AS923_1", "AS923_2", "AS923_3", "AS923_4",
    ] {
        plans.push(p.to_string());
    }
    plans
}

impl FrequencyPlan {
    pub fn is_fixed_channel_plan(&self) -> bool {
        matches!(
            self.region,
            lorawan_device::Region::US915 | lorawan_device::Region::AU915
        )
    }

    /// Whether this is the region's default RX2 frequency, where Class C devices listen
    pub fn is_rx2(&self, freq_mhz: f64) -> bool {
        let rx2 = match self.region {
            lorawan_device::Region::US915 | lorawan_device::Region::AU915 => 923.3,
            lorawan_device::Region::EU868 => 869.525,
            lorawan_device::Region::EU433 => 434.665,
            lorawan_device::Region::IN865 => 866.55,
            lorawan_device::Region::AS923_1 => 923.2,
            lorawan_device::Region::AS923_2 => 921.4,
            lorawan_device::Region::AS923_3 => 916.6,
            lorawan_device::Region::AS923_4 => 917.3,
        };
        (freq_mhz - rx2).abs() < 0.001
    }

    /// Highest uplink datarate the device stack can transmit at in this region
    pub fn max_uplink_datarate(&self) -> u8 {
        match self.region {
            lorawan_device::Region::US915 => 4,
            lorawan_device::Region::AU915 => 6,
            _ => 5,
        }
    }

    /// Restrict an uplink frequency chosen by the LoRaWAN stack (which hops over all 64+8
    /// channels of a fixed channel plan) to the configured sub-band. The channel index
    /// within the block of 8 is preserved so RX1 downlink channel mapping is unchanged.
    pub fn remap_uplink_frequency(&self, freq_hz: u32) -> u32 {
        let subband = match (self.is_fixed_channel_plan(), self.subband) {
            (true, Some(sb)) => sb as u32,
            _ => return freq_hz,
        };
        let (base_125, base_500) = match self.region {
            lorawan_device::Region::US915 => (902_300_000, 903_000_000),
            _ => (915_200_000, 915_900_000),
        };
        let top_125 = base_125 + 63 * 200_000;
        if (base_125..=top_125).contains(&freq_hz) && (freq_hz - base_125).is_multiple_of(200_000) {
            let channel = (freq_hz - base_125) / 200_000;
            base_125 + (subband * 8 + channel % 8) * 200_000
        } else if (base_500..=base_500 + 7 * 1_600_000).contains(&freq_hz)
            && (freq_hz - base_500).is_multiple_of(1_600_000)
        {
            base_500 + subband * 1_600_000
        } else {
            freq_hz
        }
    }
}

impl fmt::Display for FrequencyPlan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let region = match self.region {
            lorawan_device::Region::AS923_1 => "AS923_1",
            lorawan_device::Region::AS923_2 => "AS923_2",
            lorawan_device::Region::AS923_3 => "AS923_3",
            lorawan_device::Region::AS923_4 => "AS923_4",
            lorawan_device::Region::AU915 => "AU915",
            lorawan_device::Region::EU868 => "EU868",
            lorawan_device::Region::EU433 => "EU433",
            lorawan_device::Region::IN865 => "IN865",
            lorawan_device::Region::US915 => "US915",
        };
        match self.subband {
            Some(sb) => write!(f, "{region}_{sb}"),
            None => write!(f, "{region}"),
        }
    }
}

impl FromStr for FrequencyPlan {
    type Err = Error;
    fn from_str(input: &str) -> std::result::Result<FrequencyPlan, Self::Err> {
        use lorawan_device::Region;
        let normalized = input.trim().to_uppercase().replace('-', "_");
        let (region, subband) = match normalized.as_str() {
            "AS923" | "AS923_1" => (Region::AS923_1, None),
            "AS923_2" => (Region::AS923_2, None),
            "AS923_3" => (Region::AS923_3, None),
            "AS923_4" => (Region::AS923_4, None),
            "EU868" => (Region::EU868, None),
            "EU433" => (Region::EU433, None),
            "IN865" => (Region::IN865, None),
            "US915" => (Region::US915, None),
            "AU915" => (Region::AU915, None),
            other => {
                let parsed = other.split_once('_').and_then(|(region, sb)| {
                    let region = match region {
                        "US915" => Region::US915,
                        "AU915" => Region::AU915,
                        _ => return None,
                    };
                    // "SB1".."SB8" count from 1, a bare number counts from 0
                    let index = match sb.strip_prefix("SB") {
                        Some(n) => n.parse::<u8>().ok().filter(|n| (1..=8).contains(n))? - 1,
                        None => sb.parse::<u8>().ok().filter(|n| *n < 8)?,
                    };
                    Some((region, Some(index)))
                });
                parsed.ok_or_else(|| Error::InvalidRegionString(input.to_string()))?
            }
        };
        Ok(FrequencyPlan { region, subband })
    }
}

impl TryFrom<String> for FrequencyPlan {
    type Error = Error;
    fn try_from(value: String) -> std::result::Result<Self, Self::Error> {
        value.parse()
    }
}

impl From<FrequencyPlan> for String {
    fn from(plan: FrequencyPlan) -> String {
        plan.to_string()
    }
}

/// What a device sends in its periodic uplinks
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub enum PayloadMode {
    /// N random bytes
    Random(usize),
    /// Fake sensor readings (temperature, humidity, voltage) encoded as Cayenne LPP
    CayenneLpp,
    /// Fixed bytes
    Fixed(Vec<u8>),
}

pub const MAX_PAYLOAD_LEN: usize = 222;

impl Default for PayloadMode {
    fn default() -> Self {
        PayloadMode::Random(4)
    }
}

impl fmt::Display for PayloadMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PayloadMode::Random(4) => write!(f, "random"),
            PayloadMode::Random(n) => write!(f, "random:{n}"),
            PayloadMode::CayenneLpp => write!(f, "lpp"),
            PayloadMode::Fixed(bytes) => write!(f, "{}", hex::encode_upper(bytes)),
        }
    }
}

impl FromStr for PayloadMode {
    type Err = Error;
    fn from_str(input: &str) -> std::result::Result<Self, Self::Err> {
        let s = input.trim().to_lowercase();
        let invalid = || Error::InvalidSetting(format!("invalid payload {input:?}"));
        if s.is_empty() || s == "random" {
            Ok(PayloadMode::Random(4))
        } else if let Some(n) = s.strip_prefix("random:") {
            match n.trim().parse::<usize>() {
                Ok(n) if n <= MAX_PAYLOAD_LEN => Ok(PayloadMode::Random(n)),
                _ => Err(invalid()),
            }
        } else if s == "lpp" || s == "cayenne" || s == "cayennelpp" {
            Ok(PayloadMode::CayenneLpp)
        } else {
            Ok(PayloadMode::Fixed(parse_hex_payload(&s)?))
        }
    }
}

impl TryFrom<String> for PayloadMode {
    type Error = Error;
    fn try_from(value: String) -> std::result::Result<Self, Self::Error> {
        value.parse()
    }
}

impl From<PayloadMode> for String {
    fn from(mode: PayloadMode) -> String {
        mode.to_string()
    }
}

/// Parse a hex payload, tolerating whitespace and an optional 0x prefix
pub fn parse_hex_payload(input: &str) -> Result<Vec<u8>> {
    let cleaned: String = input.chars().filter(|c| !c.is_whitespace()).collect();
    let cleaned = cleaned
        .strip_prefix("0x")
        .or_else(|| cleaned.strip_prefix("0X"))
        .unwrap_or(&cleaned);
    let bytes = hex::decode(cleaned)?;
    if bytes.len() > MAX_PAYLOAD_LEN {
        return Err(Error::InvalidSetting(format!(
            "payload is {} bytes, max is {MAX_PAYLOAD_LEN}",
            bytes.len()
        )));
    }
    Ok(bytes)
}

#[derive(Clone, Deserialize, Serialize, Debug)]
pub struct Credentials {
    pub dev_eui: String,
    pub app_eui: String,
    pub app_key: String,
}

fn decode_fixed<const N: usize>(field: &str, value: &str) -> Result<[u8; N]> {
    let vec = hex::decode(value.trim())?;
    vec.try_into()
        .map_err(|v: Vec<u8>| Error::InvalidHexLength {
            field: field.to_string(),
            expected: N,
            actual: v.len(),
        })
}

fn reversed<const N: usize>(mut buf: [u8; N]) -> [u8; N] {
    buf.reverse();
    buf
}

impl Credentials {
    pub fn random() -> Credentials {
        Credentials {
            dev_eui: hex::encode_upper(rand::random::<[u8; 8]>()),
            app_eui: hex::encode_upper(rand::random::<[u8; 8]>()),
            app_key: hex::encode_upper(rand::random::<[u8; 16]>()),
        }
    }

    pub fn validate(&self) -> Result {
        self.appeui_cloned_into_buf()?;
        self.deveui_cloned_into_buf()?;
        self.appkey_cloned_into_buf()?;
        Ok(())
    }

    /// AppEUI in little endian, as the LoRaWAN stack expects
    pub fn appeui_cloned_into_buf(&self) -> Result<[u8; 8]> {
        decode_fixed("app_eui", &self.app_eui).map(reversed)
    }

    /// DevEUI in little endian, as the LoRaWAN stack expects
    pub fn deveui_cloned_into_buf(&self) -> Result<[u8; 8]> {
        decode_fixed("dev_eui", &self.dev_eui).map(reversed)
    }

    pub fn appkey_cloned_into_buf(&self) -> Result<[u8; 16]> {
        decode_fixed("app_key", &self.app_key)
    }
}

#[derive(Clone, Deserialize, Serialize, Debug)]
pub struct PacketForwarder {
    pub mac: String,
    pub host: String,
    /// Only deliver uplinks: never ask the server for downlinks (no PULL_DATA). A Helium
    /// hotspot (gateway-rs) sends all its downlinks to the newest packet forwarder that
    /// asked for them, so this lets a virtual gateway feed uplinks to a hotspot without
    /// taking over the hotspot's own downlinks. It also reports a weaker signal, so the
    /// network server should pick another gateway for downlinks.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub uplink_only: bool,
}

impl PacketForwarder {
    pub fn mac_cloned_into_buf(&self) -> Result<[u8; 8]> {
        mac_string_into_buf(&self.mac)
    }
}

pub fn mac_string_into_buf(s: &str) -> Result<[u8; 8]> {
    decode_fixed("mac", s)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_frequency_plans() {
        let plan: FrequencyPlan = "au915_1".parse().unwrap();
        assert_eq!(plan.region, lorawan_device::Region::AU915);
        assert_eq!(plan.subband, Some(1));
        assert_eq!(plan.to_string(), "AU915_1");

        let plan: FrequencyPlan = "US915-0".parse().unwrap();
        assert_eq!(plan.subband, Some(0));

        // SB1..SB8 count from 1
        let plan: FrequencyPlan = "us915_sb2".parse().unwrap();
        assert_eq!(plan.subband, Some(1));
        assert_eq!(plan.to_string(), "US915_1");
        assert!("US915_SB0".parse::<FrequencyPlan>().is_err());
        assert!("US915_SB9".parse::<FrequencyPlan>().is_err());

        let plan: FrequencyPlan = "eu868".parse().unwrap();
        assert_eq!(plan.region, lorawan_device::Region::EU868);
        assert_eq!(plan.subband, None);

        let plan: FrequencyPlan = "AS923_3".parse().unwrap();
        assert_eq!(plan.region, lorawan_device::Region::AS923_3);
        assert_eq!(plan.subband, None);

        assert!("US915_8".parse::<FrequencyPlan>().is_err());
        assert!("EU868_1".parse::<FrequencyPlan>().is_err());
        assert!("XX123".parse::<FrequencyPlan>().is_err());

        for name in frequency_plan_names() {
            let plan: FrequencyPlan = name.parse().unwrap();
            assert_eq!(plan.to_string(), name);
        }
    }

    #[test]
    fn remaps_uplinks_into_subband() {
        let au915_0: FrequencyPlan = "AU915_0".parse().unwrap();
        // channel 13 (917.8 MHz) -> channel 5 of the first sub-band (916.2 MHz)
        assert_eq!(au915_0.remap_uplink_frequency(917_800_000), 916_200_000);
        // 500 kHz channel 66 -> channel 64
        assert_eq!(au915_0.remap_uplink_frequency(919_100_000), 915_900_000);

        // AU915_1 is channels 8-15 (916.8 - 918.2 MHz)
        let au915_1: FrequencyPlan = "AU915_1".parse().unwrap();
        assert_eq!(au915_1.remap_uplink_frequency(915_200_000), 916_800_000);

        let us915_1: FrequencyPlan = "US915_1".parse().unwrap();
        // channel 0 -> channel 8 (903.9 MHz)
        assert_eq!(us915_1.remap_uplink_frequency(902_300_000), 903_900_000);
        // channel 63 -> channel 15 (905.3 MHz)
        assert_eq!(us915_1.remap_uplink_frequency(914_900_000), 905_300_000);
        // 500 kHz channel 64 -> 65
        assert_eq!(us915_1.remap_uplink_frequency(903_000_000), 904_600_000);

        let us915: FrequencyPlan = "US915".parse().unwrap();
        assert_eq!(us915.remap_uplink_frequency(914_900_000), 914_900_000);
        let eu868: FrequencyPlan = "EU868".parse().unwrap();
        assert_eq!(eu868.remap_uplink_frequency(868_100_000), 868_100_000);

        // every 125 kHz channel lands inside the sub-band and keeps its RX1 index
        for sb in 0..8u32 {
            let plan: FrequencyPlan = format!("US915_{sb}").parse().unwrap();
            for ch in 0..64u32 {
                let freq = plan.remap_uplink_frequency(902_300_000 + ch * 200_000);
                let new_ch = (freq - 902_300_000) / 200_000;
                assert_eq!(new_ch / 8, sb);
                assert_eq!(new_ch % 8, ch % 8);
            }
        }
    }

    #[test]
    fn parses_payload_modes() {
        assert_eq!(
            "random".parse::<PayloadMode>().unwrap(),
            PayloadMode::Random(4)
        );
        assert_eq!("".parse::<PayloadMode>().unwrap(), PayloadMode::Random(4));
        assert_eq!(
            "random:10".parse::<PayloadMode>().unwrap(),
            PayloadMode::Random(10)
        );
        assert_eq!(
            "LPP".parse::<PayloadMode>().unwrap(),
            PayloadMode::CayenneLpp
        );
        assert_eq!(
            "0x01 02 ab".parse::<PayloadMode>().unwrap(),
            PayloadMode::Fixed(vec![1, 2, 0xab])
        );
        assert!("zz".parse::<PayloadMode>().is_err());
        assert!("random:999".parse::<PayloadMode>().is_err());
        for mode in ["random", "random:7", "lpp", "DEADBEEF"] {
            assert_eq!(mode.parse::<PayloadMode>().unwrap().to_string(), mode);
        }
    }

    #[test]
    fn rejects_bad_credentials_without_panicking() {
        let mut creds = Credentials::random();
        assert!(creds.validate().is_ok());
        creds.dev_eui = "3ED43BEF1857EF".to_string();
        assert!(matches!(
            creds.validate(),
            Err(Error::InvalidHexLength {
                expected: 8,
                actual: 7,
                ..
            })
        ));
        assert!(mac_string_into_buf("0102").is_err());
        assert!(mac_string_into_buf("0807060504030201").is_ok());
    }

    #[test]
    fn eui_byte_order() {
        let creds = Credentials {
            dev_eui: "0102030405060708".into(),
            app_eui: "1112131415161718".into(),
            app_key: "000102030405060708090A0B0C0D0E0F".into(),
        };
        assert_eq!(
            creds.deveui_cloned_into_buf().unwrap(),
            [8, 7, 6, 5, 4, 3, 2, 1]
        );
        assert_eq!(creds.appkey_cloned_into_buf().unwrap()[15], 0x0f);
    }

    #[test]
    fn class_c_listens_on_rx2() {
        let au915: FrequencyPlan = "AU915_1".parse().unwrap();
        assert!(au915.is_rx2(923.3));
        assert!(!au915.is_rx2(923.9));
        let eu868: FrequencyPlan = "EU868".parse().unwrap();
        assert!(eu868.is_rx2(869.525));
        assert!(!eu868.is_rx2(868.1));
    }

    #[test]
    fn device_settings_accept_region_alias_and_serialize_to_toml() {
        let toml_str = r#"
            region = "EU868"
            payload = "lpp"
            [credentials]
            dev_eui = "3ED43BEF1857EF4B"
            app_eui = "35BEED137AC3344B"
            app_key = "275AD3615ACA47A381E6B79A832CC5AE"
        "#;
        let device: Device = toml::from_str(toml_str).unwrap();
        assert_eq!(device.freq_plan.region, lorawan_device::Region::EU868);
        assert_eq!(device.payload, PayloadMode::CayenneLpp);
        assert!(device.confirmed);
        assert!(!device.class_c);
        let out = toml::to_string(&device).unwrap();
        assert!(out.contains("freq_plan = \"EU868\""));
        let back: Device = toml::from_str(&out).unwrap();
        assert_eq!(back.freq_plan, device.freq_plan);
    }
}
