//! Owns the running virtual gateways and devices, and lets them be added and removed at runtime.
use crate::gateway::GatewayHandle;
use crate::metrics::Metrics;
use crate::settings::{self, PacketForwarder, PayloadMode};
use crate::virtual_device::{
    generate_payload, mpsc, rename_gateway, DeviceStatus, GatewayLink, IntermediateEvent,
    SharedStatus, Uplink, VirtualDevice,
};
use crate::{Error, Result};
use log::{error, info};
use serde::Serialize;
use std::{collections::BTreeMap, time::Instant};
use tokio::{sync::Mutex, task::JoinHandle};

pub const DEFAULT_GATEWAY: &str = "default";

struct DeviceHandle {
    config: settings::Device,
    sender: mpsc::Sender<IntermediateEvent>,
    status: SharedStatus,
    task: JoinHandle<()>,
}

impl DeviceHandle {
    fn ensure_running(&self, name: &str) -> Result {
        if self.config.paused {
            Err(Error::InvalidSetting(format!(
                "device {name} is paused; resume it first"
            )))
        } else {
            Ok(())
        }
    }

    /// The device's main gateway
    fn gateway(&self) -> &str {
        self.config.packet_forwarder.as_deref().unwrap_or_default()
    }

    /// Every gateway that can hear the device
    fn gateways(&self) -> impl Iterator<Item = &String> {
        self.config
            .packet_forwarder
            .iter()
            .chain(&self.config.extra_gateways)
    }
}

impl Drop for DeviceHandle {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[derive(Default)]
struct Inner {
    gateways: BTreeMap<String, GatewayHandle>,
    devices: BTreeMap<String, DeviceHandle>,
}

impl Inner {
    /// Fill in the main gateway if the device doesn't name one, and check the config
    fn resolve(&self, name: &str, config: &mut settings::Device) -> Result {
        if config.packet_forwarder.is_none() {
            let gateway = if self.gateways.contains_key(DEFAULT_GATEWAY) {
                DEFAULT_GATEWAY.to_string()
            } else if self.gateways.len() == 1 {
                self.gateways.keys().next().unwrap().clone()
            } else {
                return Err(Error::InvalidSetting(format!(
                    "device {name} must name its packet_forwarder (gateway)"
                )));
            };
            config.extra_gateways.retain(|gw| *gw != gateway);
            config.packet_forwarder = Some(gateway);
        }
        config.validate()?;
        for gateway in config.packet_forwarder.iter().chain(&config.extra_gateways) {
            if !self.gateways.contains_key(gateway) {
                return Err(Error::NotFound(format!("gateway {gateway}")));
            }
        }
        let can_downlink = config
            .packet_forwarder
            .iter()
            .chain(&config.extra_gateways)
            .any(|gw| !self.gateways[gw].config.uplink_only);
        if !can_downlink {
            return Err(Error::InvalidSetting(format!(
                "device {name} needs at least one gateway that is not uplink-only, \
                 or it can never receive a join accept"
            )));
        }
        let dev_eui = config.credentials.deveui_cloned_into_buf()?;
        if let Some((other, _)) = self.devices.iter().find(|(other, d)| {
            other.as_str() != name
                && d.config.credentials.deveui_cloned_into_buf().ok() == Some(dev_eui)
        }) {
            return Err(Error::AlreadyExists(format!(
                "DevEUI {} (used by {other})",
                config.credentials.dev_eui
            )));
        }
        Ok(())
    }

    /// Start a device whose config has been resolved
    fn spawn_device(
        &self,
        name: &str,
        config: settings::Device,
        status: SharedStatus,
        instant: Instant,
        metrics: &Metrics,
        default_server: &str,
    ) -> Result<DeviceHandle> {
        let gateways: Vec<_> = config
            .packet_forwarder
            .iter()
            .chain(&config.extra_gateways)
            .map(|gw| GatewayLink {
                name: gw.clone(),
                sender: self.gateways[gw].uplink_tx.clone(),
                uplink_only: self.gateways[gw].uplink_only.clone(),
            })
            .collect();
        let metrics_sender =
            metrics.get_server_sender(config.server.as_deref().unwrap_or(default_server));
        let (sender, status, device) = VirtualDevice::new(
            name.to_string(),
            instant,
            gateways,
            config.clone(),
            metrics_sender,
            status,
        )?;
        for gateway in config.packet_forwarder.iter().chain(&config.extra_gateways) {
            self.gateways[gateway]
                .devices
                .lock()
                .unwrap()
                .insert(name.to_string(), sender.clone());
        }
        let label = name.to_string();
        let task = tokio::spawn(async move {
            if let Err(e) = device.run().await {
                error!("{label} device threw error: {e:?}")
            }
        });
        Ok(DeviceHandle {
            config,
            sender,
            status,
            task,
        })
    }

    /// Stop a device and forget it
    fn remove_device(&mut self, name: &str) -> Option<DeviceHandle> {
        let device = self.devices.remove(name)?;
        for gateway in device.gateways() {
            if let Some(gateway) = self.gateways.get(gateway) {
                gateway.devices.lock().unwrap().remove(name);
            }
        }
        Some(device)
    }
}

pub struct Manager {
    inner: Mutex<Inner>,
    instant: Instant,
    metrics: Metrics,
    default_server: String,
}

#[derive(Serialize)]
pub struct GatewayView {
    pub name: String,
    pub mac: String,
    pub host: String,
    pub connected: bool,
    pub last_ack_secs_ago: Option<u64>,
    pub uplinks: u64,
    pub downlinks: u64,
    pub downlinks_late: u64,
    pub devices: usize,
    pub last_error: Option<String>,
    pub uplink_only: bool,
}

#[derive(Serialize)]
pub struct DeviceView {
    pub name: String,
    pub gateway: String,
    pub config: settings::Device,
    pub status: DeviceStatus,
}

#[derive(Serialize)]
pub struct Snapshot {
    pub gateways: Vec<GatewayView>,
    pub devices: Vec<DeviceView>,
    pub freq_plans: Vec<String>,
}

impl Manager {
    pub fn new(instant: Instant, metrics: Metrics, default_server: String) -> Self {
        Manager {
            inner: Mutex::new(Inner::default()),
            instant,
            metrics,
            default_server,
        }
    }

    pub async fn add_gateway(&self, name: String, config: PacketForwarder) -> Result {
        let mut inner = self.inner.lock().await;
        if inner.gateways.contains_key(&name) {
            return Err(Error::AlreadyExists(format!("gateway {name}")));
        }
        let mac = config.mac_cloned_into_buf()?;
        if let Some((other, _)) = inner
            .gateways
            .iter()
            .find(|(_, gw)| gw.config.mac_cloned_into_buf().ok() == Some(mac))
        {
            return Err(Error::AlreadyExists(format!(
                "gateway MAC {} (used by {other})",
                config.mac
            )));
        }
        let handle = GatewayHandle::spawn(name.clone(), config, self.instant).await?;
        inner.gateways.insert(name, handle);
        Ok(())
    }

    /// Change a gateway's name, server (host:port) and/or MAC. The gateway keeps running, and
    /// devices that use it follow a rename. Returns the gateway's (new) name.
    pub async fn update_gateway(
        &self,
        name: &str,
        new_name: Option<String>,
        host: Option<String>,
        mac: Option<String>,
        uplink_only: Option<bool>,
    ) -> Result<String> {
        let mut inner = self.inner.lock().await;
        let gateway = inner
            .gateways
            .get(name)
            .ok_or_else(|| Error::NotFound(format!("gateway {name}")))?;
        let new_name = new_name.unwrap_or_else(|| name.to_string());
        if new_name != name && inner.gateways.contains_key(&new_name) {
            return Err(Error::AlreadyExists(format!("gateway {new_name}")));
        }
        let mut config = gateway.config.clone();
        if let Some(host) = host {
            config.host = host;
        }
        if let Some(mac) = mac {
            config.mac = mac;
        }
        if let Some(uplink_only) = uplink_only {
            config.uplink_only = uplink_only;
        }
        if config.uplink_only {
            // every device must keep a gateway it can receive downlinks through
            let stranded: Vec<&str> = inner
                .devices
                .iter()
                .filter(|(_, d)| d.gateways().any(|gw| gw == name))
                .filter(|(_, d)| {
                    !d.gateways()
                        .any(|gw| gw != name && !inner.gateways[gw].config.uplink_only)
                })
                .map(|(n, _)| n.as_str())
                .collect();
            if !stranded.is_empty() {
                return Err(Error::InvalidSetting(format!(
                    "{} would have no gateway left for downlinks (join accepts): \
                     give them another gateway first",
                    stranded.join(", ")
                )));
            }
        }
        let mac = config.mac_cloned_into_buf()?;
        if let Some((other, _)) = inner.gateways.iter().find(|(other, gw)| {
            other.as_str() != name && gw.config.mac_cloned_into_buf().ok() == Some(mac)
        }) {
            return Err(Error::AlreadyExists(format!(
                "gateway MAC {} (used by {other})",
                config.mac
            )));
        }

        let mut gateway = inner.gateways.remove(name).expect("checked above");
        if let Err(e) = gateway.reconfigure(new_name.clone(), config).await {
            inner.gateways.insert(name.to_string(), gateway);
            return Err(e);
        }
        inner.gateways.insert(new_name.clone(), gateway);

        if new_name != name {
            for (device_name, device) in inner.devices.iter_mut() {
                if rename_gateway(&mut device.config, name, &new_name) {
                    let event = IntermediateEvent::GatewayRenamed {
                        from: name.to_string(),
                        to: new_name.clone(),
                    };
                    if device.sender.send(event).await.is_err() {
                        error!("device {device_name} is not running");
                    }
                }
            }
            info!("Renamed gateway {name} to {new_name}");
        }
        Ok(new_name)
    }

    /// Remove a gateway. Devices whose main gateway it was are removed too (and returned);
    /// devices that only had it as an extra gateway stop using it.
    pub async fn remove_gateway(&self, name: &str) -> Result<Vec<String>> {
        let mut inner = self.inner.lock().await;
        if inner.gateways.remove(name).is_none() {
            return Err(Error::NotFound(format!("gateway {name}")));
        }
        let orphaned: Vec<String> = inner
            .devices
            .iter()
            .filter(|(_, d)| d.gateway() == name)
            .map(|(n, _)| n.clone())
            .collect();
        for device in &orphaned {
            inner.remove_device(device);
        }
        // the devices' radios drop the closed channel on their next uplink
        for device in inner.devices.values_mut() {
            device.config.extra_gateways.retain(|gw| gw != name);
        }
        info!("Removed gateway {name} and devices {orphaned:?}");
        Ok(orphaned)
    }

    pub async fn add_device(&self, name: String, mut config: settings::Device) -> Result {
        let mut inner = self.inner.lock().await;
        if inner.devices.contains_key(&name) {
            return Err(Error::AlreadyExists(format!("device {name}")));
        }
        inner.resolve(&name, &mut config)?;
        let handle = inner.spawn_device(
            &name,
            config,
            SharedStatus::default(),
            self.instant,
            &self.metrics,
            &self.default_server,
        )?;
        info!(
            "Added device {name} ({}) on gateway(s) {}",
            handle.config.freq_plan,
            handle.gateways().cloned().collect::<Vec<_>>().join(", ")
        );
        inner.devices.insert(name, handle);
        Ok(())
    }

    /// Change a paused device's settings. Settings that don't affect the session are applied
    /// in place; a new frequency plan, credentials or gateways restart the device, which
    /// then joins again when resumed. Returns whether the device was restarted.
    pub async fn update_device(
        &self,
        name: &str,
        edit: impl FnOnce(&mut settings::Device) -> Result,
    ) -> Result<bool> {
        let mut inner = self.inner.lock().await;
        let device = inner
            .devices
            .get(name)
            .ok_or_else(|| Error::NotFound(format!("device {name}")))?;
        if !device.config.paused {
            return Err(Error::InvalidSetting(format!(
                "pause device {name} before editing it"
            )));
        }
        let old = device.config.clone();
        let mut config = old.clone();
        edit(&mut config)?;
        config.paused = true;
        inner.resolve(name, &mut config)?;

        let restart = config.freq_plan != old.freq_plan
            || !same_credentials(&config.credentials, &old.credentials)
            || config.packet_forwarder != old.packet_forwarder
            || config.extra_gateways != old.extra_gateways
            || config.server != old.server;
        if !restart {
            let device = inner.devices.get_mut(name).expect("checked above");
            device
                .sender
                .send(IntermediateEvent::Configure(Box::new(config.clone())))
                .await
                .map_err(|_| Error::InvalidSetting(format!("device {name} is not running")))?;
            device.config = config;
            info!("Updated device {name}");
            return Ok(false);
        }

        let previous = inner.remove_device(name).expect("checked above");
        let status = previous.status.clone();
        drop(previous);
        {
            let mut status = status.lock().unwrap();
            status.state = "paused";
            status.dev_addr = None;
            status.fcnt_up = None;
            status.pending_uplinks = 0;
        }
        let spawn = |inner: &Inner, config: settings::Device| {
            inner.spawn_device(
                name,
                config,
                status.clone(),
                self.instant,
                &self.metrics,
                &self.default_server,
            )
        };
        match spawn(&inner, config) {
            Ok(handle) => {
                info!("Restarted device {name} with new settings");
                inner.devices.insert(name.to_string(), handle);
                Ok(true)
            }
            Err(e) => {
                // put the device back as it was
                let handle = spawn(&inner, old)?;
                inner.devices.insert(name.to_string(), handle);
                Err(e)
            }
        }
    }

    pub async fn remove_device(&self, name: &str) -> Result {
        let mut inner = self.inner.lock().await;
        inner
            .remove_device(name)
            .ok_or_else(|| Error::NotFound(format!("device {name}")))?;
        info!("Removed device {name}");
        Ok(())
    }

    /// Queue an uplink. `payload` may be hex or a payload mode ("random", "lpp", ...);
    /// unset fields fall back to the device's configuration.
    pub async fn send_uplink(
        &self,
        name: &str,
        payload: Option<String>,
        fport: Option<u8>,
        confirmed: Option<bool>,
    ) -> Result {
        let inner = self.inner.lock().await;
        let device = inner
            .devices
            .get(name)
            .ok_or_else(|| Error::NotFound(format!("device {name}")))?;
        device.ensure_running(name)?;
        let mode = match payload.as_deref().map(str::trim) {
            Some(p) if !p.is_empty() => p.parse::<PayloadMode>()?,
            _ => device.config.payload.clone(),
        };
        let fport = match fport.or(device.config.fport) {
            Some(port) if (1..=223).contains(&port) => port,
            Some(_) => {
                return Err(Error::InvalidSetting(
                    "fport must be in the range 1..=223".into(),
                ))
            }
            None => 1 + rand::random::<u8>() % 223,
        };
        let uplink = Uplink::new(
            generate_payload(&mode),
            fport,
            confirmed.unwrap_or(device.config.confirmed),
        );
        device
            .sender
            .send(IntermediateEvent::Uplink(uplink))
            .await
            .map_err(|_| Error::InvalidSetting(format!("device {name} is not running")))
    }

    pub async fn rejoin(&self, name: &str) -> Result {
        let inner = self.inner.lock().await;
        let device = inner
            .devices
            .get(name)
            .ok_or_else(|| Error::NotFound(format!("device {name}")))?;
        device.ensure_running(name)?;
        device
            .sender
            .send(IntermediateEvent::NewSession)
            .await
            .map_err(|_| Error::InvalidSetting(format!("device {name} is not running")))
    }

    /// Pause or resume a device. A paused device sends nothing (no joins, no uplinks) but
    /// keeps its session, so resuming continues where it left off.
    pub async fn set_paused(&self, name: &str, paused: bool) -> Result {
        let mut inner = self.inner.lock().await;
        let device = inner
            .devices
            .get_mut(name)
            .ok_or_else(|| Error::NotFound(format!("device {name}")))?;
        let event = if paused {
            IntermediateEvent::Pause
        } else {
            IntermediateEvent::Resume
        };
        device
            .sender
            .send(event)
            .await
            .map_err(|_| Error::InvalidSetting(format!("device {name} is not running")))?;
        // kept in the config so that the export reflects it
        device.config.paused = paused;
        info!(
            "{} device {name}",
            if paused { "Paused" } else { "Resumed" }
        );
        Ok(())
    }

    pub async fn snapshot(&self) -> Snapshot {
        let inner = self.inner.lock().await;
        let gateways = inner
            .gateways
            .iter()
            .map(|(name, gw)| {
                let stats = gw.stats.lock().unwrap();
                GatewayView {
                    name: name.clone(),
                    mac: gw.config.mac.to_uppercase(),
                    host: gw.config.host.clone(),
                    connected: stats.connected(),
                    last_ack_secs_ago: stats.last_ack.map(|t| t.elapsed().as_secs()),
                    uplinks: stats.uplinks,
                    downlinks: stats.downlinks,
                    downlinks_late: stats.downlinks_late,
                    devices: inner
                        .devices
                        .values()
                        .filter(|d| d.gateways().any(|gw| gw == name))
                        .count(),
                    last_error: stats.last_error.clone(),
                    uplink_only: gw.config.uplink_only,
                }
            })
            .collect();
        let devices = inner
            .devices
            .iter()
            .map(|(name, d)| DeviceView {
                name: name.clone(),
                gateway: d.gateway().to_string(),
                config: d.config.clone(),
                status: d.status.lock().unwrap().clone(),
            })
            .collect();
        Snapshot {
            gateways,
            devices,
            freq_plans: settings::frequency_plan_names(),
        }
    }

    /// The running configuration, in the format of `settings.toml`
    pub async fn export_toml(&self) -> Result<String> {
        #[derive(Serialize)]
        struct Export<'a> {
            packet_forwarder: BTreeMap<&'a str, &'a PacketForwarder>,
            device: BTreeMap<&'a str, &'a settings::Device>,
        }
        let inner = self.inner.lock().await;
        let export = Export {
            packet_forwarder: inner
                .gateways
                .iter()
                .map(|(n, g)| (n.as_str(), &g.config))
                .collect(),
            device: inner
                .devices
                .iter()
                .map(|(n, d)| (n.as_str(), &d.config))
                .collect(),
        };
        toml::to_string(&export).map_err(|e| Error::InvalidSetting(e.to_string()))
    }
}

fn same_credentials(a: &settings::Credentials, b: &settings::Credentials) -> bool {
    a.dev_eui.eq_ignore_ascii_case(&b.dev_eui)
        && a.app_eui.eq_ignore_ascii_case(&b.app_eui)
        && a.app_key.eq_ignore_ascii_case(&b.app_key)
}
