//! Owns the running virtual gateways and devices, and lets them be added and removed at runtime.
use crate::gateway::GatewayHandle;
use crate::metrics::Metrics;
use crate::settings::{self, PacketForwarder, PayloadMode};
use crate::virtual_device::{
    generate_payload, mpsc, DeviceStatus, IntermediateEvent, SharedStatus, Uplink, VirtualDevice,
};
use crate::{Error, Result};
use log::{error, info};
use serde::Serialize;
use std::{collections::BTreeMap, time::Instant};
use tokio::{sync::Mutex, task::JoinHandle};

pub const DEFAULT_GATEWAY: &str = "default";

struct DeviceHandle {
    config: settings::Device,
    gateway: String,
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

    /// Remove a gateway and every device attached to it. Returns the removed devices.
    pub async fn remove_gateway(&self, name: &str) -> Result<Vec<String>> {
        let mut inner = self.inner.lock().await;
        if inner.gateways.remove(name).is_none() {
            return Err(Error::NotFound(format!("gateway {name}")));
        }
        let orphaned: Vec<String> = inner
            .devices
            .iter()
            .filter(|(_, d)| d.gateway == name)
            .map(|(n, _)| n.clone())
            .collect();
        for device in &orphaned {
            inner.devices.remove(device);
        }
        info!("Removed gateway {name} and devices {orphaned:?}");
        Ok(orphaned)
    }

    pub async fn add_device(&self, name: String, mut config: settings::Device) -> Result {
        config.validate()?;
        let mut inner = self.inner.lock().await;
        if inner.devices.contains_key(&name) {
            return Err(Error::AlreadyExists(format!("device {name}")));
        }
        let dev_eui = config.credentials.deveui_cloned_into_buf()?;
        if let Some((other, _)) = inner
            .devices
            .iter()
            .find(|(_, d)| d.config.credentials.deveui_cloned_into_buf().ok() == Some(dev_eui))
        {
            return Err(Error::AlreadyExists(format!(
                "DevEUI {} (used by {other})",
                config.credentials.dev_eui
            )));
        }

        let gateway_name = match &config.packet_forwarder {
            Some(gw) => gw.clone(),
            None if inner.gateways.contains_key(DEFAULT_GATEWAY) => DEFAULT_GATEWAY.to_string(),
            None if inner.gateways.len() == 1 => inner.gateways.keys().next().unwrap().clone(),
            None => {
                return Err(Error::InvalidSetting(format!(
                    "device {name} must name its packet_forwarder (gateway)"
                )))
            }
        };
        let gateway = inner
            .gateways
            .get(&gateway_name)
            .ok_or_else(|| Error::NotFound(format!("gateway {gateway_name}")))?;
        config.packet_forwarder = Some(gateway_name.clone());

        let metrics_sender = self
            .metrics
            .get_server_sender(config.server.as_deref().unwrap_or(&self.default_server));
        let (sender, status, device) = VirtualDevice::new(
            name.clone(),
            self.instant,
            gateway.uplink_tx.clone(),
            config.clone(),
            metrics_sender,
        )?;
        gateway
            .devices
            .lock()
            .unwrap()
            .insert(name.clone(), sender.clone());

        let label = name.clone();
        let task = tokio::spawn(async move {
            if let Err(e) = device.run().await {
                error!("{label} device threw error: {e:?}")
            }
        });
        info!(
            "Added device {name} ({}) on gateway {gateway_name}",
            config.freq_plan
        );
        inner.devices.insert(
            name,
            DeviceHandle {
                config,
                gateway: gateway_name,
                sender,
                status,
                task,
            },
        );
        Ok(())
    }

    pub async fn remove_device(&self, name: &str) -> Result {
        let mut inner = self.inner.lock().await;
        let device = inner
            .devices
            .remove(name)
            .ok_or_else(|| Error::NotFound(format!("device {name}")))?;
        if let Some(gateway) = inner.gateways.get(&device.gateway) {
            gateway.devices.lock().unwrap().remove(name);
        }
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
                        .filter(|d| &d.gateway == name)
                        .count(),
                    last_error: stats.last_error.clone(),
                }
            })
            .collect();
        let devices = inner
            .devices
            .iter()
            .map(|(name, d)| DeviceView {
                name: name.clone(),
                gateway: d.gateway.clone(),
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
