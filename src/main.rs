use log::{info, warn};
use metrics::Metrics;
use std::{net::IpAddr, path::PathBuf, sync::Arc, time::Instant};
use structopt::StructOpt;

mod error;
mod gateway;
mod manager;
mod metrics;
mod settings;
mod virtual_device;
mod webui;

pub use error::{Error, Result};

#[derive(Debug, StructOpt)]
#[structopt(name = "virtual-lorawan-device", about = "LoRaWAN test device utility")]
pub struct Opt {
    /// Path to settings subdirectory
    #[structopt(short, long, default_value = "./settings")]
    pub settings: PathBuf,
    /// Limit number of devices to spawn
    #[structopt(short, long)]
    pub limit: Option<usize>,
}

#[tokio::main]
async fn main() -> Result<()> {
    // Default log level to INFO unless environment override
    let mut log_builder = env_logger::Builder::from_env(
        env_logger::Env::default().filter_or(env_logger::DEFAULT_FILTER_ENV, "INFO"),
    );

    // Allow timestamps to be disabled
    let timestamps = std::env::var("VDEVICE_LOG_TIMESTAMP").unwrap_or_else(|_| "true".to_string());
    if timestamps != "true" {
        log_builder.format_timestamp(None).init();
    } else {
        log_builder.init();
    }

    let cli = Opt::from_args();
    let instant = Instant::now();
    let settings = settings::Settings::new(&cli.settings)?;
    let metrics_server: IpAddr = settings.metrics_server.parse()?;
    let metrics = Metrics::run(
        (metrics_server, settings.metrics_port).into(),
        settings.get_servers(),
    )?;
    let manager = Arc::new(manager::Manager::new(
        instant,
        metrics,
        settings.default_server.clone(),
    ));

    // drop the example "default" packet forwarder when others are defined, unless a device
    // uses it (by name, or by naming no packet forwarder at all)
    let mut packet_forwarders = settings.packet_forwarder;
    let default_used = settings.device.values().any(|d| {
        d.packet_forwarder
            .as_deref()
            .is_none_or(|gw| gw == manager::DEFAULT_GATEWAY)
            || d.extra_gateways
                .iter()
                .any(|gw| gw == manager::DEFAULT_GATEWAY)
    });
    if packet_forwarders.len() > 1 && !default_used {
        packet_forwarders.remove(manager::DEFAULT_GATEWAY);
    }
    let mut packet_forwarders: Vec<_> = packet_forwarders.into_iter().collect();
    packet_forwarders.sort_by(|a, b| a.0.cmp(&b.0));
    for (label, packet_forwarder) in packet_forwarders {
        manager.add_gateway(label, packet_forwarder).await?;
    }

    let mut devices: Vec<_> = settings.device.into_iter().collect();
    devices.sort_by(|a, b| a.0.cmp(&b.0));
    for (label, device) in devices.into_iter().take(cli.limit.unwrap_or(usize::MAX)) {
        manager.add_device(label, device).await?;
    }

    if settings.webui_enabled {
        let webui_server: IpAddr = settings.webui_server.parse()?;
        if !webui_server.is_loopback() {
            warn!("Web UI has no authentication and is listening on {webui_server}");
        }
        webui::run((webui_server, settings.webui_port).into(), manager.clone())?;
    }

    tokio::signal::ctrl_c().await?;
    info!("User exit via ctrl C");
    Ok(())
}
