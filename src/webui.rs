//! Web UI and JSON API for managing virtual gateways and devices at runtime.
//!
//! There is no authentication: bind it to localhost (the default) or a trusted network.
use crate::manager::Manager;
use crate::settings::{self, Credentials, PacketForwarder, PayloadMode};
use crate::{Error, Result};
use hyper::{
    header::{HeaderValue, CONTENT_TYPE},
    service::{make_service_fn, service_fn},
    Body, Method, Request, Response, Server, StatusCode,
};
use log::{error, info};
use serde::{de::DeserializeOwned, Deserialize, Deserializer};
use std::{convert::Infallible, net::SocketAddr, sync::Arc};

const INDEX_HTML: &str = include_str!("webui/index.html");
const MAX_BODY: usize = 64 * 1024;

pub fn run(addr: SocketAddr, manager: Arc<Manager>) -> Result {
    let server = Server::try_bind(&addr)?.serve(make_service_fn(move |_| {
        let manager = manager.clone();
        async move {
            Ok::<_, Infallible>(service_fn(move |req| {
                let manager = manager.clone();
                async move { Ok::<_, Infallible>(route(manager, req).await) }
            }))
        }
    }));
    info!("Web UI listening on http://{addr}");
    tokio::spawn(async move {
        if let Err(e) = server.await {
            error!("web UI server error: {e:?}")
        }
    });
    Ok(())
}

#[derive(Deserialize)]
struct AddGateway {
    name: String,
    host: String,
    #[serde(default)]
    mac: Option<String>,
    #[serde(default)]
    uplink_only: bool,
}

/// Changes to a gateway; fields that are left out keep their current value
#[derive(Deserialize)]
struct EditGateway {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    host: Option<String>,
    #[serde(default)]
    mac: Option<String>,
    #[serde(default)]
    uplink_only: Option<bool>,
}

#[derive(Deserialize)]
struct AddDevice {
    name: String,
    /// The main gateway
    #[serde(default)]
    gateway: Option<String>,
    /// Every gateway that hears the device, main gateway first (overrides `gateway`)
    #[serde(default)]
    gateways: Option<Vec<String>>,
    #[serde(default)]
    max_gateways: Option<u8>,
    #[serde(default)]
    confirmed_every: Option<u32>,
    #[serde(default)]
    freq_plan: Option<String>,
    #[serde(default)]
    dev_eui: Option<String>,
    #[serde(default)]
    app_eui: Option<String>,
    #[serde(default)]
    app_key: Option<String>,
    #[serde(default)]
    secs_between_transmits: Option<u64>,
    #[serde(default)]
    payload: Option<String>,
    #[serde(default)]
    fport: Option<u8>,
    #[serde(default)]
    confirmed: Option<bool>,
    #[serde(default)]
    datarate: Option<u8>,
    #[serde(default)]
    server: Option<String>,
    #[serde(default)]
    class_c: bool,
    #[serde(default)]
    paused: bool,
}

/// Changes to a device. Fields that are left out keep their current value; `null` clears
/// the optional ones (`datarate`, `fport`, `confirmed_every`, `max_gateways`).
#[derive(Deserialize)]
struct EditDevice {
    #[serde(default)]
    gateways: Option<Vec<String>>,
    #[serde(default, deserialize_with = "nullable")]
    max_gateways: Option<Option<u8>>,
    #[serde(default)]
    freq_plan: Option<String>,
    #[serde(default, deserialize_with = "nullable")]
    datarate: Option<Option<u8>>,
    #[serde(default)]
    dev_eui: Option<String>,
    #[serde(default)]
    app_eui: Option<String>,
    #[serde(default)]
    app_key: Option<String>,
    #[serde(default)]
    secs_between_transmits: Option<u64>,
    #[serde(default)]
    secs_between_join_transmits: Option<u64>,
    #[serde(default)]
    payload: Option<String>,
    #[serde(default, deserialize_with = "nullable")]
    fport: Option<Option<u8>>,
    #[serde(default)]
    confirmed: Option<bool>,
    #[serde(default, deserialize_with = "nullable")]
    confirmed_every: Option<Option<u32>>,
    #[serde(default)]
    class_c: Option<bool>,
}

/// Tell a field that is `null` (Some(None)) apart from one that is missing (None)
fn nullable<'de, T: Deserialize<'de>, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<Option<T>>, D::Error> {
    Option::<T>::deserialize(d).map(Some)
}

/// Split a gateway list into the main gateway and the rest
fn split_gateways(gateways: Vec<String>) -> Result<(Option<String>, Vec<String>)> {
    let mut gateways = gateways
        .into_iter()
        .map(|gw| gw.trim().to_lowercase())
        .filter(|gw| !gw.is_empty());
    let main = gateways.next();
    if main.is_none() {
        return Err(Error::InvalidSetting(
            "a device needs at least one gateway".into(),
        ));
    }
    Ok((main, gateways.collect()))
}

impl EditDevice {
    fn apply(self, device: &mut settings::Device) -> Result {
        if let Some(gateways) = self.gateways {
            (device.packet_forwarder, device.extra_gateways) = split_gateways(gateways)?;
        }
        if let Some(max) = self.max_gateways {
            device.max_gateways = max;
        }
        if let Some(plan) = non_empty(self.freq_plan) {
            device.freq_plan = plan.parse()?;
        }
        if let Some(dr) = self.datarate {
            device.datarate = dr;
        }
        if let Some(dev_eui) = non_empty(self.dev_eui) {
            device.credentials.dev_eui = dev_eui;
        }
        if let Some(app_eui) = non_empty(self.app_eui) {
            device.credentials.app_eui = app_eui;
        }
        if let Some(app_key) = non_empty(self.app_key) {
            device.credentials.app_key = app_key;
        }
        if let Some(secs) = self.secs_between_transmits {
            device.secs_between_transmits = secs;
        }
        if let Some(secs) = self.secs_between_join_transmits {
            device.secs_between_join_transmits = secs.max(1);
        }
        if let Some(payload) = self.payload {
            device.payload = payload.parse()?;
        }
        if let Some(fport) = self.fport {
            device.fport = fport;
        }
        if let Some(confirmed) = self.confirmed {
            device.confirmed = confirmed;
        }
        if let Some(every) = self.confirmed_every {
            device.confirmed_every = every;
        }
        if let Some(class_c) = self.class_c {
            device.class_c = class_c;
        }
        Ok(())
    }
}

#[derive(Deserialize, Default)]
struct SendUplink {
    #[serde(default)]
    payload: Option<String>,
    #[serde(default)]
    fport: Option<u8>,
    #[serde(default)]
    confirmed: Option<bool>,
}

/// Treat "" as unset
fn non_empty(s: Option<String>) -> Option<String> {
    s.map(|s| s.trim().to_string()).filter(|s| !s.is_empty())
}

fn validate_name(kind: &str, name: &str) -> Result<String> {
    let name = name.trim().to_lowercase();
    let valid = !name.is_empty()
        && name.len() <= 32
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-');
    if valid {
        Ok(name)
    } else {
        Err(Error::InvalidSetting(format!(
            "{kind} name must be 1-32 characters of a-z, 0-9, _ or -"
        )))
    }
}

impl AddDevice {
    fn into_device(self) -> Result<(String, settings::Device)> {
        let name = validate_name("device", &self.name)?;
        let random = Credentials::random();
        let freq_plan = match non_empty(self.freq_plan) {
            Some(plan) => plan.parse()?,
            None => settings::FrequencyPlan::default(),
        };
        let payload = match non_empty(self.payload) {
            Some(p) => p.parse()?,
            None => PayloadMode::default(),
        };
        let (packet_forwarder, extra_gateways) = match self.gateways {
            Some(gateways) => split_gateways(gateways)?,
            None => (non_empty(self.gateway), Vec::new()),
        };
        let device = settings::Device {
            rejoin_frames: 0xFFFF,
            secs_between_transmits: self.secs_between_transmits.unwrap_or(60),
            secs_between_join_transmits: 10,
            freq_plan,
            datarate: self.datarate,
            payload,
            fport: self.fport,
            confirmed: self.confirmed.unwrap_or(false),
            confirmed_every: self.confirmed_every,
            server: non_empty(self.server),
            packet_forwarder,
            extra_gateways,
            max_gateways: self.max_gateways,
            class_c: self.class_c,
            paused: self.paused,
            credentials: Credentials {
                dev_eui: non_empty(self.dev_eui).unwrap_or(random.dev_eui),
                app_eui: non_empty(self.app_eui).unwrap_or(random.app_eui),
                app_key: non_empty(self.app_key).unwrap_or(random.app_key),
            },
        };
        Ok((name, device))
    }
}

async fn route(manager: Arc<Manager>, req: Request<Body>) -> Response<Body> {
    let method = req.method().clone();
    let path = req.uri().path().to_string();
    let segments: Vec<&str> = path.trim_matches('/').split('/').collect();

    let result: Result<Response<Body>> = match (&method, segments.as_slice()) {
        (&Method::GET, [""]) | (&Method::GET, ["index.html"]) => Ok(Response::builder()
            .header(CONTENT_TYPE, "text/html; charset=utf-8")
            .body(Body::from(INDEX_HTML))
            .unwrap()),
        (&Method::GET, ["api", "state"]) => json(&manager.snapshot().await),
        (&Method::GET, ["api", "config.toml"]) => manager.export_toml().await.map(|toml| {
            Response::builder()
                .header(CONTENT_TYPE, "text/plain; charset=utf-8")
                .body(Body::from(toml))
                .unwrap()
        }),
        (&Method::POST, ["api", "gateways"]) => match body::<AddGateway>(req).await {
            Ok(gw) => add_gateway(&manager, gw).await,
            Err(e) => Err(e),
        },
        (&Method::PUT, ["api", "gateways", name]) => {
            let name = name.to_string();
            match body::<EditGateway>(req).await {
                Ok(edit) => edit_gateway(&manager, &name, edit).await,
                Err(e) => Err(e),
            }
        }
        (&Method::DELETE, ["api", "gateways", name]) => manager
            .remove_gateway(name)
            .await
            .and_then(|removed| json(&serde_json::json!({ "removed_devices": removed }))),
        (&Method::POST, ["api", "devices"]) => match body::<AddDevice>(req).await {
            Ok(device) => match device.into_device() {
                Ok((name, device)) => manager
                    .add_device(name.clone(), device)
                    .await
                    .and_then(|_| json(&serde_json::json!({ "name": name }))),
                Err(e) => Err(e),
            },
            Err(e) => Err(e),
        },
        (&Method::PUT, ["api", "devices", name]) => {
            let name = name.to_string();
            match body::<EditDevice>(req).await {
                Ok(edit) => manager
                    .update_device(&name, |device| edit.apply(device))
                    .await
                    .and_then(|restarted| json(&serde_json::json!({ "restarted": restarted }))),
                Err(e) => Err(e),
            }
        }
        (&Method::DELETE, ["api", "devices", name]) => {
            manager.remove_device(name).await.and_then(|_| ok())
        }
        (&Method::POST, ["api", "devices", name, "uplink"]) => {
            let name = name.to_string();
            match body::<SendUplink>(req).await {
                Ok(up) => manager
                    .send_uplink(&name, up.payload, up.fport, up.confirmed)
                    .await
                    .and_then(|_| ok()),
                Err(e) => Err(e),
            }
        }
        (&Method::POST, ["api", "devices", name, action @ ("pause" | "resume")]) => {
            let (name, paused) = (name.to_string(), *action == "pause");
            match body::<serde_json::Value>(req).await {
                Ok(_) => manager.set_paused(&name, paused).await.and_then(|_| ok()),
                Err(e) => Err(e),
            }
        }
        (&Method::POST, ["api", "devices", name, "rejoin"]) => {
            let name = name.to_string();
            match body::<serde_json::Value>(req).await {
                Ok(_) => manager.rejoin(&name).await.and_then(|_| ok()),
                Err(e) => Err(e),
            }
        }
        _ => Err(Error::NotFound(format!("{method} {path}"))),
    };

    result.unwrap_or_else(|e| {
        let status = match e {
            Error::NotFound(_) => StatusCode::NOT_FOUND,
            Error::AlreadyExists(_) => StatusCode::CONFLICT,
            Error::InvalidSetting(_)
            | Error::InvalidHex(_)
            | Error::InvalidHexLength { .. }
            | Error::InvalidRegionString(_) => StatusCode::BAD_REQUEST,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        let mut response = json(&serde_json::json!({ "error": e.to_string() })).unwrap();
        *response.status_mut() = status;
        response
    })
}

async fn add_gateway(manager: &Manager, gw: AddGateway) -> Result<Response<Body>> {
    let name = validate_name("gateway", &gw.name)?;
    let host = gw.host.trim().to_string();
    if host.is_empty() {
        return Err(Error::InvalidSetting(
            "host is required, e.g. 127.0.0.1:1700".into(),
        ));
    }
    let mac = non_empty(gw.mac).unwrap_or_else(|| hex::encode_upper(rand::random::<[u8; 8]>()));
    manager
        .add_gateway(
            name.clone(),
            PacketForwarder {
                mac,
                host,
                uplink_only: gw.uplink_only,
            },
        )
        .await?;
    json(&serde_json::json!({ "name": name }))
}

async fn edit_gateway(manager: &Manager, name: &str, edit: EditGateway) -> Result<Response<Body>> {
    let new_name = match non_empty(edit.name) {
        Some(n) => Some(validate_name("gateway", &n)?),
        None => None,
    };
    let new_name = manager
        .update_gateway(
            name,
            new_name,
            non_empty(edit.host),
            non_empty(edit.mac),
            edit.uplink_only,
        )
        .await?;
    json(&serde_json::json!({ "name": new_name }))
}

/// Parse a JSON body. Requiring the JSON content type means browsers will not send these
/// requests cross-origin without a CORS preflight (which this server never approves).
async fn body<T: DeserializeOwned>(req: Request<Body>) -> Result<T> {
    let is_json = req
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.starts_with("application/json"));
    if !is_json {
        return Err(Error::InvalidSetting(
            "Content-Type must be application/json".into(),
        ));
    }
    let declared_len = hyper::body::HttpBody::size_hint(req.body()).upper();
    if declared_len.is_none_or(|len| len > MAX_BODY as u64) {
        return Err(Error::InvalidSetting(
            "request body too large or missing Content-Length".into(),
        ));
    }
    let bytes = hyper::body::to_bytes(req.into_body()).await?;
    if bytes.len() > MAX_BODY {
        return Err(Error::InvalidSetting("request body too large".into()));
    }
    let bytes = if bytes.is_empty() {
        &b"{}"[..]
    } else {
        &bytes[..]
    };
    serde_json::from_slice(bytes).map_err(|e| Error::InvalidSetting(format!("invalid JSON: {e}")))
}

fn json<T: serde::Serialize>(value: &T) -> Result<Response<Body>> {
    let body = serde_json::to_vec(value).map_err(|e| Error::InvalidSetting(e.to_string()))?;
    let mut response = Response::new(Body::from(body));
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    Ok(response)
}

fn ok() -> Result<Response<Body>> {
    json(&serde_json::json!({ "ok": true }))
}
