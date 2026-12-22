[![Continuous Integration](https://github.com/helium/virtual-lorawan-device/actions/workflows/rust.yml/badge.svg)](https://github.com/helium/virtual-lorawan-device/actions/workflows/rust.yml)

# virtual-lorawan-device

This utility allows you to run one or more LoRaWAN devices in pure software (ie: virtually).
It leverages [a Rust-based LoRaWAN device stack](https://github.com/ivajloip/rust-lorawan)
and implements its "Radio trait" with the [Semtech GWMP over UDP](https://github.com/helium/semtech-udp)
interface (see `udp_radio.rs`). This allows you to attach to any Semtech GWMP over UDP Host,
such as a traditional LoRaWAN Network Server (LNS), [Helium Miner](https://github.com/helium/miner),
or the [Helium Light Hotspot](https://github.com/helium/gateway-rs).

To the Semtech GWMP over UDP Host, the default configuration of this utility looks like a
single packet forwarder with one or more devices. It is possible to configure many packet
forwarders with many different hosts as well. Please see the configuration examples below.

## Configuration

You'll want to create a file called `settings.toml` and define one or more devices, or add them at runtime\nfrom the [web UI](#web-ui). By default,
this file is expected in the `settings` directory from where the application is launched. This
may be overriden with the `--settings` option.

### A simple configuration

If you want to run one or more virtual devices, your `settings.toml` file may look like this:
```toml
# Optionally override host IP
#[packet_forwarder.default]
#host = "127.0.0.1:1681"

[device.one.credentials]
dev_eui = "3ED43BEF1857EF4B"
app_eui = "35BEED137AC3344B"
app_key = "275AD3615ACA47A381E6B79A832CC5AE"

[device.two.credentials]
dev_eui = "3ED43BEF18D7EE4B"
app_eui = "35BEED137ACD384B"
app_key = "275AD3615ACB47AA81E6B79A832CC5AE"
```

A single "virtual packet forwarder" will be instantiated and it will connect to the host of the `default` packet forwarder (`localhost:1680`).
The two devices will transmit and receive their packets via the single packet forwarder.

#### Frequency plan

Each device has a `freq_plan` (default `US915`). Supported plans:

| Plan | Notes |
|---|---|
| `US915`, `AU915` | all 64 + 8 uplink channels |
| `US915_0` … `US915_7`, `AU915_0` … `AU915_7` | restricted to one sub-band of 8 channels (plus its 500 kHz channel) |
| `EU868`, `EU433`, `IN865`, `AS923_1` … `AS923_4` | dynamic channel plans |

Sub-bands are numbered from 0, as in ChirpStack, so `_0` is the first sub-band (channels 0-7) and `_1` the
second (channels 8-15):

| Plan | Sub-band | Channels | 125 kHz uplinks |
|---|---|---|---|
| `AU915_0` | 1 | 0-7 | 915.2 – 916.6 MHz |
| `AU915_1` | 2 | 8-15 | 916.8 – 918.2 MHz (TTN / Helium in Australia) |
| `US915_0` | 1 | 0-7 | 902.3 – 903.7 MHz |
| `US915_1` | 2 | 8-15 | 903.9 – 905.3 MHz (most US networks) |

If you prefer counting from 1, `AU915_SB1` … `AU915_SB8` and `US915_SB1` … `US915_SB8` mean the same as
`_0` … `_7`. Plan names are case-insensitive (`au915_1` works too). The older `region` key is still accepted
as an alias.

> **Note:** earlier versions counted sub-bands from 1, so `AU915_1` used to mean 915.2 – 916.6 MHz. If you
> used `_N` names before, change them to `_(N-1)` (or `_SBN`).

```toml
[device.one]
freq_plan = "AU915_1"
[device.one.credentials]
dev_eui = "3ED43BEF1857EF4B"
app_eui = "35BEED137AC3344B"
app_key = "275AD3615ACA47A381E6B79A832CC5AE"
```

#### Payloads

By default each device sends 4 random bytes on a random FPort every 5 seconds. This can be changed per device:

```toml
[device.one]
payload = "lpp"            # fake sensor readings, see below
fport = 2                  # 1..=223, random if not set
confirmed = false          # confirmed uplinks (default true)
confirmed_every = 10       # ...but confirm every 10th uplink
secs_between_transmits = 60 # 0 = only send uplinks requested from the web UI / API
datarate = 3               # uplink datarate (DR0 by default)
```

`payload` may be:

* `random` (4 bytes) or `random:N` (N bytes)
* `lpp`: fake temperature, humidity and battery voltage readings encoded as
  [Cayenne LPP](https://docs.mydevices.com/docs/lorawan/cayenne-lpp) (11 bytes), handy for testing payload decoders
* a fixed hex string, e.g. `"01020A0B"`

Keep payloads within the maximum size for the datarate (e.g. 11 bytes at US915 DR0).

#### All device options

| Key | Default | |
|---|---|---|
| `credentials.dev_eui` / `app_eui` / `app_key` | required | OTAA credentials (hex, MSB first) |
| `freq_plan` | `US915` | see above |
| `datarate` | DR0 | uplink datarate index (US915: 0-4, AU915: 0-6, others: 0-5) |
| `payload` | `random` | see above |
| `fport` | random | FPort for periodic uplinks |
| `confirmed` | `true` | send confirmed uplinks |
| `confirmed_every` | off | when `confirmed` is false, make every Nth periodic uplink confirmed (like devices such as SenseCAP that check their link now and then) |
| `secs_between_transmits` | `5` | seconds between periodic uplinks, `0` disables them. The first uplink after a join is sent at a random point within this interval (at most 60 s), so devices that join together don't all uplink at the same moment |
| `secs_between_join_transmits` | `5` | seconds before retrying a join that got no Join Accept, plus up to 20% random jitter |
| `rejoin_frames` | `65535` | rejoin once FCnt passes this value |
| `packet_forwarder` | `default` | the device's main virtual gateway |
| `extra_gateways` | none | more gateways that also hear the device, e.g. `["gw2", "gw3"]` |
| `max_gateways` | all | each uplink is heard by a random 1 to N of the device's gateways |
| `class_c` | `false` | Class C: also receive downlinks between uplinks, see below |
| `server` | `default_server` | Prometheus label |
| `paused` | `false` | start paused: the device sends nothing until it is resumed in the web UI |

#### Class C devices

With `class_c = true` a device also accepts downlinks sent for immediate transmission, at any time after it has
joined. It listens on the region's default RX2 frequency (e.g. 923.3 MHz for AU915); the datarate is not checked. Set
the device to Class C on the network server too.

A confirmed downlink is acknowledged on the device's next uplink, so keep `secs_between_transmits` shorter than the
network server's Class C timeout. MAC commands in these downlinks are ignored, and they are not counted in the
Prometheus metrics.

### A more complicated configuration

More complicated configurations are possible. You could have multiple virtual packet forwarders:

```toml
[packet_forwarder.pf_one]
mac = "0807060504030201"
host = "127.0.0.1:1691"

[packet_forwarder.pf_two]
mac = "0807060504030202"
host = "127.0.0.1:1692"

[device.one]
packet_forwarder = "pf_one"
server = "prod"
secs_between_transmits = 120
[device.one.credentials]
dev_eui = "3ED43BEF1857EF4B"
app_eui = "35BEED137AC3344B"
app_key = "275AD3615ACA47A381E6B79A832CC5AE"

[device.two]
packet_forwarder = "pf_two"
server = "staging"
[device.two.credentials]
dev_eui = "3ED43BEF18D7EE4B"
app_eui = "35BEED137ACD384B"
app_key = "275AD3615ACB47AA81E6B79A832CC5AE"
```

In this configuration, we've created two packet forwarders and attached one device to each. In addition,
we've given them different `server` labels. This will put their data reported to Prometheus under different
labels.
The transmit time of device `one` is also set to 120 seconds.

### Several gateways hearing one device

A device can be heard by more than one gateway, as when several real gateways relay the same packet. Each
gateway reports the uplink with its own RSSI and SNR, so the network server de-duplicates them and picks one
gateway for the downlink:

```toml
[device.one]
packet_forwarder = "pf_one"
extra_gateways = ["pf_two", "pf_three"]
max_gateways = 2   # optional: each uplink is heard by a random 1 or 2 of the three
```

The `default` packet forwarder from `default.toml` is dropped when other packet forwarders are defined, unless
a device uses it.

#### Several Helium hotspots: uplink-only gateways

A Helium hotspot's `gateway-rs` sends **all** of its downlinks to the newest packet forwarder that asked it for
downlinks (with a `PULL_DATA`). So a virtual gateway connected to a hotspot takes over that hotspot's downlinks,
including those meant for the hotspot's real devices.

To have several hotspots hear your virtual devices while only one gateway handles downlinks, mark the extra
ones `uplink_only`:

```toml
[packet_forwarder.main]          # the hotspot the devices join through
mac = "0807060504030201"
host = "localhost:1680"

[packet_forwarder.hotspot2]
mac = "AA00000000000002"
host = "192.168.1.102:1680"
uplink_only = true               # never asks for downlinks, so hotspot2 keeps its own

[device.one]
packet_forwarder = "main"
extra_gateways = ["hotspot2"]
```

An uplink-only gateway only sends uplinks and stats packets. It never hears join requests, so join accepts
always come back through a gateway that can deliver them. It also reports a weaker signal than the other
gateways, so the network server should prefer those for other downlinks too. Every device needs at least one
gateway that is not uplink-only.

If a hotspot's downlinks were already taken over (because a virtual gateway asked for them earlier), restart
`gateway-rs` on that hotspot once after switching the gateway to uplink-only.

## Web UI

A web UI is served on [http://127.0.0.1:8180](http://127.0.0.1:8180) by default. From it you can:

* add, edit and remove virtual gateways (packet forwarders) and see whether their network server is answering.
  Editing a gateway's name, server address, port or MAC takes effect straight away without restarting it, and
  devices using it follow a rename
* add devices with a frequency plan, datarate, payload and interval (credentials are generated if left blank:
  copy them into your network server), and remove them
* pause and resume devices, and edit a paused device's settings. Interval, payload, FPort, datarate and
  confirmation changes apply straight away; a new frequency plan, keys or gateways restart the device, which
  joins again when resumed
* queue an uplink with any payload (hex, `lpp` or `random`), FPort and confirmed flag
* see which gateways heard each uplink, and at what signal strength
* watch each device's state, DevAddr, frame counters, last uplink/downlink (decrypted) and a log of events
* export the running configuration in `settings.toml` format
* switch between dark (the default) and light mode

Changes made in the UI are not persisted: use **Export settings.toml** to keep them.

It is configured in `default.toml` / `settings.toml`:

```toml
webui_enabled = true
webui_server = "127.0.0.1"
webui_port = 8180
```

The UI has no authentication. Keep it on localhost unless you are on a trusted network.

### API

The UI is built on a small JSON API (requests with a body must use `Content-Type: application/json`):

| Method | Path | Body |
|---|---|---|
| `GET` | `/api/state` | |
| `GET` | `/api/config.toml` | |
| `POST` | `/api/gateways` | `{"name": "gw2", "host": "127.0.0.1:1700", "mac": "optional 16 hex chars", "uplink_only": false}` |
| `PUT` | `/api/gateways/{name}` | `{"name": "tower-2", "host": "10.0.0.5:1700", "mac": "...", "uplink_only": true}` (all optional): rename, move to another server, change MAC or mode while running |
| `DELETE` | `/api/gateways/{name}` | also removes the devices whose main gateway it is |
| `POST` | `/api/devices` | `{"name": "sensor1", "gateways": ["gw2", "gw3"], "max_gateways": 1, "freq_plan": "AU915_1", "dev_eui": "...", "app_eui": "...", "app_key": "...", "payload": "lpp", "fport": 2, "confirmed": false, "confirmed_every": 10, "secs_between_transmits": 60, "datarate": 2, "class_c": false, "paused": false}` (all but `name` optional; the first gateway is the main one) |
| `PUT` | `/api/devices/{name}` | same fields as adding, except `name` and `paused`; only for paused devices. Fields left out are unchanged, `null` clears `datarate`, `fport`, `confirmed_every` or `max_gateways`. Returns `{"restarted": true}` if the device will rejoin |
| `DELETE` | `/api/devices/{name}` | |
| `POST` | `/api/devices/{name}/uplink` | `{"payload": "DEADBEEF", "fport": 10, "confirmed": true}` (all optional) |
| `POST` | `/api/devices/{name}/rejoin` | `{}` |
| `POST` | `/api/devices/{name}/pause` | `{}`: stop joining and sending; the session is kept |
| `POST` | `/api/devices/{name}/resume` | `{}`: carry on (rejoins if it had not joined yet) |

```sh
curl -X POST -H 'Content-Type: application/json' localhost:8180/api/devices/sensor1/uplink \
  -d '{"payload": "01020304", "fport": 5}'
```

## Metrics

Prometheus metrics (join/data success and failure counters, plus histograms of how much time the network
server left before each downlink had to be transmitted) are served on `metrics_server:metrics_port`
(default `127.0.0.1:9898`).

### Example to build project with docker
```sh
docker buildx build . -t virtual-lorawan-device:latest
```

The image builds for the machine it is built on, x86_64 or arm64. To build an arm64 image for an ARM gateway
(e.g. a Rockchip RK3566 Linxdot) on another machine and copy it across:
```sh
docker buildx build --platform linux/arm64 --load . -t virtual-lorawan-device:latest
docker save virtual-lorawan-device:latest | gzip | ssh user@gateway 'gunzip | docker load'
```

### Example docker compose
In Docker, set `webui_server = "0.0.0.0"` (and `metrics_server` if you scrape metrics) in your settings so the
published ports are reachable.

```yml
version: '3'
services:
  lorawan-virtual-devices:
    image: virtual-lorawan-device:latest
    container_name: lorawan-virtual-device
    restart: unless-stopped
    ports:
      - "8180:8180"
    volumes:
      - ./settings/default.toml:/etc/virtual-lorawan-device/default.toml
```
