# ------------------------------------------------------------------------------
# Cargo Build Stage
# ------------------------------------------------------------------------------

FROM rust:latest AS cargo-build

RUN apt-get update && \
    apt-get upgrade -y && \
    apt-get install -y musl-tools

WORKDIR /tmp/virtual-lorawan-device
COPY . .
# Build a static musl binary for whatever architecture this stage runs on
# (x86_64 or aarch64, e.g. Rockchip RK3566 gateways), then put it at a fixed path.
RUN target="$(uname -m)-unknown-linux-musl" && \
    rustup target add "$target" && \
    cargo build --release --locked --target "$target" && \
    cp "target/$target/release/virtual-lorawan-device" /tmp/virtual-lorawan-device-bin

# ------------------------------------------------------------------------------
# Final Stage
# ------------------------------------------------------------------------------
FROM alpine:latest
COPY --from=cargo-build /tmp/virtual-lorawan-device-bin /usr/local/bin/virtual-lorawan-device
RUN mkdir /etc/virtual-lorawan-device
COPY settings/default.toml /etc/virtual-lorawan-device/default.toml
# web UI (set webui_server = "0.0.0.0" in your settings to reach it) and Prometheus metrics
EXPOSE 8180 9898
CMD ["virtual-lorawan-device", "--settings", "/etc/virtual-lorawan-device"]
