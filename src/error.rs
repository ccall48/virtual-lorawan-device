use thiserror::Error;

pub type Result<T = ()> = std::result::Result<T, Error>;

#[derive(Error, Debug)]
pub enum Error {
    #[error("unable to parse socket address")]
    AddrParse(#[from] std::net::AddrParseError),
    #[error("configuration file error: {0}")]
    Config(#[from] config::ConfigError),
    #[error("invalid hex input: {0}")]
    InvalidHex(#[from] hex::FromHexError),
    #[error("{field} must be {expected} bytes of hex, got {actual} bytes")]
    InvalidHexLength {
        field: String,
        expected: usize,
        actual: usize,
    },
    #[error("io error: {0}")]
    IoError(#[from] std::io::Error),
    #[error("metrics channel error")]
    MetricsChannel,
    #[error("invalid frequency plan {0:?}, expected e.g. US915, US915_1, AU915_0, AU915_SB1, EU868, AS923_1")]
    InvalidRegionString(String),
    #[error("{0}")]
    InvalidSetting(String),
    #[error("{0} not found")]
    NotFound(String),
    #[error("{0} already exists")]
    AlreadyExists(String),
    #[error("http server error: {0}")]
    Hyper(#[from] hyper::Error),
}
