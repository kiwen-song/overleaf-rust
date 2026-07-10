use std::env;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};

#[derive(Debug, Clone)]
pub struct RedisConfig {
    pub host: String,
    pub port: u16,
    pub password: Option<String>,
}

impl RedisConfig {
    pub fn url(&self) -> String {
        match &self.password {
            Some(password) if !password.is_empty() => {
                format!("redis://:{}@{}:{}/", password, self.host, self.port)
            }
            _ => format!("redis://{}:{}/", self.host, self.port),
        }
    }
}

#[derive(Debug, Clone)]
pub struct WebApiConfig {
    pub url: String,
    pub user: String,
    pub password: String,
}

#[derive(Debug, Clone)]
pub struct DocumentUpdaterConfig {
    pub listen_addr: SocketAddr,
    pub redis: RedisConfig,
    pub pubsub_redis: RedisConfig,
    pub web_api: WebApiConfig,
    pub max_json_request_size: usize,
    pub publish_on_individual_channels: bool,
}

impl DocumentUpdaterConfig {
    pub fn from_env() -> Result<Self, ConfigError> {
        let listen_host = env_string("LISTEN_ADDRESS", "127.0.0.1");
        let listen_port = env_u16("DOCUMENT_UPDATER_PORT", 3003)?;
        let listen_ip = listen_host
            .parse::<IpAddr>()
            .unwrap_or(IpAddr::V4(Ipv4Addr::LOCALHOST));

        let redis_host = env_string(
            "DOC_UPDATER_REDIS_HOST",
            &env_string("REDIS_HOST", "127.0.0.1"),
        );
        let redis_port = env_u16(
            "DOC_UPDATER_REDIS_PORT",
            env_u16("REDIS_PORT", 6379).unwrap_or(6379),
        )?;
        let redis_password = env_optional_string("DOC_UPDATER_REDIS_PASSWORD")
            .or_else(|| env_optional_string("REDIS_PASSWORD"));
        let pubsub_redis_host =
            env_string("PUBSUB_REDIS_HOST", &env_string("REDIS_HOST", "127.0.0.1"));
        let pubsub_redis_port = env_u16(
            "PUBSUB_REDIS_PORT",
            env_u16("REDIS_PORT", 6379).unwrap_or(6379),
        )?;
        let pubsub_redis_password = env_optional_string("PUBSUB_REDIS_PASSWORD")
            .or_else(|| env_optional_string("REDIS_PASSWORD"));

        let web_host = env_string("WEB_API_HOST", &env_string("WEB_HOST", "127.0.0.1"));
        let web_port = env_string("WEB_API_PORT", &env_string("WEB_PORT", "3000"));
        let web_api = WebApiConfig {
            url: env_optional_string("WEB_API_URL")
                .unwrap_or_else(|| format!("http://{}:{}", web_host, web_port)),
            user: env_string("WEB_API_USER", "overleaf"),
            password: env_string("WEB_API_PASSWORD", "password"),
        };

        Ok(Self {
            listen_addr: SocketAddr::new(listen_ip, listen_port),
            redis: RedisConfig {
                host: redis_host,
                port: redis_port,
                password: redis_password,
            },
            pubsub_redis: RedisConfig {
                host: pubsub_redis_host,
                port: pubsub_redis_port,
                password: pubsub_redis_password,
            },
            web_api,
            max_json_request_size: env_usize("MAX_JSON_REQUEST_SIZE", 8 * 1024 * 1024)?,
            publish_on_individual_channels: env_bool("PUBLISH_ON_INDIVIDUAL_CHANNELS", false),
        })
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("invalid integer in {name}: {value}")]
    InvalidInteger { name: &'static str, value: String },
}

fn env_string(name: &'static str, default: &str) -> String {
    env::var(name).unwrap_or_else(|_| default.to_string())
}

fn env_optional_string(name: &'static str) -> Option<String> {
    env::var(name).ok().filter(|value| !value.is_empty())
}

fn env_u16(name: &'static str, default: u16) -> Result<u16, ConfigError> {
    match env::var(name) {
        Ok(value) => value
            .parse()
            .map_err(|_| ConfigError::InvalidInteger { name, value }),
        Err(_) => Ok(default),
    }
}

fn env_usize(name: &'static str, default: usize) -> Result<usize, ConfigError> {
    match env::var(name) {
        Ok(value) => value
            .parse()
            .map_err(|_| ConfigError::InvalidInteger { name, value }),
        Err(_) => Ok(default),
    }
}

fn env_bool(name: &'static str, default: bool) -> bool {
    match env::var(name) {
        Ok(value) => value == "true",
        Err(_) => default,
    }
}
