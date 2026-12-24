//! The load side of the benchmark. One binary, several small commands.

mod analyze;
mod app;
mod client;
mod db;
mod load;
mod probe;
mod sample;
mod shapes;

use std::collections::HashMap;
use std::sync::OnceLock;
use std::time::Instant;

pub type Res<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

pub const CHANNELS: i64 = 100;
pub const PER_CHANNEL: i64 = 50;
pub const MESSAGES: i64 = CHANNELS * PER_CHANNEL;
pub const BODY_BYTES: usize = 1000;

/// Nanoseconds since the process started. Writers and clients share it.
pub fn now() -> i64 {
    static START: OnceLock<Instant> = OnceLock::new();
    START.get_or_init(Instant::now).elapsed().as_nanos() as i64
}

/// Seconds since the machine booted. All pods agree on it, and unlike the
/// wall clock it never jumps.
pub fn uptime() -> Res<f64> {
    let text = std::fs::read_to_string("/proc/uptime")?;
    Ok(text.split(' ').next().unwrap_or_default().parse()?)
}

/// `--key value` pairs from the command line.
pub struct Args(HashMap<String, String>);

impl Args {
    pub fn get(&self, key: &str, default: &str) -> String {
        self.0.get(key).cloned().unwrap_or_else(|| default.into())
    }

    pub fn num(&self, key: &str, default: f64) -> Res<f64> {
        match self.0.get(key) {
            Some(text) => Ok(text.parse().map_err(|_| format!("--{key}: bad number {text}"))?),
            None => Ok(default),
        }
    }
}

#[tokio::main]
async fn main() -> Res<()> {
    now();
    let mut words = std::env::args().skip(1);
    let command = words.next().unwrap_or_default();
    let mut map = HashMap::new();
    while let Some(key) = words.next() {
        let key = key.strip_prefix("--").ok_or("options look like --key value")?.to_owned();
        map.insert(key, words.next().ok_or("an option is missing its value")?);
    }
    let args = Args(map);
    match command.as_str() {
        "seed" => db::seed(&args).await,
        "dry" => load::dry(&args).await,
        "run" => load::run(&args).await,
        "app" => app::serve(&args).await,
        "sample" => sample::run(&args).await,
        "probe" => probe::run(),
        "hydrate" => shapes::hydrate(&args).await,
        "storm" => shapes::storm(&args).await,
        "update" => shapes::update(&args).await,
        _ => Err("commands: seed, dry, run, app, sample, probe, hydrate, storm, update".into()),
    }
}
