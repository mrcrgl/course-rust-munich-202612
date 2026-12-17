use std::process::ExitCode;

use tokio::{join, sync::mpsc};

use crate::{config::Config, fetcher::FetcherCoordinator, model::DataRow, writer::WriterProcess};

mod config;
mod error;
mod fetcher;
mod model;
mod writer;

#[tokio::main]
async fn main() -> ExitCode {
    match start_process().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("Process failed: {err}");
            ExitCode::FAILURE
        }
    }
}

async fn start_process() -> Result<(), Box<dyn std::error::Error + 'static>> {
    let config_path = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "config/config.yml".to_string());
    let config = Config::read_from_file(&config_path).await?;
    println!("config: {config:?}");

    let (tx, rx) = mpsc::channel::<DataRow>(config.buffer);

    let writer = WriterProcess::new(config.target_file.clone(), rx);
    // `tx` is moved in: afterwards only the fetchers own senders.
    let fetchers = FetcherCoordinator::new(config.input_files.clone(), tx);

    // Both sides run concurrently on this task; the fetchers additionally
    // spawn one task per URL. The writer ends when the last sender is dropped.
    let (written, fetched) = join!(writer.pull(), fetchers.pump_all());

    let written = written?;
    println!("wrote {written} rows to {}", config.target_file);
    fetched?;

    Ok(())
}
