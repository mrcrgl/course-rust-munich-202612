use async_compression::tokio::bufread::GzipDecoder;
use futures_util::StreamExt;
use futures_util::TryStreamExt as _;
use tokio::io;
use tokio::io::BufReader;
use tokio::sync::mpsc;
use tokio_util::io::StreamReader;

use crate::error::Error;
use crate::model::DataRow;

pub struct FetcherCoordinator {
    fetchers: Vec<FetcherInstance>,
}

impl FetcherCoordinator {
    pub fn new(urls: Vec<String>, sink: mpsc::Sender<DataRow>) -> Self {
        let fetchers = urls
            .into_iter()
            .map(|url| FetcherInstance::new(url, sink.clone()))
            .collect();

        // `sink` itself is dropped here: only the clones inside the fetchers remain.
        Self { fetchers }
    }

    /// Runs all fetchers concurrently and waits until every one of them is done.
    ///
    /// Takes `self` by value: each fetcher (and with it its `Sender`) is moved
    /// into its task and dropped when the task ends. Once all senders are gone,
    /// the writer's `recv()` returns `None` and the writer finishes.
    pub async fn pump_all(self) -> Result<(), Error> {
        let handles: Vec<_> = self
            .fetchers
            .into_iter()
            .map(|fetcher| tokio::task::spawn(async move { fetcher.pump().await }))
            .collect();

        let mut failures = Vec::new();
        for handle in handles {
            match handle.await {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    eprintln!("{err}");
                    failures.push(err.to_string());
                }
                Err(join_err) => {
                    eprintln!("fetcher task panicked: {join_err}");
                    failures.push(join_err.to_string());
                }
            }
        }

        if failures.is_empty() {
            Ok(())
        } else {
            Err(Error::Fetch(format!(
                "{} fetcher(s) failed",
                failures.len()
            )))
        }
    }
}

pub struct FetcherInstance {
    url: String,
    sink: mpsc::Sender<DataRow>,
}

impl FetcherInstance {
    pub fn new(url: String, sink: mpsc::Sender<DataRow>) -> Self {
        Self { url, sink }
    }

    pub async fn pump(self) -> Result<(), Error> {
        let response = reqwest::get(&self.url)
            .await
            .map_err(|err| Error::Fetch(format!("failed to call url '{}': {err}", self.url)))?;

        if !response.status().is_success() {
            return Err(Error::Fetch(format!(
                "server responded {} for {}",
                response.status().as_str(),
                self.url
            )));
        }

        println!("fetching {}", self.url);

        // HTTP body -> AsyncBufRead -> gunzip -> CSV deserializer, all streaming.
        let bytes = response.bytes_stream().map_err(io::Error::other);

        let mut gz = GzipDecoder::new(StreamReader::new(bytes));
        gz.multiple_members(true);

        let mut csv = csv_async::AsyncReaderBuilder::new()
            .has_headers(false)
            .create_deserializer(BufReader::new(gz));

        // File name of the URL, e.g. `2018.csv.gz`, stored in every row.
        let source = self.url.rsplit('/').next().unwrap_or(&self.url).to_string();

        let mut rows = csv.deserialize::<DataRow>();
        let mut count: u64 = 0;

        while let Some(row) = rows.next().await {
            let mut row = row.map_err(|err| {
                Error::Fetch(format!(
                    "invalid row in {} after {count} rows: {err}",
                    self.url
                ))
            })?;
            row.source = source.clone();

            // Back-pressure: waits if the channel buffer is full.
            self.sink
                .send(row)
                .await
                .map_err(|_| Error::Fetch(format!("writer is gone, stopping {}", self.url)))?;

            count += 1;
        }

        println!("done {} ({count} rows)", self.url);

        Ok(())
    }
}
