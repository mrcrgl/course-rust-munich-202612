# Rust Course Munich 2026/12: Async Fetcher Pipeline

Demo project from a Rust course in Munich, December 2026. It downloads several
gzipped CSV files concurrently, parses each row into a struct, and sends the rows
through a channel to a single writer, which stores them in one CSV file.

The data comes from NOAA's
[GHCN-Daily](https://www.ncei.noaa.gov/products/land-based-station/global-historical-climatology-network-daily)
dataset: daily weather observations, one file per year.

## How it works

```text
fetcher (2018.csv.gz) ──┐
fetcher (2019.csv.gz) ──┼──> mpsc channel (bounded) ──> writer ──> out/data.csv
fetcher (2020.csv.gz) ──┘
```

1. `main` loads the config and creates a bounded `tokio::sync::mpsc` channel.
2. The coordinator spawns one Tokio task per URL. Each task streams the HTTP body
   through gzip decompression and CSV parsing, without loading the whole file into memory.
3. The writer receives the rows and writes them in order of arrival.
4. When all fetchers are done, the writer drains the channel and the program exits.

## What it demonstrates

| Concept | Where |
| --- | --- |
| Spawning tasks and awaiting their `JoinHandle`s | `FetcherCoordinator::pump_all` |
| Running two futures concurrently with `join!` | `start_process` |
| Streaming I/O with async readers | `FetcherInstance::pump` |
| Backpressure: `send().await` waits while the channel is full | `FetcherInstance::pump` |
| Shutdown through ownership | `pump_all(self)`, `WriterProcess::pull(self)` |
| Error types with `thiserror` | `error.rs`, `config.rs` |
| (De)serialization with `serde` | `model.rs`, `config.rs` |

Shutdown needs no explicit signal. `pump_all` takes `self` by value and moves each
fetcher, including its `Sender`, into its task. When the last task ends, the last
`Sender` is dropped, `recv()` returns `None`, and the writer finishes. If the
coordinator kept a `Sender` alive, the program would never exit.

## Getting started

You need Rust 1.88 or later (edition 2024).

The default config loads the years 2018 to 2026 and produces several gigabytes of
output. For a quick first run, save this as `config/small.yml`:

```yaml
target_file: out/small.csv
input_files:
  - https://www.ncei.noaa.gov/pub/data/ghcn/daily/by_year/1800.csv.gz
  - https://www.ncei.noaa.gov/pub/data/ghcn/daily/by_year/1801.csv.gz
  - https://www.ncei.noaa.gov/pub/data/ghcn/daily/by_year/1802.csv.gz
buffer: 1024
```

```sh
cargo run -- config/small.yml
```

To load the full default set, use a release build:

```sh
cargo run --release
```

## Configuration

The program reads `config/config.yml`, or the file passed as the first argument.

| Key | Meaning |
| --- | --- |
| `input_files` | URLs of the gzipped CSV files, one fetcher per entry |
| `target_file` | Output path; missing directories are created and an existing file is overwritten |
| `buffer` | Channel capacity in rows; must be at least 1 |

## Output

```csv
source,station_id,date,element,value,m_flag,q_flag,s_flag,obs_time
1800.csv.gz,ITE00100554,18000101,TMAX,-75,,,E,
1800.csv.gz,ITE00100554,18000101,TMIN,-148,,,E,
```

`source` is the name of the input file. The other columns are taken unchanged from
GHCN-Daily and described in NOAA's
[by_year documentation](https://www.ncei.noaa.gov/pub/data/ghcn/daily/by_year/readme-by_year.txt).
Rows from different files can be interleaved, and their order can differ between runs.

## Error handling

If one fetcher fails, the others continue. The program prints each error and exits
with code 1 at the end. Rows received before the failure stay in the output file.
If the writer fails, all fetchers stop.

## Project structure

```text
config/config.yml   default configuration
src/main.rs         setup and wiring
src/config.rs       YAML configuration
src/fetcher.rs      coordinator and fetchers
src/writer.rs       CSV writer
src/model.rs        DataRow, one observation
src/error.rs        error type
```
