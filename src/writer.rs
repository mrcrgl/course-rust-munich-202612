use std::path::Path;

use tokio::{fs, io::BufWriter, sync::mpsc};

use crate::error::Error;
use crate::model::DataRow;

pub struct WriterProcess {
    target_file: String,
    receiver: mpsc::Receiver<DataRow>,
}

impl WriterProcess {
    pub fn new(target_file: String, receiver: mpsc::Receiver<DataRow>) -> Self {
        Self {
            target_file,
            receiver,
        }
    }

    /// Writes every received row to the target file in arrival order.
    /// Returns once all senders are dropped and the channel is drained.
    pub async fn pull(mut self) -> Result<u64, Error> {
        if let Some(dir) = Path::new(&self.target_file).parent() {
            fs::create_dir_all(dir)
                .await
                .map_err(|err| Error::Write(format!("create dir {}: {err}", dir.display())))?;
        }

        let file = fs::File::create(&self.target_file)
            .await
            .map_err(|err| Error::Write(format!("create {}: {err}", self.target_file)))?;

        let mut csv = csv_async::AsyncWriterBuilder::new()
            .has_headers(true)
            .create_serializer(BufWriter::new(file));

        let mut count: u64 = 0;
        while let Some(row) = self.receiver.recv().await {
            csv.serialize(&row)
                .await
                .map_err(|err| Error::Write(format!("row {count}: {err}")))?;
            count += 1;
        }

        csv.flush()
            .await
            .map_err(|err| Error::Write(format!("flush {}: {err}", self.target_file)))?;

        Ok(count)
    }
}
