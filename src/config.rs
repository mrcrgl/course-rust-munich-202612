use tokio::{fs, io};

#[derive(Debug, serde::Deserialize)]
pub struct Config {
    pub input_files: Vec<String>,
    pub target_file: String,
    pub buffer: usize,
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigurationError {
    #[error("failed to load config: {0}")]
    File(#[from] io::Error),

    #[error("invalid content: {0}")]
    InvalidContent(#[from] serde_yaml::Error),
}

impl Config {
    pub async fn read_from_file(path: &str) -> Result<Config, ConfigurationError> {
        let config_contents = fs::read_to_string(path).await?;
        let config = serde_yaml::from_str(&config_contents)?;

        Ok(config)
    }
}
