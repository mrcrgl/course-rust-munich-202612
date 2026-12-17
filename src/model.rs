use serde::{Deserialize, Serialize};

/// One observation of the GHCN-Daily "by_year" CSV files:
/// `ID,DATE,ELEMENT,DATA_VALUE,M_FLAG,Q_FLAG,S_FLAG,OBS_TIME`
#[derive(Debug, Deserialize, Serialize)]
pub struct DataRow {
    /// Input file the row came from. Not part of the input CSV, set by the fetcher.
    #[serde(skip_deserializing)]
    pub source: String,
    pub station_id: String,
    /// Date as `YYYYMMDD`.
    pub date: String,
    /// Element type, e.g. `TMAX`, `TMIN`, `PRCP`.
    pub element: String,
    pub value: i32,
    pub m_flag: Option<String>,
    pub q_flag: Option<String>,
    pub s_flag: Option<String>,
    /// Observation time as `HHMM`.
    pub obs_time: Option<String>,
}
