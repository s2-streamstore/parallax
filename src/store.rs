//! S2 is the lab bench. Every experiment is one ordered journal stream, and
//! every channel is materialized as its own stream so it can be read or
//! tailed directly with S2 tools.
//!
//! Layout inside the basin:
//!   x/<id>/log          the journal: every event, totally ordered
//!   x/<id>/ch/<name>    one stream per channel, posts only, derived from the log

use std::{path::PathBuf, time::Duration};

use futures::StreamExt;
use s2_sdk::{
    S2, S2Basin, S2Stream,
    types::{
        AppendInput, AppendRecord, AppendRecordBatch, BasinConfig, BasinName, BasinReconfiguration,
        CreateBasinInput, ListAllStreamsInput, ReadFrom, ReadInput, ReadLimits, ReadStart,
        ReadStop, ReconfigureBasinInput, S2Error,
    },
};
use serde::{Serialize, de::DeserializeOwned};

use crate::{
    config::Config,
    error::{Error, Result},
};

pub const LOCAL_BASIN: &str = "parallax-lab";

#[derive(Clone)]
pub struct Store {
    pub basin: S2Basin,
    pub basin_name: String,
    pub local: bool,
}

/// One record read back from a stream.
#[derive(Debug, Clone)]
pub struct Record<T> {
    pub seq: u64,
    pub timestamp: u64,
    pub value: T,
}

impl Store {
    /// Where experiments live, for people: basin name and whether it is local.
    pub fn label(&self) -> String {
        if self.local {
            format!("{} (local S2 Lite)", self.basin_name)
        } else {
            self.basin_name.clone()
        }
    }

    /// Use the configured S2 basin when there is one, otherwise the local
    /// disk-backed S2 Lite under `PARALLAX_HOME` (default `~/.parallax`).
    pub async fn open(config: &Config, basin: Option<&str>, force_local: bool) -> Result<Self> {
        let cloud = basin.or(config.s2.basin.as_deref());
        if let (false, Some(name), Some(_)) = (force_local, cloud, &config.s2.access_token) {
            let s2 = client(config)?;
            return Ok(Self {
                basin: s2.basin(parse_basin(name)?),
                basin_name: name.to_owned(),
                local: false,
            });
        }
        let port = crate::lite::ensure().await?;
        let mut local = Config::default();
        let endpoint = format!("http://127.0.0.1:{port}");
        local.s2.account_endpoint = Some(endpoint.clone());
        local.s2.basin_endpoint = Some(endpoint);
        local.s2.access_token = Some("local".into());
        let s2 = client(&local)?;
        ensure_basin(&s2, LOCAL_BASIN).await?;
        Ok(Self {
            basin: s2.basin(parse_basin(LOCAL_BASIN)?),
            basin_name: LOCAL_BASIN.into(),
            local: true,
        })
    }

    pub fn stream(&self, name: &str) -> Result<S2Stream> {
        Ok(self.basin.stream(
            name.parse()
                .map_err(|e| Error::Invalid(format!("bad stream name {name:?}: {e:?}")))?,
        ))
    }

    pub async fn tail(&self, name: &str) -> Result<u64> {
        match self.stream(name)?.check_tail().await {
            Ok(p) => Ok(p.seq_num),
            Err(S2Error::Server(e)) if e.code == "stream_not_found" => Ok(0),
            Err(e) => Err(e.into()),
        }
    }

    /// Append values. With `expect`, the append only succeeds if the stream
    /// tail is exactly that sequence number (S2 compare-and-append), which
    /// makes concurrent writers fail loudly instead of interleaving silently.
    pub async fn append<T: Serialize>(
        &self,
        name: &str,
        values: &[T],
        expect: Option<u64>,
    ) -> Result<std::result::Result<u64, u64>> {
        let records = values
            .iter()
            .map(|v| {
                let body = serde_json::to_vec(v)?;
                AppendRecord::new(body).map_err(|e| Error::Invalid(e.to_string()))
            })
            .collect::<Result<Vec<_>>>()?;
        let batch =
            AppendRecordBatch::try_from_iter(records).map_err(|e| Error::Invalid(e.to_string()))?;
        let mut input = AppendInput::new(batch);
        if let Some(seq) = expect {
            input = input.with_match_seq_num(seq);
        }
        match self.stream(name)?.append(input).await {
            Ok(ack) => Ok(Ok(ack.start.seq_num)),
            Err(S2Error::AppendConditionFailed(_)) => Ok(Err(self.tail(name).await?)),
            Err(e) => Err(e.into()),
        }
    }

    /// Read every record from `from` up to the current tail.
    pub async fn read_all<T: DeserializeOwned>(
        &self,
        name: &str,
        from: u64,
    ) -> Result<Vec<Record<T>>> {
        let stream = self.stream(name)?;
        let mut out = vec![];
        let mut next = from;
        loop {
            let input = ReadInput::new()
                .with_start(ReadStart::new().with_from(ReadFrom::SeqNum(next)))
                .with_stop(ReadStop::new().with_wait(0));
            let batch = match stream.read(input).await {
                Ok(b) => b,
                Err(S2Error::ReadUnwritten(_)) => break,
                Err(S2Error::Server(e)) if e.code == "stream_not_found" => break,
                Err(e) => return Err(e.into()),
            };
            if batch.records.is_empty() {
                break;
            }
            for r in batch.records {
                next = r.seq_num + 1;
                out.push(Record {
                    seq: r.seq_num,
                    timestamp: r.timestamp,
                    value: serde_json::from_slice(&r.body).map_err(|e| {
                        Error::Invalid(format!("corrupt record {name}#{}: {e}", r.seq_num))
                    })?,
                });
            }
        }
        Ok(out)
    }

    /// Read the last record of a stream, if any.
    pub async fn last<T: DeserializeOwned>(&self, name: &str) -> Result<Option<Record<T>>> {
        let tail = self.tail(name).await?;
        if tail == 0 {
            return Ok(None);
        }
        let input = ReadInput::new()
            .with_start(ReadStart::new().with_from(ReadFrom::SeqNum(tail - 1)))
            .with_stop(
                ReadStop::new()
                    .with_limits(ReadLimits::new().with_count(1))
                    .with_wait(0),
            );
        let batch = self.stream(name)?.read(input).await?;
        Ok(match batch.records.into_iter().next() {
            Some(r) => Some(Record {
                seq: r.seq_num,
                timestamp: r.timestamp,
                value: serde_json::from_slice(&r.body)?,
            }),
            None => None,
        })
    }

    /// Follow a stream live with an S2 read session, calling `each` per record.
    pub async fn follow<T: DeserializeOwned>(
        &self,
        name: &str,
        from: u64,
        mut each: impl FnMut(Record<T>) -> Result<()>,
    ) -> Result<()> {
        let input = ReadInput::new().with_start(ReadStart::new().with_from(ReadFrom::SeqNum(from)));
        let mut session = self.stream(name)?.read_session(input).await?;
        while let Some(batch) = session.next().await {
            for r in batch?.records {
                each(Record {
                    seq: r.seq_num,
                    timestamp: r.timestamp,
                    value: serde_json::from_slice(&r.body)?,
                })?;
            }
        }
        Ok(())
    }

    /// Stream names under a prefix.
    pub async fn list(&self, prefix: &str) -> Result<Vec<String>> {
        let input = ListAllStreamsInput::new().with_prefix(
            prefix
                .parse()
                .map_err(|e| Error::Invalid(format!("bad prefix {prefix:?}: {e:?}")))?,
        );
        let mut names = vec![];
        let mut listing = self.basin.list_all_streams(input);
        while let Some(info) = listing.next().await {
            let info = info?;
            if info.deleted_at.is_none() {
                names.push(info.name.to_string());
            }
        }
        Ok(names)
    }
}

fn parse_basin(name: &str) -> Result<BasinName> {
    name.parse()
        .map_err(|e| Error::Config(format!("bad basin name {name:?}: {e:?}")))
}

pub fn client(config: &Config) -> Result<S2> {
    let token = config.s2.access_token.as_deref().ok_or_else(|| {
        Error::Config("S2 access token not set (S2_ACCESS_TOKEN or config file)".into())
    })?;
    let mut s2 = s2_sdk::types::S2Config::new(token);
    match (&config.s2.account_endpoint, &config.s2.basin_endpoint) {
        (Some(a), Some(b)) => {
            let endpoints = s2_sdk::types::S2Endpoints::new(
                s2_sdk::types::AccountEndpoint::new(a).map_err(|e| Error::Config(e.to_string()))?,
                s2_sdk::types::BasinEndpoint::new(b).map_err(|e| Error::Config(e.to_string()))?,
            )
            .map_err(|e| Error::Config(e.to_string()))?;
            s2 = s2.with_endpoints(endpoints);
        }
        (None, None) => {}
        _ => {
            return Err(Error::Config(
                "set both S2_ACCOUNT_ENDPOINT and S2_BASIN_ENDPOINT, or neither".into(),
            ));
        }
    }
    S2::new(s2).map_err(|e| Error::Config(e.to_string()))
}

/// Create the basin with streams created on first append and first read.
pub async fn ensure_basin(s2: &S2, name: &str) -> Result<()> {
    let config = BasinConfig::new()
        .with_create_stream_on_append(true)
        .with_create_stream_on_read(true);
    match s2
        .create_basin(CreateBasinInput::new(parse_basin(name)?).with_config(config))
        .await
    {
        Ok(_) => Ok(()),
        Err(S2Error::Server(e)) if e.code == "resource_already_exists" => {
            let re = BasinReconfiguration::new()
                .with_create_stream_on_append(true)
                .with_create_stream_on_read(true);
            s2.reconfigure_basin(ReconfigureBasinInput::new(parse_basin(name)?, re))
                .await?;
            Ok(())
        }
        Err(e) => Err(e.into()),
    }
}

pub fn home() -> PathBuf {
    std::env::var_os("PARALLAX_HOME")
        .map(PathBuf::from)
        .or_else(|| dirs::home_dir().map(|h| h.join(".parallax")))
        .unwrap_or_else(|| PathBuf::from(".parallax"))
}

pub async fn wait_port(port: u16, tries: usize) -> bool {
    for _ in 0..tries {
        if tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .is_ok()
        {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    false
}
