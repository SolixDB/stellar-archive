use bytes::Bytes;
use md5::Md5;
use object_store::ObjectStoreExt;
use object_store::http::{HttpBuilder, HttpStore};
use object_store::path::Path;
use serde::Deserialize;
use sha2::Digest;

use crate::error::{Error, Result};
use crate::ledgers::hex;

pub const PUBNET_URL: &str =
    "https://aws-public-blockchain.s3.us-east-2.amazonaws.com/v1.1/stellar/ledgers/pubnet";
pub const PUBNET_PASSPHRASE: &str = "Public Global Stellar Network ; September 2015";

/// The fields of the lake's `.config.json` that decide object keys and contents.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Config {
    network_passphrase: String,
    compression: String,
    ledgers_per_batch: u32,
    batches_per_partition: u32,
}

pub struct Lake {
    http: HttpStore,
    passphrase: String,
    /// Ledgers per partition folder; 1 = no folders.
    partition: u32,
}

impl Lake {
    /// Reads and checks the lake's `.config.json`; fails before any ledger is fetched.
    pub async fn connect(url: &str, passphrase: &str) -> Result<Self> {
        let http = HttpBuilder::new().with_url(url).build()?;
        let config = http.get(&Path::from(".config.json")).await?.bytes().await?;
        let partition = check_config(&config, passphrase)?;
        Ok(Self {
            http,
            passphrase: passphrase.into(),
            partition,
        })
    }

    pub fn passphrase(&self) -> &str {
        &self.passphrase
    }

    /// `FC18F9FF--65472000-65535999/FC18F2E8--65473815.xdr.zst`: prefixes count down from u32::MAX.
    pub fn object_key(&self, ledger: u32) -> String {
        let prefix = |start: u32| format!("{:08X}", u32::MAX - start);
        let object = format!("{}--{ledger}.xdr.zst", prefix(ledger));
        if self.partition == 1 {
            return object;
        }
        let start = ledger - ledger % self.partition;
        let end = start.saturating_add(self.partition - 1);
        format!("{}--{start}-{end}/{object}", prefix(start))
    }

    /// Whether the lake has the ledger, without downloading it.
    pub async fn exists(&self, ledger: u32) -> Result<bool> {
        match self.http.head(&Path::from(self.object_key(ledger))).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    /// The ledger's object, byte for byte, or None if the lake doesn't have it.
    pub async fn fetch(&self, ledger: u32) -> Result<Option<Bytes>> {
        // 1. Fetch; whether a missing ledger is an error is the caller's call.
        let got = match self.http.get(&Path::from(self.object_key(ledger))).await {
            Ok(got) => got,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let etag = got
            .meta
            .e_tag
            .clone()
            .map(|e| e.trim_matches('"').to_string());
        let record = got.bytes().await?;
        // 2. The lake's ETag is the object's MD5: proves we got the bytes it stored.
        let md5 = hex(&Md5::digest(&record));
        if etag.as_deref() != Some(md5.as_str()) {
            return Err(Error::Md5Mismatch {
                ledger,
                got: md5,
                etag: etag.unwrap_or_default(),
            });
        }
        Ok(Some(record))
    }
}

/// Ledgers per partition, if the lake is the network we pack and stores what the format copies.
fn check_config(json: &[u8], passphrase: &str) -> Result<u32> {
    let bad = |reason: String| Error::Lake(reason);
    let config: Config =
        serde_json::from_slice(json).map_err(|e| bad(format!(".config.json: {e}")))?;
    if config.network_passphrase != passphrase {
        return Err(bad(format!(
            "lake is {:?}, expected {passphrase:?}",
            config.network_passphrase
        )));
    }
    if config.compression != "zstd" {
        return Err(bad(format!(
            "compression {:?}, expected zstd",
            config.compression
        )));
    }
    // Records are lake objects copied unchanged and must hold exactly one ledger (docs/format.md).
    if config.ledgers_per_batch != 1 {
        return Err(bad(format!(
            "{} ledgers per object; the archive copies one-ledger objects only",
            config.ledgers_per_batch
        )));
    }
    if config.batches_per_partition == 0 {
        return Err(bad("batchesPerPartition is 0".into()));
    }
    Ok(config.batches_per_partition)
}

#[cfg(test)]
mod tests {
    use super::*;

    const PUBNET: &str = r#"{"networkPassphrase":"Public Global Stellar Network ; September 2015","version":"1.0","compression":"zstd","ledgersPerBatch":1,"batchesPerPartition":64000}"#;

    fn lake(partition: u32) -> Lake {
        Lake {
            http: HttpBuilder::new().with_url(PUBNET_URL).build().unwrap(),
            passphrase: PUBNET_PASSPHRASE.into(),
            partition,
        }
    }

    #[test]
    fn keys_match_the_lake() {
        // Keys as listed in the pubnet lake.
        let lake = lake(check_config(PUBNET.as_bytes(), PUBNET_PASSPHRASE).unwrap());
        for (ledger, key) in [
            (
                65473815,
                "FC18F9FF--65472000-65535999/FC18F2E8--65473815.xdr.zst",
            ),
            (
                65472000,
                "FC18F9FF--65472000-65535999/FC18F9FF--65472000.xdr.zst",
            ),
            (
                65535999,
                "FC18F9FF--65472000-65535999/FC180000--65535999.xdr.zst",
            ),
            (
                65536000,
                "FC17FFFF--65536000-65599999/FC17FFFF--65536000.xdr.zst",
            ),
            (2, "FFFFFFFF--0-63999/FFFFFFFD--2.xdr.zst"),
        ] {
            assert_eq!(lake.object_key(ledger), key);
        }
    }

    #[test]
    fn no_partition_folder_and_no_overflow() {
        assert_eq!(lake(1).object_key(65473815), "FC18F2E8--65473815.xdr.zst");
        assert_eq!(
            lake(64000).object_key(u32::MAX),
            "0000D7FF--4294912000-4294967295/00000000--4294967295.xdr.zst"
        );
    }

    #[test]
    fn rejects_lakes_the_archive_cannot_copy() {
        for (from, to) in [
            ("Public Global Stellar Network", "Test SDF Network"),
            (r#""zstd""#, r#""gzip""#),
            (r#""ledgersPerBatch":1"#, r#""ledgersPerBatch":64"#),
            (
                r#""batchesPerPartition":64000"#,
                r#""batchesPerPartition":0"#,
            ),
            ("64000}", "-1}"),
        ] {
            let json = PUBNET.replace(from, to);
            assert_ne!(json, PUBNET, "{from}");
            assert!(
                matches!(
                    check_config(json.as_bytes(), PUBNET_PASSPHRASE),
                    Err(Error::Lake(_))
                ),
                "{to}"
            );
        }
    }
}
