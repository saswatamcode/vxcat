use std::collections::BTreeMap;
use std::sync::Arc;

use futures::StreamExt;
use object_store::ObjectMeta;
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use object_store::PutMode;
use object_store::PutOptions;
use object_store::UpdateVersion;
use object_store::path::Path;
use url::Url;

use crate::error::Error;
use crate::error::Result;
use crate::error::is_not_found;
use crate::error::is_object_conflict;

/// An object-store prefix addressed by a URL.
///
/// `store` is rooted at the bucket (or at the file URL's directory). `prefix`
/// is the key prefix inside that store. `url` has no trailing slash and is the
/// base for absolute Iceberg URIs.
pub struct StoreRoot {
    pub store: Arc<dyn ObjectStore>,
    pub prefix: Path,
    pub url: String,
}

#[derive(Clone, Debug)]
pub struct ListedObject {
    /// Key relative to [`StoreRoot::url`], using `/` separators.
    pub rel: String,
    pub meta: ObjectMeta,
}

impl StoreRoot {
    pub fn parse(raw: &str) -> Result<Self> {
        let url = Url::parse(raw).or_else(|_| Url::parse(&format!("file://{raw}")))?;
        let scheme = url.scheme();
        match scheme {
            "file" => parse_file(&url),
            "s3" | "s3a" => parse_bucket(&url, "s3", BucketKind::S3),
            "gs" => parse_bucket(&url, "gs", BucketKind::Gcs),
            "az" | "azure" => parse_bucket(&url, "az", BucketKind::Azure),
            other => Err(Error::msg(format!(
                "unsupported object store scheme '{other}' in {raw}; use file://, s3://, gs://, or az://"
            ))),
        }
    }

    pub fn key(&self, rel: &str) -> Result<Path> {
        let rel = rel.trim_start_matches('/');
        if self.prefix.as_ref().is_empty() {
            return Path::parse(rel).map_err(|err| Error::msg(err.to_string()));
        }
        if rel.is_empty() {
            return Ok(self.prefix.clone());
        }
        Path::parse(format!("{}/{}", self.prefix.as_ref(), rel))
            .map_err(|err| Error::msg(err.to_string()))
    }

    pub fn uri(&self, rel: &str) -> String {
        let rel = rel.trim_start_matches('/');
        if rel.is_empty() {
            self.url.clone()
        } else {
            format!("{}/{}", self.url, rel)
        }
    }

    pub async fn list(&self) -> Result<Vec<ListedObject>> {
        let prefix = if self.prefix.as_ref().is_empty() {
            None
        } else {
            Some(&self.prefix)
        };
        let mut listed = Vec::new();
        let mut stream = self.store.list(prefix);
        while let Some(item) = stream.next().await {
            let meta = item?;
            let Some(rel) = relative_key(&self.prefix, &meta.location) else {
                continue;
            };
            listed.push(ListedObject { rel, meta });
        }
        Ok(listed)
    }

    pub async fn get(&self, rel: &str) -> Result<Option<Got>> {
        match self.store.get(&self.key(rel)?).await {
            Ok(result) => {
                let e_tag = result.meta.e_tag.clone();
                let bytes = result.bytes().await?;
                Ok(Some(Got { bytes, e_tag }))
            }
            Err(err) if is_not_found(&err) => Ok(None),
            Err(err) => Err(err.into()),
        }
    }

    pub async fn put(&self, rel: &str, bytes: Vec<u8>) -> Result<()> {
        self.store.put(&self.key(rel)?, bytes.into()).await?;
        Ok(())
    }

    pub async fn put_create(&self, rel: &str, bytes: Vec<u8>) -> Result<()> {
        let opts = PutOptions {
            mode: PutMode::Create,
            ..PutOptions::default()
        };
        match self
            .store
            .put_opts(&self.key(rel)?, bytes.into(), opts)
            .await
        {
            Ok(_) => Ok(()),
            Err(err) if is_object_conflict(&err) => Err(Error::Conflict),
            Err(err) => Err(err.into()),
        }
    }

    pub async fn put_update(&self, rel: &str, bytes: Vec<u8>, e_tag: Option<String>) -> Result<()> {
        let mode = match e_tag {
            Some(e_tag) => PutMode::Update(UpdateVersion {
                e_tag: Some(e_tag),
                version: None,
            }),
            None => PutMode::Create,
        };
        let opts = PutOptions {
            mode,
            ..PutOptions::default()
        };
        let key = self.key(rel)?;
        match self.store.put_opts(&key, bytes.clone().into(), opts).await {
            Ok(_) => Ok(()),
            Err(err) if is_object_conflict(&err) => Err(Error::Conflict),
            // file:// returns etags but rejects conditional writes. Overwrite
            // the pointer; concurrent writers are not detected on that store.
            Err(object_store::Error::NotImplemented { .. }) => {
                self.store.put(&key, bytes.into()).await?;
                Ok(())
            }
            Err(err) => Err(err.into()),
        }
    }
}

pub struct Got {
    pub bytes: bytes::Bytes,
    pub e_tag: Option<String>,
}

fn relative_key(prefix: &Path, full: &Path) -> Option<String> {
    let full = full.as_ref();
    let prefix = prefix.as_ref().trim_matches('/');
    let rel = if prefix.is_empty() {
        full
    } else {
        let rest = full.strip_prefix(prefix)?.strip_prefix('/')?;
        if rest.is_empty() {
            return None;
        }
        rest
    };
    if rel.is_empty() {
        None
    } else {
        Some(rel.to_string())
    }
}

enum BucketKind {
    S3,
    Gcs,
    Azure,
}

fn parse_file(url: &Url) -> Result<StoreRoot> {
    let path = url
        .to_file_path()
        .map_err(|_| Error::msg(format!("invalid file URL {url}")))?;
    if path.as_os_str().is_empty() {
        return Err(Error::msg("file URL is missing a path"));
    }
    let store = object_store::local::LocalFileSystem::new_with_prefix(&path)
        .map_err(|err| Error::msg(format!("local store {path:?}: {err}")))?;
    let url = url.to_string().trim_end_matches('/').to_string();
    Ok(StoreRoot {
        store: Arc::new(store),
        prefix: Path::from(""),
        url,
    })
}

fn parse_bucket(url: &Url, scheme: &str, kind: BucketKind) -> Result<StoreRoot> {
    let bucket = url
        .host_str()
        .filter(|host| !host.is_empty())
        .ok_or_else(|| Error::msg(format!("{url} is missing a bucket")))?
        .to_string();
    let prefix = url.path().trim_matches('/');
    let store: Arc<dyn ObjectStore> = match kind {
        BucketKind::S3 => Arc::new(
            object_store::aws::AmazonS3Builder::from_env()
                .with_bucket_name(&bucket)
                .build()
                .map_err(|err| Error::msg(format!("s3 bucket {bucket}: {err}")))?,
        ),
        BucketKind::Gcs => Arc::new(
            object_store::gcp::GoogleCloudStorageBuilder::from_env()
                .with_bucket_name(&bucket)
                .build()
                .map_err(|err| Error::msg(format!("gs bucket {bucket}: {err}")))?,
        ),
        BucketKind::Azure => Arc::new(
            object_store::azure::MicrosoftAzureBuilder::from_env()
                .with_container_name(&bucket)
                .build()
                .map_err(|err| Error::msg(format!("azure container {bucket}: {err}")))?,
        ),
    };
    let url = if prefix.is_empty() {
        format!("{scheme}://{bucket}")
    } else {
        format!("{scheme}://{bucket}/{prefix}")
    };
    let prefix = if prefix.is_empty() {
        Path::from("")
    } else {
        Path::parse(prefix).map_err(|err| Error::msg(err.to_string()))?
    };
    Ok(StoreRoot { store, prefix, url })
}

/// Identity of a listed object. Size and mtime are included because some
/// stores do not return an etag for local or overwritten keys.
pub fn fingerprint(meta: &ObjectMeta) -> String {
    format!(
        "{}:{}:{}",
        meta.e_tag.as_deref().unwrap_or(""),
        meta.size,
        meta.last_modified.timestamp_millis()
    )
}

pub fn is_vortex_data(rel: &str) -> bool {
    if rel.starts_with("metadata/")
        || rel.starts_with("catalog/")
        || rel.contains("/metadata/")
        || rel.contains("/catalog/")
    {
        return false;
    }
    rel.rsplit('/')
        .next()
        .unwrap_or(rel)
        .to_ascii_lowercase()
        .ends_with(".vortex")
}

/// Hive-style `key=value` directory segments, percent-decoded.
pub fn hive_partitions(rel: &str) -> BTreeMap<String, String> {
    let mut parts = Vec::new();
    for segment in rel.split('/') {
        parts.push(segment);
    }
    parts.pop();
    let mut out = BTreeMap::new();
    for segment in parts {
        let Some((key, value)) = segment.split_once('=') else {
            continue;
        };
        if key.is_empty()
            || !key
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
        {
            continue;
        }
        let decoded = percent_encoding::percent_decode_str(value)
            .decode_utf8_lossy()
            .into_owned();
        out.insert(key.to_string(), decoded);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::hive_partitions;
    use super::is_vortex_data;

    #[test]
    fn skips_catalog_output_and_keeps_data_files() {
        assert!(is_vortex_data("region=us/part-000.vortex"));
        assert!(is_vortex_data("nested/A.VORTEX"));
        assert!(!is_vortex_data("metadata/v1.metadata.json"));
        assert!(!is_vortex_data("catalog/columns-1.vortex"));
        assert!(!is_vortex_data("region=us/notes.txt"));
    }

    #[test]
    fn parses_hive_segments() {
        let parts = hive_partitions("region=us/year=2024/part.vortex");
        assert_eq!(parts.get("region").map(String::as_str), Some("us"));
        assert_eq!(parts.get("year").map(String::as_str), Some("2024"));
        let encoded = hive_partitions("region=a%2Fb/part.vortex");
        assert_eq!(encoded.get("region").map(String::as_str), Some("a/b"));
    }
}
