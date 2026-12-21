//! Picks the object store from a URL so the same binary writes to a local folder in development
//! and to S3 in AWS:  file:///data/lake   |   s3://my-bucket/some/prefix   |   memory://
//!
//! For s3://, credentials and region come from the standard AWS environment
//! (AWS_REGION, ECS task role / EC2 instance profile, or AWS_ACCESS_KEY_ID etc. for local tests).
//!
//! The sink always writes through a throttle whose upload delay can change at runtime (zero, the
//! normal case, means no delay). A non-zero delay is a deliberately slow store: it is how
//! backpressure is tested (UPLOAD_DELAY_MS) and demoed (the web app's slow-storage button).

use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use object_store::aws::AmazonS3Builder;
use object_store::local::LocalFileSystem;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::throttle::{ThrottleConfig, ThrottledStore};
use object_store::ObjectStore;
use url::Url;

/// The real store behind an adjustable upload delay.
pub type Store = ThrottledStore<Arc<dyn ObjectStore>>;

pub fn open(url: &str, upload_delay: Duration) -> Result<(Arc<Store>, Path)> {
    let (inner, prefix) = open_plain(url)?;
    let config = ThrottleConfig {
        wait_put_per_call: upload_delay,
        ..ThrottleConfig::default()
    };
    Ok((Arc::new(ThrottledStore::new(inner, config)), prefix))
}

/// Changes the delay for uploads that start from now on.
pub fn set_upload_delay(store: &Store, delay: Duration) {
    store.config_mut(|c| c.wait_put_per_call = delay);
}

fn open_plain(url: &str) -> Result<(Arc<dyn ObjectStore>, Path)> {
    let u = Url::parse(url).with_context(|| format!("invalid OUTPUT_URL '{url}'"))?;
    match u.scheme() {
        "s3" => {
            let bucket = u.host_str().context("s3:// URL needs a bucket name")?;
            let store = AmazonS3Builder::from_env()
                .with_bucket_name(bucket)
                .build()
                .context("configuring S3 client")?;
            Ok((Arc::new(store), prefix_of(&u)))
        }
        "file" => {
            let dir = u.to_file_path().map_err(|_| anyhow!("invalid file:// URL '{url}'"))?;
            std::fs::create_dir_all(&dir).with_context(|| format!("creating {}", dir.display()))?;
            Ok((Arc::new(LocalFileSystem::new_with_prefix(&dir)?), Path::default()))
        }
        "memory" => Ok((Arc::new(InMemory::new()), Path::default())),
        other => bail!("unsupported OUTPUT_URL scheme '{other}' (use file://, s3:// or memory://)"),
    }
}

fn prefix_of(u: &Url) -> Path {
    let p = u.path().trim_matches('/');
    if p.is_empty() {
        Path::default()
    } else {
        Path::from(p)
    }
}
