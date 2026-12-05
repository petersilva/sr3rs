//
// This file is part of sr3rs a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

use crate::message::Message;
use crate::transfer::Transfer;
use crate::utils::redact_url;
use async_trait::async_trait;
use std::path::Path;
use tokio::io::AsyncWriteExt;
use futures_util::StreamExt;

pub struct HttpTransfer {
    client: reqwest::Client,
}

impl HttpTransfer {
    pub fn new() -> Self {
        Self {
            client: reqwest::Client::new(),
        }
    }
}

#[async_trait]
impl Transfer for HttpTransfer {
    async fn get(&self, msg: &Message, local_file: &Path) -> anyhow::Result<u64> {
        let base = if msg.base_url.ends_with('/') {
            msg.base_url.clone()
        } else {
            format!("{}/", msg.base_url)
        };
        let rel = msg.rel_path.trim_start_matches('/');
        let url = format!("{}{}", base, rel);
        log::debug!("HTTP GET: {}", redact_url(&url));

        let response = self.client.get(&url).send().await?;
        if !response.status().is_success() {
            anyhow::bail!("HTTP request failed with status: {}", response.status());
        }

        // Ensure parent directory exists
        if let Some(parent) = local_file.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }

        let mut file = tokio::fs::File::create(local_file).await?;
        let mut downloaded: u64 = 0;
        let mut stream = response.bytes_stream();

        while let Some(item) = stream.next().await {
            let chunk = item?;
            file.write_all(&chunk).await?;
            downloaded += chunk.len() as u64;
        }

        file.flush().await?;
        Ok(downloaded)
    }

    async fn put(&self, _msg: &Message, _local_file: &Path, _remote_file: &str) -> anyhow::Result<u64> {
        anyhow::bail!("HTTP PUT not implemented")
    }

    async fn mkdir(&self, _remote_dir: &str) -> anyhow::Result<()> {
        // HTTP doesn't usually have a standard mkdir that we use.
        // WebDAV MKCOL exists but standard Sarracenia HTTP ignores it.
        Ok(())
    }
}
