//
// This file is part of sr3rs a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

use crate::block::Blocks;
use crate::message::Message;
use crate::transfer::Transfer;
use crate::utils::redact_url;
use async_trait::async_trait;
use futures_util::StreamExt;
use std::path::Path;
use tokio::io::AsyncWriteExt;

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

        let block_range = Blocks::from_message(msg)?
            .filter(|blocks| blocks.method == "inplace")
            .and_then(|blocks| blocks.number.map(|number| (blocks, number)));
        let range = match block_range {
            Some((blocks, number)) if number >= 0 => Some(blocks.range(number as u64)?),
            Some(_) => anyhow::bail!("in-place block number must be non-negative"),
            None => None,
        };

        let mut request = self.client.get(&url);
        if let Some((offset, length)) = range {
            if length == 0 {
                anyhow::bail!("in-place block has zero length");
            }
            let end = offset
                .checked_add(length - 1)
                .ok_or_else(|| anyhow::anyhow!("HTTP byte range overflow"))?;
            request = request.header(reqwest::header::RANGE, format!("bytes={}-{}", offset, end));
        }

        let response = request.send().await?;
        if let Some((offset, length)) = range {
            if response.status() != reqwest::StatusCode::PARTIAL_CONTENT {
                anyhow::bail!(
                    "HTTP server did not honor requested byte range {}+{} (status {})",
                    offset,
                    length,
                    response.status()
                );
            }
            let expected_end = offset + length - 1;
            let content_range = response
                .headers()
                .get(reqwest::header::CONTENT_RANGE)
                .ok_or_else(|| anyhow::anyhow!("HTTP range response is missing Content-Range"))?
                .to_str()
                .unwrap_or_default();
            let expected_prefix = format!("bytes {}-{}/", offset, expected_end);
            if !content_range.starts_with(&expected_prefix) {
                anyhow::bail!(
                    "HTTP Content-Range '{}' did not match requested range {}-{}",
                    content_range,
                    offset,
                    expected_end
                );
            }
        } else if !response.status().is_success() {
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
        if let Some((offset, length)) = range {
            if downloaded != length {
                anyhow::bail!("HTTP range {}+{} returned {} bytes", offset, length, downloaded);
            }
        }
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::block::{BlockManifestEntry, Blocks};
    use std::collections::BTreeMap;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn get_requests_and_writes_only_the_inplace_block_range() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut chunk = [0u8; 1024];
            loop {
                let count = socket.read(&mut chunk).await.unwrap();
                if count == 0 {
                    break;
                }
                request.extend_from_slice(&chunk[..count]);
                if request.windows(4).any(|window| window == b"\r\n\r\n") {
                    break;
                }
            }
            let request = String::from_utf8_lossy(&request).to_ascii_lowercase();
            assert!(request.contains("range: bytes=3-5"));
            socket
                .write_all(
                    b"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 3-5/10\r\nContent-Length: 3\r\nConnection: close\r\n\r\ndef",
                )
                .await
                .unwrap();
        });

        let mut message = Message::new(&format!("http://{address}/"), "full.bin");
        Blocks {
            method: "inplace".to_string(),
            size: 4,
            number: Some(1),
            manifest: BTreeMap::from([
                (0, BlockManifestEntry { size: 3, identity: None }),
                (1, BlockManifestEntry { size: 3, identity: None }),
            ]),
            count: None,
            remainder: None,
        }
        .write_to_message(&mut message)
        .unwrap();

        let dir = tempfile::tempdir().unwrap();
        let local_file = dir.path().join("block.part");
        let downloaded = HttpTransfer::new().get(&message, &local_file).await.unwrap();
        server.await.unwrap();

        assert_eq!(downloaded, 3);
        assert_eq!(std::fs::read(local_file).unwrap(), b"def");
    }
}
