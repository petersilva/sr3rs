//
// This file is part of sr3rs a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

use crate::message::Message;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// v03 block metadata. Manifest indices are zero-based and each entry describes
/// the actual size and identity of that byte range.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Blocks {
    pub method: String,
    pub size: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub number: Option<i64>,
    #[serde(default)]
    pub manifest: BTreeMap<u64, BlockManifestEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub count: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remainder: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct BlockManifestEntry {
    pub size: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identity: Option<serde_json::Value>,
}

/// Local filename suffix used to identify a stored block.
pub fn filename_suffix(number: i64, block_size: u64) -> String {
    format!("§block_{:04},{}bytes_§", number, block_size)
}

impl Blocks {
    pub fn from_json(value: &str) -> anyhow::Result<Self> {
        Ok(serde_json::from_str(value)?)
    }

    pub fn from_message(message: &Message) -> anyhow::Result<Option<Self>> {
        message.fields.get("blocks").map(|value| Self::from_json(value)).transpose()
    }

    pub fn write_to_message(&self, message: &mut Message) -> anyhow::Result<()> {
        message.fields.insert("blocks".to_string(), serde_json::to_string(self)?);
        Ok(())
    }

    /// Find a block's offset and actual length from the manifest, not from
    /// `number * size`: the last block can be shorter than the nominal size.
    pub fn range(&self, number: u64) -> anyhow::Result<(u64, u64)> {
        let length = self
            .manifest
            .get(&number)
            .map(|entry| entry.size)
            .ok_or_else(|| anyhow::anyhow!("block manifest has no entry for block {}", number))?;

        let mut offset = 0u64;
        for index in 0..number {
            let size = self
                .manifest
                .get(&index)
                .map(|entry| entry.size)
                .ok_or_else(|| anyhow::anyhow!("block manifest is missing block {}", index))?;
            offset = offset
                .checked_add(size)
                .ok_or_else(|| anyhow::anyhow!("block offset overflow"))?;
        }

        Ok((offset, length))
    }

    pub fn total_size(&self) -> anyhow::Result<u64> {
        self.manifest.values().try_fold(0u64, |total, entry| {
            total
                .checked_add(entry.size)
                .ok_or_else(|| anyhow::anyhow!("block manifest size overflow"))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn block_range_uses_manifest_lengths() {
        let blocks = Blocks {
            method: "inplace".to_string(),
            size: 4,
            number: Some(1),
            manifest: BTreeMap::from([
                (
                    0,
                    BlockManifestEntry {
                        size: 4,
                        identity: Some(serde_json::json!("first")),
                    },
                ),
                (
                    1,
                    BlockManifestEntry {
                        size: 2,
                        identity: Some(serde_json::json!("last")),
                    },
                ),
            ]),
            count: None,
            remainder: None,
        };

        assert_eq!(blocks.range(1).unwrap(), (4, 2));
        assert_eq!(blocks.total_size().unwrap(), 6);
    }
}
