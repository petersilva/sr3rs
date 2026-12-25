//
// This file is part of sr3rs a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

pub mod disk;
pub mod modifiers;

use crate::message::Message;
use percent_encoding::{utf8_percent_encode, NON_ALPHANUMERIC};

#[derive(serde::Deserialize)]
struct BlockPath {
    size: u64,
    number: Option<i64>,
}

/// Return the path dimension used by the nodupe cache.
///
/// In-place block messages retain the unsuffixed remote relPath, so give each
/// block a cache path matching its eventual local filename. Separate block
/// messages already announce that suffixed filename in relPath.
pub fn derive_relpath(msg: &Message) -> String {
    if let Some(path) = msg.delete_on_post.get("_nodupe_override_path") {
        return path.clone();
    }

    let mut rel_path = msg.rel_path.trim_start_matches('/').to_string();
    if !rel_path.contains("§block_") {
        if let Some(raw_blocks) = msg.fields.get("blocks") {
            if let Ok(blocks) = serde_json::from_str::<BlockPath>(raw_blocks) {
                if let Some(number) = blocks.number.filter(|number| *number >= 0) {
                    rel_path.push_str(&crate::block::filename_suffix(number, blocks.size));
                }
            }
        }
    }
    rel_path
}

pub fn derive_key(msg: &Message) -> String {
    // 1st priority: use the key from nodupe_override in the msg.
    // The modifiers store it in delete_on_post; a message that has been
    // through a retry queue has it in fields, so accept either.
    if let Some(key) = msg
        .fields
        .get("_nodupe_override_key")
        .or_else(|| msg.delete_on_post.get("_nodupe_override_key"))
    {
        return key.clone();
    }

    // 2nd priority: derive from file_operation if link/slink/hlink or non-remove directory
    if !msg.file_operation.is_empty() {
        let link_operation = msg
            .file_operation
            .get("link")
            .map(|target| ("link", target))
            .or_else(|| msg.file_operation.get("slink").map(|target| ("link", target)))
            .or_else(|| msg.file_operation.get("hlink").map(|target| ("hlink", target)));
        if let Some((link_kind, link_target)) = link_operation {
            if let Some((rename_kind, rename_source)) = msg
                .file_operation
                .get("rename")
                .map(|source| ("rename", source))
                .or_else(|| msg.file_operation.get("move").map(|source| ("move", source)))
            {
                // A link+rename replaces an existing link, so it is a distinct
                // operation from announcing the same link at the destination.
                // Encode both operands to keep the cache key unambiguous and
                // safe for its whitespace-delimited on-disk format.
                let link_target = utf8_percent_encode(link_target, NON_ALPHANUMERIC);
                let rename_source = utf8_percent_encode(rename_source, NON_ALPHANUMERIC);
                return format!("{}+{},{},{}", link_kind, rename_kind, link_target, rename_source);
            }
            return format!("link,{}", link_target);
        } else if msg.file_operation.get("directory").is_some() {
            if !msg.file_operation.contains_key("remove") && !msg.file_operation.contains_key("delete") {
                return msg.rel_path.clone();
            }
        }
    } else if !msg.identity.is_empty() {
        // 3rd priority: use identity (checksum) for regular files if available
        if let Some(method) = msg.identity.get("method") {
            if method != "cod" {
                if let Some(value) = msg.identity.get("value") {
                    return format!("{},{}", method, value.replace('\n', ""));
                }
            }
        }
    }

    // 4th: use relPath and time (and size, if known)
    let t = if let Some(mtime) = msg.fields.get("mtime") {
        mtime.clone()
    } else {
        msg.pub_time.format("%Y%m%dT%H%M%S.%f").to_string()
    };

    let path = if let Some(p) = msg.fields.get("_nodupe_override_path") {
        p.clone()
    } else if let Some(p) = msg.delete_on_post.get("_nodupe_override_path") {
        p.clone()
    } else if let Some(p) = msg.fields.get("_post_rel_path") {
        p.clone()
    } else if let Some(p) = msg.delete_on_post.get("_post_rel_path") {
        p.clone()
    } else {
        msg.rel_path.clone()
    };

    if let Some(size) = msg.fields.get("size") {
        format!("{},{},{}", path, t, size)
    } else {
        format!("{},{}", path, t)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::message::Message;
    use chrono::{TimeZone, Utc};

    fn make_message() -> Message {
        let mut m = Message::new("https://NotARealURL", "ThisIsAPath/To/A/File.txt");
        m.pub_time = Utc.with_ymd_and_hms(2018, 1, 18, 15, 10, 49).unwrap();
        m.fields.insert("mtime".to_string(), "20180118151048".to_string());
        m
    }

    #[test]
    fn test_derive_key() {
        let mut msg = make_message();

        // Default: path,mtime
        assert_eq!(derive_key(&msg), "ThisIsAPath/To/A/File.txt,20180118151048");

        // With size
        msg.fields.insert("size".to_string(), "28234".to_string());
        assert_eq!(derive_key(&msg), "ThisIsAPath/To/A/File.txt,20180118151048,28234");

        // Identity override
        msg.identity.insert("method".to_string(), "sha512".to_string());
        msg.identity.insert("value".to_string(), "C/HbD77eLraAo".to_string());
        assert_eq!(derive_key(&msg), "sha512,C/HbD77eLraAo");

        // cod (calculate on download) should fallback to path,mtime,size
        msg.identity.insert("method".to_string(), "cod".to_string());
        msg.identity.insert("value".to_string(), "md5".to_string());
        assert_eq!(derive_key(&msg), "ThisIsAPath/To/A/File.txt,20180118151048,28234");

        // nodupe_override key
        msg.fields
            .insert("_nodupe_override_key".to_string(), "SomeKeyValue".to_string());
        assert_eq!(derive_key(&msg), "SomeKeyValue");

        // ... set the way the modifiers set it, in delete_on_post
        let mut msg_override = make_message();
        msg_override
            .delete_on_post
            .insert("_nodupe_override_key".to_string(), "SomeKeyValue".to_string());
        assert_eq!(derive_key(&msg_override), "SomeKeyValue");

        // fileOp link/slink/hlink
        let mut msg2 = make_message();
        msg2.file_operation.insert("link".to_string(), "SomeLinkTarget".to_string());
        assert_eq!(derive_key(&msg2), "link,SomeLinkTarget");

        let mut msg_slink = make_message();
        msg_slink
            .file_operation
            .insert("slink".to_string(), "SomeSlinkTarget".to_string());
        assert_eq!(derive_key(&msg_slink), "link,SomeSlinkTarget");

        let mut msg_hlink = make_message();
        msg_hlink
            .file_operation
            .insert("hlink".to_string(), "SomeHlinkTarget".to_string());
        assert_eq!(derive_key(&msg_hlink), "link,SomeHlinkTarget");

        let mut link_rename = make_message();
        link_rename.rel_path = "symlink_to_non_existent_place".to_string();
        link_rename
            .file_operation
            .insert("link".to_string(), "broken_do_not_exist".to_string());
        let plain_link = link_rename.clone();
        link_rename
            .file_operation
            .insert("rename".to_string(), "temporary_symlink".to_string());
        assert_eq!(derive_relpath(&plain_link), derive_relpath(&link_rename));
        assert_ne!(derive_key(&plain_link), derive_key(&link_rename));
        let retry = link_rename.clone();
        assert_eq!(derive_key(&link_rename), derive_key(&retry));

        // fileOp link with identity set: file_operation priority MUST win
        msg2.identity.insert("method".to_string(), "sha512".to_string());
        msg2.identity.insert("value".to_string(), "C/HbD77eLraAo".to_string());
        assert_eq!(derive_key(&msg2), "link,SomeLinkTarget");

        // fileOp directory
        let mut msg3 = make_message();
        msg3.file_operation.insert("directory".to_string(), "".to_string());
        assert_eq!(derive_key(&msg3), "ThisIsAPath/To/A/File.txt");
    }

    #[test]
    fn test_v02_arbitrary_identity_is_used_as_nodupe_key() {
        use crate::postformat::PostFormat;

        let body = b"20260101000000.000 file:/test_dir product.dat";
        let mut headers = std::collections::HashMap::new();
        headers.insert("sum".to_string(), "a=opaque-external-id".to_string());
        let msg = crate::postformat::v02::V02::new()
            .import_mine(body, &headers, &serde_json::Value::Null)
            .unwrap();

        assert_eq!(derive_key(&msg), "arbitrary,opaque-external-id");
    }

    #[test]
    fn test_partial_cod_identity_uses_path_mtime_nodupe_key() {
        use crate::postformat::PostFormat;

        let body = br#"{
            "baseUrl":"file:/test_dir",
            "relPath":"product.dat",
            "pubTime":"20260101T000000.000000",
            "mtime":"2026-01-01T00:00:00Z",
            "size":123,
            "identity":{"method":"cod"}
        }"#;
        let msg = crate::postformat::v03::V03::new()
            .import_mine(body, &std::collections::HashMap::new(), &serde_json::Value::Null)
            .unwrap();

        assert_eq!(derive_key(&msg), "product.dat,2026-01-01T00:00:00Z,123");
    }

    #[test]
    fn test_derive_relpath_uses_block_suffix_for_inplace_messages() {
        let mut msg = make_message();
        msg.fields.insert(
            "blocks".to_string(),
            serde_json::json!({
                "method": "inplace",
                "size": 200,
                "number": 52,
                "manifest": {}
            })
            .to_string(),
        );

        assert_eq!(derive_relpath(&msg), "ThisIsAPath/To/A/File.txt§block_0052,200bytes_§");
    }

    #[test]
    fn test_derive_relpath_keeps_announced_separate_block_suffix() {
        let mut msg = make_message();
        msg.rel_path.push_str("§block_0052,200bytes_§");
        msg.fields.insert(
            "blocks".to_string(),
            serde_json::json!({
                "method": "separate",
                "size": 200,
                "number": 52,
                "manifest": {}
            })
            .to_string(),
        );

        assert_eq!(derive_relpath(&msg), "ThisIsAPath/To/A/File.txt§block_0052,200bytes_§");
    }

    #[test]
    fn test_repeated_block_content_has_distinct_nodupe_paths_by_position() {
        let block_message = |number| {
            let mut msg = make_message();
            msg.identity.insert("method".to_string(), "sha512".to_string());
            msg.identity.insert("value".to_string(), "same-content".to_string());
            msg.fields.insert(
                "blocks".to_string(),
                serde_json::json!({
                    "method": "inplace",
                    "size": 200,
                    "number": number,
                    "manifest": {}
                })
                .to_string(),
            );
            msg
        };

        let first = block_message(52);
        let same_block_from_duplicate_publisher = block_message(52);
        let repeated_bytes_at_another_position = block_message(53);

        assert_eq!(derive_key(&first), derive_key(&repeated_bytes_at_another_position));
        assert_eq!(derive_relpath(&first), derive_relpath(&same_block_from_duplicate_publisher));
        assert_ne!(derive_relpath(&first), derive_relpath(&repeated_bytes_at_another_position));
    }
}
