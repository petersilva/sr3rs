//
// This file is part of sr3rs a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

pub mod disk;
pub mod modifiers;

use crate::message::Message;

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
        if let Some(link_target) = msg
            .file_operation
            .get("link")
            .or_else(|| msg.file_operation.get("slink"))
            .or_else(|| msg.file_operation.get("hlink"))
        {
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

        // fileOp link with identity set: file_operation priority MUST win
        msg2.identity.insert("method".to_string(), "sha512".to_string());
        msg2.identity.insert("value".to_string(), "C/HbD77eLraAo".to_string());
        assert_eq!(derive_key(&msg2), "link,SomeLinkTarget");

        // fileOp directory
        let mut msg3 = make_message();
        msg3.file_operation.insert("directory".to_string(), "".to_string());
        assert_eq!(derive_key(&msg3), "ThisIsAPath/To/A/File.txt");
    }
}
