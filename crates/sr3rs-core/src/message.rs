//
// This file is part of sr3rs a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Report {
    pub code: u16,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Message {
    pub base_url: String,
    pub rel_path: String,
    pub pub_time: chrono::DateTime<chrono::Utc>,
    #[serde(flatten)]
    pub fields: HashMap<String, String>,

    pub identity: HashMap<String, String>,

    pub file_operation: HashMap<String, String>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub report: Option<Report>,

    #[serde(flatten)]
    pub delete_on_post: HashMap<String, String>,

    #[serde(skip)]
    pub ack_id: Option<String>,
}

/// Every key that belongs in [`Message::delete_on_post`] rather than in
/// [`Message::fields`].
///
/// Both maps are `#[serde(flatten)]`, so a message written out as JSON (a retry
/// queue file, say) is one flat object, and deserializing it hands each unknown
/// key to *both* maps.  Left alone, `fields` would grow `new_dir`, `_isRetry`,
/// `format`, ... and since `postformat` publishes everything in `fields`, a
/// message re-posted out of a retry queue would not be the message that failed
/// the first time.  [`Message::restore_deferred_fields`] puts the split back.
///
/// Keep this in sync with every `delete_on_post.insert(...)` in the tree.
const DEFERRED_KEYS: &[&str] = &[
    "_consumer_idx",
    "_dest_dir",
    "_gathered_from_mq",
    "_isRetry",
    "_is_retry",
    "_mirror",
    "_nodupe_override_key",
    "_nodupe_override_path",
    "_post_rel_path",
    "_strip",
    "exchangeSplitOverride",
    "format",
    "local_offset",
    "new_base_url",
    "new_dir",
    "new_file",
    "new_rel_path",
    "old_base_url",
    "old_rel_path",
    "post_url",
    "reject",
    "subtopic",
];

/// Deferred keys that are deliberately present in *both* maps, so they must
/// stay in [`Message::fields`] (where `postformat` publishes them) as well as
/// being restored to [`Message::delete_on_post`].
const SHARED_DEFERRED_KEYS: &[&str] = &["_post_rel_path"];

/// Whether `key` belongs in [`Message::delete_on_post`].
///
/// The explicit list covers the keys that are not underscore-prefixed
/// (`format`, `new_dir`, `subtopic`, ...); anything else underscore-prefixed is
/// treated as internal too, so a new `_foo` added to `delete_on_post` does not
/// have to be remembered here.
fn is_deferred_key(key: &str) -> bool {
    DEFERRED_KEYS.contains(&key) || (key.starts_with('_') && !SHARED_DEFERRED_KEYS.contains(&key))
}

/// Remove redundant leading separators from an SFTP URL path.
///
/// A URL assembled from `sftp://host/` plus an absolute path can have `//`
/// between the authority and the path. Keep the URL otherwise byte-for-byte
/// intact: repeated separators inside the path may be significant to the
/// remote endpoint.
pub(crate) fn normalize_sftp_base_url(base_url: &str) -> String {
    let Some((scheme, after_scheme)) = base_url.split_once("://") else {
        return base_url.to_string();
    };
    if !scheme.eq_ignore_ascii_case("sftp") {
        return base_url.to_string();
    }

    let authority_end = after_scheme
        .find(|character| matches!(character, '/' | '?' | '#'))
        .unwrap_or(after_scheme.len());
    if after_scheme.as_bytes().get(authority_end) != Some(&b'/') {
        return base_url.to_string();
    }

    let path_start = scheme.len() + 3 + authority_end;
    let path_and_suffix = &base_url[path_start..];
    let path_end = path_and_suffix
        .find(|character| matches!(character, '?' | '#'))
        .unwrap_or(path_and_suffix.len());
    let leading_slashes = path_and_suffix[..path_end].bytes().take_while(|byte| *byte == b'/').count();

    if leading_slashes <= 1 {
        return base_url.to_string();
    }

    format!("{}/{}", &base_url[..path_start], &path_and_suffix[leading_slashes..])
}

impl Message {
    /// Put the `fields` / `delete_on_post` split back after a JSON round trip.
    ///
    /// Reverses the split described on `DEFERRED_KEYS`.  Safe to call on a
    /// message that never left memory: the maps are then already correct and
    /// this is a no-op.
    pub fn restore_deferred_fields(&mut self) {
        let stale: Vec<String> = self
            .fields
            .keys()
            .filter(|k| is_deferred_key(k) && !SHARED_DEFERRED_KEYS.contains(&k.as_str()))
            .cloned()
            .collect();
        for key in stale {
            if let Some(v) = self.fields.remove(&key) {
                self.delete_on_post.insert(key, v);
            }
        }

        // The second flatten also swallowed the ordinary message fields
        // (`size`, `mtime`, ...); they are published from `fields` only.  A key
        // is only dropped from here if `fields` carries it too, so nothing that
        // exists solely in `delete_on_post` can be lost.
        let fields = &self.fields;
        self.delete_on_post
            .retain(|k, _| is_deferred_key(k) || !fields.contains_key(k));
    }

    pub fn new(base_url: &str, rel_path: &str) -> Self {
        let b = base_url.to_string();
        let r = rel_path.trim_start_matches('/').to_string();
        Self {
            base_url: b,
            rel_path: r,
            pub_time: chrono::Utc::now(),
            fields: HashMap::new(),
            identity: HashMap::new(),
            file_operation: HashMap::new(),
            report: None,
            delete_on_post: HashMap::new(),
            ack_id: None,
        }
    }

    pub fn set_report(&mut self, code: u16, message: impl Into<String>) {
        let msg_str = message.into();
        self.delete_on_post.insert("reject".to_string(), msg_str.clone());
        self.report = Some(Report { code, message: msg_str });
    }

    pub fn get_id_str(&self) -> String {
        let mut s = String::new();
        if !self.base_url.is_empty() {
            s.push_str(&self.base_url);
        } else {
            s.push_str("baseUrl missing ");
        }
        if !self.rel_path.is_empty() {
            if !self.rel_path.starts_with('/') && !s.is_empty() && !s.ends_with('/') {
                s.push('/');
            }
            s.push_str(&self.rel_path);
        } else if let Some(ret_path) = self.fields.get("retrievePath") {
            if !ret_path.starts_with('/') && !s.is_empty() && !s.ends_with('/') {
                s.push('/');
            }
            s.push_str(ret_path);
        } else {
            s.push_str("badMessage");
        }
        s
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub fn from_file(path: &std::path::Path, config: &crate::Config, base_dir: &std::path::Path) -> anyhow::Result<Self> {
        let abs_path = if path.is_absolute() {
            path.to_path_buf()
        } else {
            std::env::current_dir().unwrap_or_default().join(path)
        };
        let abs_base_dir = std::fs::canonicalize(base_dir).unwrap_or_else(|_| base_dir.to_path_buf());
        let sym_metadata = std::fs::symlink_metadata(path).or_else(|_| std::fs::symlink_metadata(&abs_path))?;

        let rel_path = abs_path
            .strip_prefix(&abs_base_dir)
            .or_else(|_| path.strip_prefix(base_dir))
            .unwrap_or_else(|_| abs_path.as_path());

        let base_url = if let Some(ref pbu) = config.post_base_url {
            normalize_sftp_base_url(pbu)
        } else {
            format!("file:{}", abs_base_dir.to_string_lossy())
        };

        let mut msg = Self::new(&base_url, &rel_path.to_string_lossy());

        let is_symlink = sym_metadata.file_type().is_symlink();

        if is_symlink {
            if let Ok(destination) = std::fs::read_link(path).or_else(|_| std::fs::read_link(&abs_path)) {
                msg.file_operation
                    .insert("link".to_string(), destination.display().to_string());
            }
        } else if sym_metadata.is_dir() {
            msg.file_operation.insert("directory".to_string(), "".to_string());
        }

        if let Ok(metadata) = std::fs::metadata(&abs_path) {
            msg.fields.insert("size".to_string(), metadata.len().to_string());

            if let Ok(mtime) = metadata.modified() {
                let dt: chrono::DateTime<chrono::Utc> = mtime.into();
                msg.fields.insert("mtime".to_string(), dt.to_rfc3339());
            }
            if let Ok(atime) = metadata.accessed() {
                let dt: chrono::DateTime<chrono::Utc> = atime.into();
                msg.fields.insert("atime".to_string(), dt.to_rfc3339());
            }
        }

        log::warn!("message::from_file Message {:?}", &msg);
        Ok(msg)
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub fn compute_identity(&mut self, path: &std::path::Path, config: &crate::Config) -> anyhow::Result<()> {
        if !self.file_operation.is_empty() {
            return Ok(());
        }

        let abs_path = if path.is_absolute() {
            path.to_path_buf()
        } else {
            std::env::current_dir().unwrap_or_default().join(path)
        };

        if let Ok(metadata) = std::fs::metadata(&abs_path) {
            if metadata.is_file() {
                let file_mtime_str = metadata.modified().ok().map(|mt| {
                    let dt: chrono::DateTime<chrono::Utc> = mt.into();
                    dt.to_rfc3339()
                });

                let mut fmd = crate::filemetadata::FileMetadata::new(&abs_path);
                let cached_mtime = fmd.get_str("mtime");

                let mut cached_identity_used = false;
                if let (Some(c_mtime), Some(ref f_mtime)) = (cached_mtime, &file_mtime_str) {
                    if c_mtime >= *f_mtime {
                        if let Some(id_val) = fmd.get("identity") {
                            let method_match = id_val.get("method").and_then(|v| v.as_str()) == Some(&config.identity_method);
                            if method_match {
                                if let (Some(m), Some(v)) = (
                                    id_val.get("method").and_then(|v| v.as_str()),
                                    id_val.get("value").and_then(|v| v.as_str()),
                                ) {
                                    self.identity.insert("method".to_string(), m.to_string());
                                    self.identity.insert("value".to_string(), v.to_string());
                                    cached_identity_used = true;
                                }
                            }
                        }
                    }
                }

                if !cached_identity_used {
                    if let Some(mut id) = crate::identity::factory(&config.identity_method) {
                        let _ = id.update_file(abs_path.to_str().unwrap_or(""));
                        self.identity.insert("method".to_string(), id.get_method());
                        self.identity.insert("value".to_string(), id.value());

                        let mut id_json = serde_json::Map::new();
                        id_json.insert("method".to_string(), serde_json::Value::String(id.get_method()));
                        id_json.insert("value".to_string(), serde_json::Value::String(id.value()));
                        fmd.set("identity", serde_json::Value::Object(id_json));
                        if let Some(ref mtime_str) = file_mtime_str {
                            fmd.set("mtime", mtime_str.clone());
                        }
                        let _ = fmd.persist();
                    }
                }
            }
        }
        Ok(())
    }

    pub fn compute_identity_range(path: &std::path::Path, method: &str, offset: u64, length: u64) -> anyhow::Result<String> {
        use std::io::{Read, Seek, SeekFrom};

        let mut identity =
            crate::identity::factory(method).ok_or_else(|| anyhow::anyhow!("unsupported identity method '{}'", method))?;
        identity.set_path(path.to_string_lossy().as_ref());

        let mut file = std::fs::File::open(path)?;
        file.seek(SeekFrom::Start(offset))?;
        let mut remaining = length;
        let mut buffer = vec![0u8; 1024 * 1024];
        while remaining > 0 {
            let read_len = remaining.min(buffer.len() as u64) as usize;
            let bytes_read = file.read(&mut buffer[..read_len])?;
            if bytes_read == 0 {
                anyhow::bail!(
                    "unexpected end of file while hashing range {}..{} of {}",
                    offset,
                    offset.saturating_add(length),
                    path.display()
                );
            }
            identity.update(&buffer[..bytes_read]);
            remaining -= bytes_read as u64;
        }

        Ok(identity.value())
    }

    pub fn put_content_inline(&mut self, path: &std::path::Path, inline_byte_max: u64) {
        if self.fields.contains_key("content") {
            return;
        }

        if let Ok(metadata) = std::fs::metadata(path) {
            let size = metadata.len();
            if size >= inline_byte_max {
                log::warn!(
                    "Not placing file contents in message due to file size being too big. File size {}, inlineByteMax: {}",
                    size,
                    inline_byte_max
                );
                return;
            }

            if let Ok(bytes) = std::fs::read(path) {
                let content_obj = match String::from_utf8(bytes.clone()) {
                    Ok(text) => serde_json::json!({
                        "value": text,
                        "encoding": "utf-8"
                    }),
                    Err(_) => {
                        use base64::{engine::general_purpose::STANDARD, Engine as _};
                        serde_json::json!({
                            "value": STANDARD.encode(&bytes),
                            "encoding": "base64"
                        })
                    }
                };
                self.fields.insert("content".to_string(), content_obj.to_string());
            }
        }
    }

    pub fn parse_timestr(s: &str) -> Option<chrono::DateTime<chrono::Utc>> {
        if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(s) {
            return Some(dt.with_timezone(&chrono::Utc));
        }
        let clean = s.replace('T', "").replace('-', "").replace(':', "").replace('Z', "");
        Self::parse_v02_time(&clean)
    }

    pub fn parse_v02_time(s: &str) -> Option<chrono::DateTime<chrono::Utc>> {
        // v02/Sarracenia time is usually YYYYMMDDHHMMSS.sss or YYYYMMDDTHHMMSS.ffffff
        if s.len() < 14 {
            return None;
        }
        let year = s[0..4].parse().ok()?;
        let month = s[4..6].parse().ok()?;
        let day = s[6..8].parse().ok()?;
        let hour = s[8..10].parse().ok()?;
        let min = s[10..12].parse().ok()?;
        let sec = s[12..14].parse().ok()?;
        let nanos = if s.len() > 15 && s.get(14..15) == Some(".") {
            let frac_str = &s[14..];
            frac_str.parse::<f64>().map(|f| (f * 1_000_000_000.0) as i64).unwrap_or(0)
        } else {
            0
        };

        use chrono::TimeZone;
        chrono::Utc
            .with_ymd_and_hms(year, month, day, hour, min, sec)
            .single()
            .map(|dt| dt + chrono::Duration::nanoseconds(nanos))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_message_creation() {
        let msg = Message::new("sftp://user@host/", "path/to/file.txt");
        assert_eq!(msg.base_url, "sftp://user@host/");
        assert_eq!(msg.rel_path, "path/to/file.txt");
        assert!(msg.fields.is_empty());
    }

    #[test]
    fn test_normalize_sftp_base_url_only_removes_redundant_boundary_slashes() {
        assert_eq!(
            normalize_sftp_base_url("sftp://user@host///home/data//peter"),
            "sftp://user@host/home/data//peter"
        );
        assert_eq!(
            normalize_sftp_base_url("sftp://user@host/home/data//peter"),
            "sftp://user@host/home/data//peter"
        );
        assert_eq!(normalize_sftp_base_url("sftp://user@host"), "sftp://user@host");
        assert_eq!(
            normalize_sftp_base_url("https://user@host//home/data"),
            "https://user@host//home/data"
        );
    }

    #[test]
    fn test_from_file_normalizes_sftp_base_url() {
        let dir = tempfile::tempdir().unwrap();
        let file_path = dir.path().join("file.txt");
        std::fs::write(&file_path, "content").unwrap();

        let mut config = crate::Config::default();
        config.post_base_url = Some("sftp://user@host//home/data".to_string());

        let message = Message::from_file(&file_path, &config, dir.path()).unwrap();

        assert_eq!(message.base_url, "sftp://user@host/home/data");
    }

    #[test]
    fn test_message_fields() {
        let mut msg = Message::new("http://host/", "file.txt");
        msg.fields.insert("product".to_string(), "METEO".to_string());
        assert_eq!(msg.fields.get("product").unwrap(), "METEO");
    }

    #[test]
    fn test_put_content_inline() {
        use std::io::Write;
        use tempfile::NamedTempFile;

        let mut file = NamedTempFile::new().unwrap();
        write!(file, "hello inline world").unwrap();

        let mut msg = Message::new("file:/", "test.txt");
        msg.put_content_inline(file.path(), 4096);

        let content_str = msg.fields.get("content").unwrap();
        assert!(content_str.contains("hello inline world"));
        assert!(content_str.contains("utf-8"));

        // Test file too big
        let mut msg2 = Message::new("file:/", "test.txt");
        msg2.put_content_inline(file.path(), 5); // max size 5 < 18
        assert!(!msg2.fields.contains_key("content"));
    }

    #[test]
    fn test_from_file_caches_identity_in_filemetadata() {
        use std::io::Write;
        use tempfile::NamedTempFile;

        let mut file = NamedTempFile::new().unwrap();
        write!(file, "testing identity caching").unwrap();
        let path = file.path();
        let parent = path.parent().unwrap();

        let mut config = crate::Config::default();
        config.identity_method = "sha512".to_string();

        let mut msg1 = Message::from_file(path, &config, parent).unwrap();
        msg1.compute_identity(path, &config).unwrap();
        assert_eq!(msg1.identity.get("method"), Some(&"sha512".to_string()));
        let id_val1 = msg1.identity.get("value").cloned().unwrap();

        // Inspect FileMetadata
        let meta = crate::filemetadata::FileMetadata::new(path);
        if let Some(id_val) = meta.get("identity") {
            assert_eq!(id_val.get("method").and_then(|v| v.as_str()), Some("sha512"));
            assert_eq!(id_val.get("value").and_then(|v| v.as_str()), Some(id_val1.as_str()));
        }

        // Call compute_identity a second time to ensure it reuses cached identity from FileMetadata
        let mut msg2 = Message::from_file(path, &config, parent).unwrap();
        msg2.compute_identity(path, &config).unwrap();
        assert_eq!(msg2.identity.get("value"), Some(&id_val1));
    }

    /// A message shaped the way `message_adjust_filter` leaves it: ordinary
    /// message fields in `fields`, computed/path state in `delete_on_post`,
    /// and `_post_rel_path` in both.
    fn deferred_message() -> Message {
        let mut m = Message::new("file:/var/data", "20200105/WXO-DD/c.txt");
        m.fields.insert("size".into(), "608".into());
        m.fields.insert("mtime".into(), "2025-05-04T14:47:20+00:00".into());
        m.fields.insert("_post_rel_path".into(), "20200105/WXO-DD/c.txt".into());
        m.identity.insert("method".into(), "sha512".into());
        m.identity.insert("value".into(), "abc123".into());
        m.file_operation.insert("directory".into(), "".into());
        m.delete_on_post.insert("_dest_dir".into(), "20200105".into());
        m.delete_on_post.insert("_mirror".into(), "true".into());
        m.delete_on_post.insert("new_dir".into(), "20200105/WXO-DD".into());
        m.delete_on_post.insert("new_file".into(), "c.txt".into());
        m.delete_on_post
            .insert("_post_rel_path".into(), "20200105/WXO-DD/c.txt".into());
        m.delete_on_post.insert("_isRetry".into(), "1".into());
        m.delete_on_post.insert("format".into(), "v03".into());
        m
    }

    #[test]
    fn test_json_round_trip_restores_deferred_fields() {
        let m = deferred_message();
        let json = serde_json::to_string(&m).unwrap();

        // Both maps are #[serde(flatten)], so the flat object hands every
        // unknown key to both of them on the way back in.
        let mut back: Message = serde_json::from_str(&json).unwrap();
        back.restore_deferred_fields();

        assert_eq!(back.fields, m.fields, "fields polluted by the round trip");
        assert_eq!(back.delete_on_post, m.delete_on_post, "delete_on_post lost keys");
        assert_eq!(back.identity, m.identity);
        assert_eq!(back.file_operation, m.file_operation);
        assert_eq!(back.report, m.report);
        assert_eq!(back.base_url, m.base_url);
        assert_eq!(back.rel_path, m.rel_path);
        assert_eq!(back.pub_time, m.pub_time);

        // Idempotent: a message that never left memory is untouched.
        let mut fresh = m.clone();
        fresh.restore_deferred_fields();
        assert_eq!(fresh, m);
    }

    #[test]
    fn test_recovered_message_publishes_the_same_body() {
        let m = deferred_message();
        let (first_body, _, _) = crate::postformat::export_any(&m, "v03", &serde_json::Value::Null).unwrap();

        let mut recovered: Message = serde_json::from_str(&serde_json::to_string(&m).unwrap()).unwrap();
        recovered.restore_deferred_fields();
        let (retry_body, _, _) = crate::postformat::export_any(&recovered, "v03", &serde_json::Value::Null).unwrap();

        let first: serde_json::Value = serde_json::from_str(&first_body).unwrap();
        let retry: serde_json::Value = serde_json::from_str(&retry_body).unwrap();
        assert_eq!(first, retry, "a message re-posted from a queue differs from the original");

        // ... and none of the deferred state made it onto the wire.
        let obj = retry.as_object().unwrap();
        for leaked in ["new_dir", "new_file", "_isRetry", "_mirror", "_dest_dir", "format"] {
            assert!(!obj.contains_key(leaked), "{} leaked into the published body", leaked);
        }
    }
}
