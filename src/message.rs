//
// This file is part of sr3rs a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

use serde::{Serialize, Deserialize};
use std::collections::HashMap;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Report {
    pub code: u16,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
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

impl Message {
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
        self.report = Some(Report {
            code,
            message: msg_str,
        });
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

        let rel_path = abs_path.strip_prefix(&abs_base_dir)
            .or_else(|_| path.strip_prefix(base_dir))
            .unwrap_or_else(|_| abs_path.as_path());

        let base_url = if let Some(ref pbu) = config.post_base_url {
            pbu.clone()
        } else {
            format!("file:{}", abs_base_dir.to_string_lossy())
        };

        let mut msg = Self::new(&base_url, &rel_path.to_string_lossy());

        let is_symlink = sym_metadata.file_type().is_symlink();

        if is_symlink {
            if let Ok(destination) = std::fs::read_link(path).or_else(|_| std::fs::read_link(&abs_path)) {
                msg.file_operation.insert("link".to_string(), destination.display().to_string());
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
                        use base64::{Engine as _, engine::general_purpose::STANDARD};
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
        if s.len() < 14 { return None; }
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
        chrono::Utc.with_ymd_and_hms(year, month, day, hour, min, sec)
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
fn test_message_fields() {
    let mut msg = Message::new("http://host/", "file.txt");
    msg.fields.insert("product".to_string(), "METEO".to_string());
    assert_eq!(msg.fields.get("product").unwrap(), "METEO");
}

#[test]
fn test_put_content_inline() {
    use tempfile::NamedTempFile;
    use std::io::Write;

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
    use tempfile::NamedTempFile;
    use std::io::Write;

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
}
