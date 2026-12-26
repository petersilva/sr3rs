use super::{topic_derive, PostFormat};
use crate::Message;
use std::collections::HashMap;

pub struct V02;

impl V02 {
    pub fn new() -> Self {
        Self
    }
}

impl PostFormat for V02 {
    fn name(&self) -> &'static str {
        "v02"
    }

    fn content_type(&self) -> &'static str {
        "text/plain"
    }

    fn mine(&self, payload: &[u8], headers: &HashMap<String, String>, content_type: &str, _options: &serde_json::Value) -> bool {
        if content_type == self.content_type() {
            return true;
        }

        if let Ok(s) = std::str::from_utf8(payload) {
            if s.len() >= 5 && !s[0..5].contains('{') {
                return true;
            }
        }

        if let Some(topic) = headers.get("topic") {
            if topic.starts_with("v02.") {
                return true;
            }
        }

        false
    }

    fn import_mine(&self, body: &[u8], headers: &HashMap<String, String>, _options: &serde_json::Value) -> Option<Message> {
        let body_str = std::str::from_utf8(body).ok()?;
        let parts: Vec<&str> = body_str.split(' ').collect();
        if parts.len() < 3 {
            return None;
        }

        let pub_time_str = parts[0];
        let base_url = parts[1].replace("%20", " ").replace("%23", "#");
        let rel_path = parts[2];

        let mut msg = Message::new(&base_url, rel_path);
        msg.delete_on_post.insert("format".to_string(), "v02".to_string());

        for (k, v) in headers {
            msg.fields.insert(k.clone(), v.clone());
        }

        let dt = match Message::parse_timestr(pub_time_str) {
            Some(dt) => dt,
            None => {
                log::error!("v02: failed to decode pubTime '{}', rejecting message", pub_time_str);
                return None;
            }
        };
        msg.pub_time = dt;

        //msg.delete_on_post.insert("subtopic".to_string(), serde_json::to_string(&rel_path.split('/').collect::<Vec<&str>>()).unwrap_or_default());
        msg.fields.insert("to_clusters".to_string(), "ALL".to_string());

        if let Some(integrity) = msg.fields.remove("integrity") {
            msg.fields.insert("identity".to_string(), integrity);
        }

        for t in ["atime", "mtime"] {
            if let Some(time_val) = msg.fields.get(t).cloned() {
                if let Some(dt) = Message::parse_v02_time(&time_val) {
                    msg.fields.insert(t.to_string(), dt.to_rfc3339());
                }
            }
        }

        if let Some(sum_val) = msg.fields.remove("sum") {
            if !sum_val.is_empty() {
                let algo_char = &sum_val[0..1];
                let sv = if sum_val.len() > 2 { &sum_val[2..] } else { "" };
                let mut sm = "";
                let mut decode_sv = false;

                match algo_char {
                    "0" => {
                        sm = "random";
                    }
                    "a" => {
                        sm = "arbitrary";
                    }
                    "d" => {
                        sm = "md5";
                        decode_sv = true;
                    }
                    "L" => {
                        sm = "link";
                        decode_sv = true;
                    }
                    "m" => {
                        sm = "mkdir";
                        decode_sv = true;
                    }
                    "n" => {
                        sm = "md5name";
                        decode_sv = true;
                    }
                    "r" => {
                        sm = "rmdir";
                        decode_sv = true;
                    }
                    "R" => {
                        sm = "remove";
                        decode_sv = true;
                    }
                    "s" => {
                        sm = "sha512";
                        decode_sv = true;
                    }
                    "z" => {
                        sm = "cod";
                    }
                    _ => {}
                }

                let final_sv = if decode_sv {
                    // Python v02 does hex decode then base64 encode
                    if let Ok(hex_bytes) = hex::decode(sv) {
                        use base64::{engine::general_purpose::STANDARD, Engine as _};
                        STANDARD.encode(hex_bytes)
                    } else {
                        sv.to_string()
                    }
                } else {
                    sv.to_string()
                };

                if let Some(oldname) = msg.fields.remove("oldname") {
                    msg.file_operation.insert("rename".to_string(), oldname.clone());
                    msg.fields
                        .insert("fileOp".to_string(), serde_json::json!({"rename": oldname}).to_string());
                }

                match sm {
                    "remove" => {
                        msg.file_operation.insert("remove".to_string(), "".to_string());
                        msg.fields
                            .insert("fileOp".to_string(), serde_json::json!({"remove": ""}).to_string());
                    }
                    "mkdir" => {
                        msg.file_operation.insert("directory".to_string(), "".to_string());
                        msg.fields
                            .insert("fileOp".to_string(), serde_json::json!({"directory": ""}).to_string());
                    }
                    "rmdir" => {
                        msg.file_operation.insert("directory".to_string(), "".to_string());
                        msg.file_operation.insert("remove".to_string(), "".to_string());
                        msg.fields.insert(
                            "fileOp".to_string(),
                            serde_json::json!({"remove": "", "directory": ""}).to_string(),
                        );
                    }
                    "link" => {
                        if let Some(link_val) = msg.fields.remove("link") {
                            msg.file_operation.insert("link".to_string(), link_val.clone());
                            msg.fields
                                .insert("fileOp".to_string(), serde_json::json!({"link": link_val}).to_string());
                        }
                    }
                    "md5name" => {}
                    "" => {}
                    _ => {
                        // Keep identity in the canonical v03 in-memory shape.
                        // v02's wire representation encodes the method in the
                        // first character of `sum`; don't leak that legacy
                        // map shape into nodupe or v03 re-publishing.
                        msg.identity.insert("method".to_string(), sm.to_string());
                        msg.identity.insert("value".to_string(), final_sv.clone());
                        msg.fields.insert(
                            "identity".to_string(),
                            serde_json::json!({"method": sm, "value": final_sv}).to_string(),
                        );
                    }
                }

                if let Some(link_val) = msg.fields.remove("link") {
                    msg.file_operation.insert("link".to_string(), link_val.clone());
                    msg.fields
                        .insert("fileOp".to_string(), serde_json::json!({"link": link_val}).to_string());
                }
            }
        }

        if let Some(fo_val) = msg.fields.get("fileOp").cloned() {
            if let Ok(json_val) = serde_json::from_str::<serde_json::Value>(&fo_val) {
                if let Some(obj) = json_val.as_object() {
                    for (k, v) in obj {
                        let v_str = v.as_str().unwrap_or("").to_string();
                        msg.file_operation.insert(k.clone(), v_str);
                    }
                }
            }
        }

        if let Some(parts) = msg.fields.remove("parts") {
            let p: Vec<&str> = parts.split(',').collect();
            if p.len() >= 2 {
                let style = p[0];
                let chunksz = p[1];
                if style != "i" && style != "p" {
                    if let Ok(sz) = chunksz.parse::<u64>() {
                        msg.fields.insert("size".to_string(), sz.to_string());
                    }
                }
            }
        }

        Some(msg)
    }

    fn export_mine(&self, msg: &Message, options: &serde_json::Value) -> Option<(String, HashMap<String, String>, String)> {
        let pub_time = msg.pub_time.format("%Y%m%d%H%M%S.000").to_string(); // rough approx to timev2 format
        let raw_body = format!("{} {} {}", pub_time, msg.base_url, msg.rel_path);

        let mut headers = HashMap::new();
        for (k, v) in &msg.fields {
            if ![
                "pubTime", "baseUrl", "fileOp", "relPath", "size", "blocks", "content", "identity",
            ]
            .contains(&k.as_str())
            {
                headers.insert(k.clone(), v.clone());
            }
        }

        if !msg.file_operation.is_empty() {
            headers.insert(
                "fileOp".to_string(),
                serde_json::to_string(&msg.file_operation).unwrap_or_default(),
            );
            if msg.file_operation.contains_key("directory") && msg.file_operation.contains_key("remove") {
                headers.insert("sum".to_string(), "r".to_string());
            } else if msg.file_operation.contains_key("directory") {
                headers.insert("sum".to_string(), "m".to_string());
            } else if let Some(target) = msg.file_operation.get("link") {
                headers.insert("link".to_string(), target.clone());
                headers.insert("sum".to_string(), format!("L{}", hex::encode(target)));
            } else if let Some(old) = msg.file_operation.get("rename") {
                headers.insert("oldname".to_string(), old.clone());
            } else if msg.file_operation.contains_key("remove") {
                headers.insert("sum".to_string(), "R".to_string());
            }
        } else if !msg.identity.is_empty() {
            let identity = match (msg.identity.get("method"), msg.identity.get("value")) {
                (Some(method), Some(value)) => Some((method.as_str(), value.as_str())),
                _ => msg
                    .identity
                    .iter()
                    .next()
                    .map(|(method, value)| (method.as_str(), value.as_str())),
            };
            if let Some(("md5", val)) = identity {
                if let Ok(raw) = base64::Engine::decode(&base64::engine::general_purpose::STANDARD, val) {
                    headers.insert("sum".to_string(), format!("d={}", hex::encode(raw)));
                } else {
                    headers.insert("sum".to_string(), format!("d={}", val));
                }
            } else if let Some((method, val)) = identity {
                let code = match method {
                    "sha512" => "s",
                    "arbitrary" => "a",
                    "random" => "0",
                    "cod" => "z",
                    _ => "0",
                };
                headers.insert("sum".to_string(), format!("{}={}", code, val));
            }
        }

        headers.insert("topic".to_string(), topic_derive(msg, options).join("."));

        Some((raw_body, headers, self.content_type().to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::postformat::{v03::V03, PostFormat};

    #[test]
    fn test_v02_import_file_op() {
        let v02 = V02::new();
        let body = b"20260101000000.000 file:/test_dir sub_folder";

        // Test sum = m (mkdir)
        let mut headers = HashMap::new();
        headers.insert("sum".to_string(), "m".to_string());
        let msg = v02.import_mine(body, &headers, &serde_json::Value::Null).unwrap();
        assert!(msg.file_operation.contains_key("directory"));

        // Test explicit fileOp JSON header
        let mut headers2 = HashMap::new();
        headers2.insert("fileOp".to_string(), "{\"directory\":\"\"}".to_string());
        let msg2 = v02.import_mine(body, &headers2, &serde_json::Value::Null).unwrap();
        assert!(msg2.file_operation.contains_key("directory"));
    }

    #[test]
    fn test_arbitrary_identity_round_trips_between_v02_and_v03() {
        let body = b"20260101000000.000 file:/test_dir product.dat";
        let mut headers = HashMap::new();
        headers.insert("sum".to_string(), "a=opaque-external-id".to_string());

        let v02 = V02::new();
        let imported_v02 = v02.import_mine(body, &headers, &serde_json::Value::Null).unwrap();
        assert_eq!(imported_v02.identity.get("method").map(String::as_str), Some("arbitrary"));
        assert_eq!(
            imported_v02.identity.get("value").map(String::as_str),
            Some("opaque-external-id")
        );

        let (v02_body, v02_headers, _) = v02.export_mine(&imported_v02, &serde_json::Value::Null).unwrap();
        assert_eq!(v02_body, "20260101000000.000 file:/test_dir product.dat");
        assert_eq!(v02_headers.get("sum").map(String::as_str), Some("a=opaque-external-id"));

        let v03 = V03::new();
        let (v03_body, _, _) = v03.export_mine(&imported_v02, &serde_json::Value::Null).unwrap();
        let v03_json: serde_json::Value = serde_json::from_str(&v03_body).unwrap();
        assert_eq!(
            v03_json["identity"],
            serde_json::json!({"method": "arbitrary", "value": "opaque-external-id"})
        );

        let imported_v03 = v03
            .import_mine(v03_body.as_bytes(), &HashMap::new(), &serde_json::Value::Null)
            .unwrap();
        let (_, v02_headers, _) = v02.export_mine(&imported_v03, &serde_json::Value::Null).unwrap();
        assert_eq!(v02_headers.get("sum").map(String::as_str), Some("a=opaque-external-id"));
    }
}
