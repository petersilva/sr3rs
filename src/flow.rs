// This file is part of sr4p a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

use crate::message::Message;
use crate::Config;
use anyhow::Context;
use async_trait::async_trait;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

pub mod flowcb;
pub mod log;
pub mod metrics;
pub mod sender;
pub mod subscribe;

use crate::flow::flowcb::{FailedCursor, IncomingCursor, OkCursor};
use crate::flow::log::FlowLog;
use crate::flow::metrics::Metrics;
use crate::transfer::get_transfer;
use crate::utils::redact_url;

#[derive(Debug, Default)]
pub struct Worklist {
    pub incoming: Vec<Message>,
    pub ok: Vec<Message>,
    pub rejected: Vec<Message>,
    pub failed: Vec<Message>,
    pub directories_ok: Vec<String>,
    pub gathered_from_mq: usize,
}

fn strip_base_dir_prefix(rel_path: &str, base_dir: &std::path::Path) -> Option<String> {
    let base_components = base_dir.strip_prefix(std::path::Path::new("/")).unwrap_or(base_dir);
    if base_components.as_os_str().is_empty() {
        return None;
    }

    let rel_path = std::path::Path::new(rel_path.trim_start_matches('/'));
    let stripped = rel_path.strip_prefix(base_components).ok()?;
    (!stripped.as_os_str().is_empty()).then(|| stripped.to_string_lossy().into_owned())
}

#[cfg(unix)]
fn replace_with_symlink(target: &str, destination: &std::path::Path) -> std::io::Result<()> {
    let parent = destination
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or(std::path::Path::new("."));

    for _ in 0..128 {
        let nonce = rand::random::<u64>();
        let temporary = parent.join(format!(".sr4p-link-{}-{nonce:016x}", std::process::id()));
        match std::os::unix::fs::symlink(target, &temporary) {
            Ok(()) => {
                if let Err(error) = std::fs::rename(&temporary, destination) {
                    let _ = std::fs::remove_file(&temporary);
                    return Err(error);
                }
                return Ok(());
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        }
    }

    Err(std::io::Error::new(
        std::io::ErrorKind::AlreadyExists,
        "could not allocate a temporary symlink name",
    ))
}

impl Worklist {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn clear(&mut self) {
        self.incoming.clear();
        self.ok.clear();
        self.rejected.clear();
        self.failed.clear();
        self.directories_ok.clear();
        self.gathered_from_mq = 0;
    }

    pub fn incoming_cursor(&mut self) -> IncomingCursor {
        IncomingCursor::new()
    }

    pub fn ok_cursor(&mut self) -> OkCursor {
        OkCursor::new()
    }

    pub fn failed_cursor(&mut self) -> FailedCursor {
        FailedCursor::new()
    }
}

pub fn set_local_file_attributes(local_file: &std::path::Path, msg: &Message, config: &Config) {
    let mut x = crate::filemetadata::FileMetadata::new(local_file);

    if let Some(onfly) = msg.fields.get("onfly_checksum") {
        if let Ok(json_val) = serde_json::from_str::<serde_json::Value>(onfly) {
            x.set("identity", json_val);
        } else {
            let mut id_map = serde_json::Map::new();
            id_map.insert("value".to_string(), serde_json::Value::String(onfly.clone()));
            x.set("identity", serde_json::Value::Object(id_map));
        }
    } else if !msg.identity.is_empty() {
        let mut id_map = serde_json::Map::new();
        for (k, v) in &msg.identity {
            id_map.insert(k.clone(), serde_json::Value::String(v.clone()));
        }
        x.set("identity", serde_json::Value::Object(id_map));
    }

    if config.time_copy {
        if let Some(mtime_str) = msg.fields.get("mtime") {
            x.set("mtime", mtime_str.clone());
        } else if let Ok(meta) = std::fs::metadata(local_file) {
            if let Ok(mtime) = meta.modified() {
                let dt: chrono::DateTime<chrono::Utc> = mtime.into();
                x.set("mtime", dt.to_rfc3339());
            }
        }
    } else if let Ok(meta) = std::fs::metadata(local_file) {
        if let Ok(mtime) = meta.modified() {
            let dt: chrono::DateTime<chrono::Utc> = mtime.into();
            x.set("mtime", dt.to_rfc3339());
        }
    }

    let _ = x.persist();

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mut mode = 0u32;
        if config.perm_copy {
            if let Some(mode_str) = msg.fields.get("mode") {
                if mode_str.starts_with('0') {
                    mode = u32::from_str_radix(&mode_str[1..], 8).unwrap_or(0);
                } else {
                    mode = u32::from_str_radix(mode_str, 8).unwrap_or(0);
                }
            }
        }
        if mode == 0 && config.perm_default != 0 {
            mode = config.perm_default;
        }
        if mode > 0 {
            if let Ok(metadata) = std::fs::metadata(local_file) {
                let mut perms = metadata.permissions();
                perms.set_mode(mode);
                let _ = std::fs::set_permissions(local_file, perms);
            }
        }
    }
}

/// Join `base_url` and `rel_path` into the URL that accept/reject masks are
/// matched against, carrying exactly one separator.
///
/// This is the rule Python applies in `Flow.accept` when building `urlToMatch`:
/// concatenate when either side already carries a separator (dropping one when
/// both do), otherwise insert `/`.
fn join_url(base_url: &str, rel_path: &str) -> String {
    match (base_url.ends_with('/'), rel_path.starts_with('/')) {
        (true, true) => format!("{}{}", base_url, &rel_path[1..]),
        (false, false) => format!("{}/{}", base_url, rel_path),
        _ => format!("{}{}", base_url, rel_path),
    }
}

/// Apply Sarracenia's Sundew filename transformations.
fn sundew_destination_filename(
    message: &mut Message,
    filename: &str,
    filename_option: Option<&str>,
    mut run_destfn: impl FnMut(&str, &mut Message) -> Option<String>,
) -> Option<String> {
    let Some(filename_option) = filename_option.filter(|value| *value != "None") else {
        return Some(filename.to_string());
    };

    let mut parts: Vec<String> = filename.split(':').map(str::to_string).collect();
    let first_part = parts.first().cloned().unwrap_or_default();
    let mut full_filename = filename.to_string();
    if let Some(extension) = message.fields.get("sundew_extension") {
        parts = std::iter::once(first_part.clone())
            .chain(extension.split(':').map(str::to_string))
            .collect();
        full_filename = parts.join(":");
    }

    let mut dest_filename = full_filename.clone();
    let mut satnet = String::new();
    let mut time_suffix = String::new();

    for spec in filename_option.split(':') {
        match spec {
            "WHATFN" => dest_filename = first_part.clone(),
            "HEADFN" => {
                let mut fields = first_part.split('_');
                let first = fields.next().unwrap_or_default();
                dest_filename = match fields.next() {
                    Some(second) => format!("{first}_{second}"),
                    None => first.to_string(),
                };
            }
            "SENDER" => {
                if let Some(index) = full_filename.find("SENDER=") {
                    dest_filename = full_filename[index + "SENDER=".len()..]
                        .split(':')
                        .next()
                        .unwrap_or_default()
                        .to_string();
                    if dest_filename.ends_with(':') {
                        dest_filename.pop();
                    }
                }
            }
            "NONE" | "NONESENDER" => {
                if let Some(sender_index) = full_filename.find("SENDER=") {
                    if spec == "NONE" {
                        dest_filename = full_filename[..sender_index].to_string();
                    } else {
                        // Preserve the legacy Sundew slicing behavior.
                        let separator = full_filename[sender_index..].find(':').map(|offset| sender_index + offset);
                        let end = separator
                            .map(|index| sender_index.saturating_add(index))
                            .unwrap_or_else(|| sender_index.saturating_sub(1))
                            .min(full_filename.len());
                        dest_filename = full_filename[..end].to_string();
                    }
                } else if parts.len() >= 6 {
                    let keep = if parts.get(4).is_some_and(|part| part.len() != 1) {
                        5
                    } else {
                        6
                    };
                    dest_filename = parts[..keep].join(":");
                }
                if dest_filename.ends_with(':') {
                    dest_filename.pop();
                }
            }
            _ if spec.starts_with("SATNET=") => {
                satnet.push(':');
                satnet.push_str(spec);
            }
            _ if spec.starts_with("DESTFN=") => {
                dest_filename = spec["DESTFN=".len()..].to_string();
            }
            _ if spec.starts_with("DESTFNSCRIPT=") => {
                let script = &spec["DESTFNSCRIPT=".len()..];
                if let Some(script_filename) = run_destfn(script, message) {
                    dest_filename = script_filename;
                }
            }
            "TIME" => {
                let existing_time = parts.last().filter(|part| part.len() == 14 && part.starts_with('2'));
                time_suffix = if let Some(existing_time) = existing_time {
                    format!(":{existing_time}")
                } else if let Some(pub_time) = message.fields.get("pubTime") {
                    format!(":{}", pub_time.split('.').next().unwrap_or(pub_time).replace('T', ""))
                } else {
                    let pub_time = message.pub_time.format("%Y%m%dT%H%M%S.%f").to_string();
                    format!(":{}", pub_time.split('.').next().unwrap_or(&pub_time).replace('T', ""))
                };
            }
            "" => satnet.push(':'),
            _ => {
                crate::error!("invalid DESTFN parameter: {}", spec);
                return None;
            }
        }
    }

    Some(format!("{dest_filename}{satnet}{time_suffix}"))
}

/// Report a message that cannot be turned into a transfer because a required
/// field is absent.
///
/// 422 is Python's `known_report_codes` entry *"Unprocessable Content: could
/// not determine path to transfer to"*, and the code `Flow.work` uses for the
/// same shape of failure (`new_dir message field missing`).  404 is reserved
/// for *"no pattern match"* -- a mask reject -- and 400 is not in the table at
/// all, so Python would log it as an unknown report code.
fn reject_malformed(msg: &mut Message, field: &str) {
    msg.set_report(422, format!("missing {field}"));
}

#[async_trait]
pub trait Flow: Send + Sync {
    fn config(&self) -> &Config;
    fn logger(&self) -> Arc<Mutex<FlowLog>>;
    fn metrics(&self) -> Arc<Mutex<Metrics>>;
    fn publishers(&self) -> Vec<Arc<Mutex<crate::flow::subscribe::MothPublisher>>> {
        Vec::new()
    }
    fn callbacks(&self) -> Vec<Arc<Mutex<dyn crate::flow::flowcb::FlowCB>>> {
        Vec::new()
    }
    fn run_destfn_script(&self, _script: &str, _msg: &mut Message) -> Option<String> {
        None
    }
    fn last_post_time(&self) -> Arc<Mutex<std::time::Instant>> {
        Arc::new(Mutex::new(std::time::Instant::now()))
    }

    async fn gather(&self, worklist: &mut Worklist) -> anyhow::Result<()>;

    /// Adjust needed fields once a message is accepted.
    /// The most important one being *new_dir*, which is the directory into which the file will be written.
    /// Also populate *new_file* which is the name the file is to be written to locally.
    /// Plugins are supposed to modify these delete_on_post keys in order to modify file placement.
    /// Each message gets the _mirror boolean setting, as well as the _dest_dir which is the base directory
    /// to from which relative path trees would start.

    fn message_adjust_filter(&self, msg: &mut Message) {
        self.message_adjust_filter_with_groups(msg, None);
    }

    fn message_adjust_filter_with_groups(&self, msg: &mut Message, captures: Option<&[Option<String>]>) {
        self.message_adjust_filter_with_filename(msg, captures, None);
    }

    fn message_adjust_filter_with_filename(
        &self,
        msg: &mut Message,
        captures: Option<&[Option<String>]>,
        filename_option: Option<&str>,
    ) {
        let mirror = msg.delete_on_post.get("_mirror").map(|s| s == "true").unwrap_or(false);
        let raw_dest_dir = msg
            .delete_on_post
            .get("_dest_dir")
            .cloned()
            .unwrap_or_else(|| ".".to_string());
        let config = self.config();

        crate::info!(
            " raw_dest_dir: {:?} mirror: {:?} sendTo: {:?}",
            raw_dest_dir,
            mirror,
            config.send_to
        );
        let mut vars = config.options.clone();
        for (k, v) in &msg.fields {
            vars.insert(k.clone(), v.clone());
        }
        if let Some(source) = msg.fields.get("source") {
            vars.insert("SOURCE".to_string(), source.clone());
        }

        // Fundamental problem here... if expanding raw_dest_dir... should give the root of the tree.
        // if relPath was from / ... so instead of destdir.. it could be something wildly different.
        //
        let mut dest_dir = crate::config::variable_expansion::expand_variables(&raw_dest_dir, &vars);
        if let Some(groups) = captures {
            let sundew_compat = config
                .options
                .get("sundew_compat_regex_first_match_is_zero")
                .map(|value| crate::config::is_true(value))
                .unwrap_or(false);
            dest_dir = crate::config::variable_expansion::expand_regex_groups(&dest_dir, groups, sundew_compat);
        }
        let mut rel_path = msg.rel_path.clone();

        if let Some(strip_val) = msg.delete_on_post.get("_strip").cloned() {
            if let Ok(n) = strip_val.parse::<usize>() {
                if n > 0 {
                    let parts: Vec<&str> = rel_path.split('/').filter(|s| !s.is_empty()).collect();
                    if parts.len() > n {
                        rel_path = parts[n..].join("/");
                    }
                    let path_components: Vec<&str> = rel_path.split('/').collect();
                    let mut rename_source_relative_to_new_dir = false;
                    for f in ["rename", "move", "link", "hlink"] {
                        if let Some(target) = msg.file_operation.get_mut(f) {
                            let target_components: Vec<&str> = target.split('/').collect();
                            let mut strip = n;
                            if target_components.first() == Some(&"") {
                                strip += 1;
                            }
                            if target_components.len() > strip {
                                let rest = &target_components[strip..];
                                let parent_components = rest.iter().filter(|part| **part == "..").count();
                                let to_climb = path_components.len().saturating_sub(parent_components + 1);
                                *target = format!("{}{}", "../".repeat(to_climb), rest.join("/"));
                                if matches!(f, "rename" | "move") {
                                    rename_source_relative_to_new_dir = true;
                                }
                            }
                        }
                    }
                    if rename_source_relative_to_new_dir {
                        msg.delete_on_post
                            .insert("_rename_source_relative_to_new_dir".to_string(), "true".to_string());
                    }
                }
            } else {
                let pattern = strip_val.trim_start_matches('/');
                let re_opt = regex::Regex::new(pattern).or_else(|_| regex::Regex::new(&strip_val)).ok();
                if let Some(re) = re_opt {
                    rel_path = re.replace(&rel_path, "").trim_start_matches('/').to_string();
                    // Regex strip applies the same replacement to relPath and
                    // the operation target. Unlike numeric strip above, it does
                    // not rebase the source relative to the new file's parent,
                    // so relative rename sources remain rooted at dest_dir.
                    for f in ["rename", "move", "link", "hlink"] {
                        if let Some(target) = msg.file_operation.get_mut(f) {
                            let stripped_target = re.replace(target, "").trim_start_matches('/').to_string();
                            *target = stripped_target;
                        }
                    }
                } else {
                    crate::warn!("Invalid strip value: {}", strip_val);
                }
            }
        }

        // A configured baseDir overrides the path root implied by baseUrl.
        // Messages posted with a root SFTP baseUrl can carry the full absolute
        // source path in relPath; strip baseDir before building the mirrored
        // destination path, using lexical path components only.
        if let Some(base_dir) = config.base_dir.as_deref() {
            if let Some(stripped) = strip_base_dir_prefix(&rel_path, base_dir) {
                rel_path = stripped;
            }
        }

        // crate::info!("initial dest_dir: {:?} mirror: {:?}, rel_path: {:?}", dest_dir, mirror, rel_path);

        // Python rebases absolute fileOp paths from the message's source
        // baseDir/baseUrl onto the accepted destination root before mirroring.
        // Prefer the flow's configured baseDir; otherwise use the path portion
        // of baseUrl, matching Python's updateFieldsAccepted fallback.
        let source_prefix = match config.base_dir.as_ref() {
            Some(old_base_dir) if !old_base_dir.as_os_str().is_empty() => {
                let old_base_dir = old_base_dir.to_string_lossy().into_owned();
                (old_base_dir.len() > 1).then_some((old_base_dir, true, true))
            }
            _ => url::Url::parse(&msg.base_url)
                .ok()
                .map(|url| {
                    let is_posix_path = matches!(url.scheme(), "file" | "ftp" | "sftp");
                    (url.path().to_string(), is_posix_path, false)
                })
                .filter(|(path, is_posix_path, _)| {
                    if *is_posix_path {
                        !path.trim_matches('/').is_empty()
                    } else {
                        path.len() > 1
                    }
                }),
        };
        if !dest_dir.is_empty() {
            if let Some((source_prefix, is_posix_path, configured_base_dir)) = source_prefix {
                for field in ["link", "hlink", "rename", "move"] {
                    if let Some(target) = msg.file_operation.get_mut(field) {
                        let rebased = if is_posix_path {
                            let target_path = std::path::Path::new(target);
                            let source_prefix_path = std::path::Path::new(&source_prefix);
                            let suffix = target_path.strip_prefix(source_prefix_path).ok().or_else(|| {
                                // With an explicit baseDir, SFTP messages may
                                // carry this absolute source path relative to
                                // the URL root (without its leading slash).
                                if configured_base_dir && !target_path.is_absolute() {
                                    let relative_prefix = source_prefix_path
                                        .strip_prefix(std::path::Path::new("/"))
                                        .unwrap_or(source_prefix_path);
                                    target_path.strip_prefix(relative_prefix).ok()
                                } else {
                                    None
                                }
                            });
                            suffix.map(|suffix| {
                                std::path::PathBuf::from(&dest_dir)
                                    .join(suffix)
                                    .to_string_lossy()
                                    .into_owned()
                            })
                        } else {
                            target
                                .strip_prefix(&source_prefix)
                                .map(|suffix| format!("{dest_dir}{suffix}"))
                        };
                        if let Some(rebased) = rebased {
                            *target = rebased;
                        }
                    }
                }
            }
        }

        let clean_rel = rel_path.trim_start_matches('/');
        let clean_dest = dest_dir.trim_start_matches('/');
        if let Some(new_rel) = clean_rel.strip_prefix(clean_dest) {
            rel_path = new_rel.trim_start_matches('/').to_string();
        }

        let mut new_dir = dest_dir.clone();

        let parts: Vec<&str> = rel_path.split('/').filter(|s| !s.is_empty()).collect();
        let is_dir_msg = msg.file_operation.contains_key("directory");

        let (dir_parts, mut filename) = if is_dir_msg {
            (rel_path.clone(), "".to_string())
        } else if parts.len() > 1 {
            (parts[..parts.len() - 1].join("/"), parts.last().unwrap_or(&"").to_string())
        } else {
            ("".to_string(), parts.last().unwrap_or(&"").to_string())
        };

        //crate::info!("2nd raw_dest_dir: {:?} mirror: {:?}, dir_parts: {:?}, filename: {:?}", raw_dest_dir, mirror, dir_parts, filename);
        if (mirror || is_dir_msg) && !dir_parts.is_empty() {
            if !new_dir.is_empty() && new_dir != "." {
                if !new_dir.ends_with('/') {
                    new_dir.push('/');
                }
                new_dir.push_str(&dir_parts);
            } else {
                new_dir = dir_parts.clone();
            }
        }

        let original_filename = filename.clone();
        if !is_dir_msg {
            if let Some(mode) = filename_option {
                if let Some(renamed) =
                    sundew_destination_filename(msg, &filename, Some(mode), |script, msg| self.run_destfn_script(script, msg))
                {
                    filename = renamed;
                }
            }

            // An in-place block is fetched from a range of the original source,
            // but stored locally as a temporary per-block file. Python uses this
            // suffix to mark the local file for the reassembly callback.
            if config.download {
                if let Ok(Some(blocks)) = crate::block::Blocks::from_message(msg) {
                    if blocks.method == "inplace" {
                        if let Some(number) = blocks.number.filter(|number| *number >= 0) {
                            if !filename.contains("§block_") {
                                filename.push_str(&crate::block::filename_suffix(number, blocks.size));
                            }
                        }
                    }
                }
            }

            if filename != original_filename {
                let new_rel_path = if dir_parts.is_empty() {
                    filename.clone()
                } else {
                    format!("{dir_parts}/{filename}")
                };
                msg.delete_on_post.insert("new_rel_path".to_string(), new_rel_path);
            }
        }

        msg.delete_on_post
            .insert("new_dir".to_string(), new_dir.trim_end_matches('/').to_string());
        msg.delete_on_post.insert("new_file".to_string(), filename.to_string());

        //crate::info!(" new_dir: {:?}, filename: {:?}", new_dir, filename);

        let new_full_path = if new_dir.is_empty() || new_dir == "." {
            PathBuf::from(&filename)
        } else {
            PathBuf::from(&new_dir).join(&filename)
        };

        let base_dir_opt = config
            .post_base_dir
            .as_ref()
            .or_else(|| config.publishers.first().and_then(|p| p.base_dir.as_ref()));

        if let Some(base_dir) = base_dir_opt {
            if let Ok(new_rel) = new_full_path.strip_prefix(base_dir) {
                let p_str = new_rel.to_string_lossy().into_owned();
                msg.delete_on_post.insert("_post_rel_path".to_string(), p_str.clone());
                msg.fields.insert("_post_rel_path".to_string(), p_str);
            }
        }

        crate::info!(
            " post_base_dir: {:?}, new_full_path: {:?}, rel_path: {:?}",
            config.post_base_dir,
            new_full_path,
            msg.rel_path
        );
        //crate::info!("message_adjust_filter END" );
    }

    async fn filter(&self, worklist: &mut Worklist) -> anyhow::Result<()> {
        let config = self.config();
        let mut filtered_incoming = Vec::new();
        let mut rejected_count = 0;

        for m in worklist.incoming.drain(..) {
            let mut m = m;
            derive_source(config, &mut m);

            // No baseUrl means there is no URL to match or download from, and
            // no relPath means no file to transfer -- `message_adjust_filter`
            // would derive an empty `new_file` and `work()` would aim the
            // download at the destination directory itself.  Either way the
            // message is malformed rather than unmatched, so this is checked
            // before the masks: no pattern can rescue it.  Python has no
            // graceful path either -- `m['baseUrl'][-1]` in `Flow.accept`
            // raises IndexError.
            if m.base_url.trim().is_empty() || m.rel_path.trim().is_empty() {
                let mut msg = m;
                let field = if msg.base_url.trim().is_empty() {
                    "baseUrl"
                } else {
                    "relPath"
                };
                reject_malformed(&mut msg, field);
                worklist.rejected.push(msg);
                rejected_count += 1;
                continue;
            }

            // Python matches masks against `urlToMatch` only; the bare `rel_path`
            // is never tested on its own.
            let url_to_match = join_url(&m.base_url, &m.rel_path);
            let mut matched_filter = None;

            for mask in &config.masks {
                if let Some(groups) = mask.capture_groups(&url_to_match) {
                    // Python deliberately does not retain a match object for
                    // the catch-all mask; only explicit masks provide captures.
                    let groups = (mask.pattern != ".*").then_some(groups);
                    matched_filter = Some((mask.clone(), groups));
                    break;
                }
            }

            if let Some((mask, captures)) = matched_filter {
                let mut msg = m;
                if mask.accepting {
                    msg.delete_on_post
                        .insert("_dest_dir".to_string(), mask.directory.to_string_lossy().to_string());
                    msg.delete_on_post.insert("_mirror".to_string(), mask.mirror.to_string());
                    if let Some(strip_val) = mask.strip.clone().or_else(|| config.strip.clone()) {
                        msg.delete_on_post.insert("_strip".to_string(), strip_val);
                    }
                    filtered_incoming.push((msg, captures, mask.filename));
                } else {
                    msg.set_report(404, format!("reject mask {}", mask.pattern));
                    worklist.rejected.push(msg);
                    rejected_count += 1;
                }
            } else if config.accept_unmatched {
                let mut msg = m;
                if config.file_size_max > 0 {
                    if let Some(size_str) = msg.fields.get("size") {
                        if let Ok(size) = size_str.parse::<u64>() {
                            if size > config.file_size_max {
                                msg.set_report(413, format!("size {} exceeds fileSizeMax {}", size, config.file_size_max));
                                worklist.rejected.push(msg);
                                rejected_count += 1;
                                continue;
                            }
                        }
                    }
                }
                msg.delete_on_post
                    .insert("_dest_dir".to_string(), config.directory.to_string_lossy().to_string());
                msg.delete_on_post.insert("_mirror".to_string(), config.mirror.to_string());
                if let Some(strip_val) = config.strip.clone() {
                    msg.delete_on_post.insert("_strip".to_string(), strip_val);
                }
                filtered_incoming.push((msg, None, config.filename.clone()));
            } else {
                let mut msg = m;
                msg.set_report(404, format!("unmatched pattern {}", url_to_match));
                worklist.rejected.push(msg);
                rejected_count += 1;
            }
        }

        {
            let metrics_arc = self.metrics();
            let mut metrics = metrics_arc.lock().await;
            metrics.flow.msg_count_rejected += rejected_count;
        }

        let mut final_incoming = Vec::with_capacity(filtered_incoming.len());

        for (mut msg, captures, filename_option) in filtered_incoming {
            // this loop is updateFieldsAccepted from python...
            self.message_adjust_filter_with_filename(&mut msg, captures.as_deref(), filename_option.as_deref());
            crate::debug!("updatedFields for Accepted message : {:?} ", msg);
            final_incoming.push(msg);
        }
        worklist.incoming = final_incoming;

        for cb_mutex in self.callbacks() {
            let cb = cb_mutex.lock().await;
            cb.after_accept(worklist).await?;
        }

        {
            let logger_arc = self.logger();
            let mut logger = logger_arc.lock().await;
            logger.after_accept(config, worklist);
        }

        if !worklist.rejected.is_empty() {
            self.ack(worklist).await?;
            worklist.rejected.clear();
        }
        Ok(())
    }

    async fn accept(&self, _worklist: &mut Worklist) -> anyhow::Result<()> {
        crate::info!("AcCepting!? ");
        Ok(())
    }

    async fn work(&self, worklist: &mut Worklist) -> anyhow::Result<()> {
        let config = self.config();
        if !config.download {
            let mut count = 0;
            for m in worklist.incoming.drain(..) {
                crate::debug!("WORK: download disabled, skipping {}", m.rel_path);
                worklist.ok.push(m);
                count += 1;
            }
            {
                let metrics_arc = self.metrics();
                let mut metrics = metrics_arc.lock().await;
                metrics.flow.msg_count_out += count;
            }
            return Ok(());
        }

        let mut ok_count = 0;
        let mut failed_count = 0;
        let mut rejected_count = 0;
        let mut bytes_in = 0;

        for mut m in worklist.incoming.drain(..) {
            let scheme = match url::Url::parse(&m.base_url) {
                Ok(u) => u.scheme().to_string(),
                Err(_) => {
                    crate::error!("WORK: invalid base_url: {}", redact_url(&m.base_url));
                    worklist.failed.push(m);
                    failed_count += 1;
                    continue;
                }
            };

            if let Ok(Some(blocks)) = crate::block::Blocks::from_message(&m) {
                if blocks.method == "inplace" && blocks.number.is_some() && scheme != "http" && scheme != "https" {
                    crate::error!(
                        "WORK: in-place block range retrieval is only supported over HTTP(S), not {}",
                        scheme
                    );
                    m.set_report(501, "in-place block transfer is not supported for this protocol");
                    worklist.rejected.push(m);
                    rejected_count += 1;
                    continue;
                }
            }

            if let Some(transfer) = get_transfer(&scheme, config) {
                let dest_dir = m
                    .delete_on_post
                    .get("_dest_dir")
                    .map(std::path::PathBuf::from)
                    .unwrap_or_else(|| config.directory.clone());

                let mirror = m.delete_on_post.get("_mirror").map(|s| s == "true").unwrap_or(config.mirror);

                let local_file = if let (Some(new_dir), Some(new_file)) =
                    (m.delete_on_post.get("new_dir"), m.delete_on_post.get("new_file"))
                {
                    if new_dir == "." {
                        std::path::PathBuf::from(new_file)
                    } else {
                        std::path::PathBuf::from(new_dir).join(new_file)
                    }
                } else {
                    // Fallback to legacy computation if they are missing
                    let rel_path = m.rel_path.trim_start_matches('/');
                    if mirror {
                        dest_dir.join(rel_path)
                    } else {
                        let filename = std::path::Path::new(rel_path)
                            .file_name()
                            .unwrap_or_else(|| std::ffi::OsStr::new("unknown"));
                        dest_dir.join(filename)
                    }
                };

                if m.file_operation.contains_key("directory")
                    && !m.file_operation.contains_key("rename")
                    && !m.file_operation.contains_key("move")
                    && !m.file_operation.contains_key("remove")
                    && !m.file_operation.contains_key("delete")
                    && !m.file_operation.contains_key("unlink")
                    && !m.file_operation.contains_key("rmdir")
                {
                    if !mirror {
                        m.set_report(202, format!("skipping mkdir {}", local_file.display()));
                        worklist.rejected.push(m);
                        continue;
                    }

                    match std::fs::create_dir_all(&local_file) {
                        Ok(_) => {
                            crate::info!("WORK: created directory {}", local_file.display());
                            #[cfg(unix)]
                            {
                                if let Some(mode_str) = m.fields.get("mode") {
                                    use std::os::unix::fs::PermissionsExt;
                                    let mode_val = if mode_str.starts_with('0') {
                                        u32::from_str_radix(&mode_str[1..], 8).unwrap_or(0)
                                    } else {
                                        u32::from_str_radix(mode_str, 8).unwrap_or(0)
                                    };
                                    if mode_val > 0 {
                                        if let Ok(metadata) = std::fs::metadata(&local_file) {
                                            let mut perms = metadata.permissions();
                                            perms.set_mode(mode_val);
                                            let _ = std::fs::set_permissions(&local_file, perms);
                                        }
                                    }
                                }
                            }
                            m.fields.insert("size".to_string(), "0".to_string());
                            worklist.directories_ok.push(local_file.to_string_lossy().to_string());
                            worklist.ok.push(m);
                            ok_count += 1;
                        }
                        Err(e) => {
                            crate::error!("WORK: failed to create directory {}: {}", local_file.display(), e);
                            worklist.failed.push(m);
                            failed_count += 1;
                        }
                    }
                    continue;
                }

                // Handle delete / remove / unlink file operations
                if m.file_operation.contains_key("remove")
                    || m.file_operation.contains_key("delete")
                    || m.file_operation.contains_key("unlink")
                    || m.file_operation.contains_key("rmdir")
                {
                    if local_file.is_dir() {
                        let _ = std::fs::remove_dir_all(&local_file);
                    } else if local_file.exists() {
                        let _ = std::fs::remove_file(&local_file);
                    }
                    crate::info!("WORK: removed local file/dir {}", local_file.display());
                    m.set_report(201, "removed".to_string());
                    worklist.ok.push(m);
                    ok_count += 1;
                    continue;
                }

                // Handle rename / move file operations
                if let Some(src_path_str) = m
                    .file_operation
                    .get("rename")
                    .or_else(|| m.file_operation.get("move"))
                    .cloned()
                {
                    let rename_base = if m
                        .delete_on_post
                        .get("_rename_source_relative_to_new_dir")
                        .is_some_and(|value| value == "true")
                    {
                        local_file.parent().unwrap_or(&dest_dir)
                    } else {
                        &dest_dir
                    };
                    let old_file = if std::path::Path::new(&src_path_str).is_absolute() {
                        std::path::PathBuf::from(&src_path_str)
                    } else if mirror {
                        rename_base.join(&src_path_str)
                    } else {
                        let fname = std::path::Path::new(&src_path_str)
                            .file_name()
                            .unwrap_or_else(|| std::ffi::OsStr::new(""));
                        rename_base.join(fname)
                    };

                    if let Some(parent) = local_file.parent() {
                        let _ = std::fs::create_dir_all(parent);
                    }

                    // `exists()` follows symlinks, so use symlink_metadata to
                    // recognize dangling symlink sources too.
                    let rename_result =
                        std::fs::symlink_metadata(&old_file).and_then(|_| std::fs::rename(&old_file, &local_file));
                    match rename_result {
                        Ok(()) => {
                            crate::info!("WORK: renamed {} to {}", old_file.display(), local_file.display());
                            m.set_report(201, "renamed".to_string());
                            worklist.ok.push(m);
                            ok_count += 1;
                            continue;
                        }
                        Err(error) if m.file_operation.contains_key("hlink") || m.file_operation.contains_key("directory") => {
                            crate::warn!(
                                "WORK: rename source {} unavailable for {}; deferring link/directory rename: {}",
                                old_file.display(),
                                local_file.display(),
                                error
                            );
                            for cb_mutex in self.callbacks() {
                                let cb = cb_mutex.lock().await;
                                let _ = cb.on_work_failed(&m).await;
                            }
                            worklist.failed.push(m);
                            failed_count += 1;
                            continue;
                        }
                        Err(error) if m.file_operation.contains_key("link") => {
                            // A coalesced link+rename message may omit the
                            // temporary symlink announcement. If its local
                            // rename source is therefore absent, create the
                            // advertised final link directly below.
                            crate::info!(
                                "WORK: coalesced link rename source {} unavailable for {}; creating final link instead: {}",
                                old_file.display(),
                                local_file.display(),
                                error
                            );
                        }
                        Err(error) => {
                            // A normal file rename can arrive before its old
                            // copy was transferred. Fetch the advertised new
                            // path rather than accepting a missing local rename.
                            crate::info!(
                                "WORK: rename source {} unavailable for {}; downloading new path instead: {}",
                                old_file.display(),
                                local_file.display(),
                                error
                            );
                        }
                    }
                }

                // Handle link / hlink / symlink file operations
                if let Some(target_str) = m
                    .file_operation
                    .get("link")
                    .or_else(|| m.file_operation.get("hlink"))
                    .cloned()
                {
                    if let Some(parent) = local_file.parent() {
                        let _ = std::fs::create_dir_all(parent);
                    }

                    let is_hlink = m.file_operation.contains_key("hlink");
                    let mut linked = false;

                    if is_hlink {
                        let _ = std::fs::remove_file(&local_file);
                        let target_file = if std::path::Path::new(&target_str).is_absolute() {
                            std::path::PathBuf::from(&target_str)
                        } else if mirror {
                            dest_dir.join(&target_str)
                        } else {
                            let fname = std::path::Path::new(&target_str)
                                .file_name()
                                .unwrap_or_else(|| std::ffi::OsStr::new(""));
                            dest_dir.join(fname)
                        };
                        if std::fs::hard_link(&target_file, &local_file).is_ok() {
                            linked = true;
                        }
                    } else {
                        #[cfg(unix)]
                        if replace_with_symlink(&target_str, &local_file).is_ok() {
                            linked = true;
                        }
                    }

                    if linked {
                        crate::info!("WORK: linked {} -> {}", local_file.display(), target_str);
                        m.set_report(201, "linked".to_string());
                        worklist.ok.push(m);
                        ok_count += 1;
                        continue;
                    } else if !is_hlink {
                        crate::info!("WORK: link creation failed for {}, accepting", local_file.display());
                        m.set_report(201, "linked (failed)".to_string());
                        worklist.ok.push(m);
                        ok_count += 1;
                        continue;
                    }
                    // If hardlink creation failed, fall through to download from source
                }

                if let Some(content_str) = m.fields.get("content").cloned() {
                    if let Some(parent) = local_file.parent() {
                        let _ = std::fs::create_dir_all(parent);
                    }

                    let bytes = if let Ok(json_val) = serde_json::from_str::<serde_json::Value>(&content_str) {
                        if let Some(val_str) = json_val.get("value").and_then(|v| v.as_str()) {
                            let encoding = json_val.get("encoding").and_then(|e| e.as_str()).unwrap_or("identity");
                            if encoding == "base64" || encoding == "b64" {
                                use base64::{engine::general_purpose::STANDARD, Engine as _};
                                STANDARD.decode(val_str).unwrap_or_else(|_| val_str.as_bytes().to_vec())
                            } else {
                                val_str.as_bytes().to_vec()
                            }
                        } else {
                            content_str.as_bytes().to_vec()
                        }
                    } else if let Ok(bytes) = base64::Engine::decode(&base64::engine::general_purpose::STANDARD, &content_str) {
                        bytes
                    } else {
                        content_str.as_bytes().to_vec()
                    };

                    match std::fs::write(&local_file, &bytes) {
                        Ok(_) => {
                            crate::info!(
                                "WORK: written from message ok: {} ({} bytes)",
                                local_file.display(),
                                bytes.len()
                            );
                            m.fields.insert("size".to_string(), bytes.len().to_string());
                            set_local_file_attributes(&local_file, &m, config);
                            worklist.ok.push(m);
                            ok_count += 1;
                            bytes_in += bytes.len() as u64;
                            continue;
                        }
                        Err(e) => {
                            crate::error!("WORK: failed to write content to {}: {}", local_file.display(), e);
                            worklist.failed.push(m);
                            failed_count += 1;
                            continue;
                        }
                    }
                }

                if local_file.is_file() {
                    if let (Some(method), Some(remote_val)) = (m.identity.get("method"), m.identity.get("value")) {
                        if method != "cod" && method != "random" {
                            let mut fmd = crate::filemetadata::FileMetadata::new(&local_file);
                            let cached_mtime = fmd.get_str("mtime");
                            let disk_mtime = std::fs::metadata(&local_file).ok().and_then(|meta| {
                                meta.modified().ok().map(|mt| {
                                    let dt: chrono::DateTime<chrono::Utc> = mt.into();
                                    dt.to_rfc3339()
                                })
                            });

                            let mut cached_local_val = None;
                            if let (Some(c_mtime), Some(ref d_mtime)) = (cached_mtime, &disk_mtime) {
                                if c_mtime >= *d_mtime {
                                    if let Some(id_val) = fmd.get("identity") {
                                        if id_val.get("method").and_then(|v| v.as_str()) == Some(method) {
                                            if let Some(val) = id_val.get("value").and_then(|v| v.as_str()) {
                                                cached_local_val = Some(val.to_string());
                                            }
                                        }
                                    }
                                }
                            }

                            let local_val = match cached_local_val {
                                Some(val) => Some(val),
                                None => {
                                    if let Some(mut id_obj) = crate::identity::factory(method) {
                                        if id_obj.update_file(local_file.to_str().unwrap_or("")).is_ok() {
                                            let val = id_obj.value();
                                            let mut id_json = serde_json::Map::new();
                                            id_json.insert("method".to_string(), serde_json::Value::String(method.clone()));
                                            id_json.insert("value".to_string(), serde_json::Value::String(val.clone()));
                                            fmd.set("identity", serde_json::Value::Object(id_json));
                                            if let Some(ref mtime_str) = disk_mtime {
                                                fmd.set("mtime", mtime_str.clone());
                                            }
                                            let _ = fmd.persist();
                                            Some(val)
                                        } else {
                                            None
                                        }
                                    } else {
                                        None
                                    }
                                }
                            };

                            if let Some(local_val) = local_val {
                                if &local_val == remote_val {
                                    let reason = format!("same checksum {}", local_file.display());
                                    crate::info!(
                                        "WORK: file {} already exists with same checksum, rejecting download",
                                        local_file.display()
                                    );
                                    m.set_report(304, reason);
                                    worklist.rejected.push(m);
                                    rejected_count += 1;
                                    continue;
                                }
                            }
                        }
                    }
                }

                let mut cb_handled = None;
                for cb_mutex in self.callbacks() {
                    let cb = cb_mutex.lock().await;
                    let res = cb.download(&m, &local_file).await;
                    let cb_name = cb.name().to_string();
                    match res {
                        Ok(Some(size)) => {
                            cb_handled = Some(Ok((cb_name, size)));
                            break;
                        }
                        Ok(None) => {}
                        Err(e) => {
                            cb_handled = Some(Err((cb_name, e)));
                            break;
                        }
                    }
                }

                if let Some(res) = cb_handled {
                    match res {
                        Ok((cb_name, size)) => {
                            crate::info!(
                                "WORK: ({}) downloaded {} to {} ({} bytes)",
                                cb_name,
                                m.rel_path,
                                local_file.display(),
                                size
                            );
                            m.fields.insert("size".to_string(), size.to_string());
                            set_local_file_attributes(&local_file, &m, config);
                            worklist.ok.push(m);
                            ok_count += 1;
                            bytes_in += size as u64;
                        }
                        Err((cb_name, e)) => {
                            crate::error!("WORK: {} download failed for {}: {}", cb_name, m.rel_path, e);
                            worklist.failed.push(m);
                            failed_count += 1;
                        }
                    }
                    continue;
                }

                let attempts = config.attempts.max(1);
                let mut transfer_res = None;
                for attempt in 1..=attempts {
                    match transfer.get(&m, &local_file).await {
                        Ok(size) => {
                            transfer_res = Some(Ok(size));
                            break;
                        }
                        Err(e) => {
                            if attempt < attempts {
                                crate::warn!(
                                    "WORK: download attempt {}/{} failed for {}: {}. Retrying...",
                                    attempt,
                                    attempts,
                                    m.rel_path,
                                    e
                                );
                                tokio::time::sleep(tokio::time::Duration::from_millis(200)).await;
                            } else {
                                transfer_res = Some(Err(e));
                            }
                        }
                    }
                }

                match transfer_res.unwrap() {
                    Ok(size) => {
                        crate::info!("WORK: downloaded {} to {} ({} bytes)", m.rel_path, local_file.display(), size);
                        if let Ok(Some(blocks)) = crate::block::Blocks::from_message(&m) {
                            if blocks.method == "inplace" && blocks.number.is_some() {
                                if let (Some(method), Some(expected)) = (m.identity.get("method"), m.identity.get("value")) {
                                    if matches!(method.as_str(), "md5" | "sha512") {
                                        match Message::compute_identity_range(&local_file, method, 0, size) {
                                            Ok(actual) if &actual == expected => {}
                                            Ok(actual) => {
                                                crate::error!(
                                                    "WORK: checksum mismatch for block {} of {}",
                                                    blocks.number.unwrap_or_default(),
                                                    m.rel_path
                                                );
                                                crate::debug!("block checksum expected {}, got {}", expected, actual);
                                                let _ = std::fs::remove_file(&local_file);
                                                worklist.failed.push(m);
                                                failed_count += 1;
                                                continue;
                                            }
                                            Err(error) => {
                                                crate::error!(
                                                    "WORK: could not validate block {} of {}: {}",
                                                    blocks.number.unwrap_or_default(),
                                                    m.rel_path,
                                                    error
                                                );
                                                let _ = std::fs::remove_file(&local_file);
                                                worklist.failed.push(m);
                                                failed_count += 1;
                                                continue;
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        m.fields.insert("size".to_string(), size.to_string());
                        if let Ok(Some(mut blocks)) = crate::block::Blocks::from_message(&m) {
                            if blocks.method == "inplace" && blocks.number.is_some() {
                                blocks.method = "separate".to_string();
                                if let Err(e) = blocks.write_to_message(&mut m) {
                                    crate::error!("WORK: could not update downloaded block metadata: {}", e);
                                    worklist.failed.push(m);
                                    failed_count += 1;
                                    continue;
                                }
                            }
                        }
                        set_local_file_attributes(&local_file, &m, config);
                        worklist.ok.push(m);
                        ok_count += 1;
                        bytes_in += size as u64;
                    }
                    Err(e) => {
                        crate::error!("WORK: download failed after {} attempts for {}: {}", attempts, m.rel_path, e);
                        for cb_mutex in self.callbacks() {
                            let cb = cb_mutex.lock().await;
                            let _ = cb.on_work_failed(&m).await;
                        }
                        worklist.failed.push(m);
                        failed_count += 1;
                    }
                }
            } else {
                crate::error!("WORK: unsupported protocol: {}", scheme);
                worklist.failed.push(m);
                failed_count += 1;
            }
        }

        {
            let metrics_arc = self.metrics();
            let mut metrics = metrics_arc.lock().await;
            metrics.flow.msg_count_out += ok_count;
            metrics.flow.msg_count_failed += failed_count;
            metrics.flow.msg_count_rejected += rejected_count;
            metrics.flow.byte_count_in += bytes_in;
        }

        Ok(())
    }

    fn message_adjust_post(&self, m: &mut Message, p: &crate::config::publisher::Publisher) {
        crate::posting::adjust_post_message(m, p);
    }

    async fn post(&self, worklist: &mut Worklist) -> anyhow::Result<()> {
        if !self.config().is_active() {
            crate::debug!("POST: component is passive, skipping post.");
            return Ok(());
        }

        let publishers = self.publishers();
        if publishers.is_empty() {
            return Ok(());
        }

        let config = self.config();
        let retry_publish_until_success =
            config.instance.is_none() && config.sleep.is_zero() && matches!(config.component.as_str(), "post" | "cpost");

        let rate_max = config.message_rate_max;
        if rate_max > 0.0 && !worklist.ok.is_empty() {
            let est_duration = worklist.ok.len() as f64 / rate_max;
            if est_duration >= 1.0 {
                crate::info!(
                    "messageRateMax {:.1} m/s pacing {} messages over {:.2}s",
                    rate_max,
                    worklist.ok.len(),
                    est_duration
                );
            }
        }

        let last_post_arc = self.last_post_time();
        let mut next_ok = Vec::new();
        let mut failed_count = 0;
        let mut bytes_out = 0;

        for m in worklist.ok.drain(..) {
            if config.component == "poll" && m.delete_on_post.contains_key("_gathered_from_mq") {
                crate::debug!(
                    "POST: message came from MQ loopback subscription, skipping re-post: {}",
                    m.rel_path
                );
                next_ok.push(m);
                continue;
            }

            if rate_max > 0.0 {
                let min_interval = std::time::Duration::from_secs_f64(1.0 / rate_max);
                let mut last = last_post_arc.lock().await;
                let elapsed = last.elapsed();
                if elapsed < min_interval {
                    tokio::time::sleep(min_interval - elapsed).await;
                }
                *last = std::time::Instant::now();
            }

            let mut failed_indices = Vec::new();
            for (idx, pub_mutex) in publishers.iter().enumerate() {
                // Clone the message for each publisher to avoid cross-contamination of modifications
                // like rel_path and base_url.
                let mut m_copy = m.clone();
                self.message_adjust_post(&mut m_copy, &self.config().publishers[idx]);
                let mut p = pub_mutex.lock().await;
                let result = if retry_publish_until_success {
                    p.publish_until_success(&m_copy).await;
                    Ok(())
                } else {
                    p.publish_mut(&m_copy).await
                };
                match result {
                    Ok(_) => {
                        // One line per publisher, matching sr3's after_post logging (the
                        // flow tests count these to measure how many copies were posted).
                        crate::info!("flow posting message: rel_path: \"{}\" {:?}", m_copy.rel_path, m_copy);
                    }
                    Err(e) => {
                        crate::error!("POST: failed to publish to {}: {}", redact_url(&p.broker.redacted()), e);
                        failed_indices.push(idx);
                    }
                }
            }

            if failed_indices.is_empty() {
                // Approximate bytes out by calculating size field or payload
                if let Some(size_str) = m.fields.get("size") {
                    bytes_out += size_str.parse::<u64>().unwrap_or(0);
                }
                next_ok.push(m);
            } else {
                for cb_mutex in self.callbacks() {
                    let cb = cb_mutex.lock().await;
                    let _ = cb.on_post_failed(&m).await;
                }
                worklist.failed.push(m);
                failed_count += 1;
            }
        }
        worklist.ok = next_ok;

        {
            let metrics_arc = self.metrics();
            let mut metrics = metrics_arc.lock().await;
            metrics.flow.msg_count_failed += failed_count;
            metrics.flow.byte_count_out += bytes_out;
        }

        Ok(())
    }

    async fn ack(&self, _worklist: &mut Worklist) -> anyhow::Result<()> {
        Ok(())
    }

    fn message_adjust_work(&self, m: &mut Message) {
        if m.delete_on_post.contains_key("new_base_url") {
            m.delete_on_post.insert("old_base_url".to_string(), m.base_url.clone());

            m.base_url = m.delete_on_post.get("new_base_url").clone().unwrap().to_string();
            crate::info!("adjusting new_base_url: {:?}", m.base_url);
        }

        if m.delete_on_post.contains_key("new_rel_path") {
            // Deferred: check file name matches rel_path last element, update rel_path if need be.

            m.delete_on_post.insert("old_rel_path".to_string(), m.rel_path.clone());

            m.rel_path = m.delete_on_post.get("new_rel_path").clone().unwrap().to_string();
            crate::info!("adjusting new_rel_path: {:?}", m.rel_path);
        }
    }

    async fn run_once(&self, worklist: &mut Worklist) -> anyhow::Result<usize> {
        let cycle_start = std::time::Instant::now();
        let config = self.config();
        let active = config.is_active();

        if !active {
            if config.component == "poll" {
                // In passive mode, POLL still gathers from the broker to warm its cache.
                crate::debug!("RUN_ONCE: (passive poll) calling gather...");
                self.gather(worklist).await?;
                crate::debug!("RUN_ONCE: (passive poll) gather returned.");
                // But we SKIP calling callbacks (which includes the Poll plugin itself)
            } else {
                // Other components just sleep when passive.
                return Ok(0);
            }
        } else {
            // Active mode: normal behavior.
            crate::debug!("RUN_ONCE: (active) calling gather...");
            self.gather(worklist).await?;
            crate::debug!(
                "RUN_ONCE: (active) gather returned. worklist.incoming.len()={}",
                worklist.incoming.len()
            );
            for cb_mutex in self.callbacks() {
                let mut cb = cb_mutex.lock().await;
                cb.gather(worklist).await?;
            }
            for cb_mutex in self.callbacks() {
                let cb = cb_mutex.lock().await;
                cb.after_gather(worklist).await?;
            }
        }

        let gathered_count = worklist.incoming.len();
        if gathered_count > 0 {
            let metrics_arc = self.metrics();
            let mut metrics = metrics_arc.lock().await;
            metrics.flow.msg_count_in += gathered_count as u64;
        }

        self.filter(worklist).await?;
        self.accept(worklist).await?;
        self.work(worklist).await?;
        for msg in &mut worklist.ok {
            self.message_adjust_work(msg);
        }

        for cb_mutex in self.callbacks() {
            let cb = cb_mutex.lock().await;
            cb.after_work(worklist).await?;
        }

        {
            let logger_arc = self.logger();
            let mut logger = logger_arc.lock().await;
            logger.after_work(self.config(), worklist);
        }

        if active {
            self.post(worklist).await?;

            for cb_mutex in self.callbacks() {
                let cb = cb_mutex.lock().await;
                cb.after_post(worklist).await?;
            }
        }

        // Count how many we actually processed in this cycle.
        // We must do this BEFORE ack() because ack() might clear the worklist.
        let processed = gathered_count + worklist.ok.len() + worklist.failed.len() + worklist.rejected.len();

        self.ack(worklist).await?;

        // Ensure worklist is clear for the next run_once iteration,
        // even if the specific Flow implementation of ack() didn't clear it.
        worklist.clear();

        let rate_max = config.message_rate_max;
        if rate_max > 0.0 && processed > 0 {
            let min_duration = processed as f64 / rate_max;
            let elapsed = cycle_start.elapsed().as_secs_f64();
            if elapsed < min_duration {
                let sleep_needed = min_duration - elapsed;
                if sleep_needed >= 0.001 {
                    crate::info!("messageRateMax {:.1} m/s exceeded, sleeping {:.2}s", rate_max, sleep_needed);
                    tokio::time::sleep(tokio::time::Duration::from_secs_f64(sleep_needed)).await;
                }
            }
        }

        Ok(processed)
    }

    async fn run(&self) -> anyhow::Result<()> {
        let token = CancellationToken::new();
        self.run_with_shutdown(token).await
    }

    async fn run_with_shutdown(&self, token: CancellationToken) -> anyhow::Result<()> {
        let mut worklist = Worklist::new();
        let mut last_housekeeping = std::time::Instant::now();
        let housekeeping_interval = self.config().housekeeping;
        let mut total_messages: usize = 0;
        let message_count_max = self.config().message_count_max as usize;

        for cb_mutex in self.callbacks() {
            let mut cb = cb_mutex.lock().await;
            cb.on_start().await?;
        }

        loop {
            if token.is_cancelled() {
                crate::info!("Shutdown requested. Finalizing...");
                if !worklist.incoming.is_empty() || !worklist.ok.is_empty() || !worklist.failed.is_empty() {
                    let _ = self.ack(&mut worklist).await;
                    worklist.clear();
                }
                self.housekeeping().await?;
                for cb_mutex in self.callbacks() {
                    let mut cb = cb_mutex.lock().await;
                    cb.on_stop().await?;
                }
                self.shutdown().await?;
                break;
            }

            let count = self.run_once(&mut worklist).await?;
            total_messages += count;

            // Stop if message limit reached
            if message_count_max > 0 && total_messages >= message_count_max {
                crate::info!(
                    "{} messages processed >= messageCountMax {}. Shutting down...",
                    total_messages,
                    message_count_max
                );
                self.housekeeping().await?;
                for cb_mutex in self.callbacks() {
                    let mut cb = cb_mutex.lock().await;
                    cb.on_stop().await?;
                }
                self.shutdown().await?;
                break;
            }

            // idle detection
            if count == 0 {
                tokio::select! {
                    _ = token.cancelled() => {
                        crate::info!("Shutdown requested during sleep. Finalizing...");
                        self.housekeeping().await?;
                        for cb_mutex in self.callbacks() {
                            let mut cb = cb_mutex.lock().await;
                            cb.on_stop().await?;
                        }
                        self.shutdown().await?;
                        return Ok(());
                    }

                    _ = tokio::time::sleep(self.config().sleep) => {}
                }
            }

            // Periodic housekeeping (unchanged)
            if last_housekeeping.elapsed() >= housekeeping_interval {
                self.housekeeping().await?;
                last_housekeeping = std::time::Instant::now();
            }
        }
        Ok(())
    }

    async fn housekeeping(&self) -> anyhow::Result<()> {
        {
            let logger_arc = self.logger();
            let mut logger = logger_arc.lock().await;
            logger.stats(self.config());
            logger.reset();
        }

        // Collect plugin metrics
        {
            let metrics_arc = self.metrics();
            let mut metrics = metrics_arc.lock().await;
            metrics.flow.last_housekeeping = chrono::Utc::now();

            // Get CPU times
            let ost = unsafe {
                let mut t: libc::tms = std::mem::zeroed();
                libc::times(&mut t);
                t
            };
            let clk_tck = unsafe { libc::sysconf(libc::_SC_CLK_TCK) as f64 };
            metrics.flow.cpu_time_user = ost.tms_utime as f64 / clk_tck;
            metrics.flow.cpu_time_system = ost.tms_stime as f64 / clk_tck;

            for cb_mutex in self.callbacks() {
                let cb = cb_mutex.lock().await;
                metrics.plugins.insert(cb.name().to_string(), cb.metrics_report());
            }

            // Save metrics to file
            if let Some(configname) = &self.config().configname {
                let component = crate::utils::detect_component_from_config(self.config());

                // Get instance number if we can... default to 1 for now.
                let instance = 1; // FIXME: get from config or env
                let metrics_file = crate::config::paths::get_grouped_metrics_filename(
                    self.config().host_dir.as_deref(),
                    &self.config().group_path,
                    &component,
                    Some(configname.as_str()),
                    instance,
                );

                if let Some(parent) = metrics_file.parent() {
                    if !parent.exists() {
                        let _ = std::fs::create_dir_all(parent);
                    }
                }

                if let Ok(json) = serde_json::to_string_pretty(&*metrics) {
                    let _ = std::fs::write(metrics_file, json);
                }
            }
        }

        for cb_mutex in self.callbacks() {
            let cb = cb_mutex.lock().await;
            cb.on_housekeeping().await?;
        }

        Ok(())
    }

    async fn shutdown(&self) -> anyhow::Result<()> {
        Ok(())
    }

    async fn declare(&mut self) -> anyhow::Result<()> {
        self.connect_exchanges().await?;
        self.declare_queues().await?;
        self.declare_bindings().await?;
        Ok(())
    }

    /// Declare exchanges used by this flow
    async fn connect_exchanges(&mut self) -> anyhow::Result<()>;

    /// Declare queues used by this flow
    async fn declare_queues(&mut self) -> anyhow::Result<()> {
        Ok(())
    }

    /// Declare bindings used by this flow
    async fn declare_bindings(&mut self) -> anyhow::Result<()> {
        Ok(())
    }

    /// Legacy combined connect_queues
    async fn connect_queues(&mut self) -> anyhow::Result<()> {
        self.declare_queues().await?;
        self.declare_bindings().await
    }

    async fn cleanup(&self) -> anyhow::Result<()> {
        Ok(())
    }
}

fn configured_destfn_scripts(config: &Config) -> Vec<String> {
    let filename_options = config
        .filename
        .iter()
        .chain(config.masks.iter().filter_map(|mask| mask.filename.as_ref()));
    let mut scripts = std::collections::BTreeSet::new();
    for mode in filename_options {
        for spec in mode.split(':') {
            if let Some(script) = spec.strip_prefix("DESTFNSCRIPT=") {
                if !script.is_empty() {
                    scripts.insert(script.to_string());
                }
            }
        }
    }
    scripts.into_iter().collect()
}

pub struct BaseFlow {
    pub config: Config,
    pub logger: Arc<Mutex<FlowLog>>,
    pub metrics: Arc<Mutex<Metrics>>,
    pub callbacks: Vec<Arc<Mutex<dyn crate::flow::flowcb::FlowCB>>>,
    pub destfn_plugins: std::collections::HashMap<String, crate::flow::flowcb::pywrapper::PyWrapperPlugin>,
    pub last_post_time: Arc<Mutex<std::time::Instant>>,
}

impl BaseFlow {
    /// Build the callback chain named in `config`, in configuration order.
    ///
    /// A plugin that cannot be loaded aborts construction rather than being
    /// skipped: running the flow with one fewer callback than the config asked
    /// for is a silent wrong answer, and Python refuses to start in the same
    /// situation (`loadCallbacks` logs `critical` and returns `False`).
    pub fn new(config: Config) -> anyhow::Result<Self> {
        // `declare env` is applied here, immediately before the flow is built, so that it
        // is scoped to this configuration. Python does the same: it stores declared values
        // while parsing and applies them in Instance.start(), just before Flow.factory().
        // Applying while parsing would leak one config's environment into every other
        // config parsed in the same process ( see Commands::Declare ).
        for (k, v) in &config.declared_env {
            std::env::set_var(k, v);
        }

        let mut callbacks: Vec<Arc<Mutex<dyn crate::flow::flowcb::FlowCB>>> = Vec::new();

        for cb_name in &config.flow_callbacks {
            let plugin = crate::flow::flowcb::get_plugin(cb_name, &config).with_context(|| match &config.configname {
                Some(name) => format!("loading plugin '{}' for {}", cb_name, name),
                None => format!("loading plugin '{}'", cb_name),
            })?;
            callbacks.push(plugin);
        }

        let mut destfn_plugins = std::collections::HashMap::new();
        for script in configured_destfn_scripts(&config) {
            let plugin = crate::flow::flowcb::pywrapper::PyWrapperPlugin::new(&script, &config)
                .with_context(|| format!("loading destination filename plugin '{}'", script))?;
            destfn_plugins.insert(script, plugin);
        }

        Ok(Self {
            config,
            logger: Arc::new(Mutex::new(FlowLog::new())),
            metrics: Arc::new(Mutex::new(Metrics::new())),
            callbacks,
            destfn_plugins,
            last_post_time: Arc::new(Mutex::new(std::time::Instant::now())),
        })
    }
}

#[async_trait]
impl Flow for BaseFlow {
    fn config(&self) -> &Config {
        &self.config
    }

    fn logger(&self) -> Arc<Mutex<FlowLog>> {
        self.logger.clone()
    }

    fn metrics(&self) -> Arc<Mutex<Metrics>> {
        self.metrics.clone()
    }

    fn callbacks(&self) -> Vec<Arc<Mutex<dyn crate::flow::flowcb::FlowCB>>> {
        self.callbacks.clone()
    }

    fn run_destfn_script(&self, script: &str, msg: &mut Message) -> Option<String> {
        let plugin = self.destfn_plugins.get(script)?;
        match plugin.destfn(msg) {
            Ok(Some(filename)) => Some(filename),
            Ok(None) => {
                crate::error!("DESTFNSCRIPT {} returned no filename", script);
                None
            }
            Err(error) => {
                crate::error!("DESTFNSCRIPT {} failed: {}", script, error);
                None
            }
        }
    }

    fn last_post_time(&self) -> Arc<Mutex<std::time::Instant>> {
        self.last_post_time.clone()
    }

    async fn gather(&self, _worklist: &mut Worklist) -> anyhow::Result<()> {
        Ok(())
    }
    async fn accept(&self, _worklist: &mut Worklist) -> anyhow::Result<()> {
        Ok(())
    }
    async fn ack(&self, _worklist: &mut Worklist) -> anyhow::Result<()> {
        Ok(())
    }
    async fn connect_exchanges(&mut self) -> anyhow::Result<()> {
        Ok(())
    }
    async fn connect_queues(&mut self) -> anyhow::Result<()> {
        Ok(())
    }
}

/// Match Python's MOTH `deriveSource`: use an explicitly configured source,
/// or derive one from an exchange when `sourceFromExchange` is enabled.
fn derive_source(config: &Config, msg: &mut Message) {
    if let Some(source) = &config.source {
        msg.fields.insert("source".to_string(), source.clone());
        return;
    }

    let source_from_exchange = config
        .options
        .get("sourceFromExchange")
        .or_else(|| config.options.get("source_from_exchange"))
        .map(|value| crate::config::is_true(value))
        .unwrap_or(false);
    let source_from_message = config
        .options
        .get("sourceFromMessage")
        .or_else(|| config.options.get("source_from_message"))
        .map(|value| crate::config::is_true(value))
        .unwrap_or(false);

    if source_from_message && msg.fields.contains_key("source") {
        return;
    }

    let source = if source_from_exchange {
        msg.fields
            .get("exchange")
            .and_then(|exchange| exchange.strip_prefix("xs_"))
            .map(|source| source.split('_').next().unwrap_or_default())
            .filter(|source| !source.is_empty())
            .map(str::to_string)
    } else {
        None
    };

    if let Some(source) = source {
        msg.fields.insert("source".to_string(), source);
    } else {
        msg.fields.remove("source");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sundew_filename_transformations() {
        let mut msg = Message::new("http://host/", "input.txt");

        assert_eq!(
            sundew_destination_filename(&mut msg, "first:second", Some("WHATFN"), |_, _| None).as_deref(),
            Some("first")
        );
        assert_eq!(
            sundew_destination_filename(&mut msg, "AAA_BBB_CCC.txt", Some("HEADFN"), |_, _| None).as_deref(),
            Some("AAA_BBB")
        );
        assert_eq!(
            sundew_destination_filename(&mut msg, "prefix:SENDER=alice:extra", Some("SENDER"), |_, _| None).as_deref(),
            Some("alice")
        );
        assert_eq!(
            sundew_destination_filename(&mut msg, "prefix:SENDER=alice:extra", Some("NONE"), |_, _| None).as_deref(),
            Some("prefix")
        );
        assert_eq!(
            sundew_destination_filename(&mut msg, "a:b:c:d:xx:f:g", Some("NONESENDER"), |_, _| None).as_deref(),
            Some("a:b:c:d:xx")
        );
        assert_eq!(
            sundew_destination_filename(&mut msg, "original.txt", Some("DESTFN=renamed.txt"), |_, _| None).as_deref(),
            Some("renamed.txt")
        );
        assert_eq!(
            sundew_destination_filename(&mut msg, "original.txt", Some("SATNET=1"), |_, _| None).as_deref(),
            Some("original.txt:SATNET=1")
        );
        assert_eq!(
            sundew_destination_filename(&mut msg, "original.txt", Some("None"), |_, _| None).as_deref(),
            Some("original.txt")
        );

        msg.fields
            .insert("pubTime".to_string(), "2022-05-01T04:05:06.000Z".to_string());
        assert_eq!(
            sundew_destination_filename(&mut msg, "original.txt", Some("NONE:TIME"), |_, _| None).as_deref(),
            Some("original.txt:2022-05-0104:05:06")
        );

        msg.fields
            .insert("sundew_extension".to_string(), "EXT:SENDER=alice".to_string());
        assert_eq!(
            sundew_destination_filename(&mut msg, "original.txt", Some("SENDER"), |_, _| None).as_deref(),
            Some("alice")
        );

        assert_eq!(
            sundew_destination_filename(
                &mut msg,
                "original.txt",
                Some("DESTFNSCRIPT=custom.module.Rename"),
                |script, message| {
                    assert_eq!(script, "custom.module.Rename");
                    message.fields.insert("destfn_called".to_string(), "yes".to_string());
                    Some("script-renamed.txt".to_string())
                },
            )
            .as_deref(),
            Some("script-renamed.txt")
        );
        assert_eq!(msg.fields.get("destfn_called").map(String::as_str), Some("yes"));
    }

    #[tokio::test]
    async fn test_filename_option_changes_accepted_destination_name() {
        let mut config = Config::default();
        config.accept_unmatched = false;
        config
            .parse_string("filename DESTFN=renamed.txt\naccept .*", "subscribe/test")
            .unwrap();
        let flow = BaseFlow::new(config).unwrap();
        let mut worklist = Worklist::new();
        worklist.incoming.push(Message::new("http://host/", "original.txt"));

        flow.filter(&mut worklist).await.unwrap();

        assert_eq!(worklist.incoming.len(), 1);
        assert_eq!(
            worklist.incoming[0].delete_on_post.get("new_file").map(String::as_str),
            Some("renamed.txt")
        );
        assert_eq!(
            worklist.incoming[0].delete_on_post.get("new_rel_path").map(String::as_str),
            Some("renamed.txt")
        );
    }

    #[tokio::test]
    async fn test_http_range_work_marks_downloaded_blocks_separate() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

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
            socket
                .write_all(
                    b"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 3-5/10\r\nContent-Length: 3\r\nConnection: close\r\n\r\ndef",
                )
                .await
                .unwrap();
        });

        let dir = tempfile::tempdir().unwrap();
        let destination = dir.path().join("download");
        let mut config = Config::default();
        config.download = true;
        config.directory = destination.clone();
        let flow = BaseFlow::new(config).unwrap();
        let mut msg = Message::new(&format!("http://{address}/"), "full.bin");
        let blocks = crate::block::Blocks {
            method: "inplace".to_string(),
            size: 4,
            number: Some(1),
            manifest: std::collections::BTreeMap::from([
                (0, crate::block::BlockManifestEntry { size: 3, identity: None }),
                (1, crate::block::BlockManifestEntry { size: 3, identity: None }),
            ]),
            count: None,
            remainder: None,
        };
        blocks.write_to_message(&mut msg).unwrap();
        let expected_file = dir.path().join("expected-block");
        std::fs::write(&expected_file, b"def").unwrap();
        let expected_identity = Message::compute_identity_range(&expected_file, "sha512", 0, 3).unwrap();
        msg.identity.insert("method".to_string(), "sha512".to_string());
        msg.identity.insert("value".to_string(), expected_identity);
        msg.fields.insert("size".to_string(), "3".to_string());
        msg.delete_on_post
            .insert("new_dir".to_string(), destination.to_string_lossy().to_string());
        msg.delete_on_post
            .insert("new_file".to_string(), "full.bin§block_0001,4bytes_§".to_string());

        let mut worklist = Worklist::new();
        worklist.incoming.push(msg);
        flow.work(&mut worklist).await.unwrap();
        server.await.unwrap();

        assert_eq!(worklist.ok.len(), 1);
        let received_blocks = crate::block::Blocks::from_message(&worklist.ok[0]).unwrap().unwrap();
        assert_eq!(received_blocks.method, "separate");
        assert_eq!(
            std::fs::read(destination.join("full.bin§block_0001,4bytes_§")).unwrap(),
            b"def"
        );
    }

    #[tokio::test]
    async fn test_inplace_block_download_uses_a_temporary_part_path() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = Config::default();
        config.download = true;
        config.directory = dir.path().to_path_buf();
        config.mirror = false;
        let flow = BaseFlow::new(config).unwrap();
        let mut msg = Message::new("http://host/", "large.bin");
        let blocks = crate::block::Blocks {
            method: "inplace".to_string(),
            size: 4,
            number: Some(1),
            manifest: std::collections::BTreeMap::from([
                (0, crate::block::BlockManifestEntry { size: 4, identity: None }),
                (1, crate::block::BlockManifestEntry { size: 2, identity: None }),
            ]),
            count: None,
            remainder: None,
        };
        blocks.write_to_message(&mut msg).unwrap();
        let mut worklist = Worklist::new();
        worklist.incoming.push(msg);

        flow.filter(&mut worklist).await.unwrap();

        assert_eq!(
            worklist.incoming[0].delete_on_post.get("new_file").map(String::as_str),
            Some("large.bin§block_0001,4bytes_§")
        );
        assert_eq!(
            worklist.incoming[0].delete_on_post.get("new_rel_path").map(String::as_str),
            Some("large.bin§block_0001,4bytes_§")
        );
        flow.message_adjust_work(&mut worklist.incoming[0]);
        assert_eq!(worklist.incoming[0].rel_path, "large.bin§block_0001,4bytes_§");
    }

    #[test]
    fn test_worklist_initialization() {
        let wl = Worklist::new();
        assert!(wl.incoming.is_empty());
        assert!(wl.ok.is_empty());
    }

    #[test]
    fn test_worklist_clear() {
        let mut wl = Worklist::new();
        wl.incoming.push(Message::new("url", "path"));
        wl.clear();
        assert!(wl.incoming.is_empty());
    }

    #[tokio::test]
    async fn test_flow_filter() {
        let mut config = Config::default();
        config
            .masks
            .push(crate::filter::Filter::new(".*accept.*", true, std::path::PathBuf::from("."), false).unwrap());
        config
            .masks
            .push(crate::filter::Filter::new(".*reject.*", false, std::path::PathBuf::from("."), false).unwrap());
        config.accept_unmatched = false;

        let flow = BaseFlow::new(config).unwrap();
        let mut wl = Worklist::new();
        wl.incoming.push(Message::new("http://host/", "accept_me.txt"));
        wl.incoming.push(Message::new("http://host/", "reject_me.txt"));
        wl.incoming.push(Message::new("http://host/", "ignore_me.txt"));

        flow.filter(&mut wl).await.unwrap();

        assert_eq!(wl.incoming.len(), 1);
        assert_eq!(wl.incoming[0].rel_path, "accept_me.txt");
        assert_eq!(wl.rejected.len(), 0);
    }

    #[tokio::test]
    async fn test_mirror_off_expands_source_from_exchange() {
        let mut config = Config::default();
        config.directory = PathBuf::from("/tmp/sr4p-mirror-off/${SOURCE}");
        config.mirror = false;
        config.options.insert("sourceFromExchange".to_string(), "on".to_string());

        let flow = BaseFlow::new(config).unwrap();
        let mut msg = Message::new("http://host/", "deep/source/tree/file.txt");
        msg.fields.insert("exchange".to_string(), "xs_tsource_lala".to_string());
        let mut wl = Worklist::new();
        wl.incoming.push(msg);

        flow.filter(&mut wl).await.unwrap();

        assert_eq!(wl.incoming.len(), 1);
        assert_eq!(wl.incoming[0].fields.get("source").map(String::as_str), Some("tsource"));
        assert_eq!(
            wl.incoming[0].delete_on_post.get("new_dir").map(String::as_str),
            Some("/tmp/sr4p-mirror-off/tsource")
        );
        assert_eq!(
            wl.incoming[0].delete_on_post.get("new_file").map(String::as_str),
            Some("file.txt")
        );
    }

    #[tokio::test]
    async fn test_mask_capture_groups_expand_with_sundew_compatibility() {
        let mut config = Config::default();
        config.accept_unmatched = false;
        config
            .options
            .insert("sundew_compat_regex_first_match_is_zero".to_string(), "on".to_string());
        config.masks.push(
            crate::filter::Filter::new(
                r".*/WXO-DD/meteocode/(atl|ont|pnr|pyr|que)/.*/TRANSMIT\.FP([A-Z][A-Z]).*([0-2][0-9][0-6][0-9]Z).*",
                true,
                PathBuf::from("/tmp/meteocode/${2}/${0}/${1}"),
                false,
            )
            .unwrap(),
        );

        let flow = BaseFlow::new(config).unwrap();
        let mut wl = Worklist::new();
        wl.incoming.push(Message::new(
            "https://hpfx.collab.science.gc.ca/",
            "20231127/WXO-DD/meteocode/que/cmml/TRANSMIT.FPCN71.11.27.1000Z.xml",
        ));

        flow.filter(&mut wl).await.unwrap();

        assert_eq!(wl.incoming.len(), 1);
        assert_eq!(
            wl.incoming[0].delete_on_post.get("new_dir").map(String::as_str),
            Some("/tmp/meteocode/1000Z/que/CN")
        );
        assert_eq!(
            wl.incoming[0].delete_on_post.get("new_file").map(String::as_str),
            Some("TRANSMIT.FPCN71.11.27.1000Z.xml")
        );
    }

    /// Python matches accept/reject masks against the URL only.  sr4p also
    /// matched the bare `rel_path`, so a mask like `^sub/` accepted on the path
    /// alone even when the URL -- the thing Python tests -- did not match.
    #[tokio::test]
    async fn test_filter_matches_url_not_bare_rel_path() {
        let mut config = Config::default();
        config
            .masks
            .push(crate::filter::Filter::new("^sub/", true, std::path::PathBuf::from("."), false).unwrap());
        config.accept_unmatched = false;

        let flow = BaseFlow::new(config).unwrap();

        // `rel_path` matches the mask, the joined URL does not.
        let mut wl = Worklist::new();
        wl.incoming.push(Message::new("https://host/dir", "sub/file.txt"));
        flow.filter(&mut wl).await.unwrap();
        assert!(
            wl.incoming.is_empty(),
            "mask must be tested against the URL, not the bare rel_path"
        );
        // `filter` acks and clears `rejected` before returning, so the count
        // lives on the metrics.
        assert_eq!(flow.metrics().lock().await.flow.msg_count_rejected, 1);

        // The same mask still accepts when it is the URL that matches.
        let mut config = Config::default();
        config
            .masks
            .push(crate::filter::Filter::new("^https://host/dir/sub/", true, std::path::PathBuf::from("."), false).unwrap());
        config.accept_unmatched = false;

        let flow = BaseFlow::new(config).unwrap();
        let mut wl = Worklist::new();
        wl.incoming.push(Message::new("https://host/dir", "sub/file.txt"));
        flow.filter(&mut wl).await.unwrap();
        assert_eq!(wl.incoming.len(), 1);
        assert_eq!(flow.metrics().lock().await.flow.msg_count_rejected, 0);
    }

    /// A message with no `base_url` has no URL to match against or download
    /// from, so it is malformed rather than merely unmatched.  Python has no
    /// graceful path for this either: `m['baseUrl'][-1]` in `Flow.accept`
    /// raises `IndexError`.  sr4p rejects it instead of crashing, and does so
    /// before the masks are consulted -- no pattern can rescue it.
    #[tokio::test]
    async fn test_filter_rejects_message_without_base_url() {
        let mut config = Config::default();
        // Even an accepting-everything mask must not let it through.
        config
            .masks
            .push(crate::filter::Filter::new(".*", true, std::path::PathBuf::from("."), false).unwrap());
        config.accept_unmatched = true;

        let flow = BaseFlow::new(config).unwrap();
        let mut wl = Worklist::new();
        wl.incoming.push(Message::new("", "sub/file.txt"));
        flow.filter(&mut wl).await.unwrap();

        assert!(wl.incoming.is_empty(), "a message with no base_url must not be accepted");
        assert_eq!(flow.metrics().lock().await.flow.msg_count_rejected, 1);
    }

    /// The corollary to a missing `base_url`: no `rel_path` means no file to
    /// transfer.  `message_adjust_filter` derives an empty `new_file` from it,
    /// and `work()` then joins that onto `new_dir` -- aiming the download at the
    /// destination directory itself.  `v03` decoding starts both fields empty
    /// and only fills them when the key is present, so this is reachable from
    /// the broker.
    #[tokio::test]
    async fn test_filter_rejects_message_without_rel_path() {
        let mut config = Config::default();
        // Even an accepting-everything mask must not let it through.
        config
            .masks
            .push(crate::filter::Filter::new(".*", true, std::path::PathBuf::from("."), false).unwrap());
        config.accept_unmatched = true;

        let flow = BaseFlow::new(config).unwrap();
        let mut wl = Worklist::new();
        wl.incoming.push(Message::new("https://host/dir", ""));
        flow.filter(&mut wl).await.unwrap();

        assert!(wl.incoming.is_empty(), "a message with no rel_path must not be accepted");
        assert_eq!(flow.metrics().lock().await.flow.msg_count_rejected, 1);
    }

    /// The report code for a malformed message is 422, not 400.  Python's
    /// `known_report_codes` defines it as *"Unprocessable Content: could not
    /// determine path to transfer to"*, and `Flow.work` uses 422 for the
    /// same shape of failure (`new_dir message field missing`).  404 is
    /// reserved for *"no pattern match"* -- a mask reject.
    #[test]
    fn test_malformed_message_reports_422() {
        let mut msg = Message::new("", "");
        reject_malformed(&mut msg, "baseUrl");
        let report = msg.report.expect("reject_malformed must set a report");
        assert_eq!(report.code, 422);
        assert!(report.message.contains("baseUrl"), "the report must name the absent field");
    }

    /// Masks are matched against the URL, so `base_url` and `rel_path` have to be
    /// joined the way Python joins them in `Flow.accept`:
    ///
    /// ```text
    /// baseUrl ends '/' and relPath starts '/'  -> concat, dropping one
    /// either side carries a separator          -> concat as-is
    /// neither                                  -> baseUrl + '/' + relPath
    /// ```
    ///
    /// `flow.rs` used to concatenate unconditionally, so `https://host/dir` +
    /// `file.txt` was tested against `https://host/dirfile.txt`.
    #[tokio::test]
    async fn test_filter_matches_url_with_exactly_one_separator() {
        let mut config = Config::default();
        // Anchored on both ends so the test is about joining, not about the
        // `is_match` vs Python's `re.match` anchoring divergence.
        config.masks.push(
            crate::filter::Filter::new("^https://host/dir/file\\.txt$", true, std::path::PathBuf::from("."), false).unwrap(),
        );
        config.accept_unmatched = false;

        let flow = BaseFlow::new(config).unwrap();

        // Neither side carries a separator: one has to be inserted.
        let mut wl = Worklist::new();
        wl.incoming.push(Message::new("https://host/dir", "file.txt"));
        flow.filter(&mut wl).await.unwrap();
        assert_eq!(
            wl.incoming.len(),
            1,
            "https://host/dir + file.txt must join to https://host/dir/file.txt"
        );

        // Only the base carries one: concatenate as-is.
        let mut wl = Worklist::new();
        wl.incoming.push(Message::new("https://host/dir/", "file.txt"));
        flow.filter(&mut wl).await.unwrap();
        assert_eq!(
            wl.incoming.len(),
            1,
            "https://host/dir/ + file.txt must join to https://host/dir/file.txt"
        );

        // Both carry one: exactly one survives.
        let mut wl = Worklist::new();
        let mut both = Message::new("https://host/dir/", "file.txt");
        both.rel_path = "/file.txt".to_string();
        wl.incoming.push(both);
        flow.filter(&mut wl).await.unwrap();
        assert_eq!(
            wl.incoming.len(),
            1,
            "https://host/dir/ + /file.txt must collapse to https://host/dir/file.txt"
        );
    }

    #[test]
    fn test_message_adjust_post() {
        let mut m = crate::message::Message::new(
            "file:/home/peter/bugs/samples/data",
            "20200105/WXO-DD/meteocode/atl/csv/2020-01-05T03-00-01Z_FPHX14_r10zf_CC.csv",
        );
        m.delete_on_post.insert(
            "new_dir".to_string(),
            "/home/peter/Sarracenia/bugs/samples/data/20200105/WXO-DD/meteocode/atl/csv".to_string(),
        );
        m.delete_on_post
            .insert("new_file".to_string(), "2020-01-05T03-00-01Z_FPHX14_r10zf_CC.csv".to_string());

        let config = Config::default();
        let mut publ = crate::config::publisher::Publisher::new(
            None,
            vec!["xsarra".to_string()],
            vec!["v03.post".to_string()],
            "v03".to_string(),
        );
        publ.base_url = Some("http://localhost:8090".to_string());
        publ.base_dir = Some(PathBuf::from("/home/peter/Sarracenia/bugs/samples/data"));

        let flow = BaseFlow::new(config).unwrap();

        flow.message_adjust_post(&mut m, &publ);

        assert_eq!(m.base_url, "http://localhost:8090");
        assert_eq!(
            m.rel_path,
            "20200105/WXO-DD/meteocode/atl/csv/2020-01-05T03-00-01Z_FPHX14_r10zf_CC.csv"
        );
    }

    #[test]
    fn test_message_adjust_filter() {
        let mut m = crate::message::Message::new("file:/", "home/peter/sarra_devdocroot/downloaded_by_sub_amqp/20200105/WXO-DD/bulletins/alphanumeric/20200105/SX/KWAL/03/SXCN40_KWAL_050300___47957" );
        m.delete_on_post.insert("_mirror".to_string(), "true".to_string());
        m.delete_on_post.insert(
            "_dest_dir".to_string(),
            "/home/peter/sarra_devdocroot/downloaded_by_sub_amqp/20200105/WXO-DD/bulletins/alphanumeric/20200105/SX/KWAL/03/"
                .to_string(),
        );

        let config = Config::default();

        let flow = BaseFlow::new(config).unwrap();
        flow.message_adjust_filter(&mut m);

        assert_eq!(
            m.delete_on_post.get("new_dir").unwrap().to_string(),
            "/home/peter/sarra_devdocroot/downloaded_by_sub_amqp/20200105/WXO-DD/bulletins/alphanumeric/20200105/SX/KWAL/03"
        );
        assert_eq!(
            m.delete_on_post.get("new_file").unwrap().to_string(),
            "SXCN40_KWAL_050300___47957".to_string()
        );
    }

    #[test]
    fn test_message_adjust_filter_strip() {
        let mut m = crate::message::Message::new(
            "file:/",
            "home/peter/sarra_devdocroot/downloaded_by_sub_amqp/20200105/WXO-DD/meteocode/atl/csv/2020-01-05T03-00-01Z_FPHX14_r3zf_PA.csv",
        );
        m.delete_on_post.insert("_mirror".to_string(), "true".to_string());
        m.delete_on_post.insert(
            "_dest_dir".to_string(),
            "/home/peter/sarra_devdocroot/downloaded_by_sub_rabbitmqtt".to_string(),
        );
        m.delete_on_post.insert(
            "_strip".to_string(),
            "/home/peter/sarra_devdocroot/downloaded_by_sub_amqp".to_string(),
        );

        let config = Config::default();
        let flow = BaseFlow::new(config).unwrap();
        flow.message_adjust_filter(&mut m);

        assert_eq!(
            m.delete_on_post.get("new_dir").unwrap().to_string(),
            "/home/peter/sarra_devdocroot/downloaded_by_sub_rabbitmqtt/20200105/WXO-DD/meteocode/atl/csv"
        );
        assert_eq!(
            m.delete_on_post.get("new_file").unwrap().to_string(),
            "2020-01-05T03-00-01Z_FPHX14_r3zf_PA.csv"
        );
        assert_eq!(
            m.rel_path,
            "home/peter/sarra_devdocroot/downloaded_by_sub_amqp/20200105/WXO-DD/meteocode/atl/csv/2020-01-05T03-00-01Z_FPHX14_r3zf_PA.csv"
        );
    }

    #[test]
    fn test_message_adjust_filter_strip_makes_absolute_link_relative_to_destination() {
        let mut msg = Message::new("file:/", "2nd_file_to_delete");
        msg.file_operation.insert(
            "link".to_string(),
            "/home/peter/Sarracenia/metpx-sr3c/shim_dirA/../libsr3shim.c".to_string(),
        );
        msg.delete_on_post.insert("_mirror".to_string(), "true".to_string());
        msg.delete_on_post
            .insert("_dest_dir".to_string(), "/tmp/shim_dirB".to_string());
        msg.delete_on_post.insert("_strip".to_string(), "5".to_string());

        let flow = BaseFlow::new(Config::default()).unwrap();
        flow.message_adjust_filter(&mut msg);

        assert_eq!(msg.file_operation.get("link").map(String::as_str), Some("../libsr3shim.c"));
    }

    #[test]
    fn test_message_adjust_filter_rebases_absolute_link_to_destination_directory() {
        let mut msg = Message::new("file:/home/user/shim_dirA", "2nd_file_to_delete");
        msg.file_operation
            .insert("link".to_string(), "/home/user/shim_dirA/../libsr3shim.c".to_string());
        msg.delete_on_post.insert("_mirror".to_string(), "true".to_string());
        msg.delete_on_post
            .insert("_dest_dir".to_string(), "/home/user/shim_dirB".to_string());

        let flow = BaseFlow::new(Config::default()).unwrap();
        flow.message_adjust_filter(&mut msg);

        assert_eq!(
            msg.file_operation.get("link").map(String::as_str),
            Some("/home/user/shim_dirB/../libsr3shim.c")
        );
    }

    #[test]
    fn test_message_adjust_filter_rebases_sftp_link_with_repeated_leading_slash() {
        let mut msg = Message::new("sftp://user@host//home/user/shim_dirA", "link");
        msg.file_operation.insert(
            "link".to_string(),
            "/home/user/shim_dirA/dirthree/dirtwo/filefour".to_string(),
        );
        msg.file_operation
            .insert("hlink".to_string(), "/home/user/shim_dirA/../libsr3shim.c".to_string());
        msg.file_operation
            .insert("move".to_string(), "/home/user/shim_dirABC/not-in-tree".to_string());
        msg.delete_on_post.insert("_mirror".to_string(), "true".to_string());
        msg.delete_on_post
            .insert("_dest_dir".to_string(), "/home/user/shim_dirB".to_string());

        let flow = BaseFlow::new(Config::default()).unwrap();
        flow.message_adjust_filter(&mut msg);

        assert_eq!(
            msg.file_operation.get("link").map(String::as_str),
            Some("/home/user/shim_dirB/dirthree/dirtwo/filefour")
        );
        assert_eq!(
            msg.file_operation.get("hlink").map(String::as_str),
            Some("/home/user/shim_dirB/../libsr3shim.c")
        );
        assert_eq!(
            msg.file_operation.get("move").map(String::as_str),
            Some("/home/user/shim_dirABC/not-in-tree")
        );
    }

    #[test]
    fn test_message_adjust_filter_strips_configured_base_dir_from_rel_path() {
        let mut config = Config::default();
        config.base_dir = Some(PathBuf::from("/home/user/shim_dirA"));
        let flow = BaseFlow::new(config).unwrap();

        let mut msg = Message::new("sftp://user@host/", "home/user/shim_dirA/dirone/file.txt");
        msg.delete_on_post
            .insert("_dest_dir".to_string(), "/tmp/shim_dirB".to_string());
        msg.delete_on_post.insert("_mirror".to_string(), "true".to_string());

        flow.message_adjust_filter(&mut msg);

        assert_eq!(
            msg.delete_on_post.get("new_dir").map(String::as_str),
            Some("/tmp/shim_dirB/dirone")
        );
        assert_eq!(msg.delete_on_post.get("new_file").map(String::as_str), Some("file.txt"));

        let mut sibling = Message::new("sftp://user@host/", "home/user/shim_dirAB/file.txt");
        sibling
            .delete_on_post
            .insert("_dest_dir".to_string(), "/tmp/shim_dirB".to_string());
        sibling.delete_on_post.insert("_mirror".to_string(), "true".to_string());

        flow.message_adjust_filter(&mut sibling);

        assert_eq!(
            sibling.delete_on_post.get("new_dir").map(String::as_str),
            Some("/tmp/shim_dirB/home/user/shim_dirAB")
        );
        assert_eq!(sibling.delete_on_post.get("new_file").map(String::as_str), Some("file.txt"));
    }

    #[test]
    fn test_message_adjust_filter_prefers_configured_base_dir_for_file_ops() {
        let mut msg = Message::new("file:/home/user/url_source", "link");
        msg.file_operation
            .insert("link".to_string(), "/home/user/base_source/target".to_string());
        msg.delete_on_post.insert("_mirror".to_string(), "true".to_string());
        msg.delete_on_post
            .insert("_dest_dir".to_string(), "/home/user/destination".to_string());

        let mut config = Config::default();
        config.base_dir = Some(PathBuf::from("/home/user/base_source"));
        let flow = BaseFlow::new(config).unwrap();
        flow.message_adjust_filter(&mut msg);

        assert_eq!(
            msg.file_operation.get("link").map(String::as_str),
            Some("/home/user/destination/target")
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn test_work_renames_base_dir_relative_file_op_source() {
        use tempfile::tempdir;

        let dir = tempdir().unwrap();
        let source_root = dir.path().join("shim_dirA");
        let dest_root = dir.path().join("shim_dirB");
        std::fs::create_dir_all(&dest_root).unwrap();

        let temporary_link = dest_root.join("temporary_link");
        std::os::unix::fs::symlink("../libsr3shim.c", &temporary_link).unwrap();

        let relative_source_root = source_root.strip_prefix("/").unwrap();
        let rel_path = relative_source_root.join("file_to_delete");
        let relative_rename_source = relative_source_root.join("temporary_link");

        let mut config = Config::default();
        config.download = true;
        config.directory = dest_root.clone();
        config.mirror = true;
        config.base_dir = Some(source_root);
        let flow = BaseFlow::new(config).unwrap();

        let mut msg = Message::new("sftp://user@localhost/", &rel_path.to_string_lossy());
        msg.file_operation
            .insert("rename".to_string(), relative_rename_source.to_string_lossy().to_string());
        msg.file_operation.insert("link".to_string(), "../libsr3shim.c".to_string());
        msg.delete_on_post
            .insert("_dest_dir".to_string(), dest_root.to_string_lossy().to_string());
        msg.delete_on_post.insert("_mirror".to_string(), "true".to_string());

        flow.message_adjust_filter(&mut msg);
        let expected_rename_source = temporary_link.to_string_lossy().into_owned();
        assert_eq!(
            msg.file_operation.get("rename").map(String::as_str),
            Some(expected_rename_source.as_str())
        );
        assert_eq!(msg.file_operation.get("link").map(String::as_str), Some("../libsr3shim.c"));

        let mut worklist = Worklist::new();
        worklist.incoming.push(msg);
        flow.work(&mut worklist).await.unwrap();

        let final_link = dest_root.join("file_to_delete");
        assert_eq!(worklist.ok.len(), 1);
        assert!(std::fs::symlink_metadata(&temporary_link).is_err());
        assert_eq!(
            std::fs::read_link(final_link).unwrap(),
            std::path::Path::new("../libsr3shim.c")
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn test_work_coalesced_link_rename_creates_final_link_without_temp_source() {
        use tempfile::tempdir;

        let dir = tempdir().unwrap();
        std::fs::write(dir.path().join("final_link"), "old destination").unwrap();
        let mut config = Config::default();
        config.download = true;
        config.directory = dir.path().to_path_buf();
        config.mirror = true;
        let flow = BaseFlow::new(config).unwrap();

        let mut msg = Message::new("file:/", "final_link");
        msg.file_operation.insert("link".to_string(), "target".to_string());
        msg.file_operation.insert("rename".to_string(), "temporary_link".to_string());
        msg.delete_on_post
            .insert("_dest_dir".to_string(), dir.path().to_string_lossy().to_string());
        msg.delete_on_post.insert("_mirror".to_string(), "true".to_string());

        flow.message_adjust_filter(&mut msg);
        let mut worklist = Worklist::new();
        worklist.incoming.push(msg);
        flow.work(&mut worklist).await.unwrap();

        let final_link = dir.path().join("final_link");
        assert_eq!(worklist.ok.len(), 1);
        assert!(std::fs::symlink_metadata(dir.path().join("temporary_link")).is_err());
        assert_eq!(std::fs::read_link(final_link).unwrap(), std::path::Path::new("target"));
    }

    #[tokio::test]
    async fn test_work_downloads_regular_rename_when_old_copy_is_missing() {
        use tempfile::tempdir;

        let dir = tempdir().unwrap();
        let source_root = dir.path().join("source");
        let dest_root = dir.path().join("destination");
        std::fs::create_dir_all(source_root.join("dirthree")).unwrap();
        std::fs::create_dir_all(&dest_root).unwrap();
        std::fs::write(source_root.join("dirthree/test_file"), "renamed content").unwrap();

        let mut config = Config::default();
        config.download = true;
        config.directory = dest_root.clone();
        config.mirror = true;
        let flow = BaseFlow::new(config).unwrap();

        let base_url = format!("file:{}/", source_root.display());
        let mut msg = Message::new(&base_url, "dirthree/test_file");
        msg.file_operation.insert("rename".to_string(), "test_file".to_string());
        msg.delete_on_post
            .insert("_dest_dir".to_string(), dest_root.to_string_lossy().to_string());
        msg.delete_on_post.insert("_mirror".to_string(), "true".to_string());

        flow.message_adjust_filter(&mut msg);
        let mut worklist = Worklist::new();
        worklist.incoming.push(msg);
        flow.work(&mut worklist).await.unwrap();

        let renamed_file = dest_root.join("dirthree/test_file");
        assert_eq!(worklist.ok.len(), 1);
        assert_eq!(std::fs::read_to_string(renamed_file).unwrap(), "renamed content");
    }

    #[tokio::test]
    async fn test_work_checksum_rejection() {
        use tempfile::tempdir;
        let dir = tempdir().unwrap();
        let file_path = dir.path().join("existing.txt");
        std::fs::write(&file_path, "hello world").unwrap();

        // Calculate identity of the existing file using sha512
        let mut id_obj = crate::identity::factory("sha512").unwrap();
        id_obj.update_file(file_path.to_str().unwrap()).unwrap();
        let checksum = id_obj.value();

        let mut config = Config::default();
        config.download = true;
        config.directory = dir.path().to_path_buf();

        let flow = BaseFlow::new(config).unwrap();
        let mut wl = Worklist::new();
        let mut msg = Message::new("file:/tmp/", "existing.txt");
        msg.identity.insert("method".to_string(), "sha512".to_string());
        msg.identity.insert("value".to_string(), checksum);
        wl.incoming.push(msg);

        flow.work(&mut wl).await.unwrap();

        assert_eq!(wl.incoming.len(), 0);
        assert_eq!(wl.rejected.len(), 1);
        let rep = wl.rejected[0].report.as_ref().unwrap();
        assert_eq!(rep.code, 304);
        assert!(rep.message.contains("same checksum"));
    }

    #[tokio::test]
    async fn test_work_inline_content() {
        use tempfile::tempdir;
        let dir = tempdir().unwrap();
        let target_file = dir.path().join("inline.txt");

        let mut config = Config::default();
        config.download = true;
        config.directory = dir.path().to_path_buf();

        let flow = BaseFlow::new(config).unwrap();
        let mut wl = Worklist::new();
        let mut msg = Message::new("file:/", "inline.txt");
        msg.fields.insert("content".to_string(), "hello inline world".to_string());
        msg.delete_on_post
            .insert("new_dir".to_string(), dir.path().to_string_lossy().to_string());
        msg.delete_on_post.insert("new_file".to_string(), "inline.txt".to_string());

        wl.incoming.push(msg);

        flow.work(&mut wl).await.unwrap();

        assert_eq!(wl.incoming.len(), 0);
        assert_eq!(wl.ok.len(), 1);
        assert!(target_file.exists());
        let written = std::fs::read_to_string(&target_file).unwrap();
        assert_eq!(written, "hello inline world");
    }

    #[tokio::test]
    async fn test_work_do_download() {
        use tempfile::tempdir;
        let dir = tempdir().unwrap();
        let src_dir = dir.path().join("src");
        let dst_dir = dir.path().join("dst");
        std::fs::create_dir_all(&src_dir).unwrap();
        let src_file = src_dir.join("test.txt");
        std::fs::write(&src_file, "download_cp data").unwrap();

        let mut config = Config::default();
        config.download = true;
        config.do_download = Some("smc_download_cp".to_string());
        config.flow_callbacks.push("smc_download_cp".to_string());
        config
            .options
            .insert("download_cp_command".to_string(), "cp --preserve=timestamps".to_string());

        let flow = BaseFlow::new(config).unwrap();
        let mut wl = Worklist::new();
        let mut msg = Message::new(&format!("sftp://peter@localhost/{}", src_dir.display()), "test.txt");
        msg.delete_on_post
            .insert("new_dir".to_string(), dst_dir.to_string_lossy().to_string());
        msg.delete_on_post.insert("new_file".to_string(), "test.txt".to_string());

        wl.incoming.push(msg);

        flow.work(&mut wl).await.unwrap();

        assert_eq!(wl.incoming.len(), 0);
        assert_eq!(wl.ok.len(), 1);
        let dst_file = dst_dir.join("test.txt");
        assert!(dst_file.exists());
        assert_eq!(std::fs::read_to_string(&dst_file).unwrap(), "download_cp data");
    }

    #[tokio::test]
    async fn test_work_file_operations() {
        use tempfile::tempdir;
        let dir = tempdir().unwrap();
        let remove_file = dir.path().join("to_remove.txt");
        std::fs::write(&remove_file, "goodbye").unwrap();

        let mut config = Config::default();
        config.download = true;
        config.directory = dir.path().to_path_buf();
        let flow = BaseFlow::new(config).unwrap();

        // Test remove file_operation
        let mut wl = Worklist::new();
        let mut msg_remove = Message::new("file:/", "to_remove.txt");
        msg_remove.file_operation.insert("remove".to_string(), "".to_string());
        msg_remove
            .delete_on_post
            .insert("new_dir".to_string(), dir.path().to_string_lossy().to_string());
        msg_remove
            .delete_on_post
            .insert("new_file".to_string(), "to_remove.txt".to_string());
        wl.incoming.push(msg_remove);

        flow.work(&mut wl).await.unwrap();
        assert_eq!(wl.ok.len(), 1);
        assert!(!remove_file.exists());

        // Test rename file_operation
        let old_file = dir.path().join("old.txt");
        std::fs::write(&old_file, "rename me").unwrap();

        let mut wl_rename = Worklist::new();
        let mut msg_rename = Message::new("file:/", "renamed.txt");
        msg_rename.file_operation.insert("rename".to_string(), "old.txt".to_string());
        msg_rename
            .delete_on_post
            .insert("new_dir".to_string(), dir.path().to_string_lossy().to_string());
        msg_rename
            .delete_on_post
            .insert("new_file".to_string(), "renamed.txt".to_string());
        wl_rename.incoming.push(msg_rename);

        flow.work(&mut wl_rename).await.unwrap();
        assert_eq!(wl_rename.ok.len(), 1);
        assert!(!old_file.exists());
        let renamed_file = dir.path().join("renamed.txt");
        assert!(renamed_file.exists());
        assert_eq!(std::fs::read_to_string(&renamed_file).unwrap(), "rename me");
    }

    #[tokio::test]
    async fn test_work_symlink_preserves_relative_target() {
        use tempfile::tempdir;

        let dir = tempdir().unwrap();
        let target = dir.path().join("libsr3shim.c");
        std::fs::write(&target, "shim source").unwrap();
        let mirror_dir = dir.path().join("shim_dirB");
        std::fs::create_dir_all(&mirror_dir).unwrap();
        let link_path = mirror_dir.join("2nd_file_to_delete");

        let mut config = Config::default();
        config.download = true;
        config.directory = mirror_dir.clone();
        config.mirror = true;
        let flow = BaseFlow::new(config).unwrap();

        let mut msg = Message::new("file:/", "2nd_file_to_delete");
        msg.file_operation.insert("link".to_string(), "../libsr3shim.c".to_string());
        msg.delete_on_post
            .insert("_dest_dir".to_string(), mirror_dir.to_string_lossy().to_string());
        msg.delete_on_post.insert("_mirror".to_string(), "true".to_string());
        msg.delete_on_post
            .insert("new_dir".to_string(), mirror_dir.to_string_lossy().to_string());
        msg.delete_on_post
            .insert("new_file".to_string(), "2nd_file_to_delete".to_string());

        let mut worklist = Worklist::new();
        worklist.incoming.push(msg);
        flow.work(&mut worklist).await.unwrap();

        assert_eq!(worklist.ok.len(), 1);
        assert_eq!(
            std::fs::read_link(&link_path).unwrap(),
            std::path::Path::new("../libsr3shim.c")
        );
        assert_eq!(
            std::fs::canonicalize(link_path).unwrap(),
            std::fs::canonicalize(target).unwrap()
        );
    }

    #[tokio::test]
    async fn test_work_rename_moves_dangling_symlink() {
        use tempfile::tempdir;

        let dir = tempdir().unwrap();
        let old_link = dir.path().join("temporary_link");
        let new_link = dir.path().join("symlink_to_non_existent_place");
        std::os::unix::fs::symlink("broken_do_not_exist", &old_link).unwrap();
        std::os::unix::fs::symlink("old_link_target", &new_link).unwrap();

        let mut config = Config::default();
        config.download = true;
        config.directory = dir.path().to_path_buf();
        config.mirror = true;
        let flow = BaseFlow::new(config).unwrap();

        let mut msg = Message::new("file:/", "symlink_to_non_existent_place");
        msg.file_operation
            .insert("link".to_string(), "broken_do_not_exist".to_string());
        msg.file_operation.insert("rename".to_string(), "temporary_link".to_string());
        msg.delete_on_post
            .insert("_dest_dir".to_string(), dir.path().to_string_lossy().to_string());
        msg.delete_on_post.insert("_mirror".to_string(), "true".to_string());
        msg.delete_on_post
            .insert("new_dir".to_string(), dir.path().to_string_lossy().to_string());
        msg.delete_on_post
            .insert("new_file".to_string(), "symlink_to_non_existent_place".to_string());

        let mut worklist = Worklist::new();
        worklist.incoming.push(msg);
        flow.work(&mut worklist).await.unwrap();

        assert_eq!(worklist.ok.len(), 1);
        assert!(std::fs::symlink_metadata(&old_link).is_err());
        assert_eq!(
            std::fs::read_link(new_link).unwrap(),
            std::path::Path::new("broken_do_not_exist")
        );
    }

    #[tokio::test]
    async fn test_work_directory_rename_moves_tree() {
        use tempfile::tempdir;

        let dir = tempdir().unwrap();
        let old_dir = dir.path().join("dirone");
        std::fs::create_dir_all(old_dir.join("nested")).unwrap();
        std::fs::write(old_dir.join("nested/file.txt"), "keep me").unwrap();

        let new_dir = dir.path().join("dirthree");
        let mut config = Config::default();
        config.download = true;
        config.directory = dir.path().to_path_buf();
        config.mirror = true;
        let flow = BaseFlow::new(config).unwrap();

        let mut msg = Message::new("file:/", "dirthree");
        msg.file_operation.insert("directory".to_string(), "".to_string());
        msg.file_operation.insert("rename".to_string(), "dirone".to_string());
        msg.delete_on_post
            .insert("_dest_dir".to_string(), dir.path().to_string_lossy().to_string());
        msg.delete_on_post.insert("_mirror".to_string(), "true".to_string());
        msg.delete_on_post
            .insert("new_dir".to_string(), new_dir.to_string_lossy().to_string());
        msg.delete_on_post.insert("new_file".to_string(), String::new());

        let mut worklist = Worklist::new();
        worklist.incoming.push(msg);
        flow.work(&mut worklist).await.unwrap();

        assert_eq!(worklist.ok.len(), 1);
        assert!(!old_dir.exists());
        assert_eq!(std::fs::read_to_string(new_dir.join("nested/file.txt")).unwrap(), "keep me");
    }

    #[tokio::test]
    async fn test_work_stripped_rename_resolves_source_from_destination_parent() {
        use tempfile::tempdir;

        let dir = tempdir().unwrap();
        let mirror_dir = dir.path().join("shim_dirB");
        let old_file = mirror_dir.join("dirone/dirtwo/filetwo");
        std::fs::create_dir_all(old_file.parent().unwrap()).unwrap();
        std::fs::write(&old_file, "rename me").unwrap();

        let mut config = Config::default();
        config.download = true;
        config.directory = mirror_dir.clone();
        config.mirror = true;
        let flow = BaseFlow::new(config).unwrap();

        let mut msg = Message::new(
            "sftp://peter@localhost/",
            "home/peter/Sarracenia/sr4p/crates/sr4p-shim/tests/legacy/shim_dirA/dirone/dirtwo/filefour",
        );
        msg.file_operation.insert(
            "rename".to_string(),
            "/home/peter/Sarracenia/sr4p/crates/sr4p-shim/tests/legacy/shim_dirA/dirone/dirtwo/filetwo".to_string(),
        );
        msg.delete_on_post
            .insert("_dest_dir".to_string(), mirror_dir.to_string_lossy().to_string());
        msg.delete_on_post.insert("_mirror".to_string(), "true".to_string());
        msg.delete_on_post.insert("_strip".to_string(), "9".to_string());

        flow.message_adjust_filter(&mut msg);
        assert_eq!(
            msg.file_operation.get("rename").map(String::as_str),
            Some("../../dirone/dirtwo/filetwo")
        );
        assert_eq!(msg.delete_on_post.get("new_file").map(String::as_str), Some("filefour"));

        let mut worklist = Worklist::new();
        worklist.incoming.push(msg);
        flow.work(&mut worklist).await.unwrap();

        let new_file = mirror_dir.join("dirone/dirtwo/filefour");
        assert_eq!(worklist.ok.len(), 1);
        assert!(!old_file.exists());
        assert_eq!(std::fs::read_to_string(new_file).unwrap(), "rename me");
    }

    #[tokio::test]
    async fn test_work_regex_stripped_rename_resolves_source_from_destination_root() {
        use tempfile::tempdir;

        let dir = tempdir().unwrap();
        let source_root = dir.path().join("downloaded_by_sub_amqp");
        let mirror_dir = dir.path().join("downloaded_by_sub_rabbitmqtt");
        let relative_path = std::path::Path::new("20261223/WXO-DD/file.txt");
        let old_file = mirror_dir.join(relative_path);
        std::fs::create_dir_all(old_file.parent().unwrap()).unwrap();
        std::fs::write(&old_file, "rename me").unwrap();

        let mut config = Config::default();
        config.download = true;
        config.directory = mirror_dir.clone();
        config.mirror = true;
        let flow = BaseFlow::new(config).unwrap();

        let source_file = source_root.join(relative_path);
        let source_moved_file = source_file.with_extension("txt.moved");
        let mut msg = Message::new("file:/", &source_moved_file.to_string_lossy());
        msg.file_operation
            .insert("rename".to_string(), source_file.to_string_lossy().to_string());
        msg.delete_on_post
            .insert("_dest_dir".to_string(), mirror_dir.to_string_lossy().to_string());
        msg.delete_on_post.insert("_mirror".to_string(), "true".to_string());
        msg.delete_on_post
            .insert("_strip".to_string(), regex::escape(&source_root.to_string_lossy()));

        flow.message_adjust_filter(&mut msg);
        assert_eq!(
            msg.file_operation.get("rename").map(String::as_str),
            Some("20261223/WXO-DD/file.txt")
        );
        assert!(!msg.delete_on_post.contains_key("_rename_source_relative_to_new_dir"));

        let mut worklist = Worklist::new();
        worklist.incoming.push(msg);
        flow.work(&mut worklist).await.unwrap();

        let new_file = mirror_dir.join("20261223/WXO-DD/file.txt.moved");
        assert_eq!(worklist.ok.len(), 1);
        assert!(!old_file.exists());
        assert_eq!(std::fs::read_to_string(new_file).unwrap(), "rename me");
    }

    #[tokio::test]
    async fn test_work_directory_remove_removes_tree() {
        use tempfile::tempdir;

        let dir = tempdir().unwrap();
        let removed_dir = dir.path().join("dir_test");
        std::fs::create_dir_all(removed_dir.join("nested")).unwrap();
        std::fs::write(removed_dir.join("nested/file.txt"), "remove me").unwrap();

        let mut config = Config::default();
        config.download = true;
        config.directory = dir.path().to_path_buf();
        config.mirror = true;
        let flow = BaseFlow::new(config).unwrap();

        let mut msg = Message::new("file:/", "dir_test");
        msg.file_operation.insert("remove".to_string(), "".to_string());
        msg.file_operation.insert("directory".to_string(), "".to_string());
        msg.delete_on_post
            .insert("_dest_dir".to_string(), dir.path().to_string_lossy().to_string());
        msg.delete_on_post.insert("_mirror".to_string(), "true".to_string());
        msg.delete_on_post
            .insert("new_dir".to_string(), removed_dir.to_string_lossy().to_string());
        msg.delete_on_post.insert("new_file".to_string(), String::new());

        let mut worklist = Worklist::new();
        worklist.incoming.push(msg);
        flow.work(&mut worklist).await.unwrap();

        assert_eq!(worklist.ok.len(), 1);
        assert!(!removed_dir.exists());
    }
}
