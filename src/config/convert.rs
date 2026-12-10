//
// This file is part of sr3rs a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//
// Port of the Python `sr3 convert` action (sarracenia/sr.py:2911 convert1)
// and the translation tables in sarracenia/config/__init__.py.
//
// The goal is byte-for-byte compatibility with the Python implementation,
// including its historical quirks (see the `already_moved` and
// `subtopicFound` comments below).
//

use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};

use super::paths;

/// v2 checksum letter -> v3 identity method name.
/// Mirrors `sum_algo_v2tov3` (the inverse of `sum_algo_v3tov2`) in
/// sarracenia/flowcb/v2wrapper.py.
fn sum_algo_v2tov3(c: char) -> Option<&'static str> {
    match c {
        'a' => Some("arbitrary"),
        'd' => Some("md5"),
        's' => Some("sha512"),
        'n' => Some("md5name"),
        '0' => Some("random"),
        'L' => Some("link"),
        'R' => Some("remove"),
        'z' => Some("cod"),
        _ => None,
    }
}

/// Keyword synonyms (old name on the left, canonical name on the right).
/// Mirrors `sarracenia.config.Config.synonyms`.
fn synonym(k: &str) -> Option<&'static str> {
    Some(match k {
        "a" => "action",
        "accel_cp_command" => "accelCpCommand",
        "accel_scp_command" => "accelScpCommand",
        "accel_wget_command" => "accelWgetCommand",
        "accel_cp_threshold" => "accelThreshold",
        "accel_scp_threshold" => "accelThreshold",
        "accel_wget_threshold" => "accelThreshold",
        "accel_threshold" => "accelThreshold",
        "accept_unmatch" => "acceptUnmatched",
        "accept_unmatched" => "acceptUnmatched",
        "at" => "attempts",
        "b" => "broker",
        "bd" => "baseDir",
        "basedir" => "baseDir",
        "base_dir" => "baseDir",
        "baseurl" => "baseUrl",
        "bind_queue" => "queueBind",
        "blocksize" => "blockSize",
        "bufsize" => "bufSize",
        "cache" => "nodupe_ttl",
        "c" => "include",
        "cb" => "nodupe_basis",
        "cache_basis" => "nodupe_basis",
        "caching" => "nodupe_ttl",
        "chmod" => "permDefault",
        "chmod_dir" => "permDirDefault",
        "chmod_log" => "permLog",
        "content" => "inline",
        "content_encoding" => "inlineEncoding",
        "content_max" => "inlineByteMax",
        "d" => "discard",
        "declare_exchange" => "exchangeDeclare",
        "declare_queue" => "queueDeclare",
        "default_mode" => "permDefault",
        "default_dir_mode" => "permDirDefault",
        "default_log_mode" => "permLog",
        "destination_timezone" => "timezone",
        "document_root" => "documentRoot",
        "download-and-discard" => "discard",
        "download_cp_command" => "accelCpCommand",
        "e" => "fileEvents",
        "events" => "fileEvents",
        "ex" => "exchange",
        "exchange_split" => "exchangeSplit",
        "exchange_suffix" => "exchangeSuffix",
        "expiry" => "expire",
        "file_time_limit" => "fileAgeMax",
        "nodupe_fileAgeMax" => "fileAgeMax",
        "nodupe_fileAgeMin" => "fileAgeMin",
        "fp" => "force_polling",
        "fs" => "follow_symlinks",
        "h" => "help",
        "heartbeat" => "housekeeping",
        "hb_memory_baseline_file" => "MemoryBaseLineFile",
        "hb_memory_max" => "MemoryMax",
        "hb_memory_multiplier" => "MemoryMultiplier",
        "imx" => "inlineByteMax",
        "inl" => "inline",
        "inline_encoding" => "inlineEncoding",
        "inline_max" => "inlineByteMax",
        "instance" => "instances",
        "lock" => "inflight",
        "log_format" => "logFormat",
        "ll" => "logLevel",
        "loglevel" => "logLevel",
        "log_reject" => "logReject",
        "logdays" => "logRotateCount",
        "log_rotate" => "logRotateCount",
        "logRotate" => "logRotateCount",
        "logRotate_interval" => "logRotateInterval",
        "message-ttl" => "post_messageAgeMax",
        "message_ttl" => "post_messageAgeMax",
        "msg_replace_new_dir" => "pathReplace",
        "msg_filter_wmo2msc_replace_dir" => "filter_wmo2msc_replace_dir",
        "msg_filter_wmo2msc_uniquify" => "filter_wmo2msc_uniquify",
        "msg_filter_wmo2msc_tree" => "filter_wmo2msc_treeify",
        "msg_filter_wmo2msc_convert" => "filter_wmo2msc_convert",
        "msg_fdelay" => "fdelay",
        "n" => "no_download",
        "nd" => "nodupe_ttl",
        "no_duplicates" => "nodupe_ttl",
        "o" => "overwrite",
        "on_msg" => "on_message",
        "p" => "path",
        "pm" => "permCopy",
        "post_base_dir" => "post_baseDir",
        "post_basedir" => "post_baseDir",
        "post_base_url" => "post_baseUrl",
        "post_baseurl" => "post_baseUrl",
        "post_document_root" => "post_documentRoot",
        "post_exchange_split" => "post_exchangeSplit",
        "post_exchange_suffix" => "post_exchangeSuffix",
        "post_rate_limit" => "messageRateMax",
        "post_topic_prefix" => "post_topicPrefix",
        "preserve_mode" => "permCopy",
        "preserve_time" => "timeCopy",
        "pt" => "timeCopy",
        "qn" => "queueName",
        "queue" => "queueName",
        "queue_name" => "queueName",
        "realpath" => "realpathPost",
        "realpath_filter" => "realpathFilter",
        "realpath_post" => "realpathPost",
        "remoteUrl" => "sendTo",
        "report_back" => "report",
        "sanity_log_dead" => "runStateThreshold_hung",
        "sd" => "nodupe_ttl",
        "sdb" => "nodupe_basis",
        "simulate" => "dry_run",
        "simulation" => "dry_run",
        "source_from_exchange" => "sourceFromExchange",
        "sum" => "identity",
        "suppress_duplicates" => "nodupe_ttl",
        "suppress_duplicates_basis" => "nodupe_basis",
        "tls_rigour" => "tlsRigour",
        "topic_prefix" => "topicPrefix",
        _ => return None,
    })
}

/// The result of looking a keyword up in `convert_to_v3`.
enum Conversion {
    /// A direct keyword replacement (used when the v2 line has no value, and
    /// the catch-all `['continue']` obsolete markers).
    Array(&'static [&'static str]),
    /// A value-dependent mapping (`plugin foo` -> ...).
    Map(&'static [(&'static str, &'static [&'static str])]),
}

const CONTINUE: &[&str] = &["continue"];

/// Mirrors `convert_to_v3` in sarracenia/config/__init__.py.
fn convert_to_v3(k: &str) -> Option<Conversion> {
    use Conversion::{Array, Map};
    Some(match k {
        "cache_stat" => Array(CONTINUE),
        "cluster_aliases" => Array(CONTINUE),
        "discard" => Array(&["delete_destination", "on"]),
        "from_cluster" => Array(CONTINUE),
        "to_clusters" => Array(CONTINUE),
        "ls_file_index" => Array(CONTINUE),
        "file_total_interval" => Array(CONTINUE),
        "post_total_interval" => Array(CONTINUE),
        "post_log_format" => Array(CONTINUE),
        "msg_total_interval" => Array(CONTINUE),
        "no_download" => Array(&["download", "False"]),
        "notify_only" => Array(&["download", "False"]),
        "parts" => Array(CONTINUE),
        "poll_without_vip" => Array(&["manual_conversion_required"]),
        "pump" => Array(CONTINUE),
        "pump_flag" => Array(CONTINUE),
        "reconnect" => Array(CONTINUE),
        "report_daemons" => Array(CONTINUE),
        "restore" => Array(CONTINUE),
        "retry_mode" => Array(CONTINUE),
        "save" => Array(CONTINUE),
        "set_passwords" => Array(CONTINUE),
        "windows_run" => Array(CONTINUE),
        "xattr_disable" => Array(CONTINUE),

        "identity" => Map(&[
            ("n", &["identity", "none"]),
            ("s", &["identity", "sha512"]),
            ("d", &["identity", "md5"]),
            ("a", &["identity", "arbitrary"]),
            ("r", &["identity", "random"]),
            ("z,d", &["identity", "cod,md5"]),
            ("z,s", &["identity", "cod,sha512"]),
            ("z,n", &["identity", "none"]),
        ]),
        "plugin" => Map(&[
            ("msg_fdelay", &["callback", "filter.fdelay"]),
            (
                "msg_pclean_f90",
                &["callback", "filter.pclean_f90.PClean_F90"],
            ),
            (
                "msg_pclean_f92",
                &["callback", "filter.pclean_f92.PClean_F92"],
            ),
            ("accel_wget", CONTINUE),
            ("accel_scp", CONTINUE),
            ("accel_cp", CONTINUE),
            ("msg_total_save", CONTINUE),
            ("file_total_save", CONTINUE),
            ("post_total_save", CONTINUE),
        ]),
        "destfn_script" => Map(&[("manual_conversion_required", CONTINUE)]),
        "do_get" => Map(&[("manual_conversion_required", CONTINUE)]),
        "do_poll" => Map(&[("manual_conversion_required", CONTINUE)]),
        "do_put" => Map(&[("manual_conversion_required", CONTINUE)]),
        "do_download" => Map(&[("manual_conversion_required", CONTINUE)]),
        "do_send" => Map(&[("file_email", &["callback", "send.email"])]),
        "do_task" => Map(&[("manual_conversion_required", CONTINUE)]),
        "do_data" => Map(&[("manual_conversion_required", CONTINUE)]),
        "on_file" => Map(&[("file_age", &["callback", "work.age"])]),
        "on_heartbeat" => Map(&[("manual_conversion_required", CONTINUE)]),
        "on_html_page" => Map(&[("manual_conversion_required", CONTINUE)]),
        "on_part" => Map(&[("manual_conversion_required", CONTINUE)]),
        "on_line" => Map(&[("manual_conversion_required", CONTINUE)]),
        "on_message" => Map(&[
            ("msg_by_source", CONTINUE),
            ("msg_by_user", CONTINUE),
            (
                "msg_delete",
                &["callback", "filter.deleteflowfiles.DeleteFlowFiles"],
            ),
            ("msg_download", CONTINUE),
            ("msg_dump", CONTINUE),
            ("msg_log", &["logEvents", "+after_accept"]),
            ("msg_print_lag", &["callback", "accept.printlag.PrintLag"]),
            ("msg_rawlog", &["logEvents", "+after_accept"]),
            ("msg_total", CONTINUE),
            ("msg_replace_new_dir", &["callback", "accept.pathreplace"]),
            ("msg_skip_old", &["callback", "accept.skipold.SkipOld"]),
            (
                "msg_test_retry",
                &["callback", "accept.testretry.TestRetry"],
            ),
            (
                "msg_to_clusters",
                &["callback", "accept.toclusters.ToClusters"],
            ),
            ("msg_save", &["callback", "accept.save"]),
            (
                "msg_2localfile",
                &["callback", "accept.tolocalfile.ToLocalFile"],
            ),
            (
                "msg_rename_whatfn",
                &["callback", "accept.renamewhatfn.RenameWhatFn"],
            ),
            (
                "msg_rename_dmf",
                &["callback", "accept.renamedmf.RenameDMF"],
            ),
            ("msg_hour_tree", &["callback", "accept.hourtree.HourTree"]),
            ("msg_renamer", &["callback", "accept.renamer.Renamer"]),
            (
                "msg_http_to_https",
                &["callback", "accept.httptohttps.HttpToHttps"],
            ),
            ("msg_speedo", &["callback", "accept.speedo.Speedo"]),
            (
                "msg_WMO_type_suffix",
                &["callback", "accept.wmotypesuffix.WmoTypeSuffix"],
            ),
            (
                "msg_sundew_pxroute",
                &["callback", "accept.sundewpxroute.SundewPxRoute"],
            ),
            (
                "msg_rename4jicc",
                &["flow_callback", "accept.rename4jicc.Rename4Jicc"],
            ),
            (
                "msg_delay",
                &["callback", "accept.messagedelay.MessageDelay"],
            ),
            (
                "msg_download_baseurl",
                &["callback", "accept.downloadbaseurl.DownloadBaseUrl"],
            ),
            ("msg_from_cluster", CONTINUE),
            ("msg_stdfiles", CONTINUE),
            ("msg_fdelay", &["callback", "filter.fdelay"]),
            ("msg_stopper", CONTINUE),
            ("msg_overwrite_sum", CONTINUE),
            ("msg_gts2wistopic", CONTINUE),
        ]),
        "on_report" => Map(&[("manual_conversion_required", CONTINUE)]),
        "on_stop" => Map(&[("manual_conversion_required", CONTINUE)]),
        "on_start" => Map(&[("manual_conversion_required", CONTINUE)]),
        "on_watch" => Map(&[("manual_conversion_required", CONTINUE)]),
        "on_post" => Map(&[
            ("post_log", &["logEvents", "+after_work"]),
            ("post_total", CONTINUE),
            ("wmo2msc", &["callback", "filter.wmo2msc.Wmo2Msc"]),
            (
                "post_hour_tree",
                &["callback", "accept.posthourtree.PostHourTree"],
            ),
            ("post_long_flow", &["callback", "accept.longflow.LongFLow"]),
            (
                "post_override",
                &["callback", "accept.postoverride.PostOverride"],
            ),
            ("post_rate_limit", CONTINUE),
            ("to", CONTINUE),
        ]),
        _ => return None,
    })
}

/// Old date/time template fragments, in the same order as Python's dict
/// (order matters because `while` replacement is applied in sequence).
const CONVERT_PATTERNS: &[(&str, &str)] = &[
    ("${YYYYMMDD-1D", "${%o-1d%Y%m%d"),
    ("${YYYYMMDD-2D", "${%o-2d%Y%m%d"),
    ("${YYYYMMDD", "${%Y%m%d"),
    ("${YYYY", "${%Y"),
    ("${JJJ", "${%j"),
    ("${HH", "${%H"),
    ("${DD", "${%d"),
    ("${MM", "${%m"),
    ("${SS", "${%S"),
];

const VERBS_TO_MOVE: &[&str] = &[
    "auto_delete",
    "durable",
    "expire",
    "message_ttl",
    "prefetch",
    "qos",
    "queueBind",
    "exchangeDeclare",
];

/// Convert one v2 configuration body into v3 text.
///
/// `cfg` is the configuration name as passed on the command line
/// (e.g. `watch/f40.conf`); its first path component determines the
/// component-specific behaviour.
pub fn convert_text(cfg: &str, raw_input: &str) -> String {
    let component = cfg.split('/').next().unwrap_or(cfg);

    // Python opens the v2 file in text mode, so CRLF/CR become LF.
    let input = raw_input.replace("\r\n", "\n").replace('\r', "\n");
    let lines: Vec<&str> = input.split_inclusive('\n').collect();

    let mut out = String::new();

    out.push_str(&format!("# created by: sr3 convert {}\n", cfg));
    if component == "shovel" || component == "winnow" {
        out.push_str("# topicCopy on is only there for bug-for-bug compat with v2. Leave it off if you can.\n");
        out.push_str("#topicCopy on\n");
    }
    if component == "sarra" || component == "sender" || component == "subscribe" {
        out.push_str(" \n#\n#v2 sftp handling is always absolute, sr3 is relative. might need this, remove when all sr3:\n");
        out.push_str("#flowcb accept.sftp_absolute\n");
    }

    let mut queue_name: Option<String> = None;

    // First pass: hoist options that were global in v2 to the top of the file.
    let mut already_moved = false;
    let mut post_broker_seen = false;
    let mut inflight_seen = false;

    for input_line in &lines {
        if input_line.trim().is_empty() {
            continue;
        }
        if input_line.starts_with('#') {
            continue;
        }
        let toks: Vec<&str> = input_line.split_whitespace().collect();
        if toks.is_empty() {
            continue;
        }
        let mut k = toks[0];
        if let Some(s) = synonym(k) {
            k = s;
        }
        if k == "post_broker" {
            post_broker_seen = true;
        }
        if k == "inflight" {
            inflight_seen = true;
        }
        if k == "queueName" && toks.len() > 1 {
            queue_name = Some(toks[1].to_string());
        }
        if VERBS_TO_MOVE.contains(&k) {
            if !already_moved {
                out.push_str(&format!(
                    " \n#\n#Move formerly global options ({} to start of config file.\n",
                    VERBS_TO_MOVE.join(",")
                ));
                // NOTE: the Python code assigns to the misspelled name
                // `alread_moved` here, so `already_moved` is never set and the
                // comment is emitted before every hoisted line. Reproduced
                // deliberately for byte-for-byte compatibility.
                already_moved = false;
            }
            // Python writes `input_line + "\n"`, adding a blank line after
            // each hoisted option.
            out.push_str(input_line);
            out.push('\n');
        }
    }

    if !inflight_seen
        && post_broker_seen
        && (component == "sarra" || component == "sender" || component == "subscribe")
    {
        out.push_str(
            " \n#\n#sr3 inflight defaults to None, v2 defaulted to .tmp when post_broker set.\n",
        );
        out.push_str("inflight .tmp\n");
    }

    // Second pass: rewrite everything else.
    let mut accept_all_seen = false;
    let mut accept_unmatched_explicit: Option<String> = None;
    let mut pos_args_present = false;
    // Python initialises this to false and never sets it, so the queueName
    // hoisting branch always runs. Kept to mirror that behaviour.
    let subtopic_found = false;

    for line in &lines {
        if line.trim().is_empty() {
            out.push('\n');
            continue;
        }
        if line.starts_with('#') {
            out.push_str(line);
            continue;
        }

        let mut toks: Vec<String> = line.split_whitespace().map(|s| s.to_string()).collect();
        if toks.is_empty() {
            out.push('\n');
            continue;
        }
        let mut k = toks[0].clone();

        if VERBS_TO_MOVE.contains(&k.as_str()) {
            // Already emitted at the top of the file.
            continue;
        }
        if let Some(s) = synonym(&k) {
            k = s.to_string();
        }

        if k == "destination" {
            if component == "poll" {
                k = "pollUrl".to_string();
                out.push_str("permCopy off\n");
            } else {
                k = "sendTo".to_string();
            }
        } else if k == "get" && component == "poll" {
            k = "accept".to_string();
            if toks.len() > 1 && !toks[1].starts_with(".*") {
                if toks[1].starts_with('^') {
                    toks[1] = format!(".*/{}", &toks[1][1..]);
                } else {
                    toks[1] = format!(".*{}", toks[1]);
                }
            }
        } else if k == "broker" && component == "poll" {
            k = "post_broker".to_string();
        } else if k == "directory" && component == "poll" {
            k = "path".to_string();
        } else if k == "identity" || k == "integrity" {
            let valid = toks
                .get(1)
                .and_then(|v| v.chars().next())
                .and_then(sum_algo_v2tov3);
            match valid {
                None => {
                    log::error!("unknown checksum spec: {:?}", toks);
                    continue;
                }
                Some(method) => {
                    if method == "cod" {
                        // Python looks at character index 3 of the value.
                        let c3 = toks.get(1).and_then(|v| v.chars().nth(3));
                        match c3.and_then(sum_algo_v2tov3) {
                            Some(value) => toks[1] = format!("cod,{}", value),
                            None => {
                                log::error!("unknown checksum spec: {:?}", toks);
                                continue;
                            }
                        }
                    }
                }
            }
        } else if k == "queueName" {
            if subtopic_found || queue_name.is_none() {
                continue;
            }
        } else if k == "subtopic" {
            if let Some(q) = queue_name.take() {
                out.push_str(&format!("queueName {}\n", q));
            }
        }

        if k == "accept" {
            if toks.get(1).map(|s| s.as_str()) == Some(".*") {
                accept_all_seen = true;
                continue;
            }
        } else if k == "acceptUnmatched" {
            if let Some(v) = toks.get(1) {
                accept_unmatched_explicit = Some(v.clone());
            }
            continue;
        } else if k == "strip" && (component == "post" || component == "watch") {
            out.push_str("# Commenting strip option because it shouldn't be used in a post config in sr3. See https://github.com/MetPX/sarracenia/issues/1506\n");
            k = format!("\n# {}", k);
        } else if k == "post_baseUrl" && toks.len() > 1 && !toks[1].ends_with('/') {
            // See: https://github.com/MetPX/sarracenia/issues/841
            toks[1].push('/');
        } else if k == "sleep" && component == "poll" {
            k = "scheduled_interval".to_string();
        }

        if let Some(conv) = convert_to_v3(&k) {
            match conv {
                Conversion::Array(arr) => {
                    if arr == CONTINUE {
                        log::info!("obsolete v2 keyword: {}", k);
                        continue;
                    }
                    if toks.len() > 1 {
                        // Python would try to index the array with a string
                        // here (and crash). Treat it as an unknown value.
                        let v = toks[1].replacen(".py", "", 1);
                        log::warn!("unknown {} {}, manual conversion required.", k, v);
                        out.push_str(&format!(
                            "# PROBLEM: unknown {} {}, manual conversion required.\n",
                            k, v
                        ));
                    } else {
                        if arr.contains(&"continue") {
                            log::info!("obsolete v2: {}", k);
                            continue;
                        }
                        toks = arr.iter().map(|s| s.to_string()).collect();
                        k = toks[0].clone();
                    }
                }
                Conversion::Map(map) => {
                    if toks.len() > 1 {
                        let v = toks[1].replacen(".py", "", 1);
                        if let Some((_, arr)) = map.iter().find(|(kk, _)| *kk == v) {
                            if *arr == CONTINUE {
                                log::info!("obsolete v2: {}", k);
                                continue;
                            }
                            toks = arr.iter().map(|s| s.to_string()).collect();
                        } else {
                            log::warn!("unknown {} {}, manual conversion required.", k, v);
                            out.push_str(&format!(
                                "# PROBLEM: unknown {} {}, manual conversion required.\n",
                                k, v
                            ));
                        }
                    } else {
                        // Python would index the dict with integer 0 here and
                        // crash. Nothing to write.
                        log::warn!("{} requires a value, manual conversion required.", k);
                        out.push_str(&format!(
                            "# PROBLEM: unknown {}, manual conversion required.\n",
                            k
                        ));
                    }
                }
            }
        } else {
            toks[0] = k.clone();
        }

        // https://github.com/MetPX/sarracenia/issues/608
        if k == "logEvents" || k == "fileEvents" {
            if toks.len() > 1 && !toks[1].to_lowercase().contains("none") {
                if let Some(first) = toks[1].chars().next() {
                    if first != '+' && first != '-' {
                        toks[1] = format!("+{}", toks[1]);
                    }
                }
            }
        }

        if k == "continue" {
            continue;
        }

        if toks.len() > 1 {
            let mut val = toks[1].clone();
            for (from, to) in CONVERT_PATTERNS {
                while val.contains(from) {
                    val = val.replace(from, to);
                }
            }
            toks[1] = val;
        }

        if !pos_args_present {
            let joined = toks[1..].join(" ");
            if (0..10).any(|d| joined.contains(&format!("${{{}}}", d))) {
                pos_args_present = true;
                out.push_str("sundew_compat_regex_first_match_is_zero True\n");
            }
        }

        out.push_str(&toks.join(" "));
        out.push('\n');
    }

    if accept_all_seen {
        // accept .* is the sr3 default; nothing to add.
    } else if let Some(v) = accept_unmatched_explicit {
        // NOTE: Python writes these without a trailing newline.
        out.push_str(&format!("acceptUnmatched {}", v));
    } else if component == "subscribe" || component == "poll" || component == "sender" {
        out.push_str("acceptUnmatched False");
    }

    out
}

/// The v2 configuration directory corresponding to the active v3 config dir.
/// Python does `user_config_dir.replace(appname, 'sarra')`, which in practice
/// means the sibling `sarra` directory; we model that directly.
pub fn v2_config_dir(v3_dir: &Path) -> PathBuf {
    match v3_dir.parent() {
        Some(parent) => parent.join("sarra"),
        None => PathBuf::from("sarra"),
    }
}

/// Convert a single configuration. Returns true if a file was written.
pub fn convert_one(cfg: &str, overwrite: bool) -> Result<bool> {
    let component = cfg.split('/').next().unwrap_or(cfg);

    let base_v3 = paths::get_user_config_dir();
    let base_v2 = v2_config_dir(&base_v3);

    let (v2_path, v3_path) = if base_v2.join(cfg).exists() {
        (base_v2.join(cfg), base_v3.join(cfg))
    } else if base_v2.join(format!("{}.conf", cfg)).exists() {
        (
            base_v2.join(format!("{}.conf", cfg)),
            base_v3.join(format!("{}.conf", cfg)),
        )
    } else if base_v2.join(format!("{}.inc", cfg)).exists() {
        (
            base_v2.join(format!("{}.inc", cfg)),
            base_v3.join(format!("{}.inc", cfg)),
        )
    } else {
        log::error!("Invalid config {}", cfg);
        return Ok(false);
    };

    let dest_dir = base_v3.join(component);
    if !dest_dir.is_dir() {
        fs::create_dir_all(&dest_dir)
            .with_context(|| format!("creating {}", dest_dir.display()))?;
    }

    if overwrite {
        log::warn!("Wololo!");
    } else if v3_path.exists() {
        log::error!(
            "{}/{} already exists in v3. To overwrite, use --wololo",
            component,
            cfg
        );
        return Ok(false);
    }

    let input =
        fs::read_to_string(&v2_path).with_context(|| format!("reading {}", v2_path.display()))?;
    let output = convert_text(cfg, &input);
    fs::write(&v3_path, output).with_context(|| format!("writing {}", v3_path.display()))?;

    log::info!("wrote conversion from v2 {} to sr3", cfg);
    Ok(true)
}

/// Convert every requested configuration.
pub fn convert_all(configs: &[String], overwrite: bool, danger_count: usize) -> Result<()> {
    println!("v2_config: {:?}", configs);
    if configs.is_empty() {
        println!("need to specify what to convert from v2");
        return Ok(());
    }

    if overwrite && configs.len() > 1 && configs.len() != danger_count {
        println!(" will not overwrite multiple configurations unless really sure");
        println!(
            " If you are really sure, use --dangerWillRobinson={}",
            configs.len()
        );
        return Ok(());
    }

    for cfg in configs {
        convert_one(cfg, overwrite)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn header_watch() {
        let out = convert_text("watch/f40.conf", "sum s\n");
        assert!(out.starts_with("# created by: sr3 convert watch/f40.conf\n"));
        assert!(out.contains("identity sha512\n"));
    }

    #[test]
    fn obsolete_are_dropped() {
        let out = convert_text("watch/x.conf", "post_log_format v03\naccept .*\n");
        assert!(!out.contains("post_log_format"));
        assert!(!out.contains("accept"));
    }

    #[test]
    fn queue_becomes_queue_name() {
        let out = convert_text("shovel/x.conf", "queue q_foo\n");
        assert!(out.contains("queueName q_foo\n"));
    }

    #[test]
    fn date_patterns() {
        let out = convert_text("watch/x.conf", "path ${YYYY}/${MM}/${DD}\n");
        assert!(out.contains("path ${%Y}/${%m}/${%d}\n"));
    }
}
