//
// This file is part of sr3rs a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

use super::*;
use crate::message::Message;
use regex::Regex;
use std::path::PathBuf;

fn try_pattern(config: &Config, message: Option<&Message>, pattern: &str, good_re: &str) -> bool {
    let mut vars = config.options.clone();
    vars.insert("APPNAME".to_string(), config.appname.clone());
    vars.insert("COMPONENT".to_string(), config.component.clone());
    if let Some(cn) = &config.configname {
        vars.insert("CONFIG".to_string(), cn.clone());
    }
    vars.insert("RAND4".to_string(), config.rand4.clone());
    vars.insert("RAND8".to_string(), config.rand8.clone());
    vars.insert("USER".to_string(), std::env::var("USER").unwrap_or_else(|_| "unknown".to_string()));
    vars.insert("HOSTNAME".to_string(), "localhost".to_string());
    
    if let Some(msg) = message {
        if let Some(src) = msg.fields.get("source") {
            vars.insert("SOURCE".to_string(), src.clone());
        }
        
        // baseUrl expansion
        if let Ok(url) = url::Url::parse(&msg.base_url) {
            vars.insert("BUP".to_string(), url.path().to_string());
            vars.insert("baseUrlPath".to_string(), url.path().to_string());
            if let Some(last) = url.path().split('/').filter(|s| !s.is_empty()).last() {
                vars.insert("BUPL".to_string(), last.to_string());
                vars.insert("baseUrlPathLast".to_string(), last.to_string());
            }
        }
    }

    if let Some(pbd) = &config.post_base_dir {
        vars.insert("PBD".to_string(), pbd.to_string_lossy().to_string());
        vars.insert("PDR".to_string(), pbd.to_string_lossy().to_string());
    }
    
    vars.insert("BD".to_string(), config.directory.to_string_lossy().to_string());
    vars.insert("DR".to_string(), config.directory.to_string_lossy().to_string());

    let expanded = variable_expansion::expand_variables(pattern, &vars);
    let re = Regex::new(good_re).unwrap();
    re.is_match(&expanded)
}

#[test]
fn test_variable_expansion() {
    let mut config = Config::default();
    config.directory = PathBuf::from("/data/whereIcameFrom");
    config.post_base_dir = Some(PathBuf::from("/data/whereIamGoingTo"));
    
    let mut message = Message::new("https://localhost/smorgasbord", "test.txt");
    message.fields.insert("source".to_string(), "WhereDataComesFrom".to_string());

    assert!(try_pattern(&config, Some(&message), "${PDR}/${%Y%m%d}/", r"^/data/whereIamGoingTo/[0-9]{8}/$"));
    assert!(try_pattern(&config, Some(&message), "${PBD}/${%Y%m%d}/", r"^/data/whereIamGoingTo/[0-9]{8}/$"));
    
    let source = message.fields.get("source").unwrap();
    assert!(try_pattern(&config, Some(&message), "${PBD}/${SOURCE}/${%Y%m%d}/boughsOfHolly", 
        &format!(r"^/data/whereIamGoingTo/{}/[0-9]{{8}}/boughsOfHolly$", source)));

    // Test BUPL (should work now with my try_pattern enhancement)
    assert!(try_pattern(&config, Some(&message), "${PBD}/${BUPL}/${%Y%m%d}/falala", r"^/data/whereIamGoingTo/smorgasbord/[0-9]{8}/falala$"));
    assert!(try_pattern(&config, Some(&message), "${PBD}/${BUPL}/${%Y%m%d}/", r"^/data/whereIamGoingTo/smorgasbord/[0-9]{8}/$"));

    assert!(try_pattern(&config, Some(&message), "a_path/${DONT_TOUCH_THIS}something/else", r"^a_path/\$\{DONT_TOUCH_THIS\}something/else$"));
}

#[test]
fn test_read_line_declare() {
    let mut config = Config::default();

    // `declare env` is scoped to the configuration: it is stored, never written to the
    // process environment while parsing, so one config cannot leak into another config
    // parsed alongside it in the same process.
    config.parse_string("declare env VAR99=hoho", "test.conf").unwrap();
    assert_eq!(config.declared_env.get("VAR99").map(String::as_str), Some("hoho"));
    assert!(std::env::var("VAR99").is_err());

    config.parse_string("declare env VAR98=hoho=lala", "test.conf").unwrap();
    assert_eq!(config.declared_env.get("VAR98").map(String::as_str), Some("hoho=lala"));

    // A later file still sees a value declared by an earlier one, because declared env
    // is seeded into the expansion map instead of relying on the process environment.
    config.parse_string("declare env VAR97=${VAR99}!", "test.conf").unwrap();
    assert_eq!(config.declared_env.get("VAR97").map(String::as_str), Some("hoho!"));

    // Note: declare subscriber is not yet implemented in Rust,
    // but we can add it to the test once it is.
}

#[test]
fn test_declared_env_is_applied_when_the_flow_is_built() {
    const KEY: &str = "SR3RS_TEST_SCOPED_ENV";

    let mut config = Config::default();
    config.parse_string(&format!("declare env {}=applied", KEY), "test.conf").unwrap();

    // Parsing alone must not touch the process environment...
    assert!(std::env::var(KEY).is_err());

    // ...building the flow does, which is the point at which a plugin may read it.
    let _flow = crate::flow::BaseFlow::new(config).unwrap();
    assert_eq!(std::env::var(KEY).unwrap(), "applied");

    std::env::remove_var(KEY);
}

#[test]
fn test_read_line_flags() {
    let mut config = Config::default();
    
    let flags = [
        ("off", false), ("on", true),
        ("False", false), ("True", true),
        ("no", false), ("yes", true)
    ];
    
    for (val, expected) in flags {
        config.parse_string(&format!("download {}", val), "test.conf").unwrap();
        assert_eq!(config.download, expected);
    }
}

#[test]
fn test_read_line_counts() {
    let mut config = Config::default();

    config.parse_string("batch 1", "test.conf").unwrap();
    assert_eq!(config.batch, 1);
    
    config.parse_string("batch 1kb", "test.conf").unwrap();
    assert_eq!(config.batch, 1024);
    
    config.parse_string("batch 1k", "test.conf").unwrap();
    assert_eq!(config.batch, 1000);
    
    config.parse_string("batch 1m", "test.conf").unwrap();
    assert_eq!(config.batch, 1_000_000);
    
    config.parse_string("batch 1mb", "test.conf").unwrap();
    assert_eq!(config.batch, 1024 * 1024);
}

#[test]
fn test_read_line_perms() {
    let mut config = Config::default();
    
    config.parse_string("permDefault 0755", "test.conf").unwrap();
    assert_eq!(config.perm_default, 0o755);

    config.parse_string("permDefault 644", "test.conf").unwrap();
    assert_eq!(config.perm_default, 0o644);

    config.parse_string("permLog 0640", "test.conf").unwrap();
    assert_eq!(config.perm_log, 0o640);

    config.parse_string("chmod_log 600", "test.conf").unwrap();
    assert_eq!(config.perm_log, 0o600);

    assert!(config.perm_copy);
    config.parse_string("permCopy off", "test.conf").unwrap();
    assert!(!config.perm_copy);
    config.parse_string("permCopy on", "test.conf").unwrap();
    assert!(config.perm_copy);
}

#[test]
fn test_read_line_duration() {
    let mut config = Config::default();
    
    config.parse_string("sleep 30", "test.conf").unwrap();
    assert_eq!(config.sleep, std::time::Duration::from_secs(30));

    config.parse_string("sleep 30m", "test.conf").unwrap();
    assert_eq!(config.sleep, std::time::Duration::from_secs(30 * 60));

    config.parse_string("sleep 3h", "test.conf").unwrap();
    assert_eq!(config.sleep, std::time::Duration::from_secs(3 * 60 * 60));

    config.parse_string("sleep 2d", "test.conf").unwrap();
    assert_eq!(config.sleep, std::time::Duration::from_secs(2 * 24 * 60 * 60));
}

#[test]
fn test_retry_empty_before_exit_parsing() {
    let mut config = Config::default();
    assert!(!config.retry_empty_before_exit);

    config.parse_string("retryEmptyBeforeExit on", "test.conf").unwrap();
    assert!(config.retry_empty_before_exit);

    config.parse_string("retry_empty_before_exit off", "test.conf").unwrap();
    assert!(!config.retry_empty_before_exit);
}

#[test]
fn test_nodupe_ttl_parsing() {
    let mut config = Config::default();
    config.apply_component_defaults("subscribe");
    
    assert!(config.nodupe_ttl.is_zero());
    
    assert_eq!(parse_duration("on"), std::time::Duration::from_secs(300));
    assert_eq!(parse_duration("30m"), std::time::Duration::from_secs(1800));
    assert_eq!(parse_duration("0.1"), std::time::Duration::from_millis(100));
    assert!(parse_duration("off").is_zero());
}

#[test]
fn test_message_rate_max_parsing() {
    let mut config = Config::default();
    assert_eq!(config.message_rate_max, 0.0);
    
    config.parse_string("messageRateMax 10.5", "test.conf").unwrap();
    assert_eq!(config.message_rate_max, 10.5);
}

#[test]
fn test_subscription() {
    let mut config = Config::default();
    config.component = "subscribe".to_string();
    
    config.parse_string("broker amqp://user1@localhost", "test.conf").unwrap();
    config.parse_string("exchange ex1", "test.conf").unwrap();
    config.parse_string("subtopic topic1.#", "test.conf").unwrap();
    
    assert_eq!(config.subscriptions.len(), 1);
    assert_eq!(config.subscriptions[0].bindings.len(), 1);
    assert_eq!(config.subscriptions[0].bindings[0].topic, "v03.post.topic1.#");
    
    config.parse_string("broker amqp://user2@localhost", "test.conf").unwrap();
    config.parse_string("subtopic topic2.#", "test.conf").unwrap();
    
    assert_eq!(config.subscriptions.len(), 2);
    assert_eq!(config.subscriptions[1].bindings[0].topic, "v03.post.topic2.#");
}

#[test]
fn test_broker_replacement_resolves_pending_subscription() {
    let mut config = Config::default();
    config.apply_component_defaults("subscribe");

    // Two broker lines with no subtopic/topic between them. The first is bound with the
    // default topic as soon as the second one arrives, instead of being silently discarded.
    config.parse_string("broker amqp://user1@localhost", "test.conf").unwrap();
    config.parse_string("broker amqp://user2@localhost", "test.conf").unwrap();

    // The flush happens on the second `broker` line, before finalize().
    assert_eq!(config.subscriptions.len(), 1);

    config.finalize().unwrap();

    // The second broker is bound too, so neither source is lost.
    assert_eq!(config.subscriptions.len(), 2);

    let users: Vec<String> = config
        .subscriptions
        .iter()
        .map(|s| s.broker.as_ref().unwrap().url.username().to_string())
        .collect();
    assert_eq!(users, vec!["user1", "user2"]);

    // Both fall back to the default topic, since no subtopic was given.
    assert_eq!(config.subscriptions[0].bindings[0].topic, "v03.post.#");
    assert_eq!(config.subscriptions[1].bindings[0].topic, "v03.post.#");
}

#[test]
fn test_multi_publishers() {
    let mut config = Config::default();
    
    config.parse_string("post_broker amqp://p1@localhost", "test.conf").unwrap();
    config.parse_string("post_exchange x1", "test.conf").unwrap();
    
    config.parse_string("post_broker amqp://p2@localhost", "test.conf").unwrap();
    config.parse_string("post_exchange x2", "test.conf").unwrap();
    
    config.finalize().unwrap();
    
    assert_eq!(config.publishers.len(), 2);
    assert_eq!(config.publishers[0].exchange, vec!["x1".to_string()]);
    assert_eq!(config.publishers[1].exchange, vec!["x2".to_string()]);
}

#[test]
fn test_multi_publishers_inherit_flow_settings() {
    let mut config = Config::default();
    config.component = "post".to_string();
    config.parse_string("post_baseDir /tmp/data", "test.conf").unwrap();
    config.parse_string("post_baseUrl http://localhost:8090/", "test.conf").unwrap();
    config.parse_string("post_exchange xsarra", "test.conf").unwrap();
    config.parse_string("post_topicPrefix v03.post", "test.conf").unwrap();

    config.parse_string("post_broker amqp://p1@localhost", "test.conf").unwrap();
    config.parse_string("post_broker mqtt://p2@localhost", "test.conf").unwrap();
    config.finalize().unwrap();

    assert_eq!(config.publishers.len(), 2);
    assert_eq!(config.post_base_dir, Some(PathBuf::from("/tmp/data")));
    assert_eq!(config.post_base_url, Some("http://localhost:8090/".to_string()));

    // Both publishers should inherit base_dir, base_url, exchange, and topic_prefix
    for publ in &config.publishers {
        assert_eq!(publ.base_dir, Some(PathBuf::from("/tmp/data")));
        assert_eq!(publ.base_url, Some("http://localhost:8090/".to_string()));
        assert_eq!(publ.exchange, vec!["xsarra".to_string()]);
        assert_eq!(publ.topic_prefix, vec!["v03".to_string(), "post".to_string()]);
    }
}

#[test]
fn test_exchange_suffix_resolution() {
    let mut config = Config::default();
    config.parse_string("broker amqp://tsource@localhost/", "test.conf").unwrap();
    config.parse_string("exchangeSuffix output", "test.conf").unwrap();
    config.parse_string("post_broker amqp://tsource@localhost/", "test.conf").unwrap();
    config.parse_string("post_exchangeSuffix post_output", "test.conf").unwrap();
    config.finalize().unwrap();

    assert_eq!(config.resolve_exchange(), "xs_tsource_output");
    assert_eq!(config.resolve_post_exchanges(), vec!["xs_tsource_post_output".to_string()]);
}

#[test]
fn test_poll_component_exchange_resolution() {
    let mut config = Config::default();
    config.parse_string("component poll", "test.conf").unwrap();
    config.parse_string("post_broker amqp://feeder@localhost/", "test.conf").unwrap();
    config.parse_string("post_exchange my_poll_exchange", "test.conf").unwrap();
    config.parse_string("vip 1", "test.conf").unwrap();
    config.finalize().unwrap();

    assert_eq!(config.resolve_exchange(), "my_poll_exchange");
    assert_eq!(config.resolve_post_exchanges(), vec!["my_poll_exchange".to_string()]);
    assert_eq!(config.publishers[0].exchange, vec!["my_poll_exchange".to_string()]);
    assert_eq!(config.subscriptions[0].bindings[0].exchange, Some("my_poll_exchange".to_string()));
}

#[test]
fn test_poll_component_exchange_suffix_and_split() {
    let mut config = Config::default();
    config.parse_string("component poll", "test.conf").unwrap();
    config.parse_string("post_broker amqp://feeder@localhost/", "test.conf").unwrap();
    config.parse_string("post_exchangeSuffix out", "test.conf").unwrap();
    config.parse_string("post_exchangeSplit 4", "test.conf").unwrap();
    config.parse_string("no 2", "test.conf").unwrap();
    config.finalize().unwrap();

    assert_eq!(config.resolve_exchange(), "xs_feeder_out02");
    assert_eq!(
        config.resolve_post_exchanges(),
        vec![
            "xs_feeder_out00".to_string(),
            "xs_feeder_out01".to_string(),
            "xs_feeder_out02".to_string(),
            "xs_feeder_out03".to_string(),
        ]
    );
}

#[test]
fn test_explicit_exchange_overrides_poll_post_exchange() {
    let mut config = Config::default();
    config.parse_string("component poll", "test.conf").unwrap();
    config.parse_string("post_broker amqp://feeder@localhost/", "test.conf").unwrap();
    config.parse_string("post_exchange my_post_exchange", "test.conf").unwrap();
    config.parse_string("exchange custom_sub_exchange", "test.conf").unwrap();
    config.finalize().unwrap();

    assert_eq!(config.resolve_exchange(), "custom_sub_exchange");
    assert_eq!(config.resolve_post_exchanges(), vec!["my_post_exchange".to_string()]);
}

#[test]
fn test_stable_rand() {
    use tempfile::tempdir;
    let dir = tempdir().unwrap();
    let home = dir.path().to_path_buf();
    
    let host_dir_str = home.to_string_lossy().to_string();

    let config_path = home.join("test.conf");
    std::fs::write(&config_path, "prefetch 10").unwrap();

    let mut config = Config::default();
    config.host_dir = Some(host_dir_str.clone());
    config.apply_component_defaults("testcomp");
    config.load(config_path.to_str().unwrap()).unwrap();
    config.save_state().unwrap();    
    let r4 = config.rand4.clone();
    let r8 = config.rand8.clone();
    
    // Reload
    let mut config2 = Config::default();
    config2.host_dir = Some(host_dir_str);
    config2.apply_component_defaults("testcomp");
    config2.load(config_path.to_str().unwrap()).unwrap();
    
    assert_eq!(config2.rand4, r4);
    assert_eq!(config2.rand8, r8);
}

#[test]
fn test_subscriptions_persistence() {
    use tempfile::tempdir;
    let dir = tempdir().unwrap();
    let home = dir.path().to_path_buf();
    let host_dir_str = home.to_string_lossy().to_string();

    let config_path = home.join("test.conf");
    std::fs::write(&config_path, "
        broker amqp://feeder@localhost/
        subtopic topic.#
    ").unwrap();

    let mut config = Config::default();
    config.host_dir = Some(host_dir_str.clone());
    config.apply_component_defaults("subscribe");
    config.load(config_path.to_str().unwrap()).unwrap();
    config.finalize().unwrap();
    config.save_state().unwrap();    
    assert_eq!(config.subscriptions.len(), 1);
    let q_name = config.subscriptions[0].queue.name.clone();
    
    // Check if file exists
    let cache_dir = paths::get_user_cache_dir(Some(&host_dir_str));
    let state_path = cache_dir.join("subscribe/test/subscriptions.json");
    println!("Checking state path: {:?}", state_path);
    assert!(state_path.exists());

    // Reload
    let mut config2 = Config::default();
    config2.host_dir = Some(host_dir_str);
    config2.apply_component_defaults("subscribe");
    config2.load(config_path.to_str().unwrap()).unwrap();
    
    assert_eq!(config2.subscriptions.len(), 1);
    assert_eq!(config2.subscriptions[0].queue.name, q_name);
}

#[test]
fn test_duplicate_subscriptions() {
    let mut config = Config::default();
    config.apply_component_defaults("subscribe");
    
    config.parse_string("broker amqp://feeder@localhost", "test.conf").unwrap();
    config.parse_string("subtopic topic.#", "test.conf").unwrap();
    
    // Finalize should call parse_subscription(None, None) 
    // but subtopic already added one.
    config.finalize().unwrap();
    
    assert_eq!(config.subscriptions.len(), 1);
    assert_eq!(config.subscriptions[0].bindings.len(), 1);
    
    // Calling subtopic again with same topic should NOT add new subscription
    config.parse_string("subtopic topic.#", "test.conf").unwrap();
    assert_eq!(config.subscriptions.len(), 1);
    
    // Different topic should add a binding to the SAME subscription
    config.parse_string("subtopic other.#", "test.conf").unwrap();
    assert_eq!(config.subscriptions.len(), 1);
    assert_eq!(config.subscriptions[0].bindings.len(), 2);
}

#[test]
fn test_parse_subscription_deduplication() {
    let mut config = Config::default();
    config.component = "subscribe".to_string();
    config.configname = Some("test".to_string());
    config.broker = Some(Broker::parse("amqp://feeder@localhost/").unwrap());
    
    // 1. Initial call adds one
    config.parse_subscription(None, None);
    assert_eq!(config.subscriptions.len(), 1);
    
    // 2. Call again with same values should NOT add another one
    config.parse_subscription(None, None);
    assert_eq!(config.subscriptions.len(), 1);
    
    // 3. Call again with DIFFERENT broker (with password) but same user/host
    config.broker = Some(Broker::parse("amqp://feeder:secret@localhost/").unwrap());
    config.parse_subscription(None, None);
    assert_eq!(config.subscriptions.len(), 1);
}

#[test]
fn test_post_base_dir_derivation() {
    let mut config = Config::default();
    config.parse_string("post_baseUrl file:/tmp/foo", "test.conf").unwrap();
    config.finalize().unwrap();
    
    assert_eq!(config.post_base_dir, Some(PathBuf::from("/tmp/foo")));
    
    // Test that file:/ results in /
    let mut config_root = Config::default();
    config_root.parse_string("post_baseUrl file:/", "test.conf").unwrap();
    config_root.finalize().unwrap();
    assert_eq!(config_root.post_base_dir, Some(PathBuf::from("/")));

    // Test that explicit post_baseDir wins
    let mut config2 = Config::default();
    config2.parse_string("post_baseUrl file:/tmp/foo", "test.conf").unwrap();
    config2.parse_string("post_baseDir /var/tmp", "test.conf").unwrap();
    config2.finalize().unwrap();
    
    assert_eq!(config2.post_base_dir, Some(PathBuf::from("/var/tmp")));
}

#[test]
fn test_post_base_dir_default_to_directory() {
    let mut config = Config::default();
    config.component = "subscribe".to_string();
    config.directory = PathBuf::from("/home/user/data");
    config.finalize().unwrap();
    
    assert_eq!(config.post_base_dir, Some(PathBuf::from("/home/user/data")));
}

#[test]
fn test_log_reject_option() {
    use crate::flow::flowcb::log::LogPlugin;

    let mut config = Config::default();
    assert!(!config.log_reject);

    // Test log_reject on (snake_case)
    config.parse_string("log_reject on", "test.conf").unwrap();
    assert!(config.log_reject);
    assert_eq!(config.options.get("logReject"), Some(&"on".to_string()));
    assert_eq!(config.options.get("log_reject"), Some(&"on".to_string()));

    let log_plugin = LogPlugin::new(&config);
    assert!(log_plugin.log_events.contains("reject"));

    // Test logReject True (camelCase)
    let mut config2 = Config::default();
    config2.parse_string("logReject True", "test.conf").unwrap();
    assert!(config2.log_reject);
    assert_eq!(config2.options.get("logReject"), Some(&"True".to_string()));
    assert_eq!(config2.options.get("log_reject"), Some(&"True".to_string()));

    let log_plugin2 = LogPlugin::new(&config2);
    assert!(log_plugin2.log_events.contains("reject"));

    // Test log_reject alone (flag without argument)
    let mut config3 = Config::default();
    config3.parse_string("log_reject", "test.conf").unwrap();
    assert!(config3.log_reject);

    let log_plugin3 = LogPlugin::new(&config3);
    assert!(log_plugin3.log_events.contains("reject"));

    // Test log_reject off
    let mut config4 = Config::default();
    config4.parse_string("log_reject off", "test.conf").unwrap();
    assert!(!config4.log_reject);

    let log_plugin4 = LogPlugin::new(&config4);
    assert!(!log_plugin4.log_events.contains("reject"));
}

#[test]
fn test_accel_cp_command_parsing() {
    let mut config = Config::default();
    config.parse_string("accel_cp_command dd if=%s of=%d", "test.conf").unwrap();
    assert_eq!(config.options.get("accelCpCommand"), Some(&"dd if=%s of=%d".to_string()));
    assert_eq!(config.options.get("accel_cp_command"), Some(&"dd if=%s of=%d".to_string()));
    assert_eq!(config.options.get("download_cp_command"), Some(&"dd if=%s of=%d".to_string()));

    let mut config2 = Config::default();
    config2.parse_string("accel_cp_threshold 100", "test.conf").unwrap();
    assert_eq!(config2.accel_threshold, 100);
}

#[test]
fn test_inflight_file_age_min_parsing() {
    // Numeric value setting file_age_min
    let mut config1 = Config::default();
    config1.parse_string("inflight 10", "test.conf").unwrap();
    assert_eq!(config1.file_age_min, std::time::Duration::from_secs(10));
    assert_eq!(config1.options.get("inflight"), Some(&"10".to_string()));

    // Duration string setting file_age_min
    let mut config2 = Config::default();
    config2.parse_string("inflight 2m", "test.conf").unwrap();
    assert_eq!(config2.file_age_min, std::time::Duration::from_secs(120));

    // Non-numeric prefix/suffix setting does NOT modify file_age_min
    let mut config3 = Config::default();
    config3.parse_string("inflight .tmp", "test.conf").unwrap();
    assert!(config3.file_age_min.is_zero());
    assert_eq!(config3.options.get("inflight"), Some(&".tmp".to_string()));

    // "None" setting does NOT modify file_age_min
    let mut config4 = Config::default();
    config4.parse_string("inflight None", "test.conf").unwrap();
    assert!(config4.file_age_min.is_zero());
}

#[test]
fn test_callback_ordering_in_finalize() {
    let mut config = Config::default();
    config.component = "shovel".to_string();
    config.nodupe_ttl = std::time::Duration::from_secs(300);
    config.parse_string("callback filter.fdelay", "test.conf").unwrap();
    config.parse_string("callback filter.pclean_f90", "test.conf").unwrap();
    config.finalize().unwrap();

    assert_eq!(config.flow_callbacks[0], "nodupe");
    assert_eq!(config.flow_callbacks[1], "log");
    assert_eq!(config.flow_callbacks[2], "retry");
    assert_eq!(config.flow_callbacks[3], "filter.fdelay");
    assert_eq!(config.flow_callbacks[4], "filter.pclean_f90");
}

#[test]
fn test_poll_sleep_to_scheduled_interval() {
    let mut config1 = Config::default();
    config1.component = "poll".to_string();
    config1.sleep = std::time::Duration::from_secs(30);
    config1.finalize().unwrap();

    assert_eq!(config1.scheduled_interval, std::time::Duration::from_secs(30));
    assert_eq!(config1.sleep, std::time::Duration::from_secs(1));

    let mut config2 = Config::default();
    config2.component = "poll".to_string();
    config2.sleep = std::time::Duration::from_millis(100);
    config2.finalize().unwrap();

    assert!(config2.scheduled_interval.is_zero());
    assert_eq!(config2.sleep, std::time::Duration::from_millis(100));
}


