use crate::config::Config;

#[test]
fn declared_env_is_applied_when_the_flow_is_built() {
    const KEY: &str = "SR3RS_TEST_SCOPED_ENV";

    let mut config = Config::default();
    config
        .parse_string(&format!("declare env {}=applied", KEY), "test.conf")
        .unwrap();

    assert!(std::env::var(KEY).is_err());
    let _flow = crate::flow::BaseFlow::new(config).unwrap();
    assert_eq!(std::env::var(KEY).unwrap(), "applied");

    std::env::remove_var(KEY);
}

#[test]
fn declared_env_does_not_leak_between_configs_or_flows() {
    const KEY: &str = "SR3RS_TEST_LEAK";

    let mut a = Config::default();
    a.parse_string(&format!("declare env {}=from_a", KEY), "a.conf").unwrap();

    let mut b = Config::default();
    b.parse_string("exchange xpublic", "b.conf").unwrap();
    assert!(b.declared_env.is_empty());
    assert!(std::env::var(KEY).is_err());

    let _flow_b = crate::flow::BaseFlow::new(b).unwrap();
    assert!(std::env::var(KEY).is_err());

    let _flow_a = crate::flow::BaseFlow::new(a).unwrap();
    assert_eq!(std::env::var(KEY).unwrap(), "from_a");

    std::env::remove_var(KEY);
}

#[test]
fn builtin_block_reassembly_config_builds_a_flow() {
    let mut config = Config::default();
    config.config_search_paths.clear();
    config
        .parse_string("include block_reassembly.inc", "subscribe/amqp_f30.conf")
        .unwrap();

    assert_eq!(config.masks.len(), 2);
    assert_eq!(config.masks[0].pattern, ".*flufl_lock.*");
    assert_eq!(config.masks[1].pattern, ".*§block_manifest§.*");
    assert_eq!(config.flow_callbacks.first().map(String::as_str), Some("block_reassembly"));
    assert!(crate::flow::BaseFlow::new(config).is_ok());
}

#[test]
fn log_reject_option_configures_the_flow_log_plugin() {
    let mut config = Config::default();
    config.parse_string("log_reject on", "test.conf").unwrap();

    let plugin = crate::flow::flowcb::log::LogPlugin::new(&config);
    assert!(plugin.log_events.contains("reject"));

    config.parse_string("log_reject off", "test.conf").unwrap();
    let plugin = crate::flow::flowcb::log::LogPlugin::new(&config);
    assert!(!plugin.log_events.contains("reject"));
}
