//
// This file is part of sr4p a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

use super::*;
use crate::message::Message;
use regex::Regex;
use std::path::PathBuf;

fn try_pattern(config: &Config, message: Option<&Message>, pattern: &str, good_re: &str) -> bool {
    try_pattern_with_groups(config, message, pattern, None, good_re)
}

fn try_pattern_with_groups(
    config: &Config,
    message: Option<&Message>,
    pattern: &str,
    groups: Option<&[Option<String>]>,
    good_re: &str,
) -> bool {
    let mut vars = config.options.clone();
    vars.insert("APPNAME".to_string(), config.appname.clone());
    vars.insert("COMPONENT".to_string(), config.component.clone());
    if let Some(cn) = &config.configname {
        vars.insert("CONFIG".to_string(), cn.clone());
    }
    vars.insert("RAND4".to_string(), config.rand4.clone());
    vars.insert("RAND8".to_string(), config.rand8.clone());
    vars.insert(
        "USER".to_string(),
        std::env::var("USER").unwrap_or_else(|_| "unknown".to_string()),
    );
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

    vars.insert("BD".to_string(), config.directory.to_string_lossy().to_string());
    vars.insert("DR".to_string(), config.directory.to_string_lossy().to_string());

    if let Some(pbd) = &config.post_base_dir {
        vars.insert("PBD".to_string(), pbd.to_string_lossy().to_string());
        vars.insert("PDR".to_string(), pbd.to_string_lossy().to_string());
    }

    let mut expanded = variable_expansion::expand_variables(pattern, &vars);
    if let Some(groups) = groups {
        let sundew_compat = config
            .options
            .get("sundew_compat_regex_first_match_is_zero")
            .map(|value| is_true(value))
            .unwrap_or(false);
        expanded = variable_expansion::expand_regex_groups(&expanded, groups, sundew_compat);
    }
    let re = Regex::new(good_re).unwrap();
    re.find(&expanded).is_some_and(|matched| matched.start() == 0)
}

fn regex_groups(pattern: &str, text: &str) -> Vec<Option<String>> {
    let captures = Regex::new(pattern)
        .unwrap()
        .captures(text)
        .expect("test input should match its capture regex");
    assert_eq!(captures.get(0).unwrap().start(), 0);
    captures
        .iter()
        .map(|capture| capture.map(|value| value.as_str().to_string()))
        .collect()
}

#[test]
fn test_variable_expansion() {
    let mut config = Config::default();
    config.directory = PathBuf::from("/data/whereIcameFrom");
    config.post_base_dir = Some(PathBuf::from("/data/whereIamGoingTo"));

    let mut message = Message::new("https://localhost/smorgasbord", "test.txt");
    message.fields.insert("source".to_string(), "WhereDataComesFrom".to_string());

    assert!(try_pattern(
        &config,
        Some(&message),
        "${PDR}/${%Y%m%d}/",
        r"^/data/whereIamGoingTo/[0-9]{8}/$"
    ));
    assert!(try_pattern(
        &config,
        Some(&message),
        "${PBD}/${%Y%m%d}/",
        r"^/data/whereIamGoingTo/[0-9]{8}/$"
    ));

    let source = message.fields.get("source").unwrap();
    assert!(try_pattern(
        &config,
        Some(&message),
        "${PBD}/${SOURCE}/${%Y%m%d}/boughsOfHolly",
        &format!(r"^/data/whereIamGoingTo/{}/[0-9]{{8}}/boughsOfHolly$", source)
    ));

    // Test BUPL (should work now with my try_pattern enhancement)
    assert!(try_pattern(
        &config,
        Some(&message),
        "${PBD}/${BUPL}/${%Y%m%d}/falala",
        r"^/data/whereIamGoingTo/smorgasbord/[0-9]{8}/falala$"
    ));
    assert!(try_pattern(
        &config,
        Some(&message),
        "${PBD}/${BUPL}/${%Y%m%d}/",
        r"^/data/whereIamGoingTo/smorgasbord/[0-9]{8}/$"
    ));

    assert!(try_pattern(
        &config,
        Some(&message),
        "a_path/${DONT_TOUCH_THIS}something/else",
        r"^a_path/\$\{DONT_TOUCH_THIS\}something/else$"
    ));
    assert!(try_pattern(
        &config,
        Some(&message),
        "a_path/${1DONT_TOUCH_THIS}something/else",
        r"^a_path/\$\{1DONT_TOUCH_THIS\}something/else$"
    ));
    assert!(try_pattern(
        &config,
        Some(&message),
        "/apps/sarra/public_data/20231214/SSC-DATAINTERCHANGE/MSC-BULLETINS/${T1}${T2}/${CCCC}/17",
        r"^/apps/sarra/public_data/20231214/SSC-DATAINTERCHANGE/MSC-BULLETINS/\$\{T1\}\$\{T2\}/\$\{CCCC\}/17$"
    ));
    assert!(try_pattern(
        &config,
        Some(&message),
        "a_path/${1DONT_TOUCH_THIS}some/${%H}/thing/${STILL_DONT_CHANGE_ME}/${%Y}/hello",
        r"^a_path/\$\{1DONT_TOUCH_THIS\}some/[0-2][0-9]/thing/\$\{STILL_DONT_CHANGE_ME\}/[0-9]{4}/hello$"
    ));

    assert!(try_pattern(
        &config,
        Some(&message),
        "${PBD}/${%Y%m%d}/${SOURCE}/AIRNOW/CSV/BCMOE/${%H}/",
        &format!(r"^/data/whereIamGoingTo/[0-9]{{8}}/{}/AIRNOW/CSV/BCMOE/[0-2][0-9]/$", source)
    ));
    assert!(try_pattern(
        &config,
        Some(&message),
        "/pub/DATASETS/NOAA/G02158/unmasked/${%Y}/${%m}_${%b}",
        r"^/pub/DATASETS/NOAA/G02158/unmasked/[0-9]{4}/[0-9]{2}_[A-Z][a-z]{2}$"
    ));
    assert!(try_pattern(
        &config,
        Some(&message),
        "${PBD}/${%Y}/${SOURCE}/AIRNOW/CSV/BCMOE/${%H}/",
        &format!(r"^/data/whereIamGoingTo/[0-9]{{4}}/{}/AIRNOW/CSV/BCMOE/[0-2][0-9]/$", source)
    ));

    // `${0}` is the full regex match by default, but maps to the first group
    // when the legacy Sundew compatibility setting is enabled.
    config.post_base_dir = Some(PathBuf::from("/apps/sarra/public_data"));
    let input_path = "sftp://sarra@server//var/opt/CampbellSci/LoggerNet/data/WQL/WQL_final_storage_1.dat";
    let captures = regex_groups(r".*.data.(.*)/.*", input_path);
    config
        .options
        .insert("sundew_compat_regex_first_match_is_zero".to_string(), "on".to_string());
    assert!(try_pattern_with_groups(
        &config,
        Some(&message),
        "${PBD}/${YYYYMMDD}/${SOURCE}/loggernet/${0}/",
        Some(&captures),
        r"^/apps/sarra/public_data/[0-9]{8}/WhereDataComesFrom/loggernet/WQL/$"
    ));

    // Python leaves an out-of-range group reference unchanged.
    config
        .options
        .insert("sundew_compat_regex_first_match_is_zero".to_string(), "off".to_string());
    let captures = regex_groups(r".*.data.(.*)/.*_([0-9])\.", input_path);
    assert!(try_pattern_with_groups(
        &config,
        Some(&message),
        "${PBD}/${YYYYMMDD}/${SOURCE}/loggernet/${1}${4}",
        Some(&captures),
        r"^/apps/sarra/public_data/[0-9]{8}/WhereDataComesFrom/loggernet/WQL\$\{4\}$"
    ));

    let input_path = "https://hpfx.collab.science.gc.ca/20231127/WXO-DD/meteocode/que/cmml/TRANSMIT.FPCN71.11.27.1000Z.xml";
    let accept_regex = r".*/WXO-DD/meteocode/(atl|ont|pnr|pyr|que)/.*/TRANSMIT\.FP([A-Z][A-Z]).*([0-2][0-9][0-6][0-9]Z).*";
    let captures = regex_groups(accept_regex, input_path);

    config
        .options
        .insert("sundew_compat_regex_first_match_is_zero".to_string(), "on".to_string());
    assert!(try_pattern_with_groups(
        &config,
        Some(&message),
        "/tmp/meteocode/${2}/${0}/${1}",
        Some(&captures),
        r"^/tmp/meteocode/1000Z/que/CN$"
    ));

    config
        .options
        .insert("sundew_compat_regex_first_match_is_zero".to_string(), "off".to_string());
    assert!(try_pattern_with_groups(
        &config,
        Some(&message),
        "/tmp/meteocode/${3}/${1}/${2}",
        Some(&captures),
        r"^/tmp/meteocode/1000Z/que/CN$"
    ));

    config
        .options
        .insert("sundew_compat_regex_first_match_is_zero".to_string(), "on".to_string());
    assert!(try_pattern(
        &config,
        None,
        "${PBD}/${%Y%m%d}",
        r"^/apps/sarra/public_data/[0-9]{8}$"
    ));
}

#[test]
fn test_base_dir_option_parsing() {
    let mut config = Config::default();
    config.parse_string("baseDir /tmp/sr4p-sender-input", "sender.conf").unwrap();
    assert_eq!(config.base_dir, Some(PathBuf::from("/tmp/sr4p-sender-input")));

    config
        .parse_string("base_dir /tmp/sr4p-sender-input-alias", "sender.conf")
        .unwrap();
    assert_eq!(config.base_dir, Some(PathBuf::from("/tmp/sr4p-sender-input-alias")));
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
fn test_declared_env_last_wins_across_config_layers() {
    use tempfile::tempdir;

    // Precedence when the same variable is declared at several levels, matching Python's
    // documented order ( sr3.1.rst ):
    //   default.conf -> admin.conf -> <component>/default.inc -> <component>/<config>.conf
    // Each layer overrides the one before it, so the config file's own declaration wins.
    //
    // The component layer is read here explicitly to test precedence in isolation.
    // Whether sr4p *discovers* <component>/default.inc is a separate question, covered by
    // test_component_default_inc_is_discovered.
    let dir = tempdir().unwrap();
    let sub = dir.path().join("subscribe");
    std::fs::create_dir_all(&sub).unwrap();

    let layers = [
        (dir.path().join("admin.conf"), "0"),
        (dir.path().join("default.conf"), "1"),
        (sub.join("default.inc"), "2"),
        (sub.join("hoho.conf"), "3"),
    ];

    let mut config = Config::default();
    for (path, value) in &layers {
        std::fs::write(path, format!("declare env A={}\n", value)).unwrap();
        config.read_file(path.to_str().unwrap()).unwrap();

        // Assert after every layer, not just at the end: if a middle layer stopped
        // taking effect the final value would still be "3" and hide the regression.
        assert_eq!(
            config.declared_env.get("A").map(String::as_str),
            Some(*value),
            "wrong value after reading {}",
            path.display()
        );
    }

    // Nothing else should have been declared along the way.
    assert_eq!(config.declared_env.len(), 1);
}

#[test]
fn test_global_default_inc_is_read_on_its_own() {
    use tempfile::tempdir;

    // The root level accepts default.inc as well as the historical default.conf, so the
    // global default file can be spelled either way. Here only the preferred spelling is
    // present, with no default.conf at all.
    let dir = tempdir().unwrap();
    std::fs::write(dir.path().join("admin.conf"), "declare env A=0\n").unwrap();
    std::fs::write(dir.path().join("default.inc"), "declare env A=2\n").unwrap();

    let mut config = Config::default();
    config.load_global_defaults_in(dir.path());

    assert_eq!(
        config.declared_env.get("A").map(String::as_str),
        Some("2"),
        "root-level default.inc was not read"
    );
}

#[test]
fn test_global_default_inc_wins_over_default_conf() {
    use tempfile::tempdir;

    // Both spellings present. default.inc is read in the same slot as default.conf ( both
    // after admin.conf, both before the component layer ) but last of the two, so a user
    // who adds the preferred spelling sees it take effect rather than being silently
    // shadowed by the legacy file.
    let dir = tempdir().unwrap();
    std::fs::write(dir.path().join("admin.conf"), "declare env A=0\n").unwrap();
    std::fs::write(dir.path().join("default.conf"), "declare env A=1\n").unwrap();
    std::fs::write(dir.path().join("default.inc"), "declare env A=2\n").unwrap();

    let mut config = Config::default();
    config.load_global_defaults_in(dir.path());

    assert_eq!(
        config.declared_env.get("A").map(String::as_str),
        Some("2"),
        "default.inc did not take precedence over default.conf"
    );
}

/// Seed `dir` with the two global layers ( `admin.conf` -> A=0, `default.conf` -> A=1 )
/// and build a `Config` through them and through `component`'s own default layer, all
/// read from `dir` rather than from the user's real configuration directory.
///
/// Asserts after each global layer so a broken layer is pin-pointed instead of surfacing
/// as a wrong final value. The component layer's effect is left for the caller to assert,
/// since that is what these tests are actually about.
fn config_through_component_layer(dir: &std::path::Path, component: &str) -> Config {
    std::fs::write(dir.join("admin.conf"), "declare env A=0\n").unwrap();
    std::fs::write(dir.join("default.conf"), "declare env A=1\n").unwrap();

    let mut config = Config::default();

    config.read_file(dir.join("admin.conf").to_str().unwrap()).unwrap();
    assert_eq!(
        config.declared_env.get("A").map(String::as_str),
        Some("0"),
        "admin.conf layer"
    );

    config.read_file(dir.join("default.conf").to_str().unwrap()).unwrap();
    assert_eq!(
        config.declared_env.get("A").map(String::as_str),
        Some("1"),
        "default.conf layer"
    );

    // The component layer, pointed at the tempdir so it cannot read -- or, worse, *create*
    // -- <component>/default.inc under the real ~/.config/sr4p.
    config.component = component.to_string();
    config.host_dir = Some(dir.to_string_lossy().to_string());
    config.load_component_defaults_in(dir, component);

    config
}

#[test]
fn test_component_default_inc_is_discovered() {
    use tempfile::tempdir;

    // Python reads <component>/default.inc as the layer between the global defaults and
    // the configuration file itself ( issue #1196, documented in sr3.1.rst and
    // UPGRADING.rst ). sr4p has historically read <component>/default.conf instead, so a
    // Python-style default.inc was silently ignored -- and Python ignores sr4p's file in
    // turn. Verified against CPython's own one_config(): with a component default.conf the
    // resulting env_declared had 3 entries, with default.inc it had 4.
    let dir = tempdir().unwrap();
    let sub = dir.path().join("subscribe");
    std::fs::create_dir_all(&sub).unwrap();

    std::fs::write(sub.join("default.inc"), "declare env A=2\n").unwrap();
    std::fs::write(sub.join("hoho.conf"), "declare env A=3\n").unwrap();

    let mut config = config_through_component_layer(dir.path(), "subscribe");
    assert_eq!(
        config.declared_env.get("A").map(String::as_str),
        Some("2"),
        "<component>/default.inc was not read"
    );

    // The configuration file still overrides the component layer.
    config.load(sub.join("hoho.conf").to_str().unwrap()).unwrap();
    assert_eq!(config.declared_env.get("A").map(String::as_str), Some("3"));
}

#[test]
fn test_component_default_reaches_every_config_in_the_component() {
    use tempfile::tempdir;

    // A second configuration in the same component that declares nothing of its own must
    // still inherit the component layer. A=2 comes from subscribe/default.inc alone.
    //
    // This is the clean end-to-end proof that discovery works: hoho.conf redeclares A=3,
    // so it would show the same value even if the component layer were never read.
    let dir = tempdir().unwrap();
    let sub = dir.path().join("subscribe");
    std::fs::create_dir_all(&sub).unwrap();

    std::fs::write(sub.join("default.inc"), "declare env A=2\n").unwrap();
    std::fs::write(sub.join("other1.conf"), "# declares nothing about A\n").unwrap();

    let mut config = config_through_component_layer(dir.path(), "subscribe");
    config.load(sub.join("other1.conf").to_str().unwrap()).unwrap();

    assert_eq!(
        config.declared_env.get("A").map(String::as_str),
        Some("2"),
        "config declaring nothing of its own did not inherit the component layer"
    );
}

#[test]
fn test_component_default_does_not_leak_across_components() {
    use tempfile::tempdir;

    // shovel has no component layer declaring A, so a configuration there falls back to
    // the global default.conf ( A=1 ) rather than picking up another component's
    // declaration. Guards against component defaults ever being shared or cached across
    // components instead of being read per-component.
    let dir = tempdir().unwrap();
    let shov = dir.path().join("shovel");
    std::fs::create_dir_all(&shov).unwrap();

    // subscribe does declare A, in the same directory tree, and must not bleed into shovel.
    std::fs::create_dir_all(dir.path().join("subscribe")).unwrap();
    std::fs::write(dir.path().join("subscribe").join("default.inc"), "declare env A=2\n").unwrap();

    std::fs::write(shov.join("spade.conf"), "# declares nothing about A\n").unwrap();

    let mut config = config_through_component_layer(dir.path(), "shovel");
    config.load(shov.join("spade.conf").to_str().unwrap()).unwrap();

    assert_eq!(
        config.declared_env.get("A").map(String::as_str),
        Some("1"),
        "shovel did not fall back to the global default; another component's layer leaked in"
    );
}

#[test]
fn test_poll_component_default_sets_file_age_max() {
    use tempfile::tempdir;

    // Python's poll module carries fileAgeMax = 30 days ( sarracenia/flow/poll.py ), while
    // its base config leaves fileAgeMax at 0 = disabled ( config/__init__.py:887 ). sr4p's
    // base already agrees at 0, but its component overlay did not carry the cutoff, so poll
    // would consider arbitrarily old files that Python skips -- and would announce them.
    //
    // Both implementations treat 0 as "no limit" ( gather_file.rs:288 vs gather/file.py:478 ),
    // so only the component layer can differ here.
    let dir = tempdir().unwrap();

    let mut config = Config::default();
    config.component = "poll".to_string();
    assert!(
        config.file_age_max.is_zero(),
        "the base default must stay disabled, matching Python's fileAgeMax = 0"
    );

    config.load_component_defaults_in(dir.path(), "poll");

    assert_eq!(
        config.file_age_max,
        std::time::Duration::from_secs(30 * 24 * 60 * 60),
        "poll's <component>/default.inc must carry Python's 30-day fileAgeMax"
    );
}

#[test]
fn test_post_component_default_does_not_carry_post_on_start() {
    use tempfile::tempdir;

    // post_on_start only has an effect when sleep > 0 ( gather_file.rs:626 ), i.e. when a
    // component runs as a long-lived watcher -- which is what watch is for. A one-shot post
    // walks the tree unconditionally, so carrying the flag in post's component default would
    // only suggest it does something. The base default ( false ) still applies, so dropping
    // the line changes no behaviour; it removes a misleading one.
    let dir = tempdir().unwrap();

    let mut config = Config::default();
    config.component = "post".to_string();
    assert!(!config.post_on_start, "base default");

    config.load_component_defaults_in(dir.path(), "post");

    assert!(!config.post_on_start, "post_on_start must stay false from the base");

    let written = std::fs::read_to_string(dir.path().join("post").join("default.inc")).unwrap();
    assert!(
        !written.contains("post_on_start"),
        "post's <component>/default.inc must not carry post_on_start: {}",
        written
    );
}

#[test]
fn test_cpost_component_default_posts_on_start() {
    use tempfile::tempdir;

    // cpost is not Python's post flow. Python launches a cpost config as the C binary
    // ( sarracenia/sr.py:3249, `'sr4p_cpost' in ... cmdline` ), and sr4p_cpost has no
    // post_on_start option at all: on its first pass it walks every configured path and
    // posts it -- `if (sr_cfg.force_polling || !pass)` in metpx-sr3c/sr4p_cpost.c -- then
    // relies on sr_cache_check to suppress what it already announced. "Post what is
    // already there when I start" is therefore the cpost contract, i.e. post_on_start true.
    //
    // sr4p shares post's overlay between "post" | "cpost", so cpost inherited Python's
    // False ( sarracenia/flow/post.py:18 ) and threw that first scan away
    // ( gather_file.rs:626, "ignoring N existing files in daemon mode"). Anything written
    // to the watched tree while the component was stopped was then announced by nobody.
    // restart_server's test 6 lost exactly that: cdnld kept writing cfr for 4s after
    // cpost/veille_f34 had already exited, and cfile ended up 4 files short of cfr.
    let dir = tempdir().unwrap();

    // Python's post keeps the flag off, and post's overlay must not carry it.
    let mut post = Config::default();
    post.component = "post".to_string();
    assert!(!post.post_on_start, "base default");
    post.load_component_defaults_in(dir.path(), "post");
    assert!(!post.post_on_start, "post keeps the base default");

    // cpost posts what is already there on its first pass.
    let mut cpost = Config::default();
    cpost.component = "cpost".to_string();
    assert!(!cpost.post_on_start, "base default");
    cpost.load_component_defaults_in(dir.path(), "cpost");
    assert!(cpost.post_on_start, "cpost must post on start, like sr4p_cpost's first walk");

    let written = std::fs::read_to_string(dir.path().join("cpost").join("default.inc")).unwrap();
    assert!(
        written.contains("post_on_start"),
        "cpost's <component>/default.inc must carry post_on_start: {}",
        written
    );
}

#[test]
fn test_watch_component_default_inherits_the_base_sleep() {
    use tempfile::tempdir;

    // Python's watch sets no sleep of its own and inherits the base 0.1s. sr4p's watch
    // used to carry sleep 5, which is a poll's cadence, not a watcher's: watch is
    // event-driven ( gather_file.rs:537 arms an inotify watcher whenever sleep is
    // non-zero ), so a5s idle backoff only delays the loop without delaying detection.
    // Inheriting the base is both closer to Python and the faster of the two.
    let dir = tempdir().unwrap();

    let mut config = Config::default();
    config.component = "watch".to_string();
    assert_eq!(
        config.sleep,
        std::time::Duration::from_millis(100),
        "base default, Python's sleep 0.1"
    );

    config.load_component_defaults_in(dir.path(), "watch");

    assert_eq!(
        config.sleep,
        std::time::Duration::from_millis(100),
        "watch must inherit the base 0.1s sleep, matching Python"
    );
}

#[test]
fn test_time_copy_defaults_to_true_like_python() {
    // Python's base default_options has timeCopy = True ( sarracenia/flow/__init__.py ),
    // and the post, poll and watch modules all re-assert it. sr4p defaulted it to false,
    // so a message that already carried an mtime had it overwritten with local metadata
    // instead of being preserved ( flow.rs:83-99 ). A plain local post is unaffected --
    // both branches fall back to std::fs::metadata there -- but relaying is not.
    let config = Config::default();
    assert!(config.time_copy, "timeCopy must default to true, matching Python");
}

#[test]
fn test_declared_env_is_not_cleared_by_load() {
    use tempfile::tempdir;

    // load() resets subscriptions and publishers before reading the config file.
    // declared_env must not be reset along with them, or the config would silently
    // lose every layer it inherits from admin/default/component defaults.
    //
    // The config file deliberately declares a *different* variable. If it redeclared A,
    // a premature clear would be invisible: reading the file would put A straight back.
    let dir = tempdir().unwrap();
    let sub = dir.path().join("subscribe");
    std::fs::create_dir_all(&sub).unwrap();

    std::fs::write(dir.path().join("default.conf"), "declare env A=1\n").unwrap();
    std::fs::write(sub.join("default.conf"), "declare env A=2\n").unwrap();
    let config_path = sub.join("hoho.conf");
    std::fs::write(&config_path, "declare env B=9\n").unwrap();

    let mut config = Config::default();
    config.read_file(dir.path().join("default.conf").to_str().unwrap()).unwrap();
    config.read_file(sub.join("default.conf").to_str().unwrap()).unwrap();
    assert_eq!(config.declared_env.get("A").map(String::as_str), Some("2"));

    // Skip apply_component_defaults: with an empty component, load() would call it and
    // that reads the real user config dir, making this test depend on whatever happens
    // to be in ~/.config/sr4p. Setting the component directly also keeps load() from
    // re-detecting it from the path.
    config.component = "subscribe".to_string();

    config.load(config_path.to_str().unwrap()).unwrap();

    // A came from a layer load() never reads -- it must survive the reload.
    assert_eq!(config.declared_env.get("A").map(String::as_str), Some("2"));
    // B came from the file load() just read.
    assert_eq!(config.declared_env.get("B").map(String::as_str), Some("9"));
    assert_eq!(config.configname.as_deref(), Some("hoho"));
}

#[test]
fn test_read_line_flags() {
    let mut config = Config::default();

    let flags = [
        ("off", false),
        ("on", true),
        ("False", false),
        ("True", true),
        ("no", false),
        ("yes", true),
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
fn test_block_size_parsing() {
    let mut config = Config::default();
    assert_eq!(config.block_size, 1, "default sends each file as one message");

    config.parse_string("blocksize 200", "test.conf").unwrap();
    assert_eq!(config.block_size, 200);

    config.parse_string("blockSize 1k", "test.conf").unwrap();
    assert_eq!(config.block_size, 1000);

    config.parse_string("blockSize 1kb", "test.conf").unwrap();
    assert_eq!(config.block_size, 1024);

    config.parse_string("blockSize 0", "test.conf").unwrap();
    assert_eq!(config.block_size, 0, "zero selects the gatherer's default block size");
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
fn test_queue_name_expands_python_aliases() {
    let mut config = Config::default();
    config.component = "shovel".to_string();
    config.configname = Some("t_dd1_f00".to_string());
    config.rand4 = "1a2b".to_string();
    config.rand8 = "1234abcd".to_string();
    config.queue_name = "q_${BROKER_USER}.${PROGRAM}.${CONFIG}.${HOSTNAME}.${RANDID}".to_string();
    config
        .parse_string("broker amqp://tfeed@localhost", "shovel/t_dd1_f00")
        .unwrap();

    assert_eq!(config.resolve_queue_name(), "q_tfeed.shovel.t_dd1_f00.localhost.1a2b");
}

#[test]
fn test_statehost_setting_is_known_before_loading_state() {
    assert_eq!(Config::statehost_override("# statehost off\nstatehost on\n"), Some(true));
    assert_eq!(Config::statehost_override("statehost on\nstatehost off\n"), Some(false));
    assert_eq!(Config::statehost_override("statehost\n"), Some(true));
    assert_eq!(Config::statehost_override("# statehost on\n"), None);
}

#[test]
fn test_state_persists_randid_and_reads_legacy_rand4() {
    let state = super::state::State {
        rand4: "1a2b".to_string(),
        rand8: "1234abcd".to_string(),
        host_dir: None,
        subscriptions: Vec::new(),
    };
    let value = serde_json::to_value(&state).unwrap();
    assert_eq!(value["randid"], "1a2b");
    assert!(value.get("rand4").is_none());

    let legacy = serde_json::json!({
        "rand4": "1a2b",
        "rand8": "1234abcd",
        "host_dir": null,
        "subscriptions": []
    });
    let restored: super::state::State = serde_json::from_value(legacy).unwrap();
    assert_eq!(restored.rand4, "1a2b");
}

#[test]
fn restricted_poster_config_does_not_fall_back_to_the_working_directory() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = Config::new_restricted(dir.path().to_path_buf());

    assert!(PathBuf::from("Cargo.toml").is_file());
    assert!(config.resolve_config_path("Cargo.toml").is_err());
    assert!(config.include_file("Cargo.toml").is_err());
}

#[test]
fn test_default_queue_share_includes_persisted_rand8() {
    let mut config = Config::default();
    config.component = "subscribe".to_string();
    config.configname = Some("example".to_string());
    config.rand8 = "1234abcd".to_string();

    let user = std::env::var("USER").unwrap_or_else(|_| "unknown".to_string());
    assert_eq!(
        config.resolve_queue_name(),
        format!("q_anonymous.subscribe.example.{user}_localhost_1234abcd")
    );
}

#[test]
fn test_broker_finalize() {
    let mut config = Config::default();
    config.component = "subscribe".to_string();
    config.configname = Some("ex1".to_string());

    let credential = Credential::parse("amqp://bunnypeer:passthepoi@localhost").unwrap();
    let key = config.credentials.make_key(&credential.url);
    config.credentials.credentials.insert(key, credential);

    config
        .parse_string("broker amqp://bunnypeer@localhost", "subscribe/ex1")
        .unwrap();
    config
        .parse_string("post_broker amqp://bunnypeer@localhost", "subscribe/ex1")
        .unwrap();

    assert_eq!(config.broker.as_ref().unwrap().url.username(), "bunnypeer");
    assert_eq!(config.broker.as_ref().unwrap().url.password(), None);
    assert_eq!(config.exchange, "xpublic");
    assert_eq!(config.post_exchange, None);
    assert!(config.retry_ttl.is_zero());

    config.parse_string("directory ~/ex1", "subscribe/ex1").unwrap();
    config.parse_string("no 1", "subscribe/ex1").unwrap();

    assert!(config.subscriptions.is_empty());
    assert_eq!(config.directory, PathBuf::from("~/ex1"));
    assert_eq!(config.queue_name, "q_${BROKER_USER}.${COMPONENT}.${CONFIG}.${QUEUESHARE}");

    config.finalize().unwrap();

    let home = std::env::var_os("HOME").map(PathBuf::from).unwrap_or_default();
    assert_eq!(config.directory, home.join("ex1"));
    assert_eq!(config.post_exchange.as_deref(), Some("xs_bunnypeer"));
    assert_eq!(config.retry_ttl, std::time::Duration::from_secs(7 * 60 * 60));
    assert_eq!(config.queue_name, "q_${BROKER_USER}.${COMPONENT}.${CONFIG}.${QUEUESHARE}");
    assert_eq!(config.subscriptions.len(), 1);
    assert_eq!(config.subscriptions[0].bindings.len(), 1);
    assert!(config.subscriptions[0].queue.name.starts_with("q_bunnypeer.subscribe.ex1."));
    assert_eq!(config.subscriptions[0].bindings[0].exchange.as_deref(), Some("xs_bunnypeer"));
    assert_eq!(
        config.subscriptions[0].broker.as_ref().unwrap().url.password(),
        Some("passthepoi")
    );
    assert_eq!(config.nodupe_ttl, std::time::Duration::ZERO);
    assert_eq!(config.publishers.len(), 1);
    assert!(config.flow_callbacks.iter().any(|callback| callback == "retry"));

    // Rust computes these paths through helpers instead of storing them as Config fields.
    let metrics = paths::get_metrics_filename(Some("test-host"), "subscribe", Some("ex1"), 1);
    assert_eq!(
        metrics.file_name().and_then(|name| name.to_str()),
        Some("subscribe_ex1_01.json")
    );
    let pid = paths::get_pid_filename(Some("test-host"), "subscribe", Some("ex1"), 1);
    assert_eq!(pid.file_name().and_then(|name| name.to_str()), Some("subscribe_ex1_01.pid"));
    // Retry queues are scoped to a flow run in Rust rather than exposed through a
    // per-config `retry_path`; there is likewise no separate `novipFilename` field.
}

#[test]
fn test_unresolved_broker_replacement_uses_later_exchange_suffix() {
    let mut config = Config::default();
    config.apply_component_defaults("subscribe");

    // q_f71's broker order: Python replaces the unresolved first broker. The suffix is
    // applied when finalize binds the surviving broker to its default subscription.
    config.parse_string("broker mqtt://user1@localhost", "test.conf").unwrap();
    config.parse_string("broker amqp://user2@localhost", "test.conf").unwrap();
    config.parse_string("exchangeSuffix poll", "test.conf").unwrap();

    config.finalize().unwrap();

    assert_eq!(config.subscriptions.len(), 1);
    let subscription = &config.subscriptions[0];
    assert_eq!(subscription.broker.as_ref().unwrap().url.scheme(), "amqp");
    assert_eq!(subscription.broker.as_ref().unwrap().url.username(), "user2");
    assert_eq!(subscription.bindings.len(), 1);
    assert_eq!(subscription.bindings[0].exchange.as_deref(), Some("xs_user2_poll"));
    assert_eq!(subscription.bindings[0].topic, "v03.post.#");
}

#[test]
fn test_exchange_suffix_only_applies_to_subscriptions_parsed_after_it() {
    let mut config = Config::default();
    config.apply_component_defaults("subscribe");
    config.parse_string("broker amqp://user@localhost", "test.conf").unwrap();
    config.parse_string("exchangeSuffix poll", "test.conf").unwrap();
    config.parse_string("subtopic first.#", "test.conf").unwrap();
    config.parse_string("exchangeSuffix archive", "test.conf").unwrap();
    config.parse_string("subtopic second.#", "test.conf").unwrap();
    config.finalize().unwrap();

    assert_eq!(config.subscriptions.len(), 1);
    let bindings = &config.subscriptions[0].bindings;
    assert_eq!(bindings.len(), 2);
    assert_eq!(bindings[0].exchange.as_deref(), Some("xs_user_poll"));
    assert_eq!(bindings[0].topic, "v03.post.first.#");
    assert_eq!(bindings[1].exchange.as_deref(), Some("xs_user_archive"));
    assert_eq!(bindings[1].topic, "v03.post.second.#");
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
    config
        .parse_string("post_baseUrl http://localhost:8090/", "test.conf")
        .unwrap();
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
fn test_multi() {
    let mut config = Config::default();
    config.component = "subscribe".to_string();
    config.configname = Some("multi1".to_string());

    for line in [
        "amqp://sr4ptestsource:passthepoi@localhost",
        "amqp://sr4ptestfeed:passthepoi@localhost",
    ] {
        let credential = Credential::parse(line).unwrap();
        let key = config.credentials.make_key(&credential.url);
        config.credentials.credentials.insert(key, credential);
    }

    for line in [
        "broker amqps://dd.weather.gc.ca/",
        "queueName q_${BROKER_USER}.${COMPONENT}.${CONFIG}",
        "queueType quorum",
        "topicPrefix v02.post",
        "subtopic *.WXO-DD.bulletins.alphanumeric.#",
        "broker amqps://hpfx.collab.science.gc.ca/",
        "subtopic *.WXO-DD.bulletins.alphanumeric.#",
        "directory /tmp/dual_amis/",
        "post_broker amqp://sr4ptestsource@localhost",
        "post_baseUrl http://localhost/",
        "post_baseDir /tmp/dual_amis/",
        "post_topicPrefix v02.post",
        "post_format v02",
        "post_broker amqp://sr4ptestsource@localhost",
        "post_baseUrl http://localhost/",
        "post_baseDir /tmp/dual_amis/",
        "topicPrefix v03",
        "post_format v03",
        "post_broker amqp://sr4ptestfeed@fractal",
        "post_baseUrl file:",
        "post_baseDir /",
        "post_format v02",
        "post_exchangeSuffix hoho",
        "post_exchangeSplit 6",
    ] {
        config.parse_string(line, "subscribe/multi1").unwrap();
    }
    config.finalize().unwrap();

    assert_eq!(config.subscriptions.len(), 2);
    assert_eq!(config.publishers.len(), 3);

    assert_eq!(config.publishers[0].exchange, vec!["xs_sr4ptestsource"]);
    assert_eq!(config.publishers[1].exchange, vec!["xs_sr4ptestsource"]);
    assert_eq!(
        config.publishers[2].exchange,
        vec![
            "xs_sr4ptestsource_hoho00",
            "xs_sr4ptestsource_hoho01",
            "xs_sr4ptestsource_hoho02",
            "xs_sr4ptestsource_hoho03",
            "xs_sr4ptestsource_hoho04",
            "xs_sr4ptestsource_hoho05",
        ]
    );

    let first = &config.publishers[0];
    let first_broker = first.broker.as_ref().unwrap();
    assert_eq!(first_broker.url.scheme(), "amqp");
    assert_eq!(first_broker.url.username(), "sr4ptestsource");
    assert_eq!(first_broker.url.host_str(), Some("localhost"));
    assert_eq!(first_broker.url.password(), Some("passthepoi"));
    assert_eq!(first.base_dir, Some(PathBuf::from("/tmp/dual_amis/")));
    assert_eq!(first.base_url.as_deref(), Some("http://localhost/"));
    assert_eq!(first.format, "v02");
    assert!(first.exchange_declare);
    assert!(first.durable);
    assert!(first.persistent);
    assert!(!first.auto_delete);
    assert_eq!(first.message_age_max, 0);
    assert!(!first.message_debug_dump);
    assert_eq!(first.timeout, 300);
    assert_eq!(first.topic_prefix, vec!["v02", "post"]);

    let expected_binding = Binding {
        exchange: Some("xpublic".to_string()),
        topic: "v02.post.*.WXO-DD.bulletins.alphanumeric.#".to_string(),
    };
    assert_eq!(config.subscriptions[0].bindings, vec![expected_binding]);
    assert_eq!(config.subscriptions[0].queue.name, "q_anonymous.subscribe.multi1");
    assert_eq!(
        config.subscriptions[0].queue.template,
        "q_${BROKER_USER}.${COMPONENT}.${CONFIG}"
    );
    assert!(!config.subscriptions[0].queue.auto_delete);
    assert!(config.subscriptions[0].queue.durable);
    assert!(config.subscriptions[0].queue.bind);
    assert!(config.subscriptions[0].queue.declare);
    assert_eq!(config.subscriptions[0].queue.mismatch, Vec::<String>::new());
    assert_eq!(config.subscriptions[0].queue.tls_rigour, "normal");
    assert_eq!(config.subscriptions[0].queue.cleanup_needed, None);
    assert_eq!(config.subscriptions[0].queue.prefetch, 25);
    assert_eq!(config.subscriptions[0].queue.expire, Some(7.0 * 60.0 * 60.0));
    assert_eq!(config.subscriptions[0].queue.queue_type.as_deref(), Some("quorum"));
}

#[test]
fn test_filename_option() {
    let mut config = Config::default();
    config.component = "subscribe".to_string();
    config.configname = Some("multi1".to_string());

    let lines = [
        "directory /testdir/",
        "accept .*this_is_default_filename_option.*",
        "filename NONE",
        "accept .*this_is_filename_NONE.*",
        "filename WHATFN",
        "accept .*this_is_filename_WHATFN.*",
        "filename HEADFN",
        "accept .*this_is_filename_HEADFN.*",
        "filename SENDER",
        "accept .*this_is_filename_SENDER.*",
        "filename NONESENDER",
        "accept .*this_is_filename_NONESENDER.*",
        "filename TIME",
        "accept .*this_is_filename_TIME.*",
        "filename DESTFN=my_string",
        "accept .*this_is_filename_DESTFN_my_string.*",
        "filename SATNET=1",
        "accept .*this_is_filename_SATNET1.*",
        "filename DESTFNSCRIPT=hi",
        "accept .*this_is_filename_DESTFNSCRIPT.*",
        "filename None",
        "accept .*this_is_filename_None.*",
    ];
    for line in lines {
        config.parse_string(line, "subscribe/multi1").unwrap();
    }

    let masks = serde_json::to_value(&config.masks).unwrap();
    let masks = masks.as_array().unwrap();
    let expected_modes = [
        None,
        Some("NONE"),
        Some("WHATFN"),
        Some("HEADFN"),
        Some("SENDER"),
        Some("NONESENDER"),
        Some("TIME"),
        Some("DESTFN=my_string"),
        Some("SATNET=1"),
        Some("DESTFNSCRIPT=hi"),
        None,
    ];

    assert_eq!(masks.len(), expected_modes.len());
    for (index, (mask, expected)) in masks.iter().zip(expected_modes).enumerate() {
        let fields = mask.as_object().unwrap();
        assert!(
            fields.contains_key("filename"),
            "mask {index} does not retain its filename mode"
        );
        let expected = expected
            .map(|mode| serde_json::Value::String(mode.to_string()))
            .unwrap_or(serde_json::Value::Null);
        assert_eq!(fields.get("filename"), Some(&expected), "mask {index}");
    }
}

#[test]
fn test_exchange_suffix_resolution() {
    let mut config = Config::default();
    config.parse_string("broker amqp://tsource@localhost/", "test.conf").unwrap();
    config.parse_string("exchangeSuffix output", "test.conf").unwrap();
    config
        .parse_string("post_broker amqp://tsource@localhost/", "test.conf")
        .unwrap();
    config.parse_string("post_exchangeSuffix post_output", "test.conf").unwrap();
    config.finalize().unwrap();

    assert_eq!(config.resolve_exchange(), "xs_tsource_output");
    assert_eq!(config.resolve_post_exchanges(), vec!["xs_tsource_post_output".to_string()]);
}

#[test]
fn test_poll_component_exchange_resolution() {
    let mut config = Config::default();
    config.parse_string("component poll", "test.conf").unwrap();
    config
        .parse_string("post_broker amqp://feeder@localhost/", "test.conf")
        .unwrap();
    config.parse_string("post_exchange my_poll_exchange", "test.conf").unwrap();
    config.parse_string("vip 1", "test.conf").unwrap();
    config.finalize().unwrap();

    assert_eq!(config.resolve_exchange(), "my_poll_exchange");
    assert_eq!(config.resolve_post_exchanges(), vec!["my_poll_exchange".to_string()]);
    assert_eq!(config.publishers[0].exchange, vec!["my_poll_exchange".to_string()]);
    assert_eq!(
        config.subscriptions[0].bindings[0].exchange,
        Some("my_poll_exchange".to_string())
    );
}

#[test]
fn test_poll_component_exchange_suffix_and_split() {
    let mut config = Config::default();
    config.parse_string("component poll", "test.conf").unwrap();
    config
        .parse_string("post_broker amqp://feeder@localhost/", "test.conf")
        .unwrap();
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
    config
        .parse_string("post_broker amqp://feeder@localhost/", "test.conf")
        .unwrap();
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
    std::fs::write(
        &config_path,
        "
        broker amqp://feeder@localhost/
        subtopic topic.#
    ",
    )
    .unwrap();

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

    // An SFTP URL rooted at `/` also explicitly selects the remote root.
    let mut config_sftp_root = Config::default();
    config_sftp_root
        .parse_string("post_baseUrl sftp://peter@localhost/", "test.conf")
        .unwrap();
    config_sftp_root.finalize().unwrap();
    assert_eq!(config_sftp_root.post_base_dir, Some(PathBuf::from("/")));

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
    let mut config = Config::default();
    assert!(!config.log_reject);

    // Test log_reject on (snake_case)
    config.parse_string("log_reject on", "test.conf").unwrap();
    assert!(config.log_reject);
    assert_eq!(config.options.get("logReject"), Some(&"on".to_string()));
    assert_eq!(config.options.get("log_reject"), Some(&"on".to_string()));

    // Test logReject True (camelCase)
    let mut config2 = Config::default();
    config2.parse_string("logReject True", "test.conf").unwrap();
    assert!(config2.log_reject);
    assert_eq!(config2.options.get("logReject"), Some(&"True".to_string()));
    assert_eq!(config2.options.get("log_reject"), Some(&"True".to_string()));

    // Test log_reject alone (flag without argument)
    let mut config3 = Config::default();
    config3.parse_string("log_reject", "test.conf").unwrap();
    assert!(config3.log_reject);

    // Test log_reject off
    let mut config4 = Config::default();
    config4.parse_string("log_reject off", "test.conf").unwrap();
    assert!(!config4.log_reject);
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
fn test_callback_prepend_alias() {
    let mut config = Config::default();
    config.parse_string("callback log", "test.conf").unwrap();
    config.parse_string("callback_prepend block_reassembly", "test.conf").unwrap();

    assert_eq!(config.flow_callbacks.first().map(String::as_str), Some("block_reassembly"));
    assert_eq!(config.flow_callbacks.get(1).map(String::as_str), Some("log"));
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

#[test]
fn nested_config_paths_separate_group_from_component() {
    let root = std::path::Path::new("/tmp/sr4p-configs");
    let default_config = root.join("shovel").join("foo.conf");
    let grouped_config = root.join("hpc_mirroring").join("small").join("shovel").join("foo.conf");
    let component_named_group = root.join("shovel").join("small").join("subscribe").join("foo.conf");

    assert_eq!(detect_component_in(root, default_config.to_str().unwrap()), "shovel");
    assert_eq!(detect_group_path_in(root, default_config.to_str().unwrap()), "");
    assert_eq!(detect_component_in(root, grouped_config.to_str().unwrap()), "shovel");
    assert_eq!(
        detect_group_path_in(root, grouped_config.to_str().unwrap()),
        "hpc_mirroring/small"
    );
    assert_eq!(
        detect_component_in(root, component_named_group.to_str().unwrap()),
        "subscribe"
    );
    assert_eq!(
        detect_group_path_in(root, component_named_group.to_str().unwrap()),
        "shovel/small"
    );
}

#[test]
fn grouped_runtime_paths_preserve_default_group_layout() {
    let default_state = paths::get_config_state_dir(Some("test-host"), "", "shovel", "feed");
    let grouped_state = paths::get_config_state_dir(Some("test-host"), "hpc_mirroring/small", "shovel", "feed");

    assert_eq!(
        default_state,
        paths::get_user_cache_dir(Some("test-host")).join("shovel").join("feed")
    );
    assert!(grouped_state.ends_with(std::path::Path::new("hpc_mirroring/small/shovel/feed")));
}

#[test]
fn loading_a_nested_config_records_its_group_path() {
    let temp = tempfile::tempdir().unwrap();
    let component_dir = temp.path().join("hpc_mirroring/small/shovel");
    std::fs::create_dir_all(&component_dir).unwrap();
    let config_file = component_dir.join("group_path_test.conf");
    std::fs::write(&config_file, "topicPrefix v03.post\n").unwrap();

    let mut config = Config::new_restricted(temp.path().to_path_buf());
    config.apply_component_defaults("shovel");
    config.load(config_file.to_str().unwrap()).unwrap();

    assert_eq!(config.component, "shovel");
    assert_eq!(config.group_path, "hpc_mirroring/small");
}
