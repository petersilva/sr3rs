//
// This file is part of sr3rs a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

use crate::config::ConfigError;
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Filter {
    pub pattern: String,
    #[serde(skip, default = "dummy_regex")]
    pub regex: Regex,
    pub accepting: bool,
    pub directory: PathBuf,
    pub mirror: bool,
    pub strip: Option<String>,
    #[serde(default)]
    pub filename: Option<String>,
}

fn dummy_regex() -> Regex {
    Regex::new("").unwrap()
}

impl Filter {
    pub fn new(val: &str, accepting: bool, directory: PathBuf, mirror: bool) -> Result<Self, ConfigError> {
        let mut pattern = val.to_string();
        let mut strip = None;

        let parts: Vec<&str> = val.split_whitespace().collect();
        if !parts.is_empty() {
            pattern = parts[0].to_string();
            for part in &parts[1..] {
                if let Some((k, v)) = part.split_once('=') {
                    if k == "strip" {
                        strip = Some(v.to_string());
                    }
                }
            }
        }

        let regex = Regex::new(&pattern)?;
        Ok(Self {
            pattern,
            regex,
            accepting,
            directory,
            mirror,
            strip,
            filename: None,
        })
    }

    /// Match `text` the way Python matches a mask: `re.match` anchors at the
    /// start of the string but does not have to consume all of it.
    ///
    /// `Regex::is_match` searches anywhere, so `20200105/` would match mid-URL
    /// here and not in Python.  The anchor is applied to the search rather than
    /// by rewriting the pattern in `Filter::new`, so the compiled regex stays
    /// exactly what the user wrote.  `find` returns the leftmost match, so
    /// `start() == 0` means a match begins at the beginning.
    pub fn matches(&self, text: &str) -> bool {
        self.capture_groups(text).is_some()
    }

    /// Return the capture groups for a match anchored at the start of `text`.
    /// Group zero is the entire matched text, matching Python's `re.Match`.
    pub fn capture_groups(&self, text: &str) -> Option<Vec<Option<String>>> {
        let captures = self.regex.captures(text)?;
        if captures.get(0)?.start() != 0 {
            return None;
        }

        Some(
            captures
                .iter()
                .map(|capture| capture.map(|value| value.as_str().to_string()))
                .collect(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_filter_accept() {
        let filter = Filter::new(".*\\.txt", true, PathBuf::from("."), false).unwrap();
        assert!(filter.matches("test.txt"));
        assert!(!filter.matches("test.png"));
        assert!(filter.accepting);
    }

    /// Python matches accept/reject masks with `re.match`, which anchors at the
    /// start of the string but does not have to consume all of it.
    /// `Regex::is_match` searches anywhere, so `20200105/` matched mid-URL here
    /// and not in Python.
    #[test]
    fn test_filter_matches_anchored_at_start() {
        let filter = Filter::new("20200105/", true, PathBuf::from("."), false).unwrap();

        assert!(filter.matches("20200105/x.csv"), "should match at the start");
        assert!(
            !filter.matches("file:/home/peter/sarra_devdocroot/cfr/20200105/x.csv"),
            "must not match mid-string, as Python's re.match would not"
        );
        // Anchored does not mean "must consume the whole string".
        assert!(filter.matches("20200105/x.csv/extra"));

        // A leading `.*` makes anchored and unanchored equivalent -- which is
        // why every pattern in the flow-test configs is unaffected.
        let glob = Filter::new(".*\\.tmp$", true, PathBuf::from("."), false).unwrap();
        assert!(glob.matches("file:/a/b.tmp"));
        assert!(!glob.matches("file:/a/b.txt"));
    }
}
