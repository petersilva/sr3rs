//
// This file is part of sr3rs a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

use regex::{Regex, Captures};
use chrono::Utc;
use std::collections::HashMap;
use lazy_static::lazy_static;

lazy_static! {
    static ref VAR_RE: Regex = Regex::new(r"\$\{(?P<var>[^}]+)\}").unwrap();
    static ref STRFTIME_RE: Regex = Regex::new(r"%\w").unwrap();
}

pub fn expand_variables(text: &str, vars: &HashMap<String, String>) -> String {
    let now = Utc::now();
    
    let result = VAR_RE.replace_all(text, |caps: &Captures| {
        let var = &caps["var"];
        
        // Handle strftime patterns directly if they start with %
        if var.starts_with('%') {
            return now.format(var).to_string();
        }

        // Handle predefined variables
        match var {
            "YYYYMMDD" => now.format("%Y%m%d").to_string(),
            "YYYY" => now.format("%Y").to_string(),
            "MM" => now.format("%m").to_string(),
            "DD" => now.format("%d").to_string(),
            "HH" => now.format("%H").to_string(),
            "JJJ" => now.format("%j").to_string(),
            _ => {
                // 1. Look up in provided variables
                if let Some(val) = vars.get(var) {
                    return val.clone();
                }
                // 2. Look up in environment variables
                if let Ok(val) = std::env::var(var) {
                    return val;
                }
                // 3. Fallback to original string
                caps[0].to_string()
            }
        }
    });

    result.to_string()
}

/// Expand positional `${N}` variables from a regex match.
///
/// By default, `${0}` is the full match and `${1}` is the first capture.
/// Sundew compatibility mode shifts the indices so `${0}` is the first
/// capture. Missing or unmatched groups remain untouched.
pub fn expand_regex_groups(
    text: &str,
    groups: &[Option<String>],
    sundew_compat_first_group_is_zero: bool,
) -> String {
    VAR_RE
        .replace_all(text, |caps: &Captures| {
            let var = &caps["var"];
            let Ok(index) = var.parse::<usize>() else {
                return caps[0].to_string();
            };
            let index = if sundew_compat_first_group_is_zero {
                let Some(index) = index.checked_add(1) else {
                    return caps[0].to_string();
                };
                index
            } else {
                index
            };
            groups
                .get(index)
                .and_then(Option::as_deref)
                .map(str::to_string)
                .unwrap_or_else(|| caps[0].to_string())
        })
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_basic_expansion() {
        let mut vars = HashMap::new();
        vars.insert("SOURCE".to_string(), "mysource".to_string());
        
        let input = "/data/${SOURCE}/${YYYYMMDD}/file.txt";
        let expanded = expand_variables(input, &vars);
        
        let now = Utc::now();
        let expected = format!("/data/mysource/{}/file.txt", now.format("%Y%m%d"));
        assert_eq!(expanded, expected);
    }

    #[test]
    fn test_strftime_expansion() {
        let vars = HashMap::new();
        let input2 = "path/${%Y-%m}";
        let expanded = expand_variables(input2, &vars);
        let now = Utc::now();
        let expected = format!("path/{}", now.format("%Y-%m"));
        assert_eq!(expanded, expected);
    }

    #[test]
    fn test_env_expansion() {
        std::env::set_var("TEST_VAR", "env_value");
        let vars = HashMap::new();
        let input = "val=${TEST_VAR}";
        let expanded = expand_variables(input, &vars);
        assert_eq!(expanded, "val=env_value");
        std::env::remove_var("TEST_VAR");
    }

    #[test]
    fn test_regex_group_expansion_default_numbering() {
        let groups = vec![
            Some("whole/path/file.txt".to_string()),
            Some("path".to_string()),
            Some("file".to_string()),
            Some("txt".to_string()),
        ];
        assert_eq!(
            expand_regex_groups("${0}/${1}/${2}", &groups, false),
            "whole/path/file.txt/path/file"
        );
    }

    #[test]
    fn test_regex_group_expansion_sundew_numbering() {
        let groups = vec![
            Some("whole/path/file.txt".to_string()),
            Some("path".to_string()),
            Some("file".to_string()),
            Some("txt".to_string()),
        ];
        assert_eq!(
            expand_regex_groups("${0}/${1}/${2}", &groups, true),
            "path/file/txt"
        );
    }
}
