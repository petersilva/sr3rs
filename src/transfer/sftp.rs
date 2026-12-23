//
// This file is part of sr3rs a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

use crate::message::Message;
use crate::transfer::Transfer;
use crate::Config;
use async_trait::async_trait;
use lazy_static::lazy_static;
use ssh2::Session;
use ssh2_config_rs::ParseRule;
use ssh2_config_rs::SshConfig;
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Mutex;

struct CachedSftpSession {
    _session: Session,
    sftp: ssh2::Sftp,
}

lazy_static! {
    static ref SFTP_CACHE: Mutex<HashMap<String, CachedSftpSession>> = Mutex::new(HashMap::new());
}

pub struct SftpTransfer {
    config: Config,
}

fn resolve_remote_path(base_path: &str, rel_path: &str, working_dir: &Path) -> PathBuf {
    let clean_base = base_path.trim_start_matches('/').trim_end_matches('/');
    let clean_rel = rel_path.trim_start_matches('/');
    let root = if base_path.starts_with('/') {
        PathBuf::from("/")
    } else {
        working_dir.to_path_buf()
    };
    root.join(clean_base).join(clean_rel)
}

fn sftp_handshake_error(host: &str, port: u16, error: ssh2::Error) -> anyhow::Error {
    let context = if error.code() == ssh2::ErrorCode::Session(-43) {
        format!(
            "SSH handshake with {host}:{port} failed while receiving the server banner ({error}); this is before authentication. If earlier authentication attempts failed, the server may be rate-limiting new connections (for example, MaxStartups or fail2ban); verify the endpoint and check the SSH server logs"
        )
    } else {
        format!("SSH handshake with {host}:{port} failed: {error}")
    };
    anyhow::Error::new(error).context(context)
}

impl SftpTransfer {
    pub fn new(config: &Config) -> Self {
        Self { config: config.clone() }
    }

    fn get_sftp(&self, base_url: &str) -> anyhow::Result<()> {
        let mut cache = SFTP_CACHE.lock().unwrap();
        if let Some(cached) = cache.get(base_url) {
            if cached.sftp.realpath(Path::new(".")).is_ok() {
                return Ok(());
            }
        }
        let sess = self.connect_to(base_url)?;
        let sftp = sess.sftp()?;
        cache.insert(base_url.to_string(), CachedSftpSession { _session: sess, sftp });
        Ok(())
    }

    fn connect_to(&self, url_str: &str) -> anyhow::Result<Session> {
        let url = url::Url::parse(url_str)?;
        let mut host = url
            .host_str()
            .ok_or_else(|| anyhow::anyhow!("No host in URL: {}", url_str))?
            .to_string();
        let mut port = url.port().unwrap_or(22);
        let mut user = url.username().to_string();
        let password = url.password();

        // 1. Try to parse SSH config
        let home_dir = dirs::home_dir().unwrap_or_else(|| PathBuf::from("/"));
        let mut identity_files: Vec<String> = Vec::new();

        if let Ok(ssh_config) = SshConfig::parse_default_file(ParseRule::ALLOW_UNKNOWN_FIELDS) {
            let params = ssh_config.query(&host);

            if let Some(hostname) = params.host_name {
                host = hostname;
            }
            if let Some(p) = params.port {
                port = p;
            }
            if let Some(u) = params.user {
                if user.is_empty() {
                    user = u;
                }
            }
            if let Some(ids) = params.identity_file {
                // Identity files from ssh config can sometimes have multiple entries per host block
                // but SshConfig might return a single PathBuf, or a Vec<PathBuf> depending on library version.
                // Assuming `ids` is a `Vec<String>` or similar based on docs. If it's a Vec<PathBuf> or Option<Vec<String>>
                // Let's handle it safely by parsing whatever it gives us as strings.

                // Let's assume ssh2-config-rs returns `Option<Vec<String>>` or `Option<String>`
                // We'll map whatever it is into our identity_files vec.

                // Actually ssh2_config_rs returns a `Option<Vec<String>>` for identity_file.
                for id in ids {
                    identity_files.push(id.to_string_lossy().to_string());
                }
            }
        }

        let final_user = if !user.is_empty() {
            user
        } else {
            std::env::var("USER").unwrap_or_else(|_| "root".to_string())
        };

        log::debug!("SFTP Connect to {}:{} as user {}", host, port, final_user);

        let tcp = TcpStream::connect(format!("{}:{}", host, port))?;
        let mut sess = Session::new()?;
        sess.set_tcp_stream(tcp);
        sess.handshake().map_err(|error| sftp_handshake_error(&host, port, error))?;

        if let Some(pass) = password {
            sess.userauth_password(&final_user, pass)?;
        } else {
            // Try agent first
            if sess.userauth_agent(&final_user).is_err() {
                let mut authenticated = false;

                // Try identities from ssh config
                for id_file in identity_files {
                    let path = if id_file.starts_with("~/") {
                        home_dir.join(id_file.trim_start_matches("~/"))
                    } else {
                        PathBuf::from(id_file)
                    };

                    if path.exists() {
                        if sess.userauth_pubkey_file(&final_user, None, &path, None).is_ok() {
                            authenticated = true;
                            break;
                        }
                    }
                }

                // If not authenticated, try standard default keys
                if !authenticated {
                    let ssh_dir = home_dir.join(".ssh");
                    let ed25519 = ssh_dir.join("id_ed25519");
                    let rsa = ssh_dir.join("id_rsa");
                    let dsa = ssh_dir.join("id_dsa");

                    if ed25519.exists() && sess.userauth_pubkey_file(&final_user, None, &ed25519, None).is_ok() {
                        // success
                    } else if rsa.exists() && sess.userauth_pubkey_file(&final_user, None, &rsa, None).is_ok() {
                        // success
                    } else if dsa.exists() && sess.userauth_pubkey_file(&final_user, None, &dsa, None).is_ok() {
                        // success
                    }
                }
            }
        }

        if !sess.authenticated() {
            anyhow::bail!("Authentication failed for sftp://{}@{}", final_user, host);
        }

        Ok(sess)
    }

    pub async fn readdir(&self, url_str: &str, dir_path: &Path) -> anyhow::Result<Vec<(PathBuf, ssh2::FileStat)>> {
        let url = url_str.to_string();
        let path = dir_path.to_path_buf();
        let self_clone = Self::new(&self.config);
        tokio::task::spawn_blocking(move || {
            self_clone.get_sftp(&url)?;
            let cache = SFTP_CACHE.lock().unwrap();
            let cached = cache
                .get(&url)
                .ok_or_else(|| anyhow::anyhow!("SFTP cache missing for {}", url))?;
            let entries = cached.sftp.readdir(&path)?;
            Ok(entries)
        })
        .await?
    }

    pub async fn readlink(&self, url_str: &str, path: &Path) -> anyhow::Result<PathBuf> {
        let url = url_str.to_string();
        let path = path.to_path_buf();
        let self_clone = Self::new(&self.config);
        tokio::task::spawn_blocking(move || {
            self_clone.get_sftp(&url)?;
            let cache = SFTP_CACHE.lock().unwrap();
            let cached = cache
                .get(&url)
                .ok_or_else(|| anyhow::anyhow!("SFTP cache missing for {}", url))?;
            Ok(cached.sftp.readlink(&path)?)
        })
        .await?
    }
}

#[async_trait]
impl Transfer for SftpTransfer {
    async fn get(&self, msg: &Message, local_file: &Path) -> anyhow::Result<u64> {
        let rel_path = msg.rel_path.clone();
        let local_path = local_file.to_path_buf();
        let base_url = msg.base_url.clone();

        let self_clone = Self::new(&self.config);
        tokio::task::spawn_blocking(move || {
            self_clone.get_sftp(&base_url)?;
            let cache = SFTP_CACHE.lock().unwrap();
            let cached = cache
                .get(&base_url)
                .ok_or_else(|| anyhow::anyhow!("SFTP cache missing for {}", base_url))?;
            let sftp = &cached.sftp;

            let remote_url = match url::Url::parse(&base_url) {
                Ok(u) => u,
                Err(_) => return Err(anyhow::anyhow!("Invalid base_url: {}", base_url)),
            };

            let base_path = remote_url.path();
            let working_dir = sftp.realpath(Path::new(".")).unwrap_or_else(|_| PathBuf::from("/"));
            let full_remote_path = resolve_remote_path(base_path, &rel_path, &working_dir);

            let mut remote_file = sftp.open(&full_remote_path)?;

            // Ensure parent directory exists
            if let Some(parent) = local_path.parent() {
                std::fs::create_dir_all(parent)?;
            }

            let mut local_f = std::fs::File::create(&local_path)?;
            let mut buffer = [0; 16384];
            let mut downloaded = 0;

            loop {
                let bytes_read = remote_file.read(&mut buffer)?;
                if bytes_read == 0 {
                    break;
                }
                local_f.write_all(&buffer[..bytes_read])?;
                downloaded += bytes_read as u64;
            }

            Ok(downloaded)
        })
        .await?
    }

    async fn put(&self, msg: &Message, local_file: &Path, remote_file_name: &str) -> anyhow::Result<u64> {
        let local_path = local_file.to_path_buf();
        let remote_file_str = remote_file_name.to_string();

        let target_url = if let Some(st) = &self.config.send_to {
            st.clone()
        } else {
            msg.base_url.clone()
        };

        let self_clone = Self::new(&self.config);
        tokio::task::spawn_blocking(move || {
            let sess = self_clone.connect_to(&target_url)?;
            let sftp = sess.sftp()?;

            let remote_p = Path::new(&remote_file_str);

            // Basic mkdir -p equivalent for remote path
            if let Some(parent) = remote_p.parent() {
                let mut current = std::path::PathBuf::new();
                for part in parent.components() {
                    current.push(part);
                    // SFTP mkdir is not recursive and fails if it already exists
                    let _ = sftp.mkdir(&current, 0o775);
                }
            }

            let mut remote_f = sftp.create(remote_p)?;
            let mut local_f = std::fs::File::open(&local_path)?;

            let mut buffer = [0; 16384];
            let mut uploaded = 0;

            loop {
                let bytes_read = local_f.read(&mut buffer)?;
                if bytes_read == 0 {
                    break;
                }
                remote_f.write_all(&buffer[..bytes_read])?;
                uploaded += bytes_read as u64;
            }

            Ok(uploaded)
        })
        .await?
    }

    async fn mkdir(&self, remote_dir: &str) -> anyhow::Result<()> {
        let remote_dir_str = remote_dir.to_string();
        let target_url = if let Some(st) = &self.config.send_to {
            st.clone()
        } else {
            anyhow::bail!("mkdir requires sendTo configured for SFTP")
        };

        let self_clone = Self::new(&self.config);
        tokio::task::spawn_blocking(move || {
            let sess = self_clone.connect_to(&target_url)?;
            let sftp = sess.sftp()?;

            let remote_p = Path::new(&remote_dir_str);

            // Basic mkdir -p equivalent for remote path
            let mut current = std::path::PathBuf::new();
            for part in remote_p.components() {
                current.push(part);
                let _ = sftp.mkdir(&current, 0o775); // ignore error if it already exists
            }

            Ok(())
        })
        .await?
    }

    async fn remove(&self, remote_file: &str) -> anyhow::Result<()> {
        let remote_file_str = remote_file.to_string();
        let target_url = if let Some(st) = &self.config.send_to {
            st.clone()
        } else {
            anyhow::bail!("remove requires sendTo configured for SFTP")
        };

        let self_clone = Self::new(&self.config);
        tokio::task::spawn_blocking(move || {
            let sess = self_clone.connect_to(&target_url)?;
            let sftp = sess.sftp()?;
            let remote_p = Path::new(&remote_file_str);
            let _ = sftp.unlink(remote_p).or_else(|_| sftp.rmdir(remote_p));
            Ok(())
        })
        .await?
    }

    async fn rename(&self, old_file: &str, new_file: &str) -> anyhow::Result<()> {
        let old_str = old_file.to_string();
        let new_str = new_file.to_string();
        let target_url = if let Some(st) = &self.config.send_to {
            st.clone()
        } else {
            anyhow::bail!("rename requires sendTo configured for SFTP")
        };

        let self_clone = Self::new(&self.config);
        tokio::task::spawn_blocking(move || {
            let sess = self_clone.connect_to(&target_url)?;
            let sftp = sess.sftp()?;
            let old_p = Path::new(&old_str);
            let new_p = Path::new(&new_str);
            if let Some(parent) = new_p.parent() {
                let mut current = std::path::PathBuf::new();
                for part in parent.components() {
                    current.push(part);
                    let _ = sftp.mkdir(&current, 0o775);
                }
            }
            let _ = sftp.unlink(new_p); // remove existing destination if any
            sftp.rename(old_p, new_p, None)?;
            Ok(())
        })
        .await?
    }

    async fn symlink(&self, target: &str, link_path: &str) -> anyhow::Result<()> {
        let target_str = target.to_string();
        let link_str = link_path.to_string();
        let target_url = if let Some(st) = &self.config.send_to {
            st.clone()
        } else {
            anyhow::bail!("symlink requires sendTo configured for SFTP")
        };

        let self_clone = Self::new(&self.config);
        tokio::task::spawn_blocking(move || {
            let sess = self_clone.connect_to(&target_url)?;
            let sftp = sess.sftp()?;
            let link_p = Path::new(&link_str);
            if let Some(parent) = link_p.parent() {
                let mut current = std::path::PathBuf::new();
                for part in parent.components() {
                    current.push(part);
                    let _ = sftp.mkdir(&current, 0o775);
                }
            }
            let _ = sftp.unlink(link_p);
            sftp.symlink(Path::new(&target_str), link_p)?;
            Ok(())
        })
        .await?
    }

    async fn hardlink(&self, _target: &str, link_path: &str) -> anyhow::Result<()> {
        crate::info!("hardlinks not supported by sftp, skipped {}", link_path);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn absolute_sftp_base_path_does_not_need_a_trailing_slash() {
        let base_path = "/home/peter/Sarracenia/sr3rs/crates/sr3rs-shim/tests/legacy/shim_dirA";
        let path = resolve_remote_path(base_path, "hoho", Path::new("/home/peter"));

        assert_eq!(
            path,
            PathBuf::from("/home/peter/Sarracenia/sr3rs/crates/sr3rs-shim/tests/legacy/shim_dirA/hoho")
        );
    }

    #[test]
    fn relative_sftp_base_path_is_resolved_from_server_working_directory() {
        let path = resolve_remote_path("data/source", "hoho", Path::new("/home/peter"));

        assert_eq!(path, PathBuf::from("/home/peter/data/source/hoho"));
    }

    #[test]
    fn banner_receive_error_suggests_pre_authentication_causes() {
        let error = ssh2::Error::new(ssh2::ErrorCode::Session(-43), "Failed getting banner");
        let wrapped = sftp_handshake_error("localhost", 22, error);
        let message = wrapped.to_string();

        assert!(message.contains("before authentication"));
        assert!(message.contains("rate-limiting new connections"));
        assert!(message.contains("Failed getting banner"));
    }
}
