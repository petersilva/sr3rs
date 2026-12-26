//
// This file is part of sr4p a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

use anyhow::Result;
use clap::Parser;
use sr4p::flow::{subscribe::SubscribeFlow, Flow, Worklist};
use sr4p::utils::{resolve_patterns, setup_logging};
use sr4p::Config;
use std::io::Write;
use std::path::PathBuf;

#[derive(Parser)]
#[command(author, version, about = "Post/Announce specific files", long_about = None)]
struct Cli {
    /// Path or pattern to the configuration file(s)
    #[arg(short, long)]
    config: Vec<String>,

    /// Files or paths to announce (via -p or --path)
    #[arg(short = 'p', long = "path", num_args = 1..)]
    paths: Vec<String>,

    /// Positional files to announce
    positional_files: Vec<String>,

    /// Set log level (debug, info, warn, error)
    #[arg(long, alias = "logLevel")]
    log_level: Option<String>,

    /// Enable debug logging (alias for --log_level debug)
    #[arg(long)]
    debug: bool,

    /// Maximum number of messages to process before exiting
    #[arg(long = "messageCountMax", global = true)]
    message_count_max: Option<usize>,

    /// Maximum message rate in messages per second
    #[arg(long = "messageRateMax", global = true, alias = "message_rate_max")]
    message_rate_max: Option<f64>,

    /// Override the default configuration directory
    #[arg(long = "configDir", alias = "config_dir")]
    config_dir: Option<PathBuf>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    if let Some(config_dir) = cli.config_dir {
        sr4p::config::paths::set_config_dir_override(config_dir);
    }

    let log_level = if cli.debug {
        log::LevelFilter::Debug
    } else {
        match cli.log_level.as_deref().unwrap_or("info").to_lowercase().as_str() {
            "debug" => log::LevelFilter::Debug,
            "info" => log::LevelFilter::Info,
            "warn" => log::LevelFilter::Warn,
            "error" => log::LevelFilter::Error,
            _ => log::LevelFilter::Info,
        }
    };

    setup_logging(log_level, None)?;
    // An empty pattern list means "every config" to resolve_patterns, which is
    // right for start/stop/status and wrong for post.
    if cli.config.is_empty() {
        anyhow::bail!("no posting configuration specified");
    }
    let configs = resolve_patterns(cli.config, "post");

    // Same rule as Python's `sr3_post`, which goes through
    // `sarracenia.config.one_config`: one configuration, one flow.  The paths
    // to announce are what the flow loops over, not further configurations.
    if configs.len() > 1 {
        anyhow::bail!("Post only supports one configuration at a time. Found: {:?}", configs);
    }
    if configs.is_empty() {
        anyhow::bail!("No configuration found matching pattern.");
    }

    for config_file in configs {
        let comp = sr4p::utils::detect_component(&config_file);
        let mut config_obj = Config::new();
        config_obj.apply_component_defaults(&comp);
        config_obj.load(&config_file)?;
        if let Some(m) = cli.message_count_max {
            config_obj.message_count_max = m as u32;
        }
        if let Some(r) = cli.message_rate_max {
            config_obj.message_rate_max = r;
        }

        config_obj.finalize()?;
        let mut all_files = cli.paths.clone();
        all_files.extend(cli.positional_files.clone());
        config_obj.post_paths = all_files.iter().map(PathBuf::from).collect();

        if let Err(e) = config_obj.save_state() {
            sr4p::warn!("Failed to save state for {}: {}", config_file, e);
        }

        let is_daemon = !config_obj.sleep.is_zero();
        if is_daemon {
            // A daemon-style run is managed like instance 1, which is the
            // instance number its pid file already uses.
            config_obj.instance = Some(1);
        }

        let mut flow = SubscribeFlow::new(config_obj.clone())?;
        flow.connect().await?;

        let pid_file = if is_daemon {
            let p = sr4p::config::paths::get_grouped_pid_filename(
                config_obj.host_dir.as_deref(),
                &config_obj.group_path,
                &comp,
                config_obj.configname.as_deref(),
                1,
            );
            if let Some(parent) = p.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            if let Ok(mut f) = std::fs::File::create(&p) {
                let _ = write!(f, "{}", std::process::id());
            }
            Some(p)
        } else {
            None
        };

        let run_res = if is_daemon {
            sr4p::info!(
                "sleep > 0 ({:?}): running as continuous watcher for {}.",
                config_obj.sleep,
                config_file
            );
            let token = tokio_util::sync::CancellationToken::new();
            let token_clone = token.clone();
            tokio::spawn(async move {
                let _ = tokio::signal::ctrl_c().await;
                sr4p::info!("Ctrl+C received, shutting down gracefully...");
                token_clone.cancel();
            });

            flow.run_with_shutdown(token).await
        } else {
            for cb_mutex in flow.callbacks() {
                let mut cb = cb_mutex.lock().await;
                cb.on_start().await?;
            }
            let mut total_count = 0;
            let mut last_housekeeping = std::time::Instant::now();
            let mut final_attempt_done = false;
            let res = loop {
                let mut worklist = Worklist::new();
                let cycle = flow.run_once(&mut worklist).await;

                // Python also runs housekeeping on a timer, so retries that
                // pile up during a long run still rotate into the active queue.
                if last_housekeeping.elapsed() >= config_obj.housekeeping {
                    let _ = flow.housekeeping().await;
                    last_housekeeping = std::time::Instant::now();
                }

                match cycle {
                    Ok(0) => {
                        let mut has_gather_work = false;
                        let mut has_retries = false;
                        for cb_mutex in flow.callbacks() {
                            let cb = cb_mutex.lock().await;
                            if cb.has_pending_retries() {
                                if cb.name() == "retry" {
                                    has_retries = true;
                                } else {
                                    has_gather_work = true;
                                }
                            }
                        }

                        if has_retries && config_obj.retry_empty_before_exit {
                            sr4p::info!("retryEmptyBeforeExit=true: retrying messages left in retry queues...");
                            let _ = flow.housekeeping().await;
                            tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
                            continue;
                        }
                        if has_retries {
                            if !final_attempt_done {
                                // Rotate pending -> active and give them one more
                                // pass. Without this they would sit in the pending
                                // queue until some later run happened to rotate it.
                                final_attempt_done = true;
                                sr4p::info!("rotating pending retries into the active queue for a final attempt...");
                                let _ = flow.housekeeping().await;
                                continue;
                            }
                            // Leave them on disk in active form, so the next run
                            // of this config posts them without needing a rotation.
                            sr4p::info!("retry queues still hold messages; leaving them for the next run.");
                            let _ = flow.housekeeping().await;
                        } else if has_gather_work && config_obj.retry_empty_before_exit {
                            sr4p::info!("retryEmptyBeforeExit=true: waiting for pending work...");
                            let _ = flow.housekeeping().await;
                            tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
                            continue;
                        }
                        break Ok(());
                    }
                    Ok(batch_count) => {
                        total_count += batch_count;
                        let mut has_gather_work = false;
                        let mut has_retries = false;
                        for cb_mutex in flow.callbacks() {
                            let cb = cb_mutex.lock().await;
                            if cb.has_pending_retries() {
                                if cb.name() == "retry" {
                                    has_retries = true;
                                } else {
                                    has_gather_work = true;
                                }
                            }
                        }
                        if !has_gather_work && has_retries && config_obj.retry_empty_before_exit {
                            sr4p::info!("retryEmptyBeforeExit=true: rotating pending retries into active queue...");
                            let _ = flow.housekeeping().await;
                            tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
                        }
                    }
                    Err(e) => break Err(e),
                }
            };
            if res.is_ok() {
                sr4p::info!("Successfully announced {} files using {}.", total_count, config_file);
            }
            for cb_mutex in flow.callbacks() {
                let mut cb = cb_mutex.lock().await;
                let _ = cb.on_stop().await;
            }
            let _ = flow.shutdown().await;
            res
        };

        if let Some(ref p) = pid_file {
            let _ = std::fs::remove_file(p);
        }
        run_res?;
    }

    Ok(())
}
