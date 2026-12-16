//
// This file is part of sr3rs a rust implementation of Sarracenia. ( https://metpx.github.io/sarracenia )
// Copyright (C) Peter Silva, 2026
//

use crate::flow::flowcb::FlowCB;
use crate::flow::Worklist;
use crate::message::Message;
use crate::Config;
use async_trait::async_trait;
use chrono::{DateTime, Duration, Timelike, Utc};
use std::collections::HashMap;

#[derive(Debug, Clone)]
pub struct Scheduler {
    pub appointments: Vec<DateTime<Utc>>,
    pub next_gather_time: DateTime<Utc>,
    pub last_gather_time: Option<DateTime<Utc>>,
    pub hours: Vec<u32>,
    pub minutes: Vec<u32>,
    pub sched_times: Vec<(u32, u32)>,
    pub interval: std::time::Duration,
    pub default_interval: std::time::Duration,
}

impl Scheduler {
    pub fn new(config: &Config, default_interval: std::time::Duration) -> Self {
        let mut hours = Vec::new();
        for h_str in &config.scheduled_hour {
            for part in h_str.split(',') {
                if let Ok(h) = part.trim().parse::<u32>() {
                    hours.push(h);
                }
            }
        }

        let mut minutes = Vec::new();
        for m_str in &config.scheduled_minute {
            for part in m_str.split(',') {
                if let Ok(m) = part.trim().parse::<u32>() {
                    minutes.push(m);
                }
            }
        }

        let mut sched_times = Vec::new();
        for t_str in &config.scheduled_time {
            for part in t_str.split(',') {
                let parts: Vec<&str> = part.split(':').collect();
                if parts.len() == 2 {
                    if let (Ok(h), Ok(m)) = (parts[0].trim().parse::<u32>(), parts[1].trim().parse::<u32>()) {
                        sched_times.push((h, m));
                    }
                }
            }
        }

        let has_explicit =
            !config.scheduled_hour.is_empty() || !config.scheduled_minute.is_empty() || !config.scheduled_time.is_empty();

        if has_explicit {
            if hours.is_empty() {
                hours = (0..24).collect();
            }
            if minutes.is_empty() {
                minutes = vec![0];
            }
        }

        let interval = if !config.scheduled_interval.is_zero() {
            config.scheduled_interval
        } else if !has_explicit {
            default_interval
        } else {
            std::time::Duration::ZERO
        };

        let mut scheduler = Self {
            appointments: Vec::new(),
            next_gather_time: Utc::now(),
            last_gather_time: None,
            hours,
            minutes,
            sched_times,
            interval,
            default_interval,
        };

        let now = Utc::now();
        scheduler.update_appointments(now);
        // Gather immediately on startup
        scheduler.next_gather_time = now;

        scheduler
    }

    pub fn update_appointments(&mut self, when: DateTime<Utc>) {
        self.appointments.clear();

        if !self.hours.is_empty() && !self.minutes.is_empty() {
            for &h in &self.hours {
                for &m in &self.minutes {
                    if let Some(appointment) = when
                        .with_hour(h)
                        .and_then(|t| t.with_minute(m))
                        .and_then(|t| t.with_second(0))
                        .and_then(|t| t.with_nanosecond(0))
                    {
                        if appointment >= when {
                            self.appointments.push(appointment);
                        }
                    }
                }
            }
        }

        for &(h, m) in &self.sched_times {
            if let Some(appointment) = when
                .with_hour(h)
                .and_then(|t| t.with_minute(m))
                .and_then(|t| t.with_second(0))
                .and_then(|t| t.with_nanosecond(0))
            {
                if appointment >= when {
                    if !self.appointments.contains(&appointment) {
                        self.appointments.push(appointment);
                    }
                }
            }
        }

        self.appointments.sort();
        crate::info!("Scheduler: appointments for {}: {:?}", when, self.appointments);
    }

    pub fn calc_next_gather_time(&mut self, last_gather: DateTime<Utc>) {
        self.appointments.retain(|&t| t > last_gather);

        if !self.interval.is_zero() {
            let chrono_dur =
                Duration::from_std(self.interval).unwrap_or_else(|_| Duration::milliseconds(self.interval.as_millis() as i64));
            self.next_gather_time = last_gather + chrono_dur;
            crate::debug!(
                "Scheduler: next gather in {:?}, scheduled for {}",
                self.interval,
                self.next_gather_time
            );
        } else if !self.hours.is_empty() || !self.sched_times.is_empty() {
            if self.appointments.is_empty() {
                let tomorrow = last_gather + Duration::days(1);
                if let Some(midnight) = tomorrow
                    .with_hour(0)
                    .and_then(|t| t.with_minute(0))
                    .and_then(|t| t.with_second(0))
                    .and_then(|t| t.with_nanosecond(0))
                {
                    self.update_appointments(midnight);
                }
            }

            if let Some(&next) = self.appointments.first() {
                self.next_gather_time = next;
                crate::debug!(
                    "Scheduler: next gather scheduled for {} from appointments",
                    self.next_gather_time
                );
            } else {
                let fallback = self.default_interval.max(std::time::Duration::from_secs(10));
                let chrono_dur =
                    Duration::from_std(fallback).unwrap_or_else(|_| Duration::milliseconds(fallback.as_millis() as i64));
                self.next_gather_time = last_gather + chrono_dur;
            }
        } else {
            let fallback = self.default_interval.max(std::time::Duration::from_secs(10));
            let chrono_dur =
                Duration::from_std(fallback).unwrap_or_else(|_| Duration::milliseconds(fallback.as_millis() as i64));
            self.next_gather_time = last_gather + chrono_dur;
        }
    }

    pub fn ready_to_gather(&mut self) -> bool {
        let now = Utc::now();
        if now >= self.next_gather_time {
            let late = (now - self.next_gather_time).num_seconds();
            crate::info!("Scheduler: yes, now >= {} ({}s late)", self.next_gather_time, late);
            self.calc_next_gather_time(now);
            self.last_gather_time = Some(now);
            true
        } else {
            crate::debug!("Scheduler: no, next gather scheduled for {}", self.next_gather_time);
            false
        }
    }
}

pub struct ScheduledPlugin {
    pub name: String,
    pub config: Config,
    pub scheduler: Scheduler,
}

impl ScheduledPlugin {
    pub fn new(config: &Config) -> Self {
        Self {
            name: "scheduled".to_string(),
            config: config.clone(),
            scheduler: Scheduler::new(config, std::time::Duration::from_secs(300)),
        }
    }
}

#[async_trait]
impl FlowCB for ScheduledPlugin {
    fn name(&self) -> &str {
        &self.name
    }

    async fn gather(&mut self, worklist: &mut Worklist) -> anyhow::Result<()> {
        if !self.config.is_active() {
            return Ok(());
        }

        if self.scheduler.ready_to_gather() {
            for rel_path in &self.config.post_paths {
                match Message::from_file(std::path::Path::new(rel_path), &self.config, std::path::Path::new(rel_path)) {
                    Ok(msg) => worklist.incoming.push(msg),
                    Err(e) => crate::error!("Scheduled: failed to build message for {}: {}", rel_path.to_str().unwrap(), e),
                }
            }
        }
        Ok(())
    }

    async fn on_housekeeping(&self) -> anyhow::Result<()> {
        crate::info!("Scheduled: next gather scheduled for {}", self.scheduler.next_gather_time);
        if !self.scheduler.appointments.is_empty() {
            crate::info!(
                "Scheduled: {} appointments remaining for today",
                self.scheduler.appointments.len()
            );
        }
        Ok(())
    }

    fn metrics_report(&self) -> HashMap<String, String> {
        let mut m = HashMap::new();
        m.insert("next_gather_time".to_string(), self.scheduler.next_gather_time.to_rfc3339());
        if let Some(last) = self.scheduler.last_gather_time {
            m.insert("last_gather_time".to_string(), last.to_rfc3339());
        }
        m.insert(
            "appointments_remaining".to_string(),
            self.scheduler.appointments.len().to_string(),
        );
        m
    }
}
