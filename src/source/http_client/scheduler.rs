use std::str::FromStr;
use std::time::Duration;

use chrono::Local;
use cron::Schedule;

use crate::error::{Error, Result};

pub(crate) fn parse_schedule(schedule: Option<&str>) -> Result<Option<Schedule>> {
    let Some(schedule) = schedule else {
        return Ok(None);
    };
    let normalized = normalize_schedule(schedule);
    Schedule::from_str(&normalized)
        .map(Some)
        .map_err(|e| Error::config(format!("http_client source has invalid 'schedule': {}", e)))
}

pub(crate) fn next_schedule_delay(
    schedule: &Schedule,
) -> Result<(chrono::DateTime<Local>, Duration)> {
    let now = Local::now();
    let next = schedule
        .upcoming(Local)
        .next()
        .ok_or_else(|| Error::source("HTTP client schedule produced no future dates"))?;
    let delay = (next - now)
        .to_std()
        .map_err(|e| Error::source(format!("HTTP client schedule delay error: {}", e)))?;
    Ok((next, delay))
}

fn normalize_schedule(schedule: &str) -> String {
    if schedule.split_whitespace().count() == 5 {
        format!("0 {}", schedule)
    } else {
        schedule.to_string()
    }
}
