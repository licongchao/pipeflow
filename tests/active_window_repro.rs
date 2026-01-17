#[cfg(test)]
mod tests {
    use chrono::{Datelike, Duration, NaiveDate, NaiveTime, TimeZone, Utc, Weekday};
    use chrono_tz::Tz;
    use std::collections::HashSet;

    #[derive(Debug)]
    struct ActiveWindowState {
        start: NaiveTime,
        end: NaiveTime,
        timezone: Tz,
        days: Option<HashSet<Weekday>>,
    }

    struct ActiveWindowMoment {
        date: NaiveDate,
        time: NaiveTime,
        weekday: Weekday,
        #[allow(dead_code)]
        utc: chrono::DateTime<Utc>,
    }

    impl ActiveWindowState {
        fn allows_day(&self, weekday: Weekday) -> bool {
            self.days
                .as_ref()
                .map(|days| days.contains(&weekday))
                .unwrap_or(true)
        }

        fn is_active(&self, moment: &ActiveWindowMoment) -> bool {
            if self.start < self.end {
                if !self.allows_day(moment.weekday) {
                    return false;
                }
                return moment.time >= self.start && moment.time <= self.end;
            }
            // ... (other branch omitted as start < end)
            false
        }

        fn next_start(&self, moment: &ActiveWindowMoment) -> Result<chrono::DateTime<Utc>, String> {
            for offset in 0..=7i64 {
                let date = moment
                    .date
                    .checked_add_signed(Duration::days(offset))
                    .ok_or("date overflow")?;
                if !self.allows_day(date.weekday()) {
                    continue;
                }

                // Construct local datetime then convert to UTC
                let local = date.and_time(self.start);
                let target = self
                    .timezone
                    .from_local_datetime(&local)
                    .single()
                    .ok_or("ambiguous time")?
                    .with_timezone(&Utc);

                if target <= moment.utc {
                    continue;
                }
                return Ok(target);
            }
            Err("failed to find next start".to_string())
        }
    }

    #[test]
    fn test_reproduce_scenario() {
        // Config: 07:00 - 23:00, Asia/Shanghai, Mon-Fri
        let start = NaiveTime::from_hms_opt(7, 0, 0).unwrap();
        let end = NaiveTime::from_hms_opt(23, 0, 0).unwrap();
        let timezone: Tz = "Asia/Shanghai".parse().unwrap();
        let mut days = HashSet::new();
        days.insert(Weekday::Mon);
        days.insert(Weekday::Tue);
        days.insert(Weekday::Wed);
        days.insert(Weekday::Thu);
        days.insert(Weekday::Fri);

        let state = ActiveWindowState {
            start,
            end,
            timezone,
            days: Some(days),
        };

        // Current time: Sat 19:18:19 (Asia/Shanghai)
        // 2026-01-17 19:18:19 +08:00
        let now_local = timezone.with_ymd_and_hms(2026, 1, 17, 19, 18, 19).unwrap();
        let now_utc = now_local.with_timezone(&Utc);

        let moment = ActiveWindowMoment {
            date: now_local.date_naive(),
            time: now_local.time(),
            weekday: now_local.weekday(),
            utc: now_utc,
        };

        println!("Now (Local): {}", now_local);
        println!("Appears Active? {}", state.is_active(&moment));

        if !state.is_active(&moment) {
            match state.next_start(&moment) {
                Ok(next) => {
                    let delay = next.signed_duration_since(now_utc);
                    println!("Next Start (UTC): {}", next);
                    println!("Delay: {} ms", delay.num_milliseconds());
                }
                Err(e) => println!("Error finding next start: {}", e),
            }
        }
    }
}
