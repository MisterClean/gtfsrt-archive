//! Nightly archive timing for UTC capture partitions.

use anyhow::{Context, Result};
use chrono::{DateTime, NaiveDate, Timelike, Utc};
use chrono_tz::America::Chicago;

/// Automatic compaction may process UTC capture dates strictly before this date.
pub fn compaction_date_cutoff(now: DateTime<Utc>) -> Result<NaiveDate> {
    let central = now.with_timezone(&Chicago);
    // On spring-forward day the clock skips 02:00 and the batch opens at 03:00.
    if central.hour() >= 2 {
        Ok(central.date_naive())
    } else {
        central
            .date_naive()
            .pred_opt()
            .context("compaction date underflow")
    }
}

pub(crate) fn parquet_deadline_ms(capture_date: NaiveDate) -> Result<i64> {
    capture_date
        .succ_opt()
        .and_then(|day| day.and_hms_opt(4, 0, 0))
        .and_then(|deadline| deadline.and_local_timezone(Chicago).single())
        .context("invalid 04:00 Central Parquet deadline")
        .map(|deadline| deadline.timestamp_millis())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn most_recent_closed_utc_day_waits_for_the_central_batch() -> Result<()> {
        for (batch_date, hour) in [
            ("2026-11-16", 8), // CST
            ("2026-07-16", 7), // CDT
            ("2026-03-08", 8), // Spring forward to 03:00 CDT
            ("2026-11-01", 8), // Fall back before 02:00 CST
        ] {
            let day = batch_date.parse::<NaiveDate>()?;
            let previous = day.pred_opt().unwrap();
            let midnight = day.and_hms_opt(0, 0, 0).unwrap().and_utc();
            let before = day.and_hms_opt(hour - 1, 59, 59).unwrap().and_utc();
            let start = day.and_hms_opt(hour, 0, 0).unwrap().and_utc();
            assert_eq!(compaction_date_cutoff(midnight)?, previous);
            assert_eq!(compaction_date_cutoff(before)?, previous);
            assert_eq!(compaction_date_cutoff(start)?, day);
        }
        Ok(())
    }

    #[test]
    fn verification_deadline_follows_central_time() -> Result<()> {
        for (capture_date, utc_hour) in [
            ("2026-11-15", 10),
            ("2026-07-15", 9),
            ("2026-03-07", 9),
            ("2026-10-31", 10),
        ] {
            let date = capture_date.parse::<NaiveDate>()?;
            let expected = date
                .succ_opt()
                .unwrap()
                .and_hms_opt(utc_hour, 0, 0)
                .unwrap()
                .and_utc();
            assert_eq!(parquet_deadline_ms(date)?, expected.timestamp_millis());
        }
        Ok(())
    }
}
