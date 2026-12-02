//! A parsed job schedule.
//!
//! Wraps the same parser the collector uses for staleness
//! ([`crate::collector::parse_github_cron`]), so "when is this due" and "how
//! late is too late" can never be computed from two different readings of one
//! expression. Every instant is UTC, matching GitHub Actions.

use std::time::Duration;

use jiff::{Timestamp, tz::TimeZone};

/// A job's cron expression, parsed once at startup.
#[derive(Debug, Clone)]
pub struct Schedule {
    expression: String,
    cron: croner::Cron,
    interval: Option<Duration>,
}

impl Schedule {
    /// Parses a 5-field expression. `None` if it does not parse, or if it
    /// never fires (`0 0 30 2 *`), which is a typo rather than a schedule.
    #[must_use]
    pub fn parse(expression: &str) -> Option<Self> {
        let cron = crate::collector::parse_github_cron(expression)?;
        let interval = crate::collector::expected_interval_seconds(&[expression.to_owned()])
            .and_then(|seconds| u64::try_from(seconds).ok())
            .map(Duration::from_secs);
        let schedule = Self {
            expression: expression.to_owned(),
            cron,
            interval,
        };
        schedule.next_after(Timestamp::UNIX_EPOCH)?;
        Some(schedule)
    }

    #[must_use]
    pub fn expression(&self) -> &str {
        &self.expression
    }

    /// The longest legitimate gap between two occurrences, if it fires more
    /// than once.
    #[must_use]
    pub const fn interval(&self) -> Option<Duration> {
        self.interval
    }

    /// The most recent occurrence at or before `now`.
    #[must_use]
    pub fn latest_at_or_before(&self, now: Timestamp) -> Option<Timestamp> {
        self.cron
            .find_previous_occurrence(&now.to_zoned_datetime(TimeZone::UTC), true)
            .ok()
            .map(|zoned| zoned.timestamp())
    }

    /// The first occurrence strictly after `now`.
    #[must_use]
    pub fn next_after(&self, now: Timestamp) -> Option<Timestamp> {
        self.cron
            .find_next_occurrence(&now.to_zoned_datetime(TimeZone::UTC), false)
            .ok()
            .map(|zoned| zoned.timestamp())
    }
}

#[cfg(test)]
#[allow(
    clippy::expect_used,
    clippy::unwrap_used,
    clippy::panic,
    reason = "panicking is how a test reports failure"
)]
mod tests {
    use super::*;

    fn at(raw: &str) -> Timestamp {
        raw.parse().expect("valid timestamp")
    }

    #[test]
    fn last_day_of_month_lands_on_the_31st_the_30th_and_february() {
        let schedule = Schedule::parse("0 12 L * *").expect("L is supported");
        assert_eq!(
            schedule.next_after(at("2026-12-02T22:00:00Z")),
            Some(at("2026-12-31T12:00:00Z"))
        );
        assert_eq!(
            schedule.next_after(at("2027-01-31T12:00:00Z")),
            Some(at("2027-02-28T12:00:00Z"))
        );
        assert_eq!(
            schedule.next_after(at("2027-04-01T00:00:00Z")),
            Some(at("2027-04-30T12:00:00Z"))
        );
        assert_eq!(
            schedule.next_after(at("2028-02-01T00:00:00Z")),
            Some(at("2028-02-29T12:00:00Z")),
            "leap February"
        );
    }

    #[test]
    fn latest_at_or_before_includes_an_exact_hit() {
        let schedule = Schedule::parse("0 5 * * 0").expect("valid");
        // 2026-12-06 is a Sunday.
        assert_eq!(
            schedule.latest_at_or_before(at("2026-12-06T05:00:00Z")),
            Some(at("2026-12-06T05:00:00Z"))
        );
        assert_eq!(
            schedule.latest_at_or_before(at("2026-12-06T04:59:59Z")),
            Some(at("2026-11-29T05:00:00Z"))
        );
    }

    #[test]
    fn sunday_as_zero_uses_github_numbering() {
        let schedule = Schedule::parse("0 5 * * 0").expect("valid");
        assert_eq!(
            schedule.next_after(at("2026-12-02T00:00:00Z")),
            Some(at("2026-12-06T05:00:00Z"))
        );
    }

    #[test]
    fn the_interval_is_the_longest_gap() {
        assert_eq!(
            Schedule::parse("17 * * * *").and_then(|s| s.interval()),
            Some(Duration::from_secs(3600))
        );
        assert_eq!(
            Schedule::parse("0 */12 * * *").and_then(|s| s.interval()),
            Some(Duration::from_secs(12 * 3600))
        );
        // Last day of the month: longest gap is Jan 31 -> Mar 31 skipping
        // nothing, i.e. 31 days (Feb 28 -> Mar 31).
        assert_eq!(
            Schedule::parse("0 12 L * *").and_then(|s| s.interval()),
            Some(Duration::from_secs(31 * 86_400))
        );
    }

    #[test]
    fn an_expression_that_never_fires_is_rejected() {
        assert!(Schedule::parse("0 0 30 2 *").is_none());
    }

    #[test]
    fn six_fields_are_rejected() {
        assert!(Schedule::parse("0 0 5 * * 0").is_none());
    }
}
