use chrono::{DateTime, Datelike, Duration, TimeZone, Timelike, Utc};
use foundry_core::{FoundryError, Result};

#[derive(Debug, Clone)]
pub struct FieldMatcher {
    pub match_all: bool,
    pub step: u32,
    pub value: u32,
}

impl FieldMatcher {
    pub fn matches(&self, v: u32, min: u32) -> bool {
        if self.match_all {
            if self.step > 0 {
                (v.saturating_sub(min)).is_multiple_of(self.step)
            } else {
                true
            }
        } else {
            v == self.value
        }
    }
}

#[derive(Debug, Clone)]
pub struct CronExpr {
    pub minute: FieldMatcher,
    pub hour: FieldMatcher,
    pub day_of_month: FieldMatcher,
    pub month: FieldMatcher,
    pub day_of_week: FieldMatcher,
}

fn parse_field(s: &str, min: u32, max: u32) -> Result<FieldMatcher> {
    if s == "*" {
        return Ok(FieldMatcher {
            match_all: true,
            step: 0,
            value: 0,
        });
    }
    if let Some(rest) = s.strip_prefix("*/") {
        let step: u32 = rest
            .parse()
            .map_err(|_| FoundryError::BadRequest(format!("invalid cron step {s:?}")))?;
        if step == 0 || step > max {
            return Err(FoundryError::BadRequest(format!(
                "cron step {step} out of bounds for max {max}"
            )));
        }
        return Ok(FieldMatcher {
            match_all: true,
            step,
            value: 0,
        });
    }
    let val: u32 = s
        .parse()
        .map_err(|_| FoundryError::BadRequest(format!("invalid cron value {s:?}")))?;
    if val < min || val > max {
        return Err(FoundryError::BadRequest(format!(
            "cron value {val} out of range [{min}, {max}]"
        )));
    }
    Ok(FieldMatcher {
        match_all: false,
        step: 0,
        value: val,
    })
}

pub fn parse_cron(expr: &str) -> Result<CronExpr> {
    let fields: Vec<&str> = expr.split_whitespace().collect();
    if fields.len() != 5 {
        return Err(FoundryError::BadRequest(format!(
            "cron expression must have exactly 5 fields, got {}",
            fields.len()
        )));
    }
    Ok(CronExpr {
        minute: parse_field(fields[0], 0, 59)?,
        hour: parse_field(fields[1], 0, 23)?,
        day_of_month: parse_field(fields[2], 1, 31)?,
        month: parse_field(fields[3], 1, 12)?,
        day_of_week: parse_field(fields[4], 0, 6)?,
    })
}

impl CronExpr {
    fn day_matches(&self, t: DateTime<Utc>) -> bool {
        let dom_ok = self.day_of_month.matches(t.day(), 1);
        let dow = t.weekday().num_days_from_sunday();
        let dow_ok = self.day_of_week.matches(dow, 0);
        let dom_r = !self.day_of_month.match_all;
        let dow_r = !self.day_of_week.match_all;
        match (dom_r, dow_r) {
            (true, true) => {
                if std::env::var("FOUNDRY_CRON_DOM_DOW")
                    .map(|v| v.eq_ignore_ascii_case("and"))
                    .unwrap_or(false)
                {
                    dom_ok && dow_ok
                } else {
                    dom_ok || dow_ok
                }
            }
            // When either field uses wildcard syntax (including stepped wildcards
            // like `*/2`), both field matchers must still be evaluated.
            _ => dom_ok && dow_ok,
        }
    }

    /// Computes the next matching UTC timestamp strictly after `after`.
    pub fn next_after(&self, after: DateTime<Utc>) -> Result<DateTime<Utc>> {
        let mut t = Utc
            .with_ymd_and_hms(
                after.year(),
                after.month(),
                after.day(),
                after.hour(),
                after.minute(),
                0,
            )
            .single()
            .unwrap_or(after)
            + Duration::minutes(1);
        // 40 years covers the full 28-year leap-day-on-weekday cycle even across
        // non-leap century boundaries (e.g. 2096 -> 2104).
        const SEARCH_HORIZON_YEARS: i64 = 40;
        let deadline = after + Duration::days(366 * SEARCH_HORIZON_YEARS);
        while t <= deadline {
            if !self.month.matches(t.month(), 1) {
                let (ny, nm) = if t.month() == 12 {
                    (t.year() + 1, 1)
                } else {
                    (t.year(), t.month() + 1)
                };
                t = Utc
                    .with_ymd_and_hms(ny, nm, 1, 0, 0, 0)
                    .single()
                    .unwrap_or(t + Duration::days(1));
                continue;
            }
            if !self.day_matches(t) {
                t = (t + Duration::days(1))
                    .date_naive()
                    .and_hms_opt(0, 0, 0)
                    .unwrap()
                    .and_utc();
                continue;
            }
            if !self.hour.matches(t.hour(), 0) {
                t = Utc
                    .with_ymd_and_hms(t.year(), t.month(), t.day(), t.hour(), 0, 0)
                    .single()
                    .unwrap_or(t)
                    + Duration::hours(1);
                continue;
            }
            if !self.minute.matches(t.minute(), 0) {
                t += Duration::minutes(1);
                continue;
            }
            return Ok(t);
        }
        Err(FoundryError::BadRequest(format!(
            "cron expression never fires within {SEARCH_HORIZON_YEARS} years"
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cron_next_tick() {
        let c = parse_cron("*/15 * * * *").unwrap();
        let base = Utc.with_ymd_and_hms(2026, 12, 9, 10, 7, 30).unwrap();
        let next = c.next_after(base).unwrap();
        assert_eq!(next, Utc.with_ymd_and_hms(2026, 12, 9, 10, 15, 0).unwrap());
    }

    #[test]
    fn cron_leap_day_and_stepped_dom() {
        // Feb 29 starting right after a leap day (2024-02-29 00:01) finds 2028-02-29 00:00.
        let leap = parse_cron("0 0 29 2 *").unwrap();
        let after_leap = Utc.with_ymd_and_hms(2024, 2, 29, 0, 1, 0).unwrap();
        let next = leap.next_after(after_leap).unwrap();
        assert_eq!(next, Utc.with_ymd_and_hms(2028, 2, 29, 0, 0, 0).unwrap());

        // Stepped day-of-month `*/2` matches odd days (1, 3, 5, ...), not day 2.
        let stepped = parse_cron("0 0 */2 * *").unwrap();
        let base = Utc.with_ymd_and_hms(2026, 3, 1, 0, 0, 0).unwrap();
        let next2 = stepped.next_after(base).unwrap();
        assert_eq!(next2, Utc.with_ymd_and_hms(2026, 3, 3, 0, 0, 0).unwrap());
    }
}

#[cfg(test)]
mod boundary_tests {
    use super::*;

    #[test]
    fn rejects_invalid_field_counts_values_and_steps() {
        for expression in [
            "* * * *",
            "* * * * * *",
            "60 * * * *",
            "*/0 * * * *",
            "*/60 * * * *",
            "0 24 * * *",
            "0 0 0 * *",
            "0 0 * 13 *",
            "0 0 * * 7",
            "x * * * *",
        ] {
            assert!(parse_cron(expression).is_err(), "accepted {expression}");
        }
    }

    #[test]
    fn next_minute_is_strictly_after_input_and_rolls_across_month() {
        let cron = parse_cron("0 0 1 * *").unwrap();
        let at_boundary = Utc.with_ymd_and_hms(2026, 2, 1, 0, 0, 0).unwrap();
        assert_eq!(
            cron.next_after(at_boundary).unwrap(),
            Utc.with_ymd_and_hms(2026, 3, 1, 0, 0, 0).unwrap()
        );
        let stepped = parse_cron("*/20 * * * *").unwrap();
        assert_eq!(
            stepped
                .next_after(Utc.with_ymd_and_hms(2026, 1, 1, 10, 40, 0).unwrap())
                .unwrap(),
            Utc.with_ymd_and_hms(2026, 1, 1, 11, 0, 0).unwrap()
        );
    }
}
