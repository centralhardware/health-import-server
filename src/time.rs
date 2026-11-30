use chrono::{DateTime, NaiveDate, NaiveDateTime, TimeZone, Utc};

/// Health Auto Export writes `yyyy-MM-dd HH:mm:ss Z` almost everywhere and
/// ISO 8601 for state of mind. Values without an offset are taken as UTC.
pub fn parse(value: &str) -> Option<DateTime<Utc>> {
    let value = value.trim();
    if let Ok(t) = DateTime::parse_from_str(value, "%Y-%m-%d %H:%M:%S %z") {
        return Some(t.with_timezone(&Utc));
    }
    if let Ok(t) = DateTime::parse_from_rfc3339(value) {
        return Some(t.with_timezone(&Utc));
    }
    if let Ok(t) = NaiveDateTime::parse_from_str(value, "%Y-%m-%d %H:%M:%S") {
        return Some(t.and_utc());
    }
    NaiveDate::parse_from_str(value, "%Y-%m-%d")
        .ok()
        .and_then(|d| d.and_hms_opt(0, 0, 0))
        .map(|t| t.and_utc())
}

pub fn parse_opt(value: Option<&String>) -> Option<DateTime<Utc>> {
    value.and_then(|v| parse(v))
}

pub fn from_epoch_seconds(secs: f64) -> Option<DateTime<Utc>> {
    let nanos = (secs * 1e9).round();
    if !nanos.is_finite() {
        return None;
    }
    Some(Utc.timestamp_nanos(nanos as i64))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats() {
        let expected = Utc.with_ymd_and_hms(2024, 2, 6, 22, 30, 0).unwrap();
        assert_eq!(parse("2024-02-06 14:30:00 -0800"), Some(expected));
        assert_eq!(parse("2024-02-06T22:30:00Z"), Some(expected));
        assert_eq!(parse("2024-02-06 22:30:00"), Some(expected));
        assert_eq!(
            parse("2024-02-06"),
            Some(Utc.with_ymd_and_hms(2024, 2, 6, 0, 0, 0).unwrap())
        );
        assert_eq!(parse("garbage"), None);
    }

    #[test]
    fn epoch() {
        let t = from_epoch_seconds(1707258600.5).unwrap();
        assert_eq!(t.timestamp_millis(), 1707258600500);
    }
}
