//! Parsing of run lengths such as `30m`, `6h` or `1h30m`.

use std::time::Duration;

/// A run length that could not be read.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error("invalid duration {0:?}: use units d, h, m, s, ms, for example 90s, 30m, 6h or 1h30m")]
pub struct DurationError(String);

/// Parses a sequence of `<number><unit>` terms; a bare number means seconds.
///
/// # Errors
///
/// [`DurationError`] on an empty string, a missing number, or an unknown unit.
pub fn parse_duration(text: &str) -> Result<Duration, DurationError> {
    let invalid = || DurationError(text.to_string());
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Err(invalid());
    }
    if let Ok(seconds) = trimmed.parse::<u64>() {
        return Ok(Duration::from_secs(seconds));
    }
    let mut total = Duration::ZERO;
    let mut rest = trimmed;
    while !rest.is_empty() {
        let digits = rest.find(|c: char| !c.is_ascii_digit()).unwrap_or(0);
        if digits == 0 {
            return Err(invalid());
        }
        let amount: u64 = rest[..digits].parse().map_err(|_| invalid())?;
        rest = &rest[digits..];
        let unit_len = rest
            .find(|c: char| c.is_ascii_digit())
            .unwrap_or(rest.len());
        let term = match &rest[..unit_len] {
            "d" => Duration::from_secs(amount.checked_mul(86_400).ok_or_else(invalid)?),
            "h" => Duration::from_secs(amount.checked_mul(3_600).ok_or_else(invalid)?),
            "m" => Duration::from_secs(amount.checked_mul(60).ok_or_else(invalid)?),
            "s" => Duration::from_secs(amount),
            "ms" => Duration::from_millis(amount),
            _ => return Err(invalid()),
        };
        total = total.checked_add(term).ok_or_else(invalid)?;
        rest = &rest[unit_len..];
    }
    Ok(total)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_units() {
        assert_eq!(parse_duration("30m"), Ok(Duration::from_secs(1800)));
        assert_eq!(parse_duration("6h"), Ok(Duration::from_secs(21_600)));
        assert_eq!(parse_duration("340m"), Ok(Duration::from_secs(20_400)));
        assert_eq!(parse_duration("90s"), Ok(Duration::from_secs(90)));
        assert_eq!(parse_duration("250ms"), Ok(Duration::from_millis(250)));
        assert_eq!(parse_duration("1d"), Ok(Duration::from_secs(86_400)));
    }

    #[test]
    fn test_combined() {
        assert_eq!(parse_duration("1h30m"), Ok(Duration::from_secs(5400)));
        assert_eq!(parse_duration("2m10s"), Ok(Duration::from_secs(130)));
    }

    #[test]
    fn test_bare_seconds() {
        assert_eq!(parse_duration("45"), Ok(Duration::from_secs(45)));
    }

    #[test]
    fn test_rejects_junk() {
        for bad in ["", "m", "10x", "h5", "1.5h", "-3s", "5 m", "10mm"] {
            assert!(parse_duration(bad).is_err(), "{bad:?} must not parse");
        }
    }
}
