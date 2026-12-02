//! Wire formats shared by the REST bodies: PostgreSQL LSN strings and
//! RFC 3339 UTC timestamps.
use serde_json::Value;

/// Latest second a four-digit year can hold: 9999-12-31T23:59:59Z.
const MAX_RFC3339_SECS: u64 = 253_402_300_799;

/// An LSN as PostgreSQL prints it (`%X/%X`): upper-case hex, no padding.
pub(crate) fn lsn_string(v: u64) -> String {
    format!("{:X}/{:X}", v >> 32, v & 0xFFFF_FFFF)
}

/// [`lsn_string`] as a JSON string, or null when the LSN is unknown.
pub(crate) fn lsn_opt(v: Option<u64>) -> Value {
    v.map_or(Value::Null, |v| Value::String(lsn_string(v)))
}

/// Unix seconds as `YYYY-MM-DDTHH:MM:SSZ`. Values past year 9999 are clamped
/// to 9999-12-31T23:59:59Z so the result is always a string of that shape.
pub(crate) fn rfc3339_utc(secs: u64) -> String {
    let secs = secs.min(MAX_RFC3339_SECS);
    let days = (secs / 86_400) as i64;
    let rem = secs % 86_400;
    // Civil date from days since 1970-01-01 (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        rem / 3_600,
        rem % 3_600 / 60,
        rem % 60
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lsn_strings_use_the_postgres_notation() {
        assert_eq!(lsn_string(0), "0/0");
        assert_eq!(lsn_string(12345), "0/3039");
        assert_eq!(lsn_string(0x300_0060), "0/3000060");
        assert_eq!(lsn_string((1 << 32) + 0xAB), "1/AB");
        assert_eq!(lsn_string(u64::MAX), "FFFFFFFF/FFFFFFFF");
    }

    #[test]
    fn lsn_opt_is_null_when_unknown() {
        assert_eq!(lsn_opt(None), Value::Null);
        assert_eq!(lsn_opt(Some(12345)), Value::String("0/3039".into()));
    }

    #[test]
    fn rfc3339_known_instants() {
        assert_eq!(rfc3339_utc(0), "1970-01-01T00:00:00Z");
        assert_eq!(rfc3339_utc(1_700_000_000), "2023-11-14T22:13:20Z");
        assert_eq!(rfc3339_utc(1_795_674_029), "2026-11-26T06:20:29Z");
        assert_eq!(rfc3339_utc(951_782_400), "2000-02-29T00:00:00Z");
        assert_eq!(rfc3339_utc(86_399), "1970-01-01T23:59:59Z");
    }

    #[test]
    fn rfc3339_clamps_huge_values() {
        assert_eq!(rfc3339_utc(MAX_RFC3339_SECS), "9999-12-31T23:59:59Z");
        assert_eq!(rfc3339_utc(u64::MAX), "9999-12-31T23:59:59Z");
    }
}
