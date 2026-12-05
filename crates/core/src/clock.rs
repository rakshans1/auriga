//! Timestamps and ids.

use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

/// Now, RFC 3339 UTC with milliseconds (`2026-12-05T12:46:56.787Z`).
pub fn now() -> String {
    format_utc(OffsetDateTime::now_utc())
}

/// A unix timestamp (seconds) as RFC 3339 UTC.
pub fn from_unix(secs: i64) -> Option<String> {
    OffsetDateTime::from_unix_timestamp(secs)
        .ok()
        .map(format_utc)
}

/// Parse RFC 3339 into unix seconds.
pub fn to_unix(s: &str) -> Option<i64> {
    OffsetDateTime::parse(s, &Rfc3339)
        .ok()
        .map(|t| t.unix_timestamp())
}

fn format_utc(t: OffsetDateTime) -> String {
    let t = t.to_offset(time::UtcOffset::UTC);
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:03}Z",
        t.year(),
        u8::from(t.month()),
        t.day(),
        t.hour(),
        t.minute(),
        t.second(),
        t.millisecond()
    )
}

const CROCKFORD: &[u8; 32] = b"0123456789abcdefghjkmnpqrstvwxyz";

/// A time-ordered id: `prefix_` + 26 lowercase Crockford base32 chars (a UUIDv7).
pub fn new_id(prefix: &str) -> String {
    let v = uuid::Uuid::now_v7().as_u128();
    let mut out = String::with_capacity(prefix.len() + 27);
    out.push_str(prefix);
    out.push('_');
    for i in (0..26).rev() {
        let idx = ((v >> (i * 5)) & 0x1f) as usize;
        out.push(CROCKFORD[idx] as char);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats() {
        assert_eq!(from_unix(1796626800).unwrap(), "2026-12-07T07:00:00.000Z");
        assert_eq!(to_unix("2026-12-07T07:00:00.000Z"), Some(1796626800));
        let a = new_id("ses");
        let b = new_id("ses");
        assert_eq!(a.len(), 30);
        assert!(a.starts_with("ses_"));
        assert_ne!(a, b);
    }
}
