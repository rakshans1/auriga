//! Pure parsers for what each agent's CLI says about sign-in, plan and limits.

use crate::mapper::classify_text;
use auriga_protocol::*;
use serde_json::Value;

/// The first token of `--version` output that starts with a digit (`grok 1.0.70 (…)` → `1.0.70`).
pub fn parse_version(out: &str) -> Option<String> {
    out.split_whitespace()
        .find(|w| w.starts_with(|c: char| c.is_ascii_digit()))
        .map(str::to_owned)
}

/// What a probe learned.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Signed {
    pub signed_in: bool,
    pub plan: Option<String>,
    pub models: Vec<String>,
    pub limits: Option<RateLimit>,
    pub failure: Option<Failure>,
}

/// `agy --output-format json -p /usage`. On success the reply carries usage buckets per model
/// group; on failure `status: "ERROR"` and an `error` text.
pub fn agy_usage(stdout: &str) -> Signed {
    let v: Value = match stdout.lines().rev().find_map(|l| {
        serde_json::from_str::<Value>(l.trim())
            .ok()
            .filter(Value::is_object)
    }) {
        Some(v) => v,
        None => {
            return Signed {
                failure: Some(Failure::new(
                    FailureClass::ProviderError,
                    "agy printed no usage JSON",
                )),
                ..Default::default()
            };
        }
    };
    if v.get("status").and_then(Value::as_str) != Some("SUCCESS") {
        let err = v
            .get("error")
            .and_then(Value::as_str)
            .unwrap_or("agy /usage failed");
        let f = classify_text(err, None);
        return Signed {
            signed_in: false,
            failure: Some(f),
            ..Default::default()
        };
    }
    let groups = v
        .pointer("/command/data/groups")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    // The Gemini group is agy's own; otherwise the first group with buckets.
    let group = groups
        .iter()
        .find(|g| {
            g.get("name")
                .and_then(Value::as_str)
                .is_some_and(|n| n.to_lowercase().contains("gemini"))
        })
        .or_else(|| groups.first());
    let windows: Vec<RateWindow> = group
        .and_then(|g| g.get("buckets"))
        .and_then(Value::as_array)
        .map(|b| b.iter().filter_map(agy_window).collect())
        .unwrap_or_default();
    let limits = (!windows.is_empty()).then(|| RateLimit {
        limit_status: worst(&windows),
        windows,
    });
    Signed {
        signed_in: true,
        limits,
        ..Default::default()
    }
}

fn agy_window(b: &Value) -> Option<RateWindow> {
    let window = match b.get("window").and_then(Value::as_str)? {
        "5h" => "five_hour".to_owned(),
        "weekly" => "seven_day".to_owned(),
        other => other.to_owned(),
    };
    let remaining = b.get("remaining_fraction").and_then(Value::as_f64);
    // Fractions; a value above 1 is already a percent.
    let used = remaining.map(|r| {
        if r > 1.0 {
            100.0 - r
        } else {
            (1.0 - r) * 100.0
        }
    });
    let used = used.map(|u| u.round().clamp(0.0, 100.0));
    Some(RateWindow {
        window,
        status: status_for(used),
        used_percent: used,
        reset_at: b
            .get("reset_time")
            .and_then(Value::as_str)
            .map(str::to_owned),
    })
}

fn status_for(used: Option<f64>) -> RateLimitStatus {
    match used {
        Some(u) if u >= 100.0 => RateLimitStatus::Rejected,
        Some(u) if u >= 90.0 => RateLimitStatus::Warning,
        _ => RateLimitStatus::Allowed,
    }
}

fn worst(w: &[RateWindow]) -> RateLimitStatus {
    let rank = |s: RateLimitStatus| match s {
        RateLimitStatus::Allowed => 0,
        RateLimitStatus::Warning => 1,
        RateLimitStatus::Rejected => 2,
    };
    w.iter()
        .map(|w| w.status)
        .max_by_key(|s| rank(*s))
        .unwrap_or(RateLimitStatus::Allowed)
}

/// `grok models`: exits 0 either way; sign-in is in the text.
pub fn grok_models(stdout: &str) -> Signed {
    let l = stdout.to_lowercase();
    let models: Vec<String> = stdout
        .lines()
        .filter_map(|line| {
            let t = line.trim_start();
            let rest = t.strip_prefix("* ").or_else(|| t.strip_prefix("- "))?;
            rest.split_whitespace().next().map(str::to_owned)
        })
        .collect();
    if l.contains("you are logged in") {
        Signed {
            signed_in: true,
            models,
            ..Default::default()
        }
    } else {
        let msg = if l.contains("not authenticated") || l.contains("not logged in") {
            "grok is not signed in; run `grok login`"
        } else {
            "grok did not report a sign-in; run `grok login`"
        };
        Signed {
            signed_in: false,
            models,
            failure: Some(Failure::new(FailureClass::Auth, msg)),
            ..Default::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn versions() {
        assert_eq!(parse_version("1.4.12\n").as_deref(), Some("1.4.12"));
        assert_eq!(
            parse_version("grok 1.0.70 (f50904eaee6c)").as_deref(),
            Some("1.0.70")
        );
        assert_eq!(parse_version("nothing"), None);
    }

    #[test]
    fn agy_usage_success_shape_from_frnk() {
        // Shape of frnk's tests/fixtures/usage/agy_full.json [unverified on this machine:
        // the account here fails the eligibility check].
        let s = agy_usage(
            r#"{"status":"SUCCESS","command":{"name":"usage","data":{"groups":[
            {"name":"Gemini Models","buckets":[
             {"id":"gemini-weekly","window":"weekly","remaining_fraction":0.97,"reset_time":"2026-09-13T09:09:53Z"},
             {"id":"gemini-5h","window":"5h","remaining_fraction":0.05,"reset_time":"2026-09-10T14:00:00Z"}]},
            {"name":"Claude and GPT models","buckets":[{"id":"3p-weekly","window":"weekly","remaining_fraction":0.5}]}]}}}"#
                .replace('\n', " ")
                .as_str(),
        );
        assert!(s.signed_in);
        let l = s.limits.unwrap();
        assert_eq!(l.limit_status, RateLimitStatus::Warning);
        assert_eq!(l.windows[0].window, "seven_day");
        assert_eq!(l.windows[0].used_percent, Some(3.0));
        assert_eq!(l.windows[1].window, "five_hour");
        assert_eq!(l.windows[1].used_percent, Some(95.0));
        assert_eq!(
            l.windows[1].reset_at.as_deref(),
            Some("2026-09-10T14:00:00Z")
        );
    }

    #[test]
    fn grok_models_parses() {
        let s = grok_models(
            "You are logged in with grok.com.\n\nDefault model: grok-4.7\n\nAvailable models:\n  * grok-4.7 (default)\n  - grok-4.5\n",
        );
        assert!(s.signed_in);
        assert_eq!(s.models, ["grok-4.7", "grok-4.5"]);
        let out = grok_models("Not authenticated.\n");
        assert!(!out.signed_in);
        assert_eq!(out.failure.unwrap().class, FailureClass::Auth);
    }
}
