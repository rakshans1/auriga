//! Approval policy, the same for every provider.
//!
//! A driver maps the policy onto the provider's own modes (Claude permission mode, Codex
//! approval/sandbox policy). What still reaches auriga as a request goes through
//! [`auto_decision`]: some requests the policy answers itself; the rest wait for a person.
//! `always_ask` command prefixes are never auto-answered.

use auriga_protocol::{ApprovalKind, Ask, Decision, Policy, PolicyMode};
use std::path::{Component, Path, PathBuf};

/// Commands that are always asked, whatever the mode: anything that publishes or sends.
pub const DEFAULT_ALWAYS_ASK: &[&str] = &[
    "git push",
    "gh pr create",
    "gh pr merge",
    "gh release create",
    "gh issue create",
    "npm publish",
    "cargo publish",
];

/// The policy with auriga's default `always_ask` prefixes merged in, unless the session runs in
/// one of Claude's own permission modes.
pub fn effective(policy: &Policy) -> Policy {
    let mut p = policy.clone();
    if p.claude_permission_mode.is_some() {
        return p;
    }
    for d in DEFAULT_ALWAYS_ASK {
        if !p.always_ask.iter().any(|a| a == d) {
            p.always_ask.push((*d).to_owned());
        }
    }
    p
}

/// Whether any simple command inside `command` starts with an `always_ask` prefix.
/// Splits on `;`, `&&`, `||`, `|` and newlines; prefixes match whole words.
pub fn matches_always_ask(policy: &Policy, command: &str) -> bool {
    command
        .split(['\n', ';', '|', '&'])
        .map(|seg| seg.trim().trim_start_matches(['(', '{', ' ']))
        .map(strip_env_assignments)
        .any(|seg| {
            policy.always_ask.iter().any(|prefix| {
                let prefix = prefix.trim();
                !prefix.is_empty()
                    && seg.starts_with(prefix)
                    && seg[prefix.len()..]
                        .chars()
                        .next()
                        .is_none_or(char::is_whitespace)
            })
        })
}

/// `FOO=1 BAR=2 git push` → `git push`.
fn strip_env_assignments(seg: &str) -> &str {
    let mut rest = seg;
    loop {
        let word_end = rest.find(char::is_whitespace).unwrap_or(rest.len());
        let word = &rest[..word_end];
        if word.contains('=') && !word.starts_with('=') && word_end < rest.len() {
            rest = rest[word_end..].trim_start();
        } else {
            return rest;
        }
    }
}

/// The decision the policy makes on its own, or `None` to ask a person.
pub fn auto_decision(policy: &Policy, ask: &Ask, cwd: &Path) -> Option<Decision> {
    let Ask::Approval(a) = ask else {
        return None; // questions always go to a person
    };
    // Claude asked although its own mode decides: one of its rules or hooks wants a person.
    if policy.claude_permission_mode.is_some() {
        return None;
    }
    if let Some(cmd) = a.input.get("command").and_then(|c| c.as_str())
        && matches_always_ask(policy, cmd)
    {
        return None;
    }
    match (policy.mode, a.approval_kind) {
        (PolicyMode::Full, _) => Some(Decision::Allow),
        (PolicyMode::AutoEdits | PolicyMode::Auto, ApprovalKind::File) => {
            let path = a
                .input
                .get("file_path")
                .or_else(|| a.input.get("notebook_path"))
                .or_else(|| a.input.get("path"))
                .and_then(|p| p.as_str())?;
            inside_allowed(policy, cwd, Path::new(path)).then_some(Decision::Allow)
        }
        _ => None,
    }
}

/// Whether `path` is inside cwd or one of `allow_dirs` (lexically; `..` is resolved).
pub fn inside_allowed(policy: &Policy, cwd: &Path, path: &Path) -> bool {
    let abs = normalize(&cwd.join(path));
    std::iter::once(cwd.to_path_buf())
        .chain(policy.allow_dirs.iter().map(PathBuf::from))
        .map(|d| normalize(&d))
        .any(|d| {
            abs.starts_with(&d)
                || abs.starts_with(strip_private(&d))
                || strip_private(&abs).starts_with(&d)
        })
}

fn normalize(p: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for c in p.components() {
        match c {
            Component::ParentDir => {
                out.pop();
            }
            Component::CurDir => {}
            other => out.push(other.as_os_str()),
        }
    }
    out
}

/// macOS: `/private/tmp/x` and `/tmp/x` are the same place.
fn strip_private(p: &Path) -> PathBuf {
    p.strip_prefix("/private")
        .map(|r| Path::new("/").join(r))
        .unwrap_or_else(|_| p.to_path_buf())
}

#[cfg(test)]
mod tests {
    use super::*;
    use auriga_protocol::Approval;
    use serde_json::json;

    fn approval(kind: ApprovalKind, input: serde_json::Value) -> Ask {
        Ask::Approval(Approval {
            approval_kind: kind,
            title: "t".into(),
            detail: None,
            tool_name: "X".into(),
            input,
            item_id: None,
            blocked_path: None,
            reason: None,
            session_updates: Vec::new(),
        })
    }

    #[test]
    fn always_ask_matches_words_inside_compound_commands() {
        let p = effective(&Policy::ask());
        assert!(matches_always_ask(&p, "git push origin main"));
        assert!(matches_always_ask(&p, "cargo test && git push"));
        assert!(matches_always_ask(&p, "GIT_TRACE=1 git push"));
        assert!(matches_always_ask(&p, "gh pr create --fill"));
        assert!(!matches_always_ask(&p, "git pushd"));
        assert!(!matches_always_ask(&p, "echo git push"));
        assert!(!matches_always_ask(&p, "git status"));
    }

    #[test]
    fn full_allows_everything_but_always_ask() {
        let p = effective(&Policy::with_mode(PolicyMode::Full));
        let cwd = Path::new("/w");
        let ok = approval(ApprovalKind::Command, json!({"command": "rm -rf build"}));
        assert_eq!(auto_decision(&p, &ok, cwd), Some(Decision::Allow));
        let push = approval(ApprovalKind::Command, json!({"command": "git push"}));
        assert_eq!(auto_decision(&p, &push, cwd), None);
    }

    #[test]
    fn claudes_own_mode_adds_nothing_and_answers_nothing() {
        let mut p = Policy::with_mode(PolicyMode::Full);
        p.claude_permission_mode = Some(auriga_protocol::ClaudePermissionMode::BypassPermissions);
        let p = effective(&p);
        assert!(p.always_ask.is_empty());
        for kind in [ApprovalKind::Command, ApprovalKind::File] {
            let ask = approval(kind, json!({"command": "ls", "file_path": "/w/a"}));
            assert_eq!(auto_decision(&p, &ask, Path::new("/w")), None);
        }
    }

    #[test]
    fn auto_edits_allows_files_inside_cwd_and_allow_dirs_only() {
        let mut p = effective(&Policy::with_mode(PolicyMode::AutoEdits));
        p.allow_dirs.push("/extra".into());
        let cwd = Path::new("/private/tmp/w");
        let inside = approval(ApprovalKind::File, json!({"file_path": "/tmp/w/a.txt"}));
        let rel = approval(ApprovalKind::File, json!({"file_path": "sub/a.txt"}));
        let extra = approval(ApprovalKind::File, json!({"file_path": "/extra/b"}));
        let escape = approval(
            ApprovalKind::File,
            json!({"file_path": "/private/tmp/w/../x"}),
        );
        let cmd = approval(ApprovalKind::Command, json!({"command": "ls"}));
        assert_eq!(auto_decision(&p, &inside, cwd), Some(Decision::Allow));
        assert_eq!(auto_decision(&p, &rel, cwd), Some(Decision::Allow));
        assert_eq!(auto_decision(&p, &extra, cwd), Some(Decision::Allow));
        assert_eq!(auto_decision(&p, &escape, cwd), None);
        assert_eq!(auto_decision(&p, &cmd, cwd), None);
    }

    #[test]
    fn ask_asks() {
        let p = effective(&Policy::ask());
        let f = approval(ApprovalKind::File, json!({"file_path": "/w/a"}));
        assert_eq!(auto_decision(&p, &f, Path::new("/w")), None);
    }
}
