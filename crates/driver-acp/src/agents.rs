//! The per-agent quirks table: how each ACP agent is launched and where it bends the spec.
//! Everything else in this crate is generic ACP. Verified invocations are in docs/acp.md.

use auriga_protocol::{Policy, PolicyMode};
use serde_json::{Value, json};

/// How [`crate::AcpDriver::probe`] learns sign-in state and limits without spending tokens.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProbeKind {
    /// `agy --output-format json -p /usage`: a headless slash command, no model turn.
    AgyUsage,
    /// `grok models`: prints "You are logged in with grok.com." and the model list.
    GrokModels,
    /// The ACP `initialize` handshake only: the agent starts and answers. [unverified]
    Initialize,
}

/// How [`crate::AcpDriver`] adds input to a running turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Steer {
    /// Not possible: ACP allows one prompt at a time.
    Unsupported,
    /// A JSON-RPC request with `{sessionId, text}`, answered `{status: "queued"}`.
    Request(&'static str),
}

/// One ACP agent.
#[derive(Debug, Clone)]
pub struct Agent {
    /// Short name: `agy`, `grok`, … The provider id is `acp:<id>`.
    pub id: &'static str,
    /// The binary looked up on the login PATH.
    pub bin: &'static str,
    /// Extra environment set after auriga's own (stripping still applies first).
    pub env: &'static [(&'static str, &'static str)],
    /// Extra variables removed unless the session allows API keys.
    pub strip_env: &'static [&'static str],
    /// `_meta` sent with `initialize`.
    pub initialize_meta: Option<fn() -> Value>,
    /// `_meta` sent with `session/cancel`.
    pub cancel_meta: Option<fn() -> Value>,
    /// Send `_meta: {promptId, requestId}` with each prompt so the agent's own completion
    /// notification can be matched to it.
    pub prompt_id_meta: bool,
    /// `session/load` of an unknown id succeeds with no history replayed; treat an empty
    /// replay as a lost session.
    pub empty_load_is_lost: bool,
    /// An `allow_always` option is offered as `allow_for_session` only when its optionId is
    /// listed here (other allow-always options persist grants beyond the session). `None`:
    /// every allow_always option is session-scoped.
    pub session_allow_ids: Option<&'static [&'static str]>,
    /// A whole-turn reply that is exactly one of these texts is the agent reporting a
    /// sign-in problem as a message; the turn fails with `auth`.
    pub auth_replies: &'static [&'static str],
    /// The auth method to `authenticate` with when the agent answers -32000 (auth required).
    pub auth_method: Option<&'static str>,
    pub probe: ProbeKind,
    pub steer: Steer,
    /// Arguments for a session.
    pub args: fn(&Policy) -> Vec<String>,
    /// Session mode id for a policy, when the agent offers `modes` (first available wins).
    pub mode_ids: fn(PolicyMode) -> &'static [&'static str],
}

impl Agent {
    pub fn provider(&self) -> String {
        format!("acp:{}", self.id)
    }
}

fn default_mode_ids(mode: PolicyMode) -> &'static [&'static str] {
    // auriga's policy answers what the agent asks, so the agent should ask: its own
    // automatic mode only for `auto`.
    match mode {
        PolicyMode::Auto => &["auto", "default"],
        _ => &["default", "ask"],
    }
}

fn agy_args(_: &Policy) -> Vec<String> {
    vec!["acp".into()]
}

fn grok_args(policy: &Policy) -> Vec<String> {
    // argv overrides the user's grok config, so `always approve` there cannot leak into a
    // session that should ask. `full` also runs in `default`: auriga allows the requests
    // itself so `always_ask` still holds.
    let mode = match policy.mode {
        PolicyMode::Auto => "auto",
        _ => "default",
    };
    let mut a: Vec<String> = vec!["--permission-mode".into(), mode.into()];
    for d in &policy.allow_dirs {
        a.extend(["--add-dir".into(), d.clone()]);
    }
    if !policy.network {
        a.push("--disable-web-search".into());
    }
    a.extend(["agent".into(), "stdio".into()]);
    a
}

fn opencode_args(_: &Policy) -> Vec<String> {
    vec!["acp".into()]
}

fn gemini_args(_: &Policy) -> Vec<String> {
    vec!["--experimental-acp".into()]
}

/// Google Antigravity CLI, verified on 1.4.12.
pub const AGY: Agent = Agent {
    id: "agy",
    bin: "agy",
    env: &[("AGY_CLI_DISABLE_AUTO_UPDATE", "true")],
    strip_env: &[
        "GOOGLE_APPLICATION_CREDENTIALS",
        "GOOGLE_GENAI_USE_VERTEXAI",
    ],
    initialize_meta: None,
    cancel_meta: None,
    prompt_id_meta: false,
    empty_load_is_lost: true,
    session_allow_ids: None,
    auth_replies: &["⚠ Verification Required"],
    auth_method: None,
    probe: ProbeKind::AgyUsage,
    steer: Steer::Unsupported,
    args: agy_args,
    mode_ids: default_mode_ids,
};

/// xAI Grok Build CLI, verified on 1.0.70.
pub const GROK: Agent = Agent {
    id: "grok",
    bin: "grok",
    env: &[("GROK_DISABLE_AUTOUPDATER", "1")],
    strip_env: &[],
    // The generic client type silently denies what the auto classifier refuses; as an
    // extension grok asks instead.
    initialize_meta: Some(|| json!({ "clientType": "extension" })),
    cancel_meta: Some(|| json!({ "cancelTrigger": "ctrl_c" })),
    prompt_id_meta: true,
    empty_load_is_lost: false,
    // "Yes, allow all edits during this session". The bash "don't ask again" option
    // persists a project grant.
    session_allow_ids: Some(&["allow-edits-session"]),
    auth_replies: &[],
    auth_method: Some("cached_token"),
    probe: ProbeKind::GrokModels,
    steer: Steer::Request("_x.ai/interject"),
    args: grok_args,
    mode_ids: default_mode_ids,
};

/// opencode (`opencode acp`). Handshake verified on 1.17.11; turns [unverified].
pub const OPENCODE: Agent = Agent {
    id: "opencode",
    bin: "opencode",
    env: &[],
    strip_env: &[],
    initialize_meta: None,
    cancel_meta: None,
    prompt_id_meta: false,
    empty_load_is_lost: false,
    session_allow_ids: None,
    auth_replies: &[],
    auth_method: None,
    probe: ProbeKind::Initialize,
    steer: Steer::Unsupported,
    args: opencode_args,
    mode_ids: default_mode_ids,
};

/// Gemini CLI (`gemini --experimental-acp`). Not installed here: [unverified].
pub const GEMINI: Agent = Agent {
    id: "gemini",
    bin: "gemini",
    env: &[],
    strip_env: &[
        "GOOGLE_APPLICATION_CREDENTIALS",
        "GOOGLE_GENAI_USE_VERTEXAI",
    ],
    initialize_meta: None,
    cancel_meta: None,
    prompt_id_meta: false,
    empty_load_is_lost: false,
    session_allow_ids: None,
    auth_replies: &[],
    auth_method: None,
    probe: ProbeKind::Initialize,
    steer: Steer::Unsupported,
    args: gemini_args,
    mode_ids: default_mode_ids,
};

/// Every agent this build knows.
pub const ALL: [&Agent; 4] = [&AGY, &GROK, &OPENCODE, &GEMINI];

/// A plain ACP agent with no quirks, launched as `bin args…` (tests, unknown agents).
pub fn plain(id: &'static str, bin: &'static str, args: fn(&Policy) -> Vec<String>) -> Agent {
    Agent {
        id,
        bin,
        env: &[],
        strip_env: &[],
        initialize_meta: None,
        cancel_meta: None,
        prompt_id_meta: false,
        empty_load_is_lost: false,
        session_allow_ids: None,
        auth_replies: &[],
        auth_method: None,
        probe: ProbeKind::Initialize,
        steer: Steer::Unsupported,
        args,
        mode_ids: default_mode_ids,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grok_args_pin_the_permission_mode() {
        let ask = grok_args(&Policy::ask());
        assert_eq!(ask, ["--permission-mode", "default", "agent", "stdio"]);
        let mut p = Policy::with_mode(PolicyMode::Auto);
        p.network = false;
        p.allow_dirs.push("/x".into());
        assert_eq!(
            grok_args(&p),
            [
                "--permission-mode",
                "auto",
                "--add-dir",
                "/x",
                "--disable-web-search",
                "agent",
                "stdio"
            ]
        );
        assert_eq!(
            grok_args(&Policy::with_mode(PolicyMode::Full))[1],
            "default"
        );
    }

    #[test]
    fn providers_are_prefixed() {
        assert_eq!(AGY.provider(), "acp:agy");
        assert!(ALL.iter().all(|a| a.provider().starts_with("acp:")));
    }
}
