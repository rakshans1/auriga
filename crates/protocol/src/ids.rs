use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::fmt;

macro_rules! string_id {
    ($(#[$meta:meta])* $name:ident) => {
        $(#[$meta])*
        #[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize, JsonSchema)]
        #[serde(transparent)]
        pub struct $name(pub String);

        impl $name {
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }

        impl From<&str> for $name {
            fn from(s: &str) -> Self {
                Self(s.to_owned())
            }
        }

        impl From<String> for $name {
            fn from(s: String) -> Self {
                Self(s)
            }
        }
    };
}

string_id!(
    /// An auriga session (`ses_…`). Stable across process restarts and resumes.
    SessionId
);
string_id!(
    /// A turn within a session (`turn_…`).
    TurnId
);
string_id!(
    /// An item within a turn. Unique within its session.
    ItemId
);
string_id!(
    /// A pending approval or question (`req_…`). Answers to any id that is not the
    /// currently pending one are rejected with `stale_request`.
    RequestId
);
string_id!(
    /// A provider: `claude`, `codex`, or `acp:<agent>` (for example `acp:agy`).
    ProviderId
);
string_id!(
    /// An account of a provider. `default` is the CLI's own config directory.
    AccountId
);
string_id!(
    /// A live `events.subscribe` subscription on one connection (`sub_…`).
    SubscriptionId
);
