//! JSON Schema for the protocol: one document whose `$defs` hold every public type.

use crate::rpc::*;
use crate::*;
use schemars::{JsonSchema, SchemaGenerator, generate::SchemaSettings};
use serde_json::{Map, Value, json};

/// The whole protocol as one JSON Schema document (draft 2020-12).
pub fn protocol_schema() -> Value {
    let mut generator = SchemaGenerator::new(SchemaSettings::draft2020_12());
    macro_rules! add {
        ($($t:ty),* $(,)?) => {{
            let mut roots = Map::new();
            $(
                let s = generator.subschema_for::<$t>();
                roots.insert(<$t as JsonSchema>::schema_name().into_owned(), s.to_value());
            )*
            roots
        }};
    }
    let roots = add!(
        Event,
        EventBody,
        Item,
        ItemBody,
        Request,
        Decision,
        Failure,
        FailureClass,
        SessionInfo,
        SessionState,
        Policy,
        Input,
        RpcError,
        EventNotification,
        ProvidersListResult,
        ProbeParams,
        Probe,
        AccountsListParams,
        AccountsListResult,
        AccountsAddParams,
        Account,
        SessionCreateParams,
        SessionImportParams,
        ImportRef,
        ImportResult,
        SessionCreateResult,
        SessionRef,
        SessionClearParams,
        SessionConfigureParams,
        SessionListParams,
        SessionListResult,
        SessionDetail,
        TurnStartParams,
        TurnSteerParams,
        TurnInterruptParams,
        TurnStartResult,
        InterruptResult,
        RespondParams,
        RespondResult,
        RequestRef,
        RequestDetail,
        SubscribeParams,
        SubscribeResult,
        UnsubscribeParams,
        OkResult,
        EventsReadParams,
        EventsReadResult,
        UsageParams,
        UsageResult,
        StopAllResult,
        DaemonStatus,
    );
    let defs: Map<String, Value> = generator.take_definitions(true).into_iter().collect();
    let methods: Vec<Value> = METHODS
        .iter()
        .map(|(name, params, result, doc)| {
            json!({ "method": name, "params": params, "result": result, "doc": doc })
        })
        .collect();
    json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$id": "https://github.com/rakshans1/auriga/schema/auriga.schema.json",
        "title": "auriga protocol",
        "x-protocol-version": PROTOCOL_VERSION,
        "x-methods": methods,
        "x-roots": roots.keys().collect::<Vec<_>>(),
        "$defs": defs,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schema_has_every_method_type() {
        let s = protocol_schema();
        let defs = s["$defs"].as_object().unwrap();
        for (_, params, result, _) in METHODS {
            for t in [params, result] {
                if *t != "-" {
                    assert!(defs.contains_key(*t), "missing {t} in $defs");
                }
            }
        }
    }
}
