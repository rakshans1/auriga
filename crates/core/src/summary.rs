//! A text summary of a session's recorded turns, used to seed a fresh native session when the
//! provider cannot resume the old one.

use auriga_protocol::{Event, EventBody, ItemBody, TurnId};

const PER_ENTRY: usize = 1500;
const TOTAL: usize = 12_000;

/// Build the preamble from recorded events. Newest turns win when the budget runs out.
pub fn from_events(events: &[Event]) -> Option<String> {
    let mut turns: Vec<(Option<TurnId>, String, Vec<String>)> = Vec::new();
    for e in events {
        match &e.body {
            EventBody::TurnStarted { input } => {
                turns.push((e.turn.clone(), input.text.clone(), Vec::new()));
            }
            EventBody::ItemCompleted { item } => {
                if let ItemBody::Message { text } = &item.body
                    && item.parent.is_none()
                    && let Some(t) = turns.iter_mut().rev().find(|t| t.0 == e.turn)
                {
                    t.2.push(text.clone());
                }
            }
            _ => {}
        }
    }
    if turns.is_empty() {
        return None;
    }
    let mut blocks: Vec<String> = Vec::new();
    let mut used = 0;
    for (_, input, replies) in turns.iter().rev() {
        let mut b = format!("User: {}\n", clip(input, PER_ENTRY));
        let reply = replies.join("\n");
        if !reply.trim().is_empty() {
            b.push_str(&format!("Assistant: {}\n", clip(&reply, PER_ENTRY)));
        }
        if used + b.len() > TOTAL {
            break;
        }
        used += b.len();
        blocks.push(b);
    }
    blocks.reverse();
    Some(format!(
        "This conversation continues an earlier session that could not be resumed. \
         Summary of the earlier turns, oldest first:\n\n{}\n---\n\n",
        blocks.join("\n")
    ))
}

fn clip(s: &str, max: usize) -> String {
    let s = s.trim();
    if s.len() <= max {
        return s.to_owned();
    }
    let mut end = max;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…", &s[..end])
}

#[cfg(test)]
mod tests {
    use super::*;
    use auriga_protocol::*;

    fn ev(turn: &str, body: EventBody) -> Event {
        Event {
            cursor: 0,
            session: "s".into(),
            seq: 0,
            turn: Some(turn.into()),
            at: String::new(),
            body,
        }
    }

    #[test]
    fn summarises_inputs_and_replies() {
        let events = vec![
            ev(
                "t1",
                EventBody::TurnStarted {
                    input: Input::text("create hello.txt"),
                },
            ),
            ev(
                "t1",
                EventBody::ItemCompleted {
                    item: Item::new(
                        "m1",
                        ItemStatus::Completed,
                        ItemBody::Message {
                            text: "Done.".into(),
                        },
                    ),
                },
            ),
            ev(
                "t2",
                EventBody::TurnStarted {
                    input: Input::text("now delete it"),
                },
            ),
        ];
        let s = from_events(&events).unwrap();
        assert!(s.contains("User: create hello.txt\nAssistant: Done.\n"));
        assert!(s.contains("User: now delete it\n"));
        assert!(s.find("create hello").unwrap() < s.find("now delete").unwrap());
        assert!(from_events(&[]).is_none());
    }
}
