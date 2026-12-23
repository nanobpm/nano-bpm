//! The fragment format of a staged signal recipient output (#3611).
//!
//! A recipient whose output-mapping writes exceed one command's byte budget
//! journals them across commands ([`crate::Event::SignalOutputStaged`]). A
//! single variable can itself exceed the budget (one huge string, or one
//! context assembled by dotted targets), so the writes are not staged as
//! whole records: they are flattened into a stream of small
//! [`StagedToken`]s, where a long string (a variable name, a context key or
//! a string value) is cut into bounded [`StagedToken::Str`] /
//! [`StagedToken::StrMore`] pieces. Any token boundary is a valid chunk
//! boundary, so every chunk fits the budget whatever the shape of the data.
//! [`decode`] rebuilds the variable records at the commit marker. It is the
//! one canonical codec, shared by the engine's applier and the read model.
//!
//! Grammar (one record per variable):
//!
//! ```text
//! record := Record string value
//! value  := Scalar | string | ListStart value* End | MapStart (string value)* End
//! string := Str StrMore*
//! ```

use std::collections::BTreeMap;

use crate::event::Event;
use crate::model::Value;
pub use crate::state::types::StagedToken;
use crate::state::Key;

/// Flattens variable records into a token stream whose string pieces hold
/// at most `piece` bytes each (at least one character, so a piece always
/// progresses). `None` when a record is not a variable write: only variable
/// writes are staged (fail closed).
pub fn encode(records: &[Event], piece: usize) -> Option<Vec<StagedToken>> {
    let piece = piece.max(1);
    let mut out = Vec::new();
    for record in records {
        let (instance_key, scope_key, variables) = match record {
            Event::VariablesUpdated {
                instance_key,
                variables,
            } => (*instance_key, None, variables),
            Event::ScopedVariablesUpdated {
                instance_key,
                scope_key,
                variables,
            } => (*instance_key, Some(*scope_key), variables),
            _ => return None,
        };
        for (name, value) in variables {
            out.push(StagedToken::Record {
                instance_key,
                scope_key,
            });
            push_str(&mut out, name, piece);
            encode_value(&mut out, value, piece);
        }
    }
    Some(out)
}

/// Cuts `s` into pieces of at most `piece` bytes at character boundaries
/// (one character when a single one is wider).
fn push_str(out: &mut Vec<StagedToken>, s: &str, piece: usize) {
    let mut rest = s;
    let mut first = true;
    loop {
        let mut cut = rest.len().min(piece);
        while cut > 0 && !rest.is_char_boundary(cut) {
            cut -= 1;
        }
        if cut == 0 && !rest.is_empty() {
            cut = rest.chars().next().map_or(rest.len(), char::len_utf8);
        }
        let (head, tail) = rest.split_at(cut);
        out.push(if first {
            StagedToken::Str(head.to_owned())
        } else {
            StagedToken::StrMore(head.to_owned())
        });
        first = false;
        rest = tail;
        if rest.is_empty() {
            return;
        }
    }
}

enum EncodeFrame<'a> {
    List(std::slice::Iter<'a, Value>),
    Map(std::collections::btree_map::Iter<'a, String, Value>),
}

/// Emits one value, iteratively (no recursion over the value's depth).
fn encode_value(out: &mut Vec<StagedToken>, value: &Value, piece: usize) {
    let mut stack: Vec<EncodeFrame<'_>> = Vec::new();
    let mut next = Some(value);
    loop {
        if let Some(v) = next.take() {
            match v {
                Value::Str(s) => push_str(out, s, piece),
                Value::List(items) => {
                    out.push(StagedToken::ListStart);
                    stack.push(EncodeFrame::List(items.iter()));
                }
                Value::Map(entries) => {
                    out.push(StagedToken::MapStart);
                    stack.push(EncodeFrame::Map(entries.iter()));
                }
                scalar => out.push(StagedToken::Scalar(scalar.clone())),
            }
        }
        let Some(frame) = stack.last_mut() else {
            return;
        };
        match frame {
            EncodeFrame::List(items) => match items.next() {
                Some(item) => next = Some(item),
                None => {
                    stack.pop();
                    out.push(StagedToken::End);
                }
            },
            EncodeFrame::Map(entries) => match entries.next() {
                Some((key, item)) => {
                    push_str(out, key, piece);
                    next = Some(item);
                }
                None => {
                    stack.pop();
                    out.push(StagedToken::End);
                }
            },
        }
    }
}

enum DecodeFrame {
    List(Vec<Value>),
    Map(BTreeMap<String, Value>, Option<String>),
}

/// A record being rebuilt: its header, then its name once read.
struct OpenRecord {
    instance_key: Key,
    scope_key: Option<Key>,
    name: Option<String>,
}

/// Rebuilds the variable records [`encode`] flattened, one record per
/// variable, in stream order. `None` for a malformed stream (an orphaned
/// string piece, an unbalanced `End`, a truncated record): the stream is
/// only ever produced by [`encode`], so a malformed one is a defect, and
/// it is rejected whole rather than partly applied.
pub fn decode(tokens: &[StagedToken]) -> Option<Vec<Event>> {
    let mut out = Vec::new();
    let mut record: Option<OpenRecord> = None;
    let mut stack: Vec<DecodeFrame> = Vec::new();
    let mut text: Option<String> = None;
    for token in tokens {
        if let StagedToken::StrMore(more) = token {
            text.as_mut()?.push_str(more);
            continue;
        }
        if let Some(s) = text.take() {
            place_str(&mut out, &mut record, &mut stack, s)?;
        }
        match token {
            StagedToken::Record {
                instance_key,
                scope_key,
            } => {
                if record.is_some() {
                    return None;
                }
                record = Some(OpenRecord {
                    instance_key: *instance_key,
                    scope_key: *scope_key,
                    name: None,
                });
            }
            StagedToken::Str(s) => text = Some(s.clone()),
            StagedToken::StrMore(_) => return None,
            StagedToken::Scalar(v) => {
                if matches!(v, Value::Str(_) | Value::List(_) | Value::Map(_)) {
                    return None;
                }
                place_value(&mut out, &mut record, &mut stack, v.clone())?;
            }
            StagedToken::ListStart => {
                record.as_ref()?.name.as_ref()?;
                expect_value_slot(&stack)?;
                stack.push(DecodeFrame::List(Vec::new()));
            }
            StagedToken::MapStart => {
                record.as_ref()?.name.as_ref()?;
                expect_value_slot(&stack)?;
                stack.push(DecodeFrame::Map(BTreeMap::new(), None));
            }
            StagedToken::End => {
                let value = match stack.pop()? {
                    DecodeFrame::List(items) => Value::List(items),
                    DecodeFrame::Map(entries, None) => Value::Map(entries),
                    DecodeFrame::Map(_, Some(_)) => return None,
                };
                place_value(&mut out, &mut record, &mut stack, value)?;
            }
        }
    }
    if let Some(s) = text.take() {
        place_str(&mut out, &mut record, &mut stack, s)?;
    }
    if record.is_some() || !stack.is_empty() {
        return None;
    }
    Some(out)
}

/// Whether the innermost frame takes a value now (a context needs its key
/// first).
fn expect_value_slot(stack: &[DecodeFrame]) -> Option<()> {
    match stack.last() {
        Some(DecodeFrame::Map(_, None)) => None,
        _ => Some(()),
    }
}

/// A finished string: the record's name, a context key, or a value.
fn place_str(
    out: &mut Vec<Event>,
    record: &mut Option<OpenRecord>,
    stack: &mut [DecodeFrame],
    s: String,
) -> Option<()> {
    let open = record.as_mut()?;
    if open.name.is_none() {
        open.name = Some(s);
        return Some(());
    }
    if let Some(DecodeFrame::Map(_, key @ None)) = stack.last_mut() {
        *key = Some(s);
        return Some(());
    }
    place_value(out, record, stack, Value::Str(s))
}

/// A finished value: into the innermost list or context, or the record's
/// own value (which closes the record).
fn place_value(
    out: &mut Vec<Event>,
    record: &mut Option<OpenRecord>,
    stack: &mut [DecodeFrame],
    value: Value,
) -> Option<()> {
    record.as_ref()?.name.as_ref()?;
    match stack.last_mut() {
        Some(DecodeFrame::List(items)) => {
            items.push(value);
            Some(())
        }
        Some(DecodeFrame::Map(entries, key)) => {
            entries.insert(key.take()?, value);
            Some(())
        }
        None => {
            let open = record.take()?;
            let variables = BTreeMap::from([(open.name?, value)]);
            out.push(match open.scope_key {
                None => Event::VariablesUpdated {
                    instance_key: open.instance_key,
                    variables,
                },
                Some(scope_key) => Event::ScopedVariablesUpdated {
                    instance_key: open.instance_key,
                    scope_key,
                    variables,
                },
            });
            Some(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Vec<Event> {
        vec![
            Event::VariablesUpdated {
                instance_key: 1,
                variables: BTreeMap::from([
                    ("a".to_owned(), Value::Str("héllo wörld ✓".repeat(7))),
                    ("".to_owned(), Value::Str(String::new())),
                    ("n".to_owned(), Value::Null),
                ]),
            },
            Event::ScopedVariablesUpdated {
                instance_key: 1,
                scope_key: 9,
                variables: BTreeMap::from([(
                    "result".to_owned(),
                    Value::Map(BTreeMap::from([
                        ("copy0".to_owned(), Value::Str("x".repeat(50))),
                        (
                            "copy1".to_owned(),
                            Value::List(vec![
                                Value::Int(1),
                                Value::Double(2.5),
                                Value::Bool(true),
                                Value::List(Vec::new()),
                                Value::Map(BTreeMap::new()),
                            ]),
                        ),
                    ])),
                )]),
            },
        ]
    }

    /// One record per variable, as the commit applies them.
    fn per_variable(records: &[Event]) -> Vec<Event> {
        let mut out = Vec::new();
        for r in records {
            match r {
                Event::VariablesUpdated {
                    instance_key,
                    variables,
                } => out.extend(variables.iter().map(|(k, v)| Event::VariablesUpdated {
                    instance_key: *instance_key,
                    variables: BTreeMap::from([(k.clone(), v.clone())]),
                })),
                Event::ScopedVariablesUpdated {
                    instance_key,
                    scope_key,
                    variables,
                } => out.extend(
                    variables
                        .iter()
                        .map(|(k, v)| Event::ScopedVariablesUpdated {
                            instance_key: *instance_key,
                            scope_key: *scope_key,
                            variables: BTreeMap::from([(k.clone(), v.clone())]),
                        }),
                ),
                other => out.push(other.clone()),
            }
        }
        out
    }

    #[test]
    fn round_trips_at_every_piece_size() {
        let records = sample();
        for piece in 0..70 {
            let tokens = encode(&records, piece).unwrap();
            assert_eq!(decode(&tokens).unwrap(), per_variable(&records), "{piece}");
        }
    }

    #[test]
    fn string_pieces_are_bounded_and_on_char_boundaries() {
        let tokens = encode(&sample(), 4).unwrap();
        for t in &tokens {
            if let StagedToken::Str(s) | StagedToken::StrMore(s) = t {
                // A single 3-byte character exceeds nothing but itself.
                assert!(s.len() <= 4, "{s:?}");
            }
        }
        assert!(tokens.iter().any(|t| matches!(t, StagedToken::StrMore(_))));
    }

    #[test]
    fn a_non_variable_record_is_not_encodable() {
        let records = vec![Event::FanoutContinuationCleared {
            partition: 0,
            key: 1,
        }];
        assert_eq!(encode(&records, 8), None);
    }

    #[test]
    fn malformed_streams_are_rejected_whole() {
        let tokens = encode(&sample(), 8).unwrap();
        // Every strict prefix that cuts a record is incomplete.
        let complete = decode(&tokens).unwrap();
        for n in 0..tokens.len() {
            if let Some(partial) = decode(&tokens[..n]) {
                assert!(partial.len() < complete.len());
            }
        }
        assert_eq!(decode(&[StagedToken::StrMore("x".into())]), None);
        assert_eq!(decode(&[StagedToken::End]), None);
        assert_eq!(
            decode(&[
                StagedToken::Record {
                    instance_key: 1,
                    scope_key: None
                },
                StagedToken::Str("a".into()),
                StagedToken::Scalar(Value::Str("smuggled".into())),
            ]),
            None
        );
    }
}
