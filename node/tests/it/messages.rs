// Maelstrom's lin-kv bodies, and a whole exchange through the binary.

use maelstrom::protocol::Message;
use node::wire::{Answer, Command};
use serde_json::{Value, json};

use crate::common::{RunningNode, client_request};

fn command_from(body: Value) -> Result<Command, Answer> {
    let request: Message =
        serde_json::from_value(client_request(7, body)).expect("a Maelstrom message");
    Command::from_request(&request)
}

fn error_code(result: Result<Command, Answer>) -> u32 {
    match result {
        Err(Answer::Error { code, .. }) => code,
        other => panic!("expected an error answer, got {other:?}"),
    }
}

#[test]
fn read_write_and_cas_parse_as_lin_kv_sends_them() {
    assert_eq!(
        command_from(json!({"type": "read", "key": 1})),
        Ok(Command::Read { key: json!(1) })
    );
    assert_eq!(
        command_from(json!({"type": "write", "key": 1, "value": 3})),
        Ok(Command::Write {
            key: json!(1),
            value: json!(3)
        })
    );
    assert_eq!(
        command_from(json!({"type": "cas", "key": 1, "from": 3, "to": 4})),
        Ok(Command::Cas {
            key: json!(1),
            from: json!(3),
            to: json!(4)
        })
    );
}

#[test]
fn an_unknown_type_is_not_supported() {
    assert_eq!(error_code(command_from(json!({"type": "echo"}))), 10);
}

#[test]
fn a_missing_field_is_malformed() {
    assert_eq!(error_code(command_from(json!({"type": "read"}))), 12);
    assert_eq!(
        error_code(command_from(json!({"type": "write", "key": 1}))),
        12
    );
    assert_eq!(
        error_code(command_from(json!({"type": "cas", "key": 1, "from": 3}))),
        12
    );
}

#[test]
fn answers_have_maelstroms_shape() {
    let shapes = [
        (
            Answer::ReadOk { value: json!(3) },
            json!({"type": "read_ok", "value": 3}),
        ),
        (Answer::WriteOk, json!({"type": "write_ok"})),
        (Answer::CasOk, json!({"type": "cas_ok"})),
        (
            Answer::Error {
                code: 20,
                text: "key does not exist".to_string(),
            },
            json!({"type": "error", "code": 20, "text": "key does not exist"}),
        ),
    ];
    for (answer, shape) in shapes {
        assert_eq!(serde_json::to_value(&answer).expect("serializes"), shape);
    }
}

#[test]
fn a_whole_exchange_through_the_binary() {
    let mut node = RunningNode::start_initialized();

    let write = node.request(2, json!({"type": "write", "key": 1, "value": 3}));
    assert_eq!(write["type"], "write_ok");
    let read = node.request(3, json!({"type": "read", "key": 1}));
    assert_eq!(read["type"], "read_ok");
    assert_eq!(read["value"], 3);
    let cas = node.request(4, json!({"type": "cas", "key": 1, "from": 3, "to": 4}));
    assert_eq!(cas["type"], "cas_ok");
    let failed_cas = node.request(5, json!({"type": "cas", "key": 1, "from": 3, "to": 5}));
    assert_eq!(failed_cas["type"], "error");
    assert_eq!(failed_cas["code"], 22);
    let read = node.request(6, json!({"type": "read", "key": 1}));
    assert_eq!(read["value"], 4);
    let unknown = node.request(7, json!({"type": "echo"}));
    assert_eq!(unknown["code"], 10);

    let (status, rest) = node.stop();
    assert!(status.success());
    assert!(rest.is_empty(), "unexpected lines: {rest:?}");
}
