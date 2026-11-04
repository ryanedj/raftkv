// Protocol 6's exits that the map decides, one test each (protocol 7).

use node::map::Map;
use node::wire::{Answer, Command};
use serde_json::json;

fn map_with(key: i64, value: i64) -> Map {
    let mut map = Map::default();
    map.apply(Command::Write {
        key: json!(key),
        value: json!(value),
    });
    map
}

fn read(map: &mut Map, key: i64) -> Answer {
    map.apply(Command::Read { key: json!(key) })
}

fn key_does_not_exist() -> Answer {
    Answer::Error {
        code: 20,
        text: "key does not exist".to_string(),
    }
}

#[test]
fn read_of_a_key_that_exists() {
    let mut map = map_with(1, 3);
    assert_eq!(read(&mut map, 1), Answer::ReadOk { value: json!(3) });
}

#[test]
fn read_of_a_missing_key() {
    let mut map = map_with(1, 3);
    assert_eq!(read(&mut map, 2), key_does_not_exist());
}

#[test]
fn write() {
    let mut map = map_with(1, 3);
    let answer = map.apply(Command::Write {
        key: json!(1),
        value: json!(4),
    });
    assert_eq!(answer, Answer::WriteOk);
    assert_eq!(read(&mut map, 1), Answer::ReadOk { value: json!(4) });
}

#[test]
fn cas_whose_value_matches() {
    let mut map = map_with(1, 3);
    let answer = map.apply(Command::Cas {
        key: json!(1),
        from: json!(3),
        to: json!(4),
    });
    assert_eq!(answer, Answer::CasOk);
    assert_eq!(read(&mut map, 1), Answer::ReadOk { value: json!(4) });
}

#[test]
fn cas_of_a_missing_key_creates_nothing() {
    let mut map = map_with(1, 3);
    let answer = map.apply(Command::Cas {
        key: json!(2),
        from: json!(3),
        to: json!(4),
    });
    assert_eq!(answer, key_does_not_exist());
    assert_eq!(read(&mut map, 2), key_does_not_exist());
}

#[test]
fn cas_of_another_value_changes_nothing() {
    let mut map = map_with(1, 3);
    let answer = map.apply(Command::Cas {
        key: json!(1),
        from: json!(2),
        to: json!(4),
    });
    assert_eq!(
        answer,
        Answer::Error {
            code: 22,
            text: "expected 2, found 3".to_string(),
        }
    );
    assert_eq!(read(&mut map, 1), Answer::ReadOk { value: json!(3) });
}

#[test]
fn keys_and_values_are_any_json() {
    let mut map = Map::default();
    let key = json!({"a": [1, "b"]});
    map.apply(Command::Write {
        key: key.clone(),
        value: json!("x"),
    });
    assert_eq!(
        map.apply(Command::Read { key: key.clone() }),
        Answer::ReadOk { value: json!("x") }
    );
    assert_eq!(
        map.apply(Command::Read { key: json!("1") }),
        key_does_not_exist()
    );
}
