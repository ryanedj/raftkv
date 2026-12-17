// The node's binary, through its stdin, stdout and stderr.

use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::mpsc::{self, Receiver};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

pub struct RunningNode {
    child: Child,
    stdin: ChildStdin,
    lines: Receiver<String>,
    errors: Receiver<String>,
}

fn lines_of(output: impl Read + Send + 'static) -> Receiver<String> {
    let (sender, lines) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(output).lines().map_while(Result::ok) {
            if sender.send(line).is_err() {
                break;
            }
        }
    });
    lines
}

/// Flips a byte of the saved log, the last one unless given its place.
pub fn flip_byte(folder: &Path, from_start: Option<usize>) {
    let path = folder.join("log");
    let mut bytes = std::fs::read(&path).expect("the log reads");
    let at = from_start.unwrap_or(bytes.len() - 1);
    *bytes.get_mut(at).expect("a byte of the log") ^= 0xff;
    std::fs::write(&path, bytes).expect("the log writes");
}

/// A new empty folder for one test, under Cargo's folder for integration tests' data.
pub fn fresh_folder() -> PathBuf {
    static COUNT: AtomicU32 = AtomicU32::new(0);
    let folder = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "{}-{}",
        std::process::id(),
        COUNT.fetch_add(1, Ordering::Relaxed)
    ));
    // A process id can come back, and Cargo cleans nothing here
    let _ = std::fs::remove_dir_all(&folder);
    std::fs::create_dir_all(&folder).expect("a folder for the test");
    folder
}

impl RunningNode {
    /// The node keeps its log in "log_folder" when given, else in a new folder of "working".
    /// "failpoints" goes to the node's "FAILPOINTS".
    pub fn spawn(
        log_folder: Option<&Path>,
        working: &Path,
        failpoints: Option<&str>,
    ) -> RunningNode {
        RunningNode::spawn_with(&[], log_folder, working, failpoints)
    }

    /// Like "spawn", with "arguments" before the log folder.
    pub fn spawn_with(
        arguments: &[&str],
        log_folder: Option<&Path>,
        working: &Path,
        failpoints: Option<&str>,
    ) -> RunningNode {
        let mut command = Command::new(env!("CARGO_BIN_EXE_node"));
        command
            .args(arguments)
            .args(log_folder)
            .current_dir(working);
        match failpoints {
            Some(failpoints) => command.env("FAILPOINTS", failpoints),
            None => command.env_remove("FAILPOINTS"),
        };
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("the node starts");
        let stdin = child.stdin.take().expect("stdin is piped");
        let lines = lines_of(child.stdout.take().expect("stdout is piped"));
        let errors = lines_of(child.stderr.take().expect("stderr is piped"));
        RunningNode {
            child,
            stdin,
            lines,
            errors,
        }
    }

    /// Not yet initialized, with a log folder of its own.
    pub fn start() -> RunningNode {
        RunningNode::spawn(Some(&fresh_folder()), &fresh_folder(), None)
    }

    /// A cluster of one.
    pub fn start_initialized() -> RunningNode {
        RunningNode::start_in_cluster(&["n0"])
    }

    /// Sends "init" as "msg_id" 1 and waits for its "init_ok".
    pub fn start_in_cluster(node_ids: &[&str]) -> RunningNode {
        RunningNode::start_in_cluster_with(&[], node_ids)
    }

    /// Like "start_in_cluster", with "arguments" given to the node.
    pub fn start_in_cluster_with(arguments: &[&str], node_ids: &[&str]) -> RunningNode {
        RunningNode::start_in(&fresh_folder(), arguments, node_ids)
    }

    /// Like "start_in_cluster_with", with the log in "folder", which may hold a saved log.
    pub fn start_in(folder: &Path, arguments: &[&str], node_ids: &[&str]) -> RunningNode {
        let mut node = RunningNode::spawn_with(arguments, Some(folder), &fresh_folder(), None);
        node.send(init(1, node_ids));
        let answer = node.receive();
        assert_eq!(answer.pointer("/body/type"), Some(&json!("init_ok")));
        node
    }

    /// A cluster of one that has elected itself, after its timeout of 2 to 4 s.
    pub fn start_leading() -> RunningNode {
        let node = RunningNode::start_initialized();
        node.wait_for_leader();
        node
    }

    /// Waits for the node's stderr line saying it leads, and returns it.
    pub fn wait_for_leader(&self) -> String {
        self.wait_for_error_line("Leader in term")
    }

    /// Waits up to 10 s for a line of the node's stderr that starts so, and returns it.
    pub fn wait_for_error_line(&self, start: &str) -> String {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            let line = self
                .errors
                .recv_timeout(left)
                .unwrap_or_else(|_| panic!("no stderr line starting {start:?} within 10 s"));
            if line.starts_with(start) {
                return line;
            }
        }
    }

    /// Three nodes, this one n0: it asks both peers for votes, n1 grants, it leads and sends its
    /// no-op to both.
    pub fn elect_among_three(&mut self) {
        for _ in 0..2 {
            let request = self.receive();
            assert_eq!(request.pointer("/body/type"), Some(&json!("request_vote")));
        }
        self.send(json!({"src": "n1", "dest": "n0", "body": {"type": "vote_reply", "term": 1, "granted": true}}));
        for _ in 0..2 {
            let request = self.receive();
            assert_eq!(
                request.pointer("/body/type"),
                Some(&json!("append_entries"))
            );
        }
    }

    /// The next message that matches, skipping the others: an entry nobody acknowledged is sent
    /// again every tick.
    pub fn receive_until(&self, matches: impl Fn(&Value) -> bool) -> Value {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            assert!(Instant::now() < deadline, "no matching message within 10 s");
            let message = self.receive();
            if matches(&message) {
                return message;
            }
        }
    }

    /// The body of the next answer to a client's request.
    pub fn receive_reply_to(&self, msg_id: u64) -> Value {
        let message = self
            .receive_until(|message| message.pointer("/body/in_reply_to") == Some(&json!(msg_id)));
        message.get("body").cloned().expect("an answer has a body")
    }

    /// Waits for a request to a peer carrying an entry at this index and term: the node has
    /// handled every message that put it in its log.
    pub fn receive_entry_sent(&self, index: u64, term: u64) {
        self.receive_until(|message| {
            let carries = |entries: &Vec<Value>| {
                entries.iter().any(|entry| {
                    entry.get("index") == Some(&json!(index))
                        && entry.get("term") == Some(&json!(term))
                })
            };
            message.pointer("/body/type") == Some(&json!("append_entries"))
                && message
                    .pointer("/body/entries")
                    .and_then(Value::as_array)
                    .is_some_and(carries)
        });
    }

    pub fn send(&mut self, message: Value) {
        self.send_line(message.to_string());
    }

    pub fn send_line(&mut self, line: impl AsRef<[u8]>) {
        self.stdin
            .write_all(line.as_ref())
            .and_then(|()| self.stdin.write_all(b"\n"))
            .and_then(|()| self.stdin.flush())
            .expect("the node reads stdin");
    }

    pub fn receive(&self) -> Value {
        let line = self
            .lines
            .recv_timeout(Duration::from_secs(5))
            .expect("the node answers within 5 s");
        serde_json::from_str(&line).expect("the node writes JSON lines")
    }

    /// Sends a client request and returns the body of its answer.
    pub fn request(&mut self, msg_id: u64, body: Value) -> Value {
        self.send(client_request(msg_id, body));
        let answer = self.receive();
        assert_eq!(answer.pointer("/body/in_reply_to"), Some(&json!(msg_id)));
        answer.get("body").cloned().expect("an answer has a body")
    }

    /// Closes stdin, then returns the exit status and every line not yet received.
    pub fn stop(self) -> (ExitStatus, Vec<Value>) {
        let RunningNode {
            mut child,
            stdin,
            lines,
            ..
        } = self;
        drop(stdin);
        let status = exit_within_5s(&mut child);
        let rest = lines
            .iter()
            .map(|line| serde_json::from_str(&line).expect("the node writes JSON lines"))
            .collect();
        (status, rest)
    }

    /// Closes stdin and checks that the node exits successfully.
    pub fn stop_cleanly(self) {
        let (status, _) = self.stop();
        assert!(status.success());
    }

    /// Waits for the node to exit, stdin still open, then returns its stderr.
    pub fn wait_for_exit(mut self) -> (ExitStatus, Vec<String>) {
        let status = exit_within_5s(&mut self.child);
        (status, self.errors.iter().collect())
    }

    /// Like "wait_for_exit", with every line the node wrote to stdout not yet received.
    pub fn wait_for_exit_and_sent(mut self) -> (ExitStatus, Vec<String>, Vec<String>) {
        let status = exit_within_5s(&mut self.child);
        (
            status,
            self.errors.iter().collect(),
            self.lines.iter().collect(),
        )
    }
}

/// Waits up to 5 s for the node to exit, else kills it.
fn exit_within_5s(child: &mut Child) -> ExitStatus {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(status) = child.try_wait().expect("the node can be waited on") {
            return status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("the node still runs 5 s later");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

pub fn init(msg_id: u64, node_ids: &[&str]) -> Value {
    json!({
        "src": "c0",
        "dest": "n0",
        "body": {"type": "init", "msg_id": msg_id, "node_id": "n0", "node_ids": node_ids},
    })
}

pub fn client_request(msg_id: u64, mut body: Value) -> Value {
    body.as_object_mut()
        .expect("a body is an object")
        .insert("msg_id".to_string(), json!(msg_id));
    json!({"src": "c1", "dest": "n0", "body": body})
}

pub const CLUSTER: [&str; 3] = ["n0", "n1", "n2"];

pub fn from_peer(peer: &str, body: Value) -> Value {
    json!({"src": peer, "dest": "n0", "body": body})
}

pub fn append_from_n1(term: u64, previous_index: u64, entries: Value, leader_commit: u64) -> Value {
    from_peer(
        "n1",
        json!({"type": "append_entries", "term": term, "leader": "n1", "previous_index": previous_index,
               "previous_term": if previous_index == 0 { 0 } else { 1 }, "entries": entries,
               "leader_commit": leader_commit, "round": 0}),
    )
}

pub fn ack_from_n1(term: u64, match_index: u64) -> Value {
    ack_in_round_from_n1(term, 0, match_index)
}

/// n1's acknowledgement of a request the node sent in this round.
pub fn ack_in_round_from_n1(term: u64, round: u64, match_index: u64) -> Value {
    from_peer(
        "n1",
        json!({"type": "append_reply", "term": term, "round": round, "outcome": {"accepted": {"match_index": match_index}}}),
    )
}

/// The node hears n1 lead term 1, which restarts its election timer, and answers.
pub fn hear_n1_lead(node: &mut RunningNode) {
    node.send(append_from_n1(1, 0, json!([]), 0));
    assert_eq!(
        node.receive().pointer("/body/type"),
        Some(&json!("append_reply"))
    );
}

/// The node hears n1 lead term 1, then gets a client's request: returns the id it forwarded the
/// command to n1 under.
pub fn forward_to_n1(node: &mut RunningNode, msg_id: u64, body: Value) -> u64 {
    hear_n1_lead(node);
    node.send(client_request(msg_id, body.clone()));
    let sent =
        node.receive_until(|message| message.pointer("/body/type") == Some(&json!("forward")));
    assert_eq!(sent.pointer("/dest"), Some(&json!("n1")));
    assert_eq!(sent.pointer("/body/term"), Some(&json!(1)));
    assert_eq!(sent.pointer("/body/command"), Some(&body));
    sent.pointer("/body/id")
        .and_then(Value::as_u64)
        .expect("a forward has an id")
}

pub fn forward_a_read_to_n1(node: &mut RunningNode, msg_id: u64) -> u64 {
    forward_to_n1(node, msg_id, json!({"type": "read", "key": 1}))
}
