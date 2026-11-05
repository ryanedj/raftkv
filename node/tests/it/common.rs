// The node's binary, through its stdin, stdout and stderr.

use std::io::{BufRead, BufReader, Read, Write};
use std::process::{Child, ChildStdin, Command, ExitStatus, Stdio};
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

impl RunningNode {
    pub fn start() -> RunningNode {
        let mut child = Command::new(env!("CARGO_BIN_EXE_node"))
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

    /// A cluster of one.
    pub fn start_initialized() -> RunningNode {
        RunningNode::start_in_cluster(&["n0"])
    }

    /// Sends "init" as "msg_id" 1 and waits for its "init_ok".
    pub fn start_in_cluster(node_ids: &[&str]) -> RunningNode {
        let mut node = RunningNode::start();
        node.send(init(1, node_ids));
        let answer = node.receive();
        assert_eq!(answer.pointer("/body/type"), Some(&json!("init_ok")));
        node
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

    /// Waits for the node to exit, stdin still open, then returns its stderr.
    pub fn wait_for_exit(mut self) -> (ExitStatus, Vec<String>) {
        let status = exit_within_5s(&mut self.child);
        (status, self.errors.iter().collect())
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
