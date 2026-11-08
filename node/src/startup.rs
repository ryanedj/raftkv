//! Protocols 1 and 2: node startup, and the node loop on a thread of its own.

use std::hash::{BuildHasher, RandomState};
use std::io::BufRead;
use std::sync::mpsc::RecvTimeoutError;
use std::sync::{Arc, Mutex, PoisonError, mpsc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use maelstrom::protocol::Message;
use maelstrom::{Node, Runtime};
use raft::{Config, Core, Input};
use tokio::io::{AsyncWriteExt, BufReader};

use crate::map::Map;
use crate::wire::Command;

/// Runs the node until stdin closes, or the handler fails.
pub async fn run() -> maelstrom::Result<()> {
    let handler = Arc::new(NodeHandler::default());
    let runtime = Runtime::new().with_handler(handler.clone());

    // Stdin, on a thread of its own
    let (mut to_runtime, from_stdin) = tokio::io::duplex(64 * 1024);
    let (not_utf8, not_utf8_reason) = mpsc::channel();
    let handle = tokio::runtime::Handle::current();
    std::thread::spawn(move || {
        let mut stdin = std::io::stdin().lock();
        let mut line = Vec::new();
        while stdin
            .read_until(b'\n', &mut line)
            .is_ok_and(|read| read > 0)
        {
            if let Err(error) = std::str::from_utf8(&line) {
                let _ = not_utf8.send(format!("a line of stdin isn't UTF-8: {error}"));
                break;
            }
            if handle.block_on(to_runtime.write_all(&line)).is_err() {
                break;
            }
            line.clear();
        }
    });
    let ran = runtime.run_with(BufReader::new(from_stdin)).await;

    // 6. Stdin closed: the loop answers what it was handed, then stops
    let node_loop = handler
        .node_loop
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take();
    if let Some((inputs, thread)) = node_loop {
        drop(inputs);
        thread.join().map_err(|_| "the node loop panicked")?;
        runtime.done().await;
    }
    if let Ok(reason) = not_utf8_reason.try_recv() {
        return Err(reason.into());
    }
    ran
}

#[derive(Default)]
struct NodeHandler {
    node_loop: Mutex<Option<(mpsc::Sender<Message>, JoinHandle<()>)>>,
}

#[async_trait]
impl Node for NodeHandler {
    async fn process(&self, runtime: Runtime, message: Message) -> maelstrom::Result<()> {
        let mut node_loop = self
            .node_loop
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if message.get_type() == "init" {
            // 4. Start the core, start the loop
            let mut core: Core<Command> = Core::new(Config {
                me: runtime.node_id().to_string(),
                peers: runtime.neighbours().cloned().collect(),
                // std's seed comes from the OS
                seed: RandomState::new().hash_one(0),
                base_election_timeout: 40,
                heartbeat_interval: 20,
                term: 0,
                vote: None,
                log: Vec::new(),
            });
            let (sender, receiver) = mpsc::channel::<Message>();
            let handle = tokio::runtime::Handle::current();
            let thread = std::thread::spawn(move || {
                let _context = handle.enter();
                let mut map = Map::default();
                let tick_interval = Duration::from_millis(50);
                let mut next_tick = Instant::now() + tick_interval;

                loop {
                    // 2, step 1. Take the next input, one at a time
                    let input = match receiver
                        .recv_timeout(next_tick.saturating_duration_since(Instant::now()))
                    {
                        Err(RecvTimeoutError::Disconnected) => return,
                        Err(RecvTimeoutError::Timeout) => {
                            next_tick += tick_interval;
                            Input::Tick
                        }
                        Ok(message) if runtime.is_from_cluster(&message.src) => {
                            match message.body.as_obj() {
                                Ok(raft_message) => Input::Message {
                                    from: message.src,
                                    message: raft_message,
                                },
                                Err(error) => {
                                    eprintln!(
                                        "a message from {} isn't Raft's: {error}",
                                        message.src
                                    );
                                    std::process::exit(1);
                                }
                            }
                        }
                        Ok(request) => {
                            // Each node's own map, until protocol 6 (L4)
                            let answer = match Command::from_request(&request) {
                                Ok(command) => map.apply(command),
                                Err(refusal) => refusal,
                            };
                            let replier = runtime.clone();
                            runtime.spawn(async move {
                                if let Err(error) = replier.reply(request, answer).await {
                                    eprintln!("reply failed: {error}");
                                }
                            });
                            continue;
                        }
                    };

                    // 2, step 2. Step the core
                    let before = (core.role(), core.term());
                    let output = core.step(input);
                    if (core.role(), core.term()) != before {
                        eprintln!(
                            "{:?} in term {}, last index {}",
                            core.role(),
                            core.term(),
                            core.log().last().map_or(0, |entry| entry.index)
                        );
                    }

                    // 2, step 5. Send
                    for (to, message) in output.send {
                        if let Err(error) = runtime.send_async(to, message) {
                            eprintln!("send failed: {error}");
                            std::process::exit(1);
                        }
                    }
                }
            });
            *node_loop = Some((sender, thread));
            return Ok(());
        }

        // 5. Pass it to the loop
        if let Some((inputs, _)) = node_loop.as_ref() {
            inputs
                .send(message)
                .map_err(|_| "the node loop has stopped")?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    // Protocol 1, exit: a message once the loop has stopped
    #[test]
    fn a_message_once_the_loop_has_stopped_ends_the_node() {
        let (inputs, stopped_loop) = mpsc::channel();
        drop(stopped_loop);
        let handler = NodeHandler {
            node_loop: Mutex::new(Some((inputs, std::thread::spawn(|| {})))),
        };
        let message: Message = serde_json::from_value(json!({
            "src": "c1",
            "dest": "n0",
            "body": {"type": "read", "msg_id": 1, "key": 1},
        }))
        .expect("a Maelstrom message");
        let tokio = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("a tokio runtime");
        let processed = tokio.block_on(async { handler.process(Runtime::new(), message).await });
        assert_eq!(
            processed.map_err(|error| error.to_string()),
            Err("the node loop has stopped".to_string())
        );
    }
}
