//! Protocol 1: node startup.

use std::io::BufRead;
use std::sync::{Arc, Mutex, PoisonError, mpsc};
use std::thread::JoinHandle;

use async_trait::async_trait;
use maelstrom::protocol::Message;
use maelstrom::{Node, Runtime};
use tokio::io::{AsyncWriteExt, BufReader};

use crate::map::Map;
use crate::node_loop::run_node_loop;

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
            // 4. Start the loop
            let (sender, receiver) = mpsc::channel();
            let handle = tokio::runtime::Handle::current();
            let thread = std::thread::spawn(move || {
                run_node_loop(Map::default(), receiver, runtime, handle);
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
