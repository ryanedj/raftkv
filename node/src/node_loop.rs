//! Protocol 2: the node loop, on a thread of its own.

use std::sync::mpsc::Receiver;

use maelstrom::Runtime;
use maelstrom::protocol::Message;
use tokio::runtime::Handle;

use crate::map::Map;
use crate::wire::Command;

pub(crate) fn run_node_loop(
    mut map: Map,
    inputs: Receiver<Message>,
    runtime: Runtime,
    handle: Handle,
) {
    let _context = handle.enter();

    // 1. Take the next input, one at a time
    while let Ok(request) = inputs.recv() {
        // 6. Apply, then answer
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
    }
}
