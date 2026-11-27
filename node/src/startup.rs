//! Protocols 1 and 2: node startup, and the node loop on a thread of its own.

use std::collections::BTreeMap;
use std::hash::{BuildHasher, RandomState};
use std::io::BufRead;
use std::path::PathBuf;
use std::sync::mpsc::RecvTimeoutError;
use std::sync::{Arc, Mutex, PoisonError, mpsc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use maelstrom::protocol::Message;
use maelstrom::{Node, Runtime};
use raft::{Config, Core, Index, Input, Payload, Save, Snapshot, Term};
use tokio::io::{AsyncWriteExt, BufReader};

use crate::disk::Disk;
use crate::map::{Map, Pairs};
use crate::wire::{Answer, Command};

/// Runs the node until stdin closes, or the handler fails.
pub async fn run() -> maelstrom::Result<()> {
    let handler = Arc::new(NodeHandler {
        folder: std::env::args_os().nth(1).map(PathBuf::from),
        ..NodeHandler::default()
    });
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
    // Where the log lives and is reloaded from, if none, a new folder is created
    folder: Option<PathBuf>,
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
            // std's seed comes from the OS
            let seed = RandomState::new().hash_one(0);

            // 2. Load what was saved. A plain error: no init_ok, the node exits
            let folder = self.folder.clone().unwrap_or_else(|| {
                PathBuf::from(format!("raftkv-{}-{seed:016x}", runtime.node_id()))
            });
            let (mut disk, saved) = Disk::open(&folder)?;

            // 4. Start the core, start the loop
            let mut map = Map::from_pairs(
                saved
                    .snapshot
                    .as_ref()
                    .map_or_else(Vec::new, |snapshot| snapshot.data.clone()),
            );
            let mut core: Core<Command, Pairs> = Core::new(Config {
                me: runtime.node_id().to_string(),
                peers: runtime.neighbours().cloned().collect(),
                seed,
                base_election_timeout: 40,
                heartbeat_interval: 20,
                term: saved.term,
                vote: saved.vote,
                snapshot: saved.snapshot,
                log: saved.log,
            });
            let (sender, receiver) = mpsc::channel::<Message>();
            let handle = tokio::runtime::Handle::current();
            let thread = std::thread::spawn(move || {
                let _context = handle.enter();
                let tick_interval = Duration::from_millis(50);
                let mut next_tick = Instant::now() + tick_interval;
                // By the index and term of the entry each client's request was proposed as
                let mut waiting_clients: BTreeMap<(Index, Term), Message> = BTreeMap::new();
                // By the id each client's request was forwarded under
                let mut waiting_forwards: BTreeMap<u64, Message> = BTreeMap::new();
                let answer_client = |request: Message, answer: Answer| {
                    let replier = runtime.clone();
                    runtime.spawn(async move {
                        if let Err(error) = replier.reply(request, answer).await {
                            eprintln!("reply failed: {error}");
                        }
                    });
                };

                loop {
                    let mut client = None;

                    // 2, step 1. Take the next input, one at a time
                    let input = match receiver
                        .recv_timeout(next_tick.saturating_duration_since(Instant::now()))
                    {
                        Err(RecvTimeoutError::Disconnected) => {
                            // 6, step 5. The clients still waiting may be applied later
                            for request in std::mem::take(&mut waiting_clients)
                                .into_values()
                                .chain(std::mem::take(&mut waiting_forwards).into_values())
                            {
                                answer_client(
                                    request,
                                    Answer::Error {
                                        code: 13,
                                        text: "the node is stopping; it may be applied".to_string(),
                                    },
                                );
                            }
                            return;
                        }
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
                        Ok(request) => match Command::from_request(&request) {
                            Ok(command) => {
                                client = Some(request);
                                Input::Propose(command)
                            }
                            Err(refusal) => {
                                answer_client(request, refusal);
                                continue;
                            }
                        },
                    };

                    // 2, step 2. Step the core
                    let before = (core.role(), core.term());
                    let output = core.step(input);
                    if let Some(request) = client {
                        match (output.proposed, output.forwarded) {
                            // 6, step 3. Note who waits
                            (Some(entry), _) => {
                                waiting_clients.insert(entry, request);
                            }
                            (None, Some(id)) => {
                                waiting_forwards.insert(id, request);
                            }
                            // 6, step 2. Refuse: nothing was proposed or forwarded
                            (None, None) => answer_client(
                                request,
                                Answer::Error {
                                    code: 11,
                                    text: "no leader known".to_string(),
                                },
                            ),
                        }
                    }

                    // 2, steps 3 and 4. Save, then sync; on failure exit, sending nothing
                    if (output.save.is_some() || !output.entries.is_empty())
                        && let Err(error) = disk.save(output.save.as_ref(), &output.entries)
                    {
                        eprintln!("save failed: {error}");
                        std::process::exit(1);
                    }
                    // 8, step 6. A snapshot from the leader: save it, then the log after it
                    if let Some(snapshot) = &output.install
                        && let Err(error) = disk.replace_snapshot(snapshot).and_then(|()| {
                            disk.replace_log(
                                &Save {
                                    term: core.term(),
                                    vote: core.vote().cloned(),
                                },
                                core.log(),
                            )
                        })
                    {
                        eprintln!("save failed: {error}");
                        std::process::exit(1);
                    }
                    if (core.role(), core.term()) != before {
                        eprintln!(
                            "{:?} in term {}, last index {}",
                            core.role(),
                            core.term(),
                            core.log().last().map_or_else(
                                || core.snapshot().map_or(0, |snapshot| snapshot.last_index),
                                |entry| entry.index
                            )
                        );
                    }

                    // 2, step 5. Send
                    for (to, message) in output.send {
                        if let Err(error) = runtime.send_async(to, message) {
                            eprintln!("send failed: {error}");
                            std::process::exit(1);
                        }
                    }

                    // 2, step 6. Apply, in log order, after loading an installed snapshot
                    if let Some(snapshot) = output.install {
                        // 6, step 5. Answer 13 to each client the snapshot covers, and to every
                        // waiting forward, since the node can't tell what it covers
                        let after =
                            waiting_clients.split_off(&(snapshot.last_index + 1, Term::MIN));
                        for request in std::mem::replace(&mut waiting_clients, after)
                            .into_values()
                            .chain(std::mem::take(&mut waiting_forwards).into_values())
                        {
                            answer_client(
                                request,
                                Answer::Error {
                                    code: 13,
                                    text: "a snapshot was loaded; it may have been applied"
                                        .to_string(),
                                },
                            );
                        }
                        map = Map::from_pairs(snapshot.data);
                        eprintln!("installed a snapshot through index {}", snapshot.last_index);
                    }
                    for entry in output.committed {
                        // 7. A no-op changes nothing
                        let mut result = match entry.payload {
                            Payload::NoOp => None,
                            Payload::Command(command) => Some(map.apply(command)),
                            Payload::Forwarded { from, id, command } => {
                                // 6, step 5. A forward of this node's own: answer its client
                                let answer = map.apply(command);
                                if from == runtime.node_id()
                                    && let Some(request) = waiting_forwards.remove(&id)
                                {
                                    answer_client(request, answer);
                                }
                                None
                            }
                        };

                        // 6, step 5. Answer each client waiting at this index, then forget it
                        let waiting: Vec<(Index, Term)> = waiting_clients
                            .range((entry.index, Term::MIN)..=(entry.index, Term::MAX))
                            .map(|(key, _)| *key)
                            .collect();
                        for key in waiting {
                            let Some(request) = waiting_clients.remove(&key) else {
                                continue;
                            };
                            // Only the client whose entry this is takes the result
                            let applied = if key.1 == entry.term {
                                result.take()
                            } else {
                                None
                            };
                            let answer = applied.unwrap_or_else(|| Answer::Error {
                                code: 11,
                                text: "another entry took its place; it will never be applied"
                                    .to_string(),
                            });
                            answer_client(request, answer);
                        }
                    }

                    // 6, step 6. A new term, once this input's entries are applied, the old
                    // leader may have appended the forwards still waiting
                    if core.term() != before.1 {
                        for request in std::mem::take(&mut waiting_forwards).into_values() {
                            answer_client(
                                request,
                                Answer::Error {
                                    code: 13,
                                    text: "the term changed; the old leader may have appended it"
                                        .to_string(),
                                },
                            );
                        }
                    }

                    // 7. A long log with something new applied: snapshot the map, then drop the
                    // log it covers
                    let base = core.snapshot().map_or(0, |snapshot| snapshot.last_index);
                    let covered = usize::try_from(core.commit_index() - base).unwrap_or(0);
                    // N = 100
                    if core.log().len() > 100
                        && let Some(last) = covered
                            .checked_sub(1)
                            .and_then(|position| core.log().get(position))
                    {
                        // 8, steps 1 and 2
                        let snapshot = Snapshot {
                            last_index: last.index,
                            last_term: last.term,
                            data: map
                                .entries
                                .iter()
                                .map(|(key, value)| (key.clone(), value.clone()))
                                .collect(),
                        };
                        if let Err(error) = disk.replace_snapshot(&snapshot).and_then(|()| {
                            disk.replace_log(
                                &Save {
                                    term: core.term(),
                                    vote: core.vote().cloned(),
                                },
                                core.log().get(covered..).unwrap_or_default(),
                            )
                        }) {
                            eprintln!("save failed: {error}");
                            std::process::exit(1);
                        }
                        eprintln!("took a snapshot through index {}", snapshot.last_index);
                        // Its output is empty
                        core.step(Input::Compacted(snapshot));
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
            folder: None,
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
