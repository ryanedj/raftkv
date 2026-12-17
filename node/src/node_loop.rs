//! Protocol 2: the node loop, on a thread of its own.

use std::collections::BTreeMap;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::time::{Duration, Instant};

use maelstrom::Runtime;
use maelstrom::protocol::Message;
use raft::{Core, Index, Input, Payload, Snapshot, Term};

use crate::disk::Disk;
use crate::map::{Map, Pairs};
use crate::wire::{Answer, Command};

/// Takes one input at a time until the inputs close.
pub(crate) fn run_node_loop(
    mut core: Core<Command, Pairs>,
    mut map: Map,
    mut disk: Disk,
    inputs: mpsc::Receiver<Message>,
    runtime: Runtime,
    read_index: bool,
) {
    let tick_interval = Duration::from_millis(50);
    let mut next_tick = Instant::now() + tick_interval;
    // By the index and term of the entry each client's request was proposed as
    let mut waiting_clients: BTreeMap<(Index, Term), Message> = BTreeMap::new();
    // By the id each client's request was forwarded under
    let mut waiting_forwards: BTreeMap<u64, Message> = BTreeMap::new();
    // By the id each client's read was given, with the command to apply to the map
    let mut read_requests: BTreeMap<u64, (Message, Command)> = BTreeMap::new();
    let mut reads_taken = 0_u64;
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
        let input = match inputs.recv_timeout(next_tick.saturating_duration_since(Instant::now())) {
            Err(RecvTimeoutError::Disconnected) => {
                // 6, step 5. The clients still waiting may be applied later
                for request in std::mem::take(&mut waiting_clients)
                    .into_values()
                    .chain(std::mem::take(&mut waiting_forwards).into_values())
                {
                    answer_client(
                        request,
                        Answer::error(13, "the node is stopping; it may be applied"),
                    );
                }
                // 9. A read changes nothing: a definite error
                for (request, _) in std::mem::take(&mut read_requests).into_values() {
                    answer_client(request, Answer::error(11, "the node is stopping"));
                }
                return;
            }
            Err(RecvTimeoutError::Timeout) => {
                next_tick += tick_interval;
                Input::Tick
            }
            Ok(message) if runtime.is_from_cluster(&message.src) => match message.body.as_obj() {
                Ok(raft_message) => Input::Message {
                    from: message.src,
                    message: raft_message,
                },
                Err(error) => {
                    eprintln!("a message from {} isn't Raft's: {error}", message.src);
                    std::process::exit(1);
                }
            },
            Ok(request) => match Command::from_request(&request) {
                // 9, step 1. A read, through a read index
                Ok(command @ Command::Read { .. }) if read_index => {
                    reads_taken += 1;
                    read_requests.insert(reads_taken, (request, command));
                    Input::Read(reads_taken)
                }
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
                (None, None) => answer_client(request, Answer::error(11, "no leader known")),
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
            && let Err(error) = disk
                .replace_snapshot(snapshot)
                .and_then(|()| disk.replace_log(&core.save(), core.log()))
        {
            eprintln!("save failed: {error}");
            std::process::exit(1);
        }
        if (core.role(), core.term()) != before {
            eprintln!(
                "{:?} in term {}, last index {}",
                core.role(),
                core.term(),
                core.last_entry().0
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
            // 6, step 5. Answer 13 to each client the snapshot covers, and to every waiting
            // forward, since the node can't tell what it covers
            let after = waiting_clients.split_off(&(snapshot.last_index + 1, Term::MIN));
            for request in std::mem::replace(&mut waiting_clients, after)
                .into_values()
                .chain(std::mem::take(&mut waiting_forwards).into_values())
            {
                answer_client(
                    request,
                    Answer::error(13, "a snapshot was loaded; it may have been applied"),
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
                let answer = applied.unwrap_or_else(|| {
                    Answer::error(11, "another entry took its place; it will never be applied")
                });
                answer_client(request, answer);
            }
        }

        // 9, steps 4 to 6. Refuse the reads refused, answer the ready ones
        for read_id in output.reads_refused {
            if let Some((request, _)) = read_requests.remove(&read_id) {
                answer_client(request, Answer::error(11, "no leader known, or it changed"));
            }
        }
        for read_id in output.reads_ready {
            if let Some((request, command)) = read_requests.remove(&read_id) {
                answer_client(request, map.apply(command));
            }
        }

        // 6, step 6. A new term, once this input's entries are applied, the old leader may have
        // appended the forwards still waiting
        if core.term() != before.1 {
            for request in std::mem::take(&mut waiting_forwards).into_values() {
                answer_client(
                    request,
                    Answer::error(13, "the term changed; the old leader may have appended it"),
                );
            }
        }

        // 7. A long log with something new applied: snapshot the map, then drop the log it
        // covers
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
                disk.replace_log(&core.save(), core.log().get(covered..).unwrap_or_default())
            }) {
                eprintln!("save failed: {error}");
                std::process::exit(1);
            }
            eprintln!("took a snapshot through index {}", snapshot.last_index);
            // Its output is empty
            core.step(Input::Compacted(snapshot));
        }
    }
}
