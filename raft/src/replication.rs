//! Protocol 4, the part with no entries: heartbeats.

use crate::step::Core;
use crate::types::{Message, Output};

impl Core {
    pub(crate) fn send_entries_to_followers(&mut self, output: &mut Output) {
        // 1. Send each follower what it lacks
        for follower in &self.peers {
            let ticks_since_send = self.ticks_since_send.entry(follower.clone()).or_default();
            *ticks_since_send += 1;
            if *ticks_since_send < self.heartbeat_interval {
                continue;
            }
            output.send.push((
                follower.clone(),
                Message::AppendEntries {
                    term: self.term,
                    leader: self.me.clone(),
                },
            ));
            *ticks_since_send = 0;
        }
    }
}
