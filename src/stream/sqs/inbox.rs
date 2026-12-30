//! Which messages of a queue a Stream holds, and what to do when one comes again.
//!
//! SQS has no offsets, so each message gets the next number as it arrives, and committing the
//! numbers below N means deleting those messages. A queue hands out a message again whenever its
//! visibility timeout passes before it is deleted. The inbox knows it by its message ID, which
//! stays the same, and neither inserts it twice nor lets it overtake another.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::Arc;

/// How many of the last messages inserted are remembered.
const REMEMBERED: usize = 100_000;

/// A message as the queue hands it out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Message {
    pub id: Arc<str>,
    /// What deletes the message. Each delivery has another one, and only the last one is sure to
    /// work.
    pub receipt: String,
    /// The message group. In a FIFO queue, a message without one counts to the group `None`.
    pub group: Option<String>,
    pub body: Option<String>,
}

/// The last IDs added, up to a limit.
pub(super) struct RecentIds {
    limit: usize,
    ids: HashSet<Arc<str>>,
    order: VecDeque<Arc<str>>,
}

impl RecentIds {
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            ids: HashSet::new(),
            order: VecDeque::new(),
        }
    }

    /// Returns false if the ID is already there.
    pub fn insert(&mut self, id: &Arc<str>) -> bool {
        if !self.ids.insert(id.clone()) {
            return false;
        }
        self.order.push_back(id.clone());
        if self.order.len() > self.limit
            && let Some(oldest) = self.order.pop_front()
        {
            self.ids.remove(&oldest);
        }
        true
    }

    pub fn contains(&self, id: &str) -> bool {
        self.ids.contains(id)
    }
}

pub(super) struct Inbox {
    /// Whether the messages of a group have to stay in order.
    fifo: bool,
    next_number: i64,
    /// Received, and neither inserted nor given up, by number. Without their bodies once read.
    held: BTreeMap<i64, Message>,
    numbers: HashMap<Arc<str>, i64>,
    /// The numbers of those in `held` that have not been read.
    unread: VecDeque<i64>,
    /// Messages whose rows are durable.
    inserted: RecentIds,
}

impl Inbox {
    pub fn new(fifo: bool) -> Self {
        Self {
            fifo,
            next_number: 0,
            held: BTreeMap::new(),
            numbers: HashMap::new(),
            unread: VecDeque::new(),
            inserted: RecentIds::new(REMEMBERED),
        }
    }

    /// Take in what one request received, in its order. Returns the messages that are already
    /// inserted, which only have to be deleted.
    ///
    /// In a FIFO queue, an inserted message may follow one that is no longer remembered. It must
    /// not be deleted before that one, nor be overtaken, so it is left for the next time, with
    /// those after it in its group.
    pub fn receive(&mut self, messages: Vec<Message>) -> Vec<Message> {
        let mut inserted = Vec::new();
        let mut undeleted = HashSet::new();
        let mut blocked = HashSet::new();
        for message in messages {
            if self.fifo {
                if blocked.contains(&message.group) {
                    continue;
                }
                if !self.inserted.contains(&message.id) {
                    undeleted.insert(message.group.clone());
                } else if undeleted.contains(&message.group) {
                    blocked.insert(message.group);
                    continue;
                }
            }
            if self.inserted.contains(&message.id) {
                inserted.push(message);
            } else if let Some(held) = self
                .numbers
                .get(&message.id)
                .and_then(|number| self.held.get_mut(number))
            {
                held.receipt = message.receipt;
            } else {
                let number = self.next_number;
                self.next_number += 1;
                self.numbers.insert(message.id.clone(), number);
                self.held.insert(number, message);
                self.unread.push_back(number);
            }
        }
        inserted
    }

    /// The number and body of the next message to insert.
    pub fn read(&mut self) -> Option<(i64, Option<String>)> {
        let number = self.unread.pop_front()?;
        let body = self.held.get_mut(&number)?.body.take();
        Some((number, body))
    }

    pub fn has_unread(&self) -> bool {
        !self.unread.is_empty()
    }

    /// Whether messages were received that are not inserted yet.
    pub fn is_holding(&self) -> bool {
        !self.held.is_empty()
    }

    /// Give up a message that cannot be inserted, and in a FIFO queue those of its group that
    /// follow it. The queue hands all of them out again. Returns the message and how many follow.
    pub fn skip(&mut self, number: i64) -> Option<(Message, usize)> {
        let message = self.release(number)?;
        let following = self.block(&message);
        Some((message, following))
    }

    /// Give up the unread messages that must not overtake `message`, and return how many.
    pub fn block(&mut self, message: &Message) -> usize {
        if !self.fifo {
            return 0;
        }
        let (blocked, unread) = self.unread.iter().partition(|number| {
            self.held
                .get(number)
                .is_some_and(|held| held.group == message.group)
        });
        self.unread = unread;
        let blocked: VecDeque<i64> = blocked;
        for number in &blocked {
            self.release(*number);
        }
        blocked.len()
    }

    /// The rows of the messages numbered below `end` are durable. Returns the messages, to delete.
    pub fn inserted(&mut self, end: i64) -> Vec<Message> {
        let later = self.held.split_off(&end);
        let messages: Vec<_> = std::mem::replace(&mut self.held, later)
            .into_values()
            .collect();
        for message in &messages {
            self.numbers.remove(&message.id);
            self.inserted.insert(&message.id);
        }
        messages
    }

    fn release(&mut self, number: i64) -> Option<Message> {
        let message = self.held.remove(&number)?;
        self.numbers.remove(&message.id);
        Some(message)
    }
}

/// The messages to delete, in the order that keeps a FIFO queue safe to replay.
///
/// If a message stayed in the queue while a later one of its group was deleted, a restarted
/// Server would insert it after the later one. So a message is only deleted once those before it
/// in its group are, and what stays in the queue is always the end of a group.
pub(super) struct Deletions {
    groups: Vec<VecDeque<Message>>,
}

impl Deletions {
    pub fn new(fifo: bool, messages: Vec<Message>) -> Self {
        let mut groups: Vec<VecDeque<Message>> = Vec::new();
        let mut places = HashMap::new();
        for message in messages {
            if fifo {
                let place = *places
                    .entry(message.group.clone())
                    .or_insert_with(|| groups.len());
                if place == groups.len() {
                    groups.push(VecDeque::new());
                }
                groups[place].push_back(message);
            } else {
                groups.push(VecDeque::from([message]));
            }
        }
        Self { groups }
    }

    /// The messages that can be deleted now, at most `limit`, with the group of each.
    pub fn next(&self, limit: usize) -> Vec<(usize, Message)> {
        self.groups
            .iter()
            .enumerate()
            .filter_map(|(group, messages)| Some((group, messages.front()?.clone())))
            .take(limit)
            .collect()
    }

    /// The first message of `group` is deleted.
    pub fn deleted(&mut self, group: usize) {
        self.groups[group].pop_front();
    }

    /// The first message of `group` could not be deleted. Returns it and those after it.
    pub fn failed(&mut self, group: usize) -> VecDeque<Message> {
        std::mem::take(&mut self.groups[group])
    }

    /// Give up on every message that is left.
    pub fn give_up(&mut self) -> Vec<Message> {
        self.groups.drain(..).flatten().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn message(id: &str, group: &str) -> Message {
        Message {
            id: id.into(),
            receipt: format!("{id}-1"),
            group: Some(group.into()),
            body: Some(format!("body {id}")),
        }
    }

    fn again(id: &str, group: &str) -> Message {
        Message {
            receipt: format!("{id}-2"),
            ..message(id, group)
        }
    }

    fn read_all(inbox: &mut Inbox) -> Vec<(i64, String)> {
        std::iter::from_fn(|| inbox.read())
            .map(|(number, body)| (number, body.unwrap()))
            .collect()
    }

    fn receipts(messages: &[Message]) -> Vec<&str> {
        messages.iter().map(|m| m.receipt.as_str()).collect()
    }

    #[test]
    fn a_message_that_comes_again_before_its_insert_is_read_once() {
        let mut inbox = Inbox::new(true);
        inbox.receive(vec![message("a", "g"), message("b", "g")]);
        assert_eq!(inbox.read().unwrap().0, 0);
        // One has been read and the other has not.
        assert!(
            inbox
                .receive(vec![again("a", "g"), again("b", "g"), message("c", "g")])
                .is_empty()
        );
        let read = read_all(&mut inbox);
        assert_eq!(read, [(1, "body b".into()), (2, "body c".into())]);
        // The last receipts are the ones that work.
        assert_eq!(receipts(&inbox.inserted(3)), ["a-2", "b-2", "c-1"]);
        assert!(!inbox.is_holding());
    }

    #[test]
    fn a_message_that_comes_again_after_its_insert_is_only_deleted() {
        let mut inbox = Inbox::new(false);
        inbox.receive(vec![message("a", "g"), message("b", "g")]);
        read_all(&mut inbox);
        assert_eq!(receipts(&inbox.inserted(1)), ["a-1"]);
        let deletes = inbox.receive(vec![again("a", "g"), again("b", "g")]);
        assert_eq!(receipts(&deletes), ["a-2"]);
        assert!(!inbox.has_unread());
        assert_eq!(receipts(&inbox.inserted(2)), ["b-2"]);
    }

    #[test]
    fn a_remembered_message_waits_for_a_forgotten_one_before_it() {
        for fifo in [true, false] {
            let mut inbox = Inbox::new(fifo);
            inbox.inserted = RecentIds::new(1);
            let both = vec![message("a1", "a"), message("a2", "a")];
            inbox.receive(both);
            read_all(&mut inbox);
            // Only a2 is remembered, and neither delete works.
            inbox.inserted(2);
            let deletes = inbox.receive(vec![
                again("a1", "a"),
                again("a2", "a"),
                message("a3", "a"),
                message("b1", "b"),
            ]);
            let read: Vec<_> = read_all(&mut inbox)
                .into_iter()
                .map(|read| read.1)
                .collect();
            if fifo {
                assert!(deletes.is_empty());
                assert_eq!(read, ["body a1", "body b1"]);
            } else {
                assert_eq!(receipts(&deletes), ["a2-2"]);
                assert_eq!(read, ["body a1", "body a3", "body b1"]);
            }
        }
    }

    #[test]
    fn a_skipped_message_holds_back_only_its_group_in_a_fifo_queue() {
        let messages = || {
            vec![
                message("a1", "a"),
                message("a2", "a"),
                message("b1", "b"),
                message("a3", "a"),
                message("b2", "b"),
            ]
        };
        for (fifo, following, left) in [
            (true, 1, &["body b1", "body b2"][..]),
            (false, 0, &["body b1", "body a3", "body b2"]),
        ] {
            let mut inbox = Inbox::new(fifo);
            inbox.receive(messages());
            inbox.read();
            let (number, _) = inbox.read().unwrap();
            let (skipped, count) = inbox.skip(number).unwrap();
            assert_eq!((&*skipped.id, count), ("a2", following));
            let read: Vec<_> = read_all(&mut inbox)
                .into_iter()
                .map(|read| read.1)
                .collect();
            assert_eq!(read, left);
            // It is not deleted, and is read again when it comes again.
            let deletes = inbox.inserted(5);
            assert!(!deletes.iter().any(|message| &*message.id == "a2"));
            assert_eq!(deletes.len(), 1 + left.len());
            inbox.receive(vec![again("a2", "a")]);
            assert_eq!(read_all(&mut inbox), [(5, "body a2".into())]);
        }
    }

    #[test]
    fn deletes_of_a_group_wait_for_the_ones_before() {
        let messages = vec![message("a1", "a"), message("a2", "a"), message("b1", "b")];
        let ids = |next: Vec<(usize, Message)>| -> Vec<String> {
            next.iter().map(|(_, m)| m.id.to_string()).collect()
        };
        let mut deletions = Deletions::new(true, messages.clone());
        assert_eq!(ids(deletions.next(10)), ["a1", "b1"]);
        assert_eq!(ids(deletions.next(1)), ["a1"]);
        deletions.deleted(1);
        deletions.deleted(0);
        assert_eq!(ids(deletions.next(10)), ["a2"]);

        let mut deletions = Deletions::new(true, messages.clone());
        assert_eq!(deletions.failed(0).len(), 2);
        assert_eq!(ids(deletions.next(10)), ["b1"]);
        assert_eq!(deletions.give_up().len(), 1);
        assert!(deletions.next(10).is_empty());

        let deletions = Deletions::new(false, messages);
        assert_eq!(ids(deletions.next(10)), ["a1", "a2", "b1"]);
    }

    #[test]
    fn only_the_last_ids_are_remembered() {
        let mut recent = RecentIds::new(2);
        let ids: Vec<Arc<str>> = ["a", "b", "c"].map(Into::into).to_vec();
        assert!(recent.insert(&ids[0]));
        assert!(!recent.insert(&ids[0]));
        recent.insert(&ids[1]);
        recent.insert(&ids[2]);
        assert!(!recent.contains("a") && recent.contains("b") && recent.contains("c"));
    }
}
