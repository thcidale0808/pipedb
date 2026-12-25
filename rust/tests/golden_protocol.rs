//! Replays the conversations the Python version's Server has with its clients.

mod fixture;

use fixture::server::{Server, replay};
use fixture::{entries, load};

#[test]
fn conversations_are_answered_as_recorded() {
    let recorded = load("protocol");
    for (name, events) in entries(&recorded) {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("data");
        let mut server = Server::start(&data_dir, &[]);
        replay(events, name, &mut server, &data_dir);
        server.interrupt();
    }
}
