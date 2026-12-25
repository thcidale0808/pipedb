//! Replays what the README's `psql` commands get from the Database its walkthrough builds, as
//! recorded from the Python version.

mod fixture;

use fixture::load;
use fixture::server::{Server, replay};
use fixture::storage::{Area, restore};

#[test]
fn the_walkthrough_psql_commands_are_answered_as_recorded() {
    let recorded = load("walkthrough");
    let area = Area::new();
    let data_dir = area.data_dir();
    restore(&data_dir, &recorded["image"]);
    let mut server = Server::start(&data_dir, &[]);
    replay(
        &recorded["events"],
        "the walkthrough",
        &mut server,
        &data_dir,
        |_| {},
    );
    server.interrupt();
}
