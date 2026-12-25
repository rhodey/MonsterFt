use monsterft::{gate::GateOptions, proc::Options};
use std::time::Duration;

// Allow CI to override timeouts - CPUs can be much slower
fn ci() -> bool {
    std::env::var_os("MONSTERFT_CI").is_some_and(|value| value == "1")
}

pub fn gate_options() -> GateOptions {
    let mut options = GateOptions::default();

    if ci() {
        options.local_timeout = Duration::from_secs(10);
        options.apply_timeout = Some(Duration::from_secs(10));
    }

    options
}

pub fn proc_options() -> Options {
    let mut options = Options::default();
    options.protocol.election_timeout = Duration::from_millis(100);

    if ci() {
        options.protocol.election_timeout = Duration::from_secs(2);
        options.protocol.append_timeout = Duration::from_secs(10);
        options.local_timeout = Duration::from_secs(10);
    }

    options
}
