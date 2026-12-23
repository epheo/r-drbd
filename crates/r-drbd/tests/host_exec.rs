//! A command that never ran must not read as the command's own answer.

use std::process::Command;

#[test]
fn a_command_that_never_ran_exits_125() {
    let out = Command::new(env!("CARGO_BIN_EXE_r-drbd"))
        .args(["host-exec", "/nonexistent", "--", "test", "-e", "/"])
        .output()
        .expect("run r-drbd host-exec");
    assert_eq!(out.status.code(), Some(125));
    assert!(out.stderr.starts_with(b"host-exec: "));
}
