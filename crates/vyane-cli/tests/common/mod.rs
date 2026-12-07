#[path = "../../src/test_support.rs"]
mod support;

pub use support::private_tempdir;

/// Preserves `LLVM_PROFILE_FILE` across `Command::env_clear()` so instrumented
/// child binaries under `cargo llvm-cov` write coverage profiles to the
/// collector path instead of dropping `default_*.profraw` into fixture dirs.
#[allow(dead_code)]
pub trait CommandEnvExt {
    fn preserve_llvm_profile_file(&mut self) -> &mut Self;
}

impl CommandEnvExt for std::process::Command {
    fn preserve_llvm_profile_file(&mut self) -> &mut Self {
        if let Some(profile_file) = std::env::var_os("LLVM_PROFILE_FILE") {
            self.env("LLVM_PROFILE_FILE", profile_file);
        }
        self
    }
}

impl CommandEnvExt for assert_cmd::Command {
    fn preserve_llvm_profile_file(&mut self) -> &mut Self {
        if let Some(profile_file) = std::env::var_os("LLVM_PROFILE_FILE") {
            self.env("LLVM_PROFILE_FILE", profile_file);
        }
        self
    }
}
