//! Argv dispatch for `ogt <program> [args...]` — the `env`/`time`/`nice`
//! pattern. `argv[1]` names the child literally; everything after it is
//! forwarded byte-for-byte and never inspected or re-parsed. There is no
//! `--` separator and no argument-parsing dependency: a parser reserves
//! top-level `-h`/`--help`/`-V`/`--version`, and reserving them would make
//! `ogt grep -h` silently print ogt's help instead of grep's — a
//! correctness bug of exactly the kind this tool exists to avoid.
//!
//! The literal `argv[1]` values `report`, `hook`, and `init` are reserved
//! the same way, for `ogt report [...]` (see `crate::report`),
//! `ogt hook` (see `crate::hook`, the PreToolUse hook), and
//! `ogt init [...]` (see `crate::init`, its installer). The trade-off
//! is the same one the flag reservations already accept: a program
//! literally named `report`, `hook`, or `init` can no longer be run as
//! `ogt <name>`, only by path (e.g. `ogt ./hook`).
//!
//! `program` is never spawned with a bare `Command::new(&program)` — see
//! `path_shim` for why (PATH-shim recursion) and how the actual program
//! and PATH the child gets are resolved.

use std::ffi::{OsStr, OsString};
use std::io::Write;
use std::process::Command;

use crate::fold::FoldConfig;
use crate::hook;
use crate::init;
use crate::report;
use crate::runner::{basename, run_with};
use crate::targets::{TARGETS, bypasses_fold};
use crate::track::TrackConfig;

use super::help::{help_text, version};
use super::passthrough;
use super::path_shim;

/// Whether `program`'s basename is one of ogt's fold targets — the same
/// decision `main_with` routes argv on. Exposed via `cli::is_fold_target`
/// so `hook::decide`'s tests can assert its rewrite decision agrees with
/// this one for every name in `crate::targets::TARGETS`.
pub(crate) fn is_fold_target(program: &OsStr) -> bool {
    TARGETS.contains(&basename(program).as_str())
}

/// Printed on stderr when ogt is invoked with no program at all.
const USAGE: &str = "usage: ogt <program> [args...]\n";

/// Run the CLI and return the process exit code. Never panics.
///
/// `args` is the full process argv including `argv[0]`, exactly as
/// `std::env::args_os()` yields it — this lets tests drive `main_with`
/// identically to the real binary. `out`/`err` receive ogt's own
/// output (help/usage/version) and the fold-gated stdout/stderr of a
/// target command; a non-target command's streams bypass both and go
/// straight to this process's real, inherited stdio.
pub fn main_with(
    args: impl Iterator<Item = OsString>,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> i32 {
    let post_program: Vec<OsString> = args.skip(1).collect();

    let Some(program) = post_program.first().cloned() else {
        let _ = err.write_all(USAGE.as_bytes());
        return 2;
    };

    // Intercept ogt's own help/version ONLY when the entire
    // post-program argv is this one token — `ogt grep --help` (len 2)
    // must reach grep untouched; only `ogt --help` (len 1) is ogt's.
    if post_program.len() == 1
        && let Some(flag) = program.to_str()
        && matches!(flag, "--help" | "-h" | "--version" | "-V")
    {
        let text = if matches!(flag, "--help" | "-h") {
            help_text()
        } else {
            version()
        };
        let _ = out.write_all(text.as_bytes());
        return 0;
    }

    // Reserved literal, intercepted before the fold-target branch below —
    // see the module doc comment for the trade-off this accepts.
    if program.to_str() == Some("report") {
        let report_args: Vec<String> = post_program[1..]
            .iter()
            .map(|a| a.to_string_lossy().into_owned())
            .collect();
        return report::run(&report_args, out, err);
    }

    if program.to_str() == Some("hook") {
        let mut stdin = std::io::stdin();
        return hook::run(&mut stdin, out, err);
    }

    if program.to_str() == Some("init") {
        let init_args: Vec<String> = post_program[1..]
            .iter()
            .map(|a| a.to_string_lossy().into_owned())
            .collect();
        return init::run(&init_args, out, err);
    }

    // PATH-shim support (see `path_shim`): when a shim on PATH invoked us,
    // it exported OGT_SHIM_DIR to its own directory. Spawning `program`
    // through a plain `Command::new` would resolve it straight back to
    // that same shim and loop forever, so resolve against PATH with the
    // shim dir removed and spawn the resolved absolute path instead. When
    // OGT_SHIM_DIR is unset, `resolve_spawn` returns `program` and `None`
    // unchanged — this path is then identical to before the feature
    // existed.
    let shim_dir = std::env::var_os(path_shim::OGT_SHIM_DIR);
    let path_var = std::env::var_os("PATH");
    let (spawn_program, reduced_path) =
        path_shim::resolve_spawn(&program, shim_dir.as_deref(), path_var.as_deref());

    let forwarded = &post_program[1..];
    let mut cmd = Command::new(&spawn_program);
    cmd.args(forwarded);
    if let Some(reduced) = &reduced_path {
        // Same reduced PATH for the child: a wrapped `cargo` that itself
        // spawns `git` gets the real `git`, never another shim.
        cmd.env("PATH", reduced);
    }

    if is_fold_target(&program) && !bypasses_fold(&program, forwarded) {
        dispatch_target(
            cmd,
            &program,
            &FoldConfig::from_env(),
            &TrackConfig::from_env(),
            out,
            err,
        )
    } else {
        passthrough::run_passthrough(
            cmd,
            &program,
            &FoldConfig::from_env(),
            &TrackConfig::from_env(),
            err,
        )
    }
}

/// Run a fold-target command under `cfg`/`track_cfg`. Split out from
/// `main_with` so tests can drive the fold-gate and tracking wiring with
/// explicit configs instead of the real process environment.
fn dispatch_target(
    cmd: Command,
    program: &OsString,
    cfg: &FoldConfig,
    track_cfg: &TrackConfig,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> i32 {
    match run_with(cmd, cfg, track_cfg, out, err) {
        Ok(outcome) => outcome.exit_code,
        Err(io_err) => passthrough::exit_code_for_spawn_error(&io_err, err, program),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn argv(tokens: &[&str]) -> Vec<OsString> {
        tokens.iter().map(OsString::from).collect()
    }

    #[test]
    fn is_fold_target_matches_every_target_and_rejects_non_targets() {
        for name in TARGETS {
            assert!(
                is_fold_target(OsStr::new(name)),
                "{name} should route to the fold path"
            );
        }
        for name in ["echo", "xargs"] {
            assert!(
                !is_fold_target(OsStr::new(name)),
                "{name} should take the passthrough path"
            );
        }
    }

    #[test]
    fn no_program_exits_2_and_spawns_nothing() {
        let mut out = Vec::new();
        let mut err = Vec::new();
        let code = main_with(argv(&["ogt"]).into_iter(), &mut out, &mut err);
        assert_eq!(code, 2);
        assert!(out.is_empty());
        assert_eq!(err, USAGE.as_bytes());
    }

    #[test]
    fn bare_help_and_version_flags_print_ogts_own_text() {
        for flag in ["--help", "-h"] {
            let mut out = Vec::new();
            let mut err = Vec::new();
            let code = main_with(argv(&["ogt", flag]).into_iter(), &mut out, &mut err);
            assert_eq!(code, 0);
            assert_eq!(out, help_text().as_bytes());
            assert!(err.is_empty());
        }
        for flag in ["--version", "-V"] {
            let mut out = Vec::new();
            let mut err = Vec::new();
            let code = main_with(argv(&["ogt", flag]).into_iter(), &mut out, &mut err);
            assert_eq!(code, 0);
            assert_eq!(out, version().as_bytes());
            assert!(err.is_empty());
        }
    }

    #[test]
    #[cfg(unix)]
    fn grep_help_is_forwarded_to_grep_not_intercepted() {
        let mut out = Vec::new();
        let mut err = Vec::new();
        let code = main_with(
            argv(&["ogt", "grep", "--help"]).into_iter(),
            &mut out,
            &mut err,
        );
        // grep's own --help exits 0 on GNU grep, 2 on some BSD variants —
        // either way the printed text, not the code, is what proves this
        // reached grep rather than ogt's intercept.
        let _ = code;
        out.extend_from_slice(&err);
        assert_ne!(
            out,
            help_text().as_bytes(),
            "ogt's own help must not print for `ogt grep --help`"
        );
        assert!(!out.is_empty(), "grep --help must print something");
    }

    #[test]
    #[cfg(unix)]
    fn target_command_folds_above_threshold_and_passes_through_below_it() {
        let tmp = tempfile::tempdir().unwrap();
        let fold_dir = tmp.path().join("folds");

        // Above the threshold: many matching lines force a fold.
        let big_file = tmp.path().join("big.txt");
        let mut f = std::fs::File::create(&big_file).unwrap();
        for i in 1..=40_000 {
            writeln!(f, "line {i} match").unwrap();
        }
        let cfg = FoldConfig {
            threshold_tokens: 100,
            directory: Some(fold_dir.clone()),
            ..FoldConfig::default()
        };
        // Tracking is exercised in `runner::spawn`'s own tests; disabled
        // here so this test isn't also asserting on a tracking file.
        let track = TrackConfig {
            enabled: false,
            ..TrackConfig::default()
        };
        let program = OsString::from("grep");
        let mut cmd = Command::new(&program);
        cmd.args(["match", big_file.to_str().unwrap()]);
        let mut out = Vec::new();
        let mut err = Vec::new();
        let code = dispatch_target(cmd, &program, &cfg, &track, &mut out, &mut err);
        assert_eq!(code, 0);
        let printed = String::from_utf8(out).unwrap();
        assert!(
            printed.contains("[full output: "),
            "output above the threshold must fold, got: {printed}"
        );
        assert!(err.is_empty());

        // Below the threshold: one matching line passes through untouched.
        let small_file = tmp.path().join("small.txt");
        std::fs::write(&small_file, "only match here\n").unwrap();
        let cfg = FoldConfig {
            threshold_tokens: 25_000,
            directory: Some(fold_dir),
            ..FoldConfig::default()
        };
        let mut cmd = Command::new(&program);
        cmd.args(["match", small_file.to_str().unwrap()]);
        let mut out = Vec::new();
        let mut err = Vec::new();
        let code = dispatch_target(cmd, &program, &cfg, &track, &mut out, &mut err);
        assert_eq!(code, 0);
        assert_eq!(out, b"only match here\n");
    }

    #[test]
    fn init_literal_is_intercepted_before_the_target_dispatch() {
        // `init` isn't a fold target, so this also proves the reserved
        // literal is checked before the passthrough/target branch, not
        // relying on TARGETS to keep it from falling through.
        let mut out = Vec::new();
        let mut err = Vec::new();
        let code = main_with(
            argv(&["ogt", "init", "--help"]).into_iter(),
            &mut out,
            &mut err,
        );
        assert_eq!(code, 0);
        let text = String::from_utf8(out).unwrap();
        assert!(text.contains("ogt init"));
        assert!(err.is_empty());
    }

    #[test]
    #[cfg(unix)]
    fn nonexistent_nontarget_program_exits_127() {
        let mut out = Vec::new();
        let mut err = Vec::new();
        // This program's basename is not a fold target, so it exercises
        // `passthrough::exit_code_for_spawn_error` directly; the real,
        // fully-inherited-stdio version of this is in tests/cli.rs.
        let code = main_with(
            argv(&["ogt", "ogt-test-does-not-exist-xyz"]).into_iter(),
            &mut out,
            &mut err,
        );
        assert_eq!(code, 127);
        assert!(out.is_empty());
    }
}
