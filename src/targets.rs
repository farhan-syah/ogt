//! The one list of programs ogt folds — matched on the basename of
//! `argv[1]` by `cli::dispatch::is_fold_target` and on the first
//! remaining word's basename by `hook::decide::rewrite`. Both modules
//! import this constant instead of keeping their own copy: two
//! independent lists that happen to agree today is exactly the shape of
//! bug that goes silent — a name present in one but not the other either
//! skips the gate entirely or gets rewritten into a dead no-op path. See
//! `hook::decide`'s tests for the regression guard that checks the two
//! real decision functions agree on every name here.

use std::ffi::{OsStr, OsString};

use crate::runner::basename;

/// Programs ogt folds. Everything else takes the passthrough path
/// (`cli::dispatch`) or is left alone untouched (`hook::decide`).
pub(crate) const TARGETS: [&str; 8] = ["grep", "cat", "find", "rg", "cargo", "git", "ls", "diff"];

/// `git` subcommands that speak a machine protocol on stdout rather than
/// human-facing text: `cat-file --batch` streams `<sha> <type> <size>\n<bytes>`
/// per request, `archive` writes a tarball, `hash-object` writes an oid, and
/// the index/ref plumbing writes records a caller parses byte-for-byte.
///
/// Folding any of these replaces the stream with a head/tail summary and a
/// pointer to a fold file, which the caller cannot parse — `hermes update`
/// read its own target `pyproject.toml` through `git cat-file --batch` and
/// reported it as invalid TOML because what came back was a fold hint.
pub(crate) const GIT_PLUMBING: [&str; 22] = [
    "cat-file",
    "hash-object",
    "ls-files",
    "ls-tree",
    "diff-tree",
    "for-each-ref",
    "rev-list",
    "rev-parse",
    "show-ref",
    "symbolic-ref",
    "update-index",
    "read-tree",
    "write-tree",
    "commit-tree",
    "merge-base",
    "check-ignore",
    "check-attr",
    "archive",
    "bundle",
    "pack-objects",
    "unpack-objects",
    "index-pack",
];

/// Whether this invocation must bypass folding even though its program is a
/// fold target. Only `git` qualifies today: its plumbing subcommands and any
/// `-z` (NUL-separated) invocation are machine protocols, and buffering them
/// breaks the caller. Everything else keeps folding.
pub(crate) fn bypasses_fold(program: &OsStr, args: &[OsString]) -> bool {
    if basename(program) != "git" {
        return false;
    }
    // `-z` means NUL-separated records for every git command that takes it.
    if args.iter().any(|arg| arg == "-z") {
        return true;
    }
    match git_subcommand(args) {
        Some(sub) => GIT_PLUMBING.contains(&sub.as_str()),
        None => false,
    }
}

/// The subcommand word of a git argv, skipping the global options that
/// precede it — including the ones that take a separate value (`-C <path>`,
/// `-c <k=v>`), which is how the updater invokes git:
/// `git -c gc.autoDetach=false -C <root> cat-file --batch`.
fn git_subcommand(args: &[OsString]) -> Option<String> {
    const VALUE_OPTIONS: [&str; 8] = [
        "-C",
        "-c",
        "--git-dir",
        "--work-tree",
        "--namespace",
        "--exec-path",
        "--super-prefix",
        "--config-env",
    ];

    let mut i = 0;
    while i < args.len() {
        let arg = args[i].to_string_lossy();
        if arg == "--" {
            return args
                .get(i + 1)
                .map(|next| next.to_string_lossy().into_owned());
        }
        if arg.starts_with('-') {
            i += if VALUE_OPTIONS.contains(&arg.as_ref()) {
                2
            } else {
                1
            };
            continue;
        }
        return Some(arg.into_owned());
    }
    None
}

/// Oxford-comma sentence of `TARGETS`, e.g.
/// "grep, cat, find, rg, cargo, git, ls, and diff".
pub(crate) fn oxford_list() -> String {
    match TARGETS.split_last() {
        None => String::new(),
        Some((last, [])) => (*last).to_string(),
        Some((last, rest)) => format!("{}, and {last}", rest.join(", ")),
    }
}

/// Slash-joined list of `TARGETS`, e.g. "grep/cat/find/rg/cargo/git/ls/diff"
/// — used in running prose where an Oxford-comma sentence would read as a
/// list rather than a compact scope tag.
pub(crate) fn slash_list() -> String {
    TARGETS.join("/")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn argv(items: &[&str]) -> Vec<OsString> {
        items.iter().map(OsString::from).collect()
    }

    #[test]
    fn git_plumbing_bypasses_fold_through_global_options() {
        // The shape the Hermes updater uses: global -c and -C before the subcommand.
        let args = argv(&[
            "-c",
            "gc.autoDetach=false",
            "-C",
            "/repo",
            "cat-file",
            "--batch",
        ]);
        assert!(bypasses_fold(OsStr::new("git"), &args));
    }

    #[test]
    fn git_plumbing_bypasses_fold_for_binary_writers() {
        assert!(bypasses_fold(
            OsStr::new("git"),
            &argv(&["archive", "HEAD"])
        ));
        assert!(bypasses_fold(
            OsStr::new("git"),
            &argv(&["hash-object", "-w", "--stdin"])
        ));
        assert!(bypasses_fold(
            OsStr::new("git"),
            &argv(&["rev-parse", "HEAD"])
        ));
    }

    #[test]
    fn nul_separated_commands_bypass_fold() {
        assert!(bypasses_fold(
            OsStr::new("git"),
            &argv(&["status", "--porcelain=v2", "-z"])
        ));
    }

    #[test]
    fn git_porcelain_still_folds() {
        assert!(!bypasses_fold(
            OsStr::new("git"),
            &argv(&["log", "--oneline", "-20"])
        ));
        assert!(!bypasses_fold(OsStr::new("git"), &argv(&["status"])));
        assert!(!bypasses_fold(
            OsStr::new("git"),
            &argv(&["diff", "--stat"])
        ));
    }

    #[test]
    fn other_targets_are_unaffected() {
        assert!(!bypasses_fold(OsStr::new("grep"), &argv(&["cat-file"])));
        assert!(!bypasses_fold(OsStr::new("cat"), &argv(&["-z"])));
    }

    #[test]
    fn git_without_a_subcommand_keeps_folding() {
        assert!(!bypasses_fold(OsStr::new("git"), &argv(&[])));
        assert!(!bypasses_fold(OsStr::new("git"), &argv(&["--version"])));
    }

    #[test]
    fn oxford_list_names_every_target_and_ends_with_a_final_and() {
        let list = oxford_list();
        for t in TARGETS {
            assert!(list.contains(t), "oxford list lost {t}");
        }
        assert!(list.ends_with("and diff"), "got: {list}");
    }

    #[test]
    fn slash_list_joins_every_target_with_slashes() {
        assert_eq!(slash_list(), "grep/cat/find/rg/cargo/git/ls/diff");
    }
}
