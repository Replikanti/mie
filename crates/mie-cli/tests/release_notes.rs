//! `tools/release-notes.sh`, whose output is the text of a GitHub release.

mod common;

use common::TempDir;
use std::path::Path;
use std::process::{Command, Output};

/// The script for release 1.2.3 of a changelog holding `text`.
fn notes(text: &str) -> Output {
    let dir = TempDir::new("release-notes");
    let changelog = dir.path().join("CHANGELOG.md");
    std::fs::write(&changelog, text).unwrap();
    Command::new("sh")
        .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tools/release-notes.sh"))
        .arg("1.2.3")
        .arg(&changelog)
        .output()
        .unwrap()
}

fn printed(text: &str) -> String {
    let output = notes(text);
    assert!(output.status.success(), "{output:?}");
    String::from_utf8(output.stdout).unwrap()
}

#[test]
fn a_docs_link_points_at_the_tag() {
    let text = "\
## [Unreleased]

[new](docs/new.md)

## [1.2.3] - 2026-01-01

| [one](docs/a/01.md) | [two](docs/a/02.md#x) |
- `docs/a.md`, (docs/b), [web](https://example.com/docs/c)

## [1.2.2] - 2025-01-01

[old](docs/old.md)
";
    let base = "https://github.com/Replikanti/mie/blob/v1.2.3/docs";
    assert_eq!(
        printed(text),
        format!(
            "| [one]({base}/a/01.md) | [two]({base}/a/02.md#x) |\n\
             - `docs/a.md`, (docs/b), [web](https://example.com/docs/c)\n"
        )
    );
}

#[test]
fn a_section_without_links_is_unchanged() {
    let body = "### Added\n\n- **One.** A & B \\ `C`\n  | D\n\n### Fixed\n\n- Two.\n";
    let text =
        format!("# Changelog\n\n## [1.2.3] - 2026-01-01\n\n{body}\n\n## [1.2.2]\n\n- Old.\n");
    assert_eq!(printed(&text), body);
}

#[test]
fn the_list_of_older_releases_is_not_part_of_the_notes() {
    let text = "\
## [1.2.3] - 2026-01-01

- One.

## Older releases

- [1.2.2](docs/changelog/1.2.2.md)
";
    assert_eq!(printed(text), "- One.\n");
}

#[test]
fn a_heading_in_a_fence_does_not_end_the_section() {
    let body = "\
- One:

```md
## [1.2.3]
``` not closing
## Two
  ```

~~~~
```
~~~
## Three
~~~~

``` a ``` is a code span.
- Four.
";
    let after = "\n## Older releases\n\n- Old.\n";
    let before = "## [Unreleased]\n\n```\n## [1.2.3]\n```\n\n";
    let text = format!("{before}## [1.2.3] - 2026-01-01\n\n{body}{after}");
    assert_eq!(printed(&text), body);
    // A line at the margin ends a list item, and the fence in it.
    let text = format!("## [1.2.3]\n\n- One:\n\n  ```\n  code\n{after}");
    assert_eq!(printed(&text), "- One:\n\n  ```\n  code\n");
}

#[test]
fn a_missing_or_blank_section_fails() {
    for text in [
        "## [1.2.4]\n\n- Other.\n",
        "## [1.2.3]\n \t\n\n## [1.2.2]\n\n- Old.\n",
        "## [1.2.3]\n\n## Older releases\n\n- Old.\n",
        "",
    ] {
        let output = notes(text);
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        assert!(output.stdout.is_empty(), "{output:?}");
    }
}
