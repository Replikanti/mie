# Architecture Decision Records

ADR-001 … ADR-024 are the accepted baseline of the design document set and
live together in [`../design/BTC_MIE_ADRs.md`](../design/BTC_MIE_ADRs.md).

Decisions made during implementation get one file each here, continuing the
numbering:

- **File**: `NNN-kebab-slug.md`, where `NNN` is the next free number. Numbers
  are never reused; rejected ADRs keep their file.
- **Title line**: `# ADR-NNN: <title>`.
- **Header**: `- Status: proposed | accepted | rejected | superseded by ADR-MMM`
  and `- Date: YYYY-MM-DD`. An accepted ADR that received a justification
  addendum adds `- Amended: YYYY-MM-DD (#N)` after `- Date:`, one line per
  addendum.
- **Sections**: `Context`, `Decision`, `Consequences` (including the negative
  ones), `Alternatives considered`. A proposed ADR adds `Accept when` — the
  event or measurement that settles it.
- **Lifecycle**: a proposed ADR may be edited freely. An accepted ADR changes
  only its status line, apart from a justification addendum and a split into
  parts (both below); changing the decision means a new ADR that supersedes
  it. The same applies to the baseline ADR-001 … ADR-024.
- **Justification addendum**: an accepted ADR in this directory (not the
  baseline file) may receive a dated
  `## Justification addendum (YYYY-MM-DD)` section, appended at the end of
  the file, plus the `- Amended:` header line, where `#N` is the issue that
  asked for it. The addendum only explains why the existing decisions and
  numbers hold: their source, their derivation, what breaks at a different
  value, and the true history of when each value was set. It changes no
  value, threshold, acceptance criterion or normative statement. If
  justifying a number shows that the number is wrong, the new value goes
  through a superseding ADR. Review gate: the diff of the original sections
  is empty, except for the `- Amended:` line and the appended addendum. Why
  this exists: superseding a decision that still stands would mark it as
  replaced, and rewriting accepted text would erase what was decided on
  which evidence. An addendum that would take the file over its size limit
  (below) goes into a part of its own; the `- Amended:` line and the row in
  the parts table stay in the ADR file.
- **Size**: a markdown file in this repository has at most 32,768 bytes, an
  `AGENTS.md` at most 16,384. `crates/mie-cli/tests/markdown.rs` checks both,
  and that relative links and anchors resolve. An ADR over the limit is split
  into parts, see below.
- **When**: a PR that makes a design decision adds or flips an ADR, and issue
  plans name the ADRs they touch.

## Size: why these limits, and how to split

Coding agents read these files, and above a certain size they lose text
without an error. Measured 2026-12-23: Codex returns 40,000 bytes of one
command's output, Claude Code cuts a file it loads later at 40,000 characters
in a 200K window, and its reader returns 25,000 tokens. 32,768 bytes is under
the smallest of the three and leaves about 7 KB for a command's other output.
Above 40,000 the middle of a file is lost; a much lower limit means more
parts and gains nothing. `AGENTS.md` has 16,384 because Codex keeps 32,768
bytes of the whole chain of `AGENTS.md` files, so two levels of this size
fit, and because the file is paid for on every request.

How to split a document (`CHANGELOG.md` has its own recipe in
[`docs/release.md`](../release.md)):

- **Files**: `NNN-slug.md` keeps its path and becomes part one: title,
  header, `Context`, `Consequences`, and as much of the `Decision` as fits.
  The parts are `NNN-slug/NN-topic.md`, numbered from 02 in document order.
- **Cuts**: at level-2 headings, then level-3, then level-4; where a section
  has none and is still too long, at the start of a list item. A moved range
  is contiguous and keeps its own headings.
- **Added lines**: in part one a table `| Part | Holds |` directly above
  `## Context` (in a study report above `## Summary`), and at each place a
  range was taken out one line
  `Part N, moved unchanged: [<holds>](<path>).` with a blank line before and
  after. In a part one title line
  `# [ADR-NNN](../NNN-slug.md), part N: <holds>`. `<holds>` quotes the
  document's own headings or bold leads. No summary is written: an accepted
  ADR gets no new wording.
- **Links**: a relative link in moved text gets one more `../`, and a link to
  an anchor in a moved section names the part.
- **Room**: part one keeps at least 1,024 bytes free. The longest status
  clause added to an accepted ADR so far (ADR-062's for ADR-067) has 763
  bytes; with less room the next superseding ADR would force a new cut.

### Review gate for a split

A split changes no wording. The PR shows the output of these two commands and
explains every line of it:

```sh
export LC_ALL=C
f=docs/adr/NNN-slug.md; d=${f%.md}
# 1. Same lines: '<' is a line that is in no part, '>' an added line.
diff <(git show origin/main:$f | sort) <(cat $f $d/*.md | sort)
# 2. Same order: a moved line out of order or reworded shows up as '>'.
for p in $f $d/*.md; do diff -d <(git show origin/main:$f) $p | grep '^> .'; done
```

Command 1 shows that every original line stands in exactly one file, command
2 that each file is the original minus whole ranges plus the added lines. A
link that had to change appears once as `<` and once as `>`. For a document
that already had parts, the old text in both commands is
`git show origin/main:$f origin/main:$d/NN-topic.md …`, with every part that
stood on `main`.

## Index

Index: `ls docs/adr/`. Status index: `grep -H '^- Status' docs/adr/[0-9]*.md`.
Addendum index: `grep -H '^- Amended' docs/adr/[0-9]*.md`.
