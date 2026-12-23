//! The markdown files of the repository: small enough for a coding agent to
//! read whole, `CLAUDE.md` only a pointer, relative links that resolve
//! (#242). The limits and their source: `docs/adr/README.md`, "Size".

mod common;

use common::TempDir;
use std::collections::BTreeMap;
use std::path::Path;

/// The most bytes an `AGENTS.md` may have.
const AGENTS_LIMIT: usize = 16_384;
/// The most bytes any other markdown file may have.
const LIMIT: usize = 32_768;
/// What every `CLAUDE.md` holds, with or without a final newline.
const POINTER: &str = "@AGENTS.md";
/// The directories at the root that are not part of the repository.
const SKIPPED: [&str; 4] = [".git", "target", "worktrees", "data"];

/// The documents still to be split (#242). The list only shrinks: an entry
/// whose file is within its limit is a finding.
const OVER_LIMIT: &[&str] = &[
    "docs/adr/032-binance-live-capture.md",
    "docs/adr/036-volume-profile.md",
    "docs/adr/037-market-structure.md",
    "docs/adr/038-binance-order-book-sync.md",
    "docs/adr/050-aggtrades-fold-from-the-trades-archive.md",
    "docs/adr/051-order-flow-candidates.md",
    "docs/adr/052-history-chain-and-warm-start.md",
    "docs/adr/053-bias-and-trigger-rules.md",
    "docs/adr/054-context-records-and-sampling.md",
    "docs/adr/055-forward-outcome-labels.md",
    "docs/adr/056-forward-outcome-labels-v2.md",
    "docs/adr/057-conditional-outcome-dataset.md",
    "docs/adr/058-order-flow-conditional-studies.md",
    "docs/adr/060-backtest-semantics-on-spec-text-v1.md",
    "docs/adr/062-raw-data-retention-and-storage-tiers.md",
    "docs/adr/064-p1-replication-pre-registration.md",
    "docs/adr/065-intact-hot-journal-and-import-ledger-repair.md",
    "docs/research/028-order-flow-interactions.md",
];

/// Everything wrong with the markdown files under `root`, sorted; the files
/// in `over_limit` may be, and must be, over their size limit.
fn findings(root: &Path, over_limit: &[&str]) -> Vec<String> {
    let mut found = Vec::new();
    let mut files = Vec::new();
    walk(root, "", &mut files, &mut found);
    if !files.iter().any(|file| file == "CLAUDE.md") {
        found.push(format!("CLAUDE.md: missing, it holds the line {POINTER}"));
    }
    for listed in over_limit {
        if !files.iter().any(|file| file == listed) {
            found.push(format!(
                "{listed}: no such markdown file, remove it from OVER_LIMIT"
            ));
        }
    }
    for file in &files {
        match std::fs::read(root.join(file)) {
            Ok(bytes) => check(root, file, &bytes, over_limit, &mut found),
            Err(error) => found.push(format!("{file}: cannot be read: {error}")),
        }
    }
    found.sort();
    found
}

/// Collects the markdown files under `dir`, a path relative to `root` that
/// is empty or ends with `/`. Links to directories are not followed.
fn walk(root: &Path, dir: &str, files: &mut Vec<String>, found: &mut Vec<String>) {
    let entries =
        std::fs::read_dir(root.join(dir)).and_then(Iterator::collect::<Result<Vec<_>, _>>);
    let entries = match entries {
        Ok(entries) => entries,
        Err(error) => return found.push(format!("./{dir}: cannot be read: {error}")),
    };
    for entry in entries {
        let name = entry.file_name().to_string_lossy().into_owned();
        if dir.is_empty() && SKIPPED.contains(&name.as_str()) {
            continue;
        }
        let path = format!("{dir}{name}");
        if entry.file_type().is_ok_and(|kind| kind.is_dir()) {
            walk(root, &format!("{path}/"), files, found);
        } else if is_markdown(&path) && !entry.path().is_dir() {
            files.push(path);
        }
    }
}

fn is_markdown(path: &str) -> bool {
    path.to_ascii_lowercase().ends_with(".md")
}

/// The checks of one file.
fn check(root: &Path, file: &str, bytes: &[u8], over_limit: &[&str], found: &mut Vec<String>) {
    let name = file.rsplit('/').next().unwrap_or(file);
    let limit = if name == "AGENTS.md" {
        AGENTS_LIMIT
    } else {
        LIMIT
    };
    let size = bytes.len();
    let listed = over_limit.contains(&file);
    if size > limit && !listed {
        found.push(format!(
            "{file}: {size} bytes, the limit is {limit}; how to split it: \
             docs/adr/README.md, for CHANGELOG.md docs/release.md"
        ));
    }
    if size <= limit && listed {
        found.push(format!(
            "{file}: {size} bytes, within the limit of {limit}, remove it from OVER_LIMIT"
        ));
    }
    if name == "CLAUDE.md" && bytes.strip_suffix(b"\n").unwrap_or(bytes) != POINTER.as_bytes() {
        found.push(format!("{file}: must hold only the line {POINTER}"));
    }
    let Ok(text) = std::str::from_utf8(bytes) else {
        return found.push(format!("{file}: not UTF-8"));
    };
    let (blocks, unclear) = blocks(text);
    for (line, problem) in unclear {
        found.push(format!("{file}:{line}: {problem}"));
    }
    for block in blocks {
        for (at, link) in inline(&block.text).links {
            let line = block.line + block.text[..at].matches('\n').count();
            let (target, problem) = match link {
                Ok(target) => match problem(root, file, &target) {
                    Some(problem) => (target, problem),
                    None => continue,
                },
                Err(unsupported) => unsupported,
            };
            found.push(format!("{file}:{line}: {target}: {problem}"));
        }
    }
}

/// What is wrong with a link to `target` in `file`.
fn problem(root: &Path, file: &str, target: &str) -> Option<&'static str> {
    if has_scheme(target) {
        return None;
    }
    if target.starts_with('/') {
        return Some("an absolute path, use a relative one");
    }
    let (path, anchor) = match target.split_once('#') {
        Some((path, anchor)) => (path, Some(anchor)),
        None => (target, None),
    };
    let mut parts: Vec<&str> = file.split('/').collect();
    if !path.is_empty() {
        parts.pop();
    }
    for part in path.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                if parts.pop().is_none() {
                    return Some("leaves the repository");
                }
            }
            part => parts.push(part),
        }
    }
    let full = root.join(parts.join("/"));
    if !(full.is_dir() || full.is_file() && !path.ends_with('/')) {
        return Some("does not exist");
    }
    // A symlink on the way may point elsewhere.
    match (full.canonicalize(), root.canonicalize()) {
        (Ok(full), Ok(root)) if full.starts_with(&root) => {}
        _ => return Some("leaves the repository"),
    }
    let anchor = anchor?;
    if full.is_dir() || !is_markdown(&parts.join("/")) {
        return Some("an anchor is not supported here, only into a markdown file");
    }
    let text = std::fs::read_to_string(full).unwrap_or_default();
    let known = anchors(&text).iter().any(|known| known == anchor);
    (!known).then_some("no heading has this anchor")
}

/// Whether `target` starts with a URL scheme. A dot is legal in one but
/// means `file.md:12` here.
fn has_scheme(target: &str) -> bool {
    target.split_once(':').is_some_and(|(scheme, _)| {
        scheme.starts_with(|c: char| c.is_ascii_alphabetic())
            && scheme
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || "+-".contains(c))
    })
}

/// The anchors GitHub gives the headings of `text`: lower case, a space as
/// `-`, only letters, digits, `-` and `_` kept, and `-1`, `-2` for a repeated
/// one. Headings underlined with `===` or inside a list or a quote get none
/// here, so a link to one is a finding.
fn anchors(text: &str) -> Vec<String> {
    let mut seen: BTreeMap<String, usize> = BTreeMap::new();
    let headings = blocks(text).0.into_iter().filter(|block| block.heading);
    headings
        .map(|block| {
            let slug: String = inline(&block.text)
                .rendered
                .to_lowercase()
                .chars()
                .map(|c| if c == ' ' { '-' } else { c })
                .filter(|c| c.is_alphabetic() || c.is_ascii_digit() || "-_".contains(*c))
                .collect();
            let count = seen.entry(slug.clone()).or_default();
            *count += 1;
            match *count {
                1 => slug,
                n => format!("{slug}-{}", n - 1),
            }
        })
        .collect()
}

/// A heading, or lines within which a link or a code span may run on: a
/// paragraph, a list item, a table row. Without its list and quote markers.
struct Block {
    line: usize,
    text: String,
    heading: bool,
}

/// An open code fence.
struct Fence {
    mark: char,
    length: usize,
    /// How many quotes it is in, and the column its list item's text starts
    /// at (0 outside a list). It ends where one of them ends.
    quotes: usize,
    column: usize,
    line: usize,
}

const LINK_FORM: &str = "this form of a link is not supported";
const HTML: &str = "raw HTML is not supported; write it in Markdown, \
     put an example in backticks, and close a comment on its own line";
const UNCLOSED: &str = "a code fence that is never closed";
const UNCLEAR: &str = "a code fence at this place is not supported; \
     indent it no more than 3 spaces beyond the text it belongs to";

/// The blocks of `text` outside fenced code, and the lines of the fences this
/// check cannot follow, with the reason. Such a line opens no fence, so the
/// lines after it are still checked.
fn blocks(text: &str) -> (Vec<Block>, Vec<(usize, &'static str)>) {
    let mut blocks: Vec<Block> = Vec::new();
    let mut unclear = Vec::new();
    // Whether the next line of text belongs to the last block.
    let mut open = false;
    let mut fence: Option<Fence> = None;
    // The list items around a line: how many quotes each is in, and the
    // column its text starts at.
    let mut items: Vec<(usize, usize)> = Vec::new();
    for (index, line) in text.trim_start_matches('\u{feff}').lines().enumerate() {
        let number = index + 1;
        if let Some(opened) = &fence {
            let (quotes, inner) = strip_quotes(line, opened.quotes);
            let body = inner.trim_matches(BLANK);
            let indent = column(inner, body);
            if quotes == opened.quotes && (body.is_empty() || indent >= opened.column) {
                let length = run(body, opened.mark);
                if length >= opened.length
                    && body[length..].is_empty()
                    && indent <= opened.column + 3
                {
                    fence = None;
                }
                continue;
            }
            fence = None;
        }
        let (quotes, inner) = strip_quotes(line, usize::MAX);
        let mut body = inner.trim_matches(BLANK);
        if body.is_empty() {
            open = false;
            continue;
        }
        let indent = column(inner, body);
        let around: Vec<(usize, usize)> = items
            .iter()
            .copied()
            .filter(|&(level, start)| level < quotes || level == quotes && indent >= start)
            .collect();
        let mut start = match around.last() {
            Some(&(level, start)) if level == quotes => start,
            _ => 0,
        };
        let mut at = indent;
        let mut markers = Vec::new();
        while at <= start + 3
            && let Some(length) = list_marker(body)
        {
            let rest = body[length..].trim_start_matches(BLANK);
            let next = column(inner, rest);
            // Text 5 or more columns after the marker is indented code.
            let text = at + length + 1;
            start = if rest.is_empty() || next > text + 3 {
                text
            } else {
                next
            };
            markers.push((quotes, start));
            (at, body) = (next, rest);
        }
        let marker = !markers.is_empty();
        let title = heading(body);
        let opens = fence_mark(body);
        // A plain line may continue the paragraph of an item it stands
        // left of.
        // As GitHub reads it, a comment that starts a line is no paragraph.
        let comment = comment(body).is_some();
        if !open || marker || title.is_some() || opens.is_some() || comment {
            items = around;
            items.extend(markers);
        }
        if let Some((mark, length)) = opens {
            open = false;
            if at > start + 3 {
                unclear.push((number, UNCLEAR));
                continue;
            }
            fence = Some(Fence {
                mark,
                length,
                quotes,
                column: start,
                line: number,
            });
        } else if marker && fence_mark(strip_quotes(body, usize::MAX).1.trim_start()).is_some() {
            open = false;
            unclear.push((number, UNCLEAR));
        } else if let Some(title) = title {
            open = false;
            blocks.push(Block {
                line: number,
                text: title.to_owned(),
                heading: indent <= 3 && !marker && quotes == 0,
            });
        } else if open && !marker && !body.starts_with('|') && !comment {
            if let Some(block) = blocks.last_mut() {
                block.text.push('\n');
                block.text.push_str(body);
            }
        } else {
            open = !body.is_empty() && !comment;
            blocks.push(Block {
                line: number,
                text: body.to_owned(),
                heading: false,
            });
        }
    }
    // At the end of the file a quote or a list item ends too.
    if let Some(fence) = fence.filter(|fence| fence.quotes == 0 && fence.column == 0) {
        unclear.push((fence.line, UNCLOSED));
    }
    (blocks, unclear)
}

const BLANK: [char; 2] = [' ', '\t'];

/// The column at which `body`, the end of `line` but for trailing blanks,
/// starts.
fn column(line: &str, body: &str) -> usize {
    let start = line
        .trim_end_matches(BLANK)
        .len()
        .saturating_sub(body.len());
    line[..start].chars().fold(0, |column, c| match c {
        '\t' => (column / 4 + 1) * 4,
        _ => column + 1,
    })
}

/// Strips up to `most` quote markers, and says how many there were.
fn strip_quotes(line: &str, most: usize) -> (usize, &str) {
    let (mut quotes, mut line) = (0, line);
    while quotes < most
        && let Some(rest) = line.trim_start_matches(BLANK).strip_prefix('>')
    {
        quotes += 1;
        line = rest.strip_prefix(' ').unwrap_or(rest);
    }
    (quotes, line)
}

/// The length of the list marker `body` starts with.
fn list_marker(body: &str) -> Option<usize> {
    let digits = run_of(body, |c| c.is_ascii_digit());
    let length = match body[digits..].chars().next()? {
        '-' | '*' | '+' if digits == 0 => 1,
        '.' | ')' if digits > 0 => digits + 1,
        _ => return None,
    };
    let rest = &body[length..];
    (rest.is_empty() || rest.starts_with(BLANK)).then_some(length)
}

/// The mark and the length of the code fence `body` opens.
fn fence_mark(body: &str) -> Option<(char, usize)> {
    let mark = body.chars().next().filter(|c| "`~".contains(*c))?;
    let length = run(body, mark);
    (length >= 3 && (mark == '~' || !body[length..].contains('`'))).then_some((mark, length))
}

/// The text of a `#` heading.
fn heading(body: &str) -> Option<&str> {
    let level = run(body, '#');
    let title = &body[level..];
    if !(1..=6).contains(&level) || !(title.is_empty() || title.starts_with([' ', '\t'])) {
        return None;
    }
    let open = title.trim_end_matches('#');
    let closed = open.is_empty() || open.ends_with([' ', '\t']);
    Some(if closed { open } else { title }.trim())
}

/// How often `text` starts with `mark`, an ASCII character.
fn run(text: &str, mark: char) -> usize {
    run_of(text, |c| c == mark)
}

fn run_of(text: &str, is: impl Fn(char) -> bool) -> usize {
    text.len() - text.trim_start_matches(is).len()
}

/// The target of a link; for a form this check does not support, the text
/// there and the reason.
type Target = Result<String, (String, &'static str)>;

/// What a block shows, and its links.
#[derive(Default)]
struct Inline {
    /// The text without code marks, link targets and images.
    rendered: String,
    /// Where each link target starts, and the target.
    links: Vec<(usize, Target)>,
}

fn inline(text: &str) -> Inline {
    let mut inline = Inline::default();
    let mut at = definitions(text, &mut inline.links);
    // The open brackets; for an image, where its description starts.
    let mut open: Vec<Option<usize>> = Vec::new();
    while let Some(c) = text[at..].chars().next() {
        let start = at;
        at += c.len_utf8();
        let rest = &text[at..];
        match c {
            '\\' if rest.starts_with(|c: char| c.is_ascii_punctuation()) => {
                inline.rendered.push_str(&rest[..1]);
                at += 1;
            }
            '`' => {
                let length = run(&text[start..], '`');
                at = start + length;
                if let Some(end) = closing(&text[at..], length) {
                    inline.rendered.push_str(&text[at..at + end]);
                    at += end + length;
                }
            }
            '<' => {
                let url = rest.split(['>', ' ', '\n']).next().unwrap_or("");
                let first = start == 0 || text[..start].ends_with('\n');
                if let Some(length) = comment(&text[start..]) {
                    at = start + length;
                } else if is_html(rest, first) {
                    let shown = text[start..].split_inclusive(['>', '\n']).next();
                    let shown = shown.unwrap_or("<").trim_end().to_owned();
                    inline.links.push((start, Err((shown, HTML))));
                } else if has_scheme(url) && rest[url.len()..].starts_with('>') {
                    inline.rendered.push_str(url);
                    at += url.len() + 1;
                }
            }
            '[' => {
                let image = text[..start].ends_with('!');
                open.push(image.then_some(inline.rendered.len()));
            }
            ']' => {
                if let Some(image) = open.pop()
                    && rest.starts_with('(')
                {
                    at += 1;
                    let (length, target) = destination(&text[at..]);
                    let blank = text[at..].len() - text[at..].trim_start().len();
                    inline.links.push((at + blank, target));
                    at += length;
                    if let Some(image) = image {
                        inline.rendered.truncate(image);
                    }
                }
            }
            c => inline.rendered.push(c),
        }
    }
    inline
}

/// The length of the HTML comment `text` starts with, when it ends on the
/// same line. GitHub shows nothing of it.
fn comment(text: &str) -> Option<usize> {
    let line = text.lines().next()?;
    // `<!-->` and `<!--->` are comments too.
    let end = line
        .strip_prefix("<!")
        .filter(|rest| rest.starts_with("--"))?;
    Some(2 + end.find("-->")? + 3)
}

/// Whether `rest`, the text after a `<`, makes it raw HTML that may hold a
/// link or a line that only looks like a fence: a comment over several
/// lines, `<a>`, `<img>`, and any other tag when it is the `first` on its
/// line.
fn is_html(rest: &str, first: bool) -> bool {
    let name = rest.strip_prefix('/').unwrap_or(rest);
    let length = run_of(name, |c| c.is_ascii_alphanumeric() || c == '-');
    rest.starts_with(['!', '?'])
        || (first || ["a", "img"].contains(&name[..length].to_ascii_lowercase().as_str()))
            && name.starts_with(|c: char| c.is_ascii_alphabetic())
            && name[length..].starts_with([' ', '\t', '\n', '/', '>'])
}

/// Where the run of exactly `length` backticks that ends a code span starts.
fn closing(text: &str, length: usize) -> Option<usize> {
    let mut at = 0;
    while let Some(next) = text[at..].find('`') {
        at += next;
        let found = run(&text[at..], '`');
        if found == length {
            return Some(at);
        }
        at += found;
    }
    None
}

/// The target of an inline link whose text after `](` is `text`, and the
/// length up to its closing parenthesis.
fn destination(text: &str) -> (usize, Target) {
    let body = text.trim_start();
    let mut depth = 0;
    let end = body.find(|c: char| {
        match c {
            '(' => depth += 1,
            ')' => depth -= 1,
            _ => {}
        }
        depth < 0 || c.is_whitespace()
    });
    let (target, rest) = body.split_at(end.unwrap_or(body.len()));
    let rest = rest.trim_start();
    let title = match rest.chars().next() {
        Some('(') => rest.find(')').map_or(0, |end| end + 1),
        Some(quote @ ('"' | '\'')) => rest[1..].find(quote).map_or(0, |end| end + 2),
        _ => 0,
    };
    match rest[title..].trim_start().strip_prefix(')') {
        Some(after) if !target.is_empty() && !target.starts_with('<') => {
            (text.len() - after.len(), Ok(target.to_owned()))
        }
        _ => {
            let shown = body.split([')', '\n']).next().unwrap_or(body);
            (0, Err((format!("({shown})"), LINK_FORM)))
        }
    }
}

/// Adds the targets of the reference definitions `[label]: target` that
/// `text` starts with, and returns where they end.
fn definitions(text: &str, links: &mut Vec<(usize, Target)>) -> usize {
    let mut at = 0;
    loop {
        let Some((label, rest)) = text[at..]
            .strip_prefix('[')
            .and_then(|rest| rest.split_once("]:"))
        else {
            return at;
        };
        let rest = rest.trim_start();
        let target = rest.split_whitespace().next().unwrap_or("");
        let line = rest[target.len()..].split('\n').next().unwrap_or("");
        let title = line.trim_start();
        // `[^1]:` is a footnote, whose text may hold links.
        if label.starts_with('^')
            || label.contains(['[', ']'])
            || target.is_empty()
            || !(title.is_empty() || title.starts_with(['"', '\'', '(']))
        {
            return at;
        }
        let start = text.len() - rest.len();
        let supported = !target.starts_with('<');
        let target = target.to_owned();
        links.push((
            start,
            if supported {
                Ok(target)
            } else {
                Err((target, LINK_FORM))
            },
        ));
        at = text[start..]
            .find('\n')
            .map_or(text.len(), |end| start + end + 1);
    }
}

/// A directory with a valid root `CLAUDE.md` and `files`.
fn tree(tag: &str, files: &[(&str, &str)]) -> TempDir {
    let dir = TempDir::new(tag);
    write(&dir, "CLAUDE.md", "@AGENTS.md\n");
    for (path, text) in files {
        write(&dir, path, text);
    }
    dir
}

fn write(dir: &TempDir, path: &str, bytes: impl AsRef<[u8]>) {
    let path = dir.path().join(path);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, bytes).unwrap();
}

/// Asserts one finding per element of `expected`, in order, each holding all
/// of its fragments.
fn assert_findings(found: &[String], expected: &[&[&str]]) {
    assert_eq!(found.len(), expected.len(), "{found:#?}");
    for (finding, fragments) in found.iter().zip(expected) {
        for fragment in *fragments {
            assert!(finding.contains(fragment), "no {fragment:?} in {finding:?}");
        }
    }
}

/// The findings on `a.md` holding `text`, next to `b.md` with the heading
/// `B`, the directory `dir` and the non-markdown file `dir/code.rs`.
fn findings_on(tag: &str, text: &str) -> Vec<String> {
    let files = [("a.md", text), ("b.md", "# B\n"), ("dir/code.rs", "")];
    findings(tree(tag, &files).path(), &[])
}

#[test]
fn a_file_at_its_limit_passes_and_one_byte_more_fails() {
    let dir = tree("md-size", &[]);
    write(&dir, "docs/a.md", "a".repeat(32_768));
    write(&dir, "docs/UPPER.MD", "a".repeat(32_768));
    write(&dir, "AGENTS.md", "a".repeat(16_384));
    write(&dir, "crates/x/AGENTS.md", "a".repeat(16_384));
    // Not markdown, and the directories git ignores at the root only.
    write(&dir, "docs/a.txt", "a".repeat(40_000));
    for skipped in [".git", "target", "worktrees", "data"] {
        write(&dir, &format!("{skipped}/a.md"), "a".repeat(40_000));
    }
    assert_findings(&findings(dir.path(), &[]), &[]);

    write(&dir, "docs/a.md", "a".repeat(32_769));
    write(&dir, "docs/UPPER.MD", "a".repeat(32_769));
    write(&dir, "docs/data/a.md", "a".repeat(32_769));
    write(&dir, "AGENTS.md", "a".repeat(16_385));
    write(&dir, "crates/x/AGENTS.md", "a".repeat(16_385));
    let rule = "docs/adr/README.md";
    assert_findings(
        &findings(dir.path(), &[]),
        &[
            &["AGENTS.md: ", "16385", "16384", rule],
            &["crates/x/AGENTS.md: ", "16385", "16384", rule],
            &["docs/UPPER.MD: ", "32769", "32768", rule],
            &["docs/a.md: ", "32769", "32768", rule],
            &["docs/data/a.md: ", "32769", "32768", rule],
        ],
    );
}

#[test]
fn claude_md_is_exactly_the_pointer() {
    for text in ["@AGENTS.md\n", "@AGENTS.md"] {
        let dir = tree(
            "md-pointer",
            &[("CLAUDE.md", text), ("sub/CLAUDE.md", text)],
        );
        assert_findings(&findings(dir.path(), &[]), &[]);
    }
    for text in [
        "@AGENTS.md\nmore\n",
        "@AGENTS.md\n\n",
        "@AGENTS.md\r\n",
        "\u{feff}@AGENTS.md\n",
        " @AGENTS.md\n",
        "",
    ] {
        let dir = tree(
            "md-pointer",
            &[("CLAUDE.md", text), ("sub/CLAUDE.md", text)],
        );
        assert_findings(
            &findings(dir.path(), &[]),
            &[
                &["CLAUDE.md: ", "@AGENTS.md"],
                &["sub/CLAUDE.md: ", "@AGENTS.md"],
            ],
        );
    }
    let dir = tree("md-pointer", &[("sub/CLAUDE.md", "@AGENTS.md\n")]);
    std::fs::remove_file(dir.path().join("CLAUDE.md")).unwrap();
    assert_findings(&findings(dir.path(), &[]), &[&["CLAUDE.md: ", "missing"]]);
}

#[test]
fn a_listed_file_must_still_be_over_the_limit() {
    let dir = tree("md-listed", &[]);
    write(&dir, "docs/big.md", "a".repeat(32_769));
    write(&dir, "docs/small.md", "a".repeat(32_768));
    write(&dir, "docs/big.txt", "a".repeat(32_769));
    assert_findings(&findings(dir.path(), &["docs/big.md"]), &[]);
    assert_findings(
        &findings(
            dir.path(),
            &[
                "docs/big.md",
                "docs/small.md",
                "docs/gone.md",
                "docs/big.txt",
            ],
        ),
        &[
            &["docs/big.txt: ", "OVER_LIMIT", "no such markdown file"],
            &["docs/gone.md: ", "OVER_LIMIT", "no such markdown file"],
            &["docs/small.md: ", "OVER_LIMIT", "32768"],
        ],
    );
}

#[test]
fn a_relative_link_must_resolve_inside_the_repository() {
    for text in [
        "[b](b.md) ![b](./b.md) [dir](dir) [dir](dir/) [code](dir/../dir/code.rs)",
        "[b](b.md \"a title\") [b]( b.md 'a title' ) [b](b.md (a title))",
        "[two\nlines](b.md) [![image](b.md)](b.md) [a [b] c](b.md)",
        "[label]: b.md\n[other]: https://example.com \"title\"\n\n[^1]: a footnote",
        "[web](https://example.com/x_(y)) [mail](mailto:a@example.com) <https://example.com/[a](b)>",
        "\\[not a link](nowhere.md), a](nowhere.md), 1. [a] (nowhere.md)",
    ] {
        assert_findings(&findings_on("md-link", text), &[]);
    }
    for (text, line, problem) in [
        ("[x](gone.md)", 1, "gone.md"),
        ("\n![x](gone.png)", 2, "gone.png"),
        ("- one\n- [x\n  y](gone.md)", 3, "gone.md"),
        ("| [b](b.md) | [x](gone.md) |", 1, "gone.md"),
        ("> [x](gone.md)", 1, "gone.md"),
        ("[![x](gone.png)](b.md)", 1, "gone.png"),
        ("[![b](b.md)](gone.md)", 1, "gone.md"),
        ("[label]: gone.md", 1, "gone.md"),
        ("[one]: b.md\n[two]:\n  gone.md 'title'", 3, "gone.md"),
        ("[^1]: a [x](gone.md)", 1, "gone.md"),
        ("[x](b.md/)", 1, "b.md/"),
        ("[x](b.md:12)", 1, "b.md:12"),
        ("[x](../a.md)", 1, "leaves the repository"),
        ("[x](dir/../../a.md)", 1, "leaves the repository"),
        ("[x](/b.md)", 1, "absolute"),
        ("[x](//example.com/b.md)", 1, "absolute"),
        ("[label]: /b.md", 1, "absolute"),
        ("[x](<b.md>)", 1, "not supported"),
        ("[label]: <b.md>", 1, "not supported"),
        ("[x](b c.md)", 1, "not supported"),
        ("[x]()", 1, "not supported"),
        ("[x](b.md", 1, "not supported"),
        ("<a href=\"b.md\">b", 1, "raw HTML"),
        ("## B <A id=\"b\">", 1, "raw HTML"),
        ("<img src=\"b.png\">", 1, "raw HTML"),
    ] {
        assert_findings(
            &findings_on("md-link", text),
            &[&[&format!("a.md:{line}: "), problem]],
        );
    }
    let nested = tree(
        "md-link",
        &[
            ("docs/adr/a.md", "[x](../b.md) [y](b.md)"),
            ("docs/b.md", ""),
        ],
    );
    assert_findings(
        &findings(nested.path(), &[]),
        &[&["docs/adr/a.md:1: ", "b.md"]],
    );
}

#[cfg(unix)]
#[test]
fn a_symlink_neither_leaves_the_repository_nor_is_walked() {
    let outside = TempDir::new("md-outside");
    write(&outside, "far.md", "[x](gone.md)");
    let dir = tree("md-symlink", &[("a.md", "[x](far/far.md)")]);
    std::os::unix::fs::symlink(outside.path(), dir.path().join("far")).unwrap();
    assert_findings(
        &findings(dir.path(), &[]),
        &[&["a.md:1: ", "leaves the repository"]],
    );
}

#[test]
fn an_anchor_follows_the_heading_rule() {
    let headings = "\
# D4′. Barriers
## Raw data — hot and cold
### The `mie_x-y` *flag* of ![logo](b.md) [ADR-062](b.md#b) ###
## Same
## Same
## Same
   ## Größe 2
#No heading
    # Neither
";
    let anchors = [
        "d4-barriers",
        "raw-data--hot-and-cold",
        "the-mie_x-y-flag-of--adr-062",
        "same",
        "same-1",
        "same-2",
        "größe-2",
    ];
    let mut text = headings.to_owned();
    for anchor in anchors {
        text += &format!("\n[same file](#{anchor}) [by name](a.md#{anchor})\n");
    }
    assert_findings(&findings_on("md-anchor", &text), &[]);
    for wrong in [
        "D4-barriers",
        "d4′-barriers",
        "raw-data-hot-and-cold",
        "same-3",
        "no-heading",
        "neither",
        "",
    ] {
        let text = format!("{headings}\n[x](#{wrong})\n");
        assert_findings(
            &findings_on("md-anchor", &text),
            &[&["a.md:11: ", &format!("#{wrong}"), "no heading"]],
        );
    }
    assert_findings(&findings_on("md-anchor", "[x](b.md#b)"), &[]);
    assert_findings(
        &findings_on("md-anchor", "[x](b.md#c)"),
        &[&["a.md:1: ", "b.md#c", "no heading"]],
    );
    for target in ["dir#b", "dir/code.rs#L1"] {
        assert_findings(
            &findings_on("md-anchor", &format!("[x]({target})")),
            &[&["a.md:1: ", target, "not supported"]],
        );
    }
}

#[test]
fn code_is_not_read_as_links_or_headings() {
    for code in [
        "```sh\n[x](gone.md)\n# Code\n```",
        "~~~\n[x](gone.md)\n```\n# Code\n~~~",
        "```\n[x](gone.md)\n`````",
        "````\n```\n[x](gone.md)\n```\n````",
        "```\n[x](gone.md)\n``` not closing\n[x](gone.md)\n```",
        "- item\n\n  ```\n  [x](gone.md)\n  ```",
        "- ```\n  [x](gone.md)\n  ```",
        "> ```\n> [x](gone.md)\n> ```",
        "> ```\n> [x](gone.md)",
        "`[x](gone.md)` and ``a ` [x](gone.md)``",
        "a `code\nspan [x](gone.md)` over two lines",
        "`<a href=\"b\">`",
        "``` [x](gone.md) ` ```",
    ] {
        assert_findings(&findings_on("md-code", &format!("{code}\n")), &[]);
        let after = format!("{code}\n\n[x](gone.md)\n");
        let line = after.lines().count();
        assert_findings(
            &findings_on("md-code", &after),
            &[&[&format!("a.md:{line}: "), "gone.md"]],
        );
    }
    // A backtick that opens nothing hides nothing.
    for text in [
        "a ` b [x](gone.md)",
        "a ` b\n\n[x](gone.md) `",
        "- a ` b\n- [x](gone.md) `",
        "\\`[x](gone.md)\\`",
    ] {
        assert_findings(&findings_on("md-code", text), &[&["gone.md"]]);
    }
    assert_findings(
        &findings_on("md-code", "```\n# Code\n```\n[x](#code)\n"),
        &[&["a.md:4: ", "no heading"]],
    );
    assert_findings(
        &findings_on("md-code", "text\n```\n[x](gone.md)\n"),
        &[&["a.md:2: ", "never closed"]],
    );
}

#[test]
fn a_fence_belongs_to_its_list_item_or_quote() {
    for code in [
        "1. a\n\n    ```\n    [x](gone.md)\n    ```",
        "- a\n  - b\n\n    ```sh\n    [x](gone.md)\n\n    ```\n  - c",
        "- a\nlazy\n\n  ```\n  [x](gone.md)\n  ```",
        "  - a\n\n      ```\n      [x](gone.md)\n      ```",
        "10. ```\n    [x](gone.md)\n    ```",
        "- - ```\n    [x](gone.md)\n    ```",
        "- a\n\n\t```\n\t[x](gone.md)\n\t```",
        "- a\n\n  > ```\n  > [x](gone.md)\n  > ```",
        "> - a\n>\n>   ```\n>   [x](gone.md)\n>   ```",
        "> > ```\n>> [x](gone.md)\n> > ```",
        // The item ends, and its fence with it.
        "- ```\n  [x](gone.md)",
    ] {
        assert_findings(&findings_on("md-item", &format!("{code}\n")), &[]);
        let after = format!("{code}\n\n[x](gone.md)\n");
        let line = after.lines().count();
        assert_findings(
            &findings_on("md-item", &after),
            &[&[&format!("a.md:{line}: "), "gone.md"]],
        );
    }
    assert_findings(
        &findings_on("md-item", ">> ```\n> [x](gone.md)\n>> ```\n"),
        &[&["a.md:2: ", "gone.md"]],
    );
    // The second fence is not in the item any more.
    assert_findings(
        &findings_on("md-item", "- a\n\n  ```\n  code\n[x](gone.md)\n  ```\n"),
        &[&["a.md:5: ", "gone.md"], &["a.md:6: ", "never closed"]],
    );
}

#[test]
fn a_fence_that_may_not_be_one_hides_nothing() {
    for (start, fence) in [
        ("text", "    ```"),
        ("text", "\t```"),
        ("text", "     ~~~"),
        ("- a", "      ```"),
        ("-      ```", "      ```"),
        ("- > ```", "- > ```"),
    ] {
        let text = format!("{start}\n\n{fence}\n\n[x](gone.md)\n\n{fence}\n");
        let found = findings_on("md-unclear", &text);
        let has = |line: usize, problem: &str| {
            found.iter().any(|finding| {
                finding.starts_with(&format!("a.md:{line}: ")) && finding.contains(problem)
            })
        };
        assert!(has(3, "not supported"), "{text:?}: {found:#?}");
        assert!(has(5, "gone.md"), "{text:?}: {found:#?}");
        assert!(has(7, "not supported"), "{text:?}: {found:#?}");
    }
    // Raw HTML may hold a fence line that is none.
    for text in [
        "<!--\n```\n-->\n\n[x](gone.md)\n\n<!--\n```\n-->",
        "<pre>\n```\n</pre>\n\n[x](gone.md)\n\n```",
        "<!-- a note",
        "<!-- a note\n-->",
        "</details>",
        "<details>",
        "<br> b",
        "<kbd>b</kbd>",
    ] {
        let found = findings_on("md-html", text);
        assert!(
            found
                .iter()
                .any(|finding| finding.starts_with("a.md:1: <") && finding.contains("raw HTML")),
            "{text:?}: {found:#?}"
        );
    }
    assert_findings(
        &findings_on(
            "md-html",
            "a < b, 1 <2, a <= b, klines/<interval>, <at_ms>, `<b>`, \\<b>, <b@c.de>",
        ),
        &[],
    );
}

#[test]
fn a_comment_on_one_line_passes_and_hides_nothing() {
    for text in [
        "<!-- a note -->",
        "a <!-- [x](gone.md) --> [b](b.md)",
        "<!----> <!--> <!---> [b](b.md)",
    ] {
        assert_findings(&findings_on("md-comment", text), &[]);
    }
    for (text, line) in [
        ("<!-- a --> [x](gone.md)", 1),
        ("[x](gone.md) <!-- a -->", 1),
        ("[x <!-- ] --> y](gone.md)", 1),
        ("a <!-- ` --> [x](gone.md) `", 1),
        ("<!-- a --> ` b\n[x](gone.md) `", 2),
        ("a\n<!-- b --> ` c\n[x](gone.md) `", 3),
        ("<!-- a -->\n```\ncode\n```\n[x](gone.md)", 5),
    ] {
        assert_findings(
            &findings_on("md-comment", text),
            &[&[&format!("a.md:{line}: "), "gone.md"]],
        );
    }
}

#[cfg(unix)]
#[test]
fn an_unreadable_file_is_a_finding() {
    let dir = tree("md-unreadable", &[("empty.md", "")]);
    assert_findings(&findings(dir.path(), &[]), &[]);

    write(&dir, "latin.md", b"caf\xe9 [x](gone.md)");
    write(&dir, "a.md", "[x](latin.md#x)");
    std::os::unix::fs::symlink("nowhere", dir.path().join("dangling.md")).unwrap();
    assert_findings(
        &findings(dir.path(), &["dangling.md"]),
        &[
            &["a.md:1: ", "latin.md#x", "no heading"],
            &["dangling.md: ", "cannot be read"],
            &["latin.md: ", "UTF-8"],
        ],
    );
    assert_findings(
        &findings(&dir.path().join("no-such-directory"), &[]),
        &[&["cannot be read"], &["CLAUDE.md: ", "missing"]],
    );
}

#[test]
fn every_finding_is_reported() {
    let dir = tree(
        "md-all",
        &[
            ("CLAUDE.md", "rules\n"),
            ("a.md", "[x](gone.md) [y](#gone)\n\n[z](/gone)\n"),
        ],
    );
    let big = format!("{}\n[x](gone.md)\n", "a".repeat(32_768));
    write(&dir, "big.md", big);
    assert_findings(
        &findings(dir.path(), &["a.md"]),
        &[
            &["CLAUDE.md: ", "@AGENTS.md"],
            &["a.md: ", "OVER_LIMIT"],
            &["a.md:1: ", "#gone"],
            &["a.md:1: ", "gone.md"],
            &["a.md:3: ", "/gone"],
            &["big.md: ", "32782", "32768"],
            &["big.md:2: ", "gone.md"],
        ],
    );
}

#[test]
fn the_repository_has_no_findings() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let found = findings(&root, OVER_LIMIT);
    assert!(found.is_empty(), "{}", found.join("\n"));
}
