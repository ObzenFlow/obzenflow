// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use super::run_mode::RunMode;
use crate::journal::read::ShareReach;
use obzenflow_core::journal::factory::CurrentRunLocator;
use std::fmt::Display;
use std::io::IsTerminal;
use std::path::Path;

/// `shell_path` makes one POSIX shell argument from a path.
pub fn shell_path(path: &Path) -> String {
    use std::fmt::Write;

    let bytes = path.as_os_str().as_encoded_bytes();
    if !bytes.is_empty()
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || b"/._-".contains(b))
    {
        return path.display().to_string();
    }
    let mut word = String::from("'");
    for chunk in bytes.utf8_chunks() {
        word.push_str(&chunk.valid().replace('\'', r"'\''"));
        if !chunk.invalid().is_empty() {
            word.push_str("'\"$(printf '");
            for byte in chunk.invalid() {
                write!(word, "\\{byte:03o}").expect("writing to a String succeeds");
            }
            word.push_str("')\"'");
        }
    }
    word.push('\'');
    word
}

const INDENT: &str = "  ";
const NESTED_INDENT: &str = "    ";
const BULLET_CONTINUATION_INDENT: &str = "      ";
const MAX_VISIBLE_COLUMNS: usize = 80;
const MAX_LINES: usize = 25;

pub struct Banner {
    title: String,
    description: Option<String>,
    items: Vec<BannerItem>,
    art: Option<String>,
    ansi_art: Option<String>,
}

enum BannerItem {
    ConfigRow { key: String, value: String },
    Block(String),
    Section { title: String, body: String },
    Bullets { title: String, items: Vec<String> },
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BannerItemKind {
    Row,
    Block,
}

impl BannerItem {
    fn kind(&self) -> BannerItemKind {
        match self {
            Self::ConfigRow { .. } => BannerItemKind::Row,
            Self::Block { .. } | Self::Section { .. } | Self::Bullets { .. } => {
                BannerItemKind::Block
            }
        }
    }
}

impl Banner {
    pub fn new(title: impl Into<String>) -> Self {
        Self {
            title: title.into(),
            description: None,
            items: Vec::new(),
            art: None,
            ansi_art: None,
        }
    }

    pub fn description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }

    pub fn config(mut self, key: impl Into<String>, value: impl Display) -> Self {
        self.items.push(BannerItem::ConfigRow {
            key: key.into(),
            value: value.to_string(),
        });
        self
    }

    pub fn config_if(self, enabled: bool, key: impl Into<String>, value: impl Display) -> Self {
        if enabled {
            self.config(key, value)
        } else {
            self
        }
    }

    pub fn config_block(mut self, block: impl Display) -> Self {
        self.items.push(BannerItem::Block(block.to_string()));
        self
    }

    pub fn config_block_if(self, enabled: bool, block: impl Display) -> Self {
        if enabled {
            self.config_block(block)
        } else {
            self
        }
    }

    pub fn section(mut self, title: impl Into<String>, body: impl Display) -> Self {
        self.items.push(BannerItem::Section {
            title: title.into(),
            body: body.to_string(),
        });
        self
    }

    pub fn bullets<I, S>(mut self, title: impl Into<String>, items: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.items.push(BannerItem::Bullets {
            title: title.into(),
            items: items.into_iter().map(Into::into).collect(),
        });
        self
    }

    pub fn art(mut self, art: impl Into<String>) -> Self {
        self.art = Some(art.into());
        self
    }

    pub fn ansi_art(mut self, art: impl Into<String>) -> Self {
        self.ansi_art = Some(art.into());
        self
    }

    pub fn title(&self) -> &str {
        &self.title
    }

    /// Render this banner to the text FlowApplication prints at startup.
    /// Public so applications and their tests can assert on the copy a run
    /// mode produces (FLOWIP-120i).
    pub fn render_for_stdout(&self) -> RenderedBanner {
        self.render_with_stdout_is_tty(std::io::stdout().is_terminal())
    }

    fn render_with_stdout_is_tty(&self, stdout_is_tty: bool) -> RenderedBanner {
        let (art_kind, art) = self.select_art(stdout_is_tty);
        let mut warnings = Vec::new();

        if let Some((kind_label, art)) = art_kind.zip(art.as_deref()) {
            warnings.extend(validate_art_size(kind_label, art));
        }

        let mut out = String::new();

        if let Some(art) = art {
            out.push_str(&normalize_art_text(&art));
            out.push('\n');
        } else {
            out.push_str(self.title.trim());
            out.push('\n');
            out.push_str(&"=".repeat(self.title.trim().len()));
            out.push('\n');
        }

        let mut content = String::new();

        if let Some(description) = &self.description {
            if !description.trim().is_empty() {
                content.push_str(description.trim());
                content.push('\n');
            }
        }

        if !content.is_empty() && !self.items.is_empty() {
            content.push('\n');
        }

        let mut previous_kind = None;
        for item in &self.items {
            if let Some(previous_kind) = previous_kind {
                if previous_kind != BannerItemKind::Row || item.kind() != BannerItemKind::Row {
                    content.push('\n');
                }
            }
            render_banner_item(&mut content, item);
            previous_kind = Some(item.kind());
        }

        if !content.is_empty() {
            out.push_str(&content);
        }
        out.push('\n');

        RenderedBanner {
            text: out,
            warnings,
        }
    }

    fn select_art(&self, stdout_is_tty: bool) -> (Option<&'static str>, Option<String>) {
        if stdout_is_tty {
            if let Some(ansi_art) = &self.ansi_art {
                return (Some("ANSI"), Some(ansi_art.clone()));
            }
        }

        if let Some(art) = &self.art {
            return (Some("ASCII"), Some(art.clone()));
        }

        (None, None)
    }
}

pub struct RenderedBanner {
    pub text: String,
    pub warnings: Vec<String>,
}

pub struct Presentation {
    banner: Banner,
}

impl Presentation {
    pub fn new(banner: Banner) -> Self {
        Self { banner }
    }

    pub(crate) fn render_banner(&self, mode: &RunMode) -> RenderedBanner {
        let mut rendered = self.banner.render_for_stdout();
        match mode {
            RunMode::Live => {}
            RunMode::Replay(ctx) => rendered.text.push_str(&format!(
                "This run replays {}. It reads the recorded facts, executes no effects and ignores the source settings.\n",
                ctx.source_label()
            )),
            RunMode::Resume(ctx) => rendered.text.push_str(&format!(
                "This run resumes {}. It catches up on the recorded facts, and then it continues with live work from the last fact that the recorded run committed.\n",
                ctx.source_label()
            )),
            RunMode::Rebuild(ctx) => rendered.text.push_str(&format!(
                "This run rebuilds the {} of {} from {}. It calls only the {} of {}. It gives every other effect its recorded outcome.\n",
                destinations(&ctx.stages),
                and_list(&ctx.stages),
                ctx.source.source_label(),
                systems(&ctx.stages),
                and_list(&ctx.stages),
            )),
        }
        rendered
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ArchiveOffers {
    pub replay: bool,
    pub resume: bool,
    pub verify: bool,
}

pub(crate) enum RunPresentationOutcome {
    Completed {
        flow_name: String,
        location: Option<CurrentRunLocator>,
        run_mode: RunMode,
        offers: ArchiveOffers,
    },
    Stopped {
        flow_name: String,
        location: Option<CurrentRunLocator>,
        run_mode: RunMode,
        offers: ArchiveOffers,
    },
    Failed {
        flow_name: Option<String>,
        error: String,
        location: Option<CurrentRunLocator>,
        run_mode: RunMode,
    },
}

impl RunPresentationOutcome {
    pub(crate) fn footer(&self) -> String {
        let paragraph = self.paragraph();
        let lines: Vec<&str> = paragraph.lines().collect();
        lines.join("\n").trim_end_matches('\n').to_string()
    }

    fn terminal_paragraph(
        verb: &str,
        flow_name: &str,
        location: &CurrentRunLocator,
        mode: &RunMode,
        offers: ArchiveOffers,
    ) -> String {
        let mut lines = Vec::new();
        let operand = shell_path(location.path());
        match mode {
            RunMode::Replay(ctx) => {
                lines.push(format!(
                    "{flow_name} {verb} (strict replay of {source}).",
                    source = ctx.source_label()
                ));
                lines.push("Archived outcomes were reconstructed: source config ignored, effects suppressed, recorded facts reused.".to_string());
                lines.push(format!("Replay journal: {location}"));
                if offers.verify {
                    lines.push(format!(
                        "Verify it against the source archive: re-run with --replay-from {} --verify",
                        shell_path(&ctx.archive_path)
                    ));
                }
                if offers.replay {
                    lines.push(format!("Replay this replay with: --replay-from {operand}"));
                }
            }
            RunMode::Rebuild(ctx) => {
                let source = ctx.source.archive_path.display();
                match &ctx.tally {
                    Some(tally) if tally.reach == ShareReach::Reached => {
                        let stages = and_list(&ctx.stages);
                        lines.push(format!(
                            "{flow_name} reached the last recorded {} of {stages} (rebuild from {source}).",
                            if ctx.stages.len() == 1 { "outcome" } else { "outcomes" }
                        ));
                        lines.push(format!(
                            "The rebuild called only the {} of {stages}. It gave every other effect its recorded outcome.",
                            systems(&ctx.stages)
                        ));
                        for sink in &tally.sinks {
                            lines.push(made_calls_line(sink, ShareReach::Reached));
                            if sink.unsettled > 0 {
                                lines.push(format!(
                                    "The recording contains no outcome for {} of {}. A rebuild does not make the calls of {}.",
                                    count(sink.unsettled, "more input", "more inputs"),
                                    sink.stage,
                                    if sink.unsettled == 1 { "this input" } else { "these inputs" }
                                ));
                            }
                        }
                        if tally.sinks.iter().any(|sink| sink.unsettled > 0) {
                            lines.extend(ctx.advice.clone());
                        }
                        lines.push(format!("Journal: {location}"));
                    }
                    Some(tally) => {
                        lines.push(format!("{flow_name} stopped (rebuild from {source})."));
                        lines.extend(
                            tally
                                .sinks
                                .iter()
                                .map(|sink| made_calls_line(sink, ShareReach::Short)),
                        );
                        lines.push(format!("Journal: {location}"));
                    }
                    None => {
                        lines.push(format!("{flow_name} {verb} (rebuild from {source})."));
                        lines.push(format!("Journal: {location}"));
                    }
                }
            }
            RunMode::Resume(ctx) => {
                lines.push(format!(
                    "{flow_name} {verb} (resumed from {source}).",
                    source = ctx.source_label()
                ));
                lines.push("The run caught up on the recorded facts and executed no effects. Then it continued with live work from the last fact that the recorded run committed.".to_string());
                lines.push(format!("Journal: {location}"));
                if offers.replay {
                    lines.push(format!("Replay this run with: --replay-from {operand}"));
                }
                if offers.resume {
                    lines.push(format!("Resume it again with: --resume-from {operand}"));
                }
            }
            _ => {
                lines.push(format!("{flow_name} {verb}. Journal: {location}"));
                if offers.replay {
                    lines.push(format!(
                        "To verify with a bounded replay, add: --replay-from {operand}"
                    ));
                }
                if offers.resume {
                    lines.push(format!(
                        "To continue this run live from where it left off, add: --resume-from {operand}"
                    ));
                }
                if offers.replay || offers.resume {
                    lines.push(
                        "(Source settings are ignored during replay and catch-up)".to_string(),
                    );
                }
            }
        }
        lines.join("\n")
    }

    fn paragraph(&self) -> String {
        match self {
            Self::Completed {
                flow_name,
                location,
                run_mode,
                offers,
            } => match location {
                Some(location) => {
                    Self::terminal_paragraph("completed", flow_name, location, run_mode, *offers)
                }
                None => format!("{flow_name} completed."),
            },
            Self::Stopped {
                flow_name,
                location,
                run_mode,
                offers,
            } => match location {
                Some(location) => {
                    Self::terminal_paragraph("stopped", flow_name, location, run_mode, *offers)
                }
                None => format!("{flow_name} stopped."),
            },
            Self::Failed {
                flow_name,
                error,
                location,
                run_mode,
            } => {
                let mut prefix = flow_name
                    .as_ref()
                    .map(|name| format!("{name} failed"))
                    .unwrap_or_else(|| "Flow failed".to_string());
                match run_mode {
                    RunMode::Replay(ctx) => {
                        prefix = format!("{prefix} (strict replay of {})", ctx.source_label());
                    }
                    RunMode::Resume(ctx) => {
                        prefix = format!("{prefix} (resumed from {})", ctx.source_label());
                    }
                    RunMode::Rebuild(ctx) => {
                        prefix = format!("{prefix} (rebuild from {})", ctx.source.source_label());
                    }
                    RunMode::Live => {}
                }
                match location {
                    Some(location) => format!("{prefix}: {error}\nJournal: {location}"),
                    None => format!("{prefix}: {error}"),
                }
            }
        }
    }
}

pub(crate) fn and_list(names: &[String]) -> String {
    match names {
        [] => String::new(),
        [only] => only.clone(),
        [rest @ .., last] => format!("{} and {last}", rest.join(", ")),
    }
}

fn count(n: u64, one: &str, many: &str) -> String {
    format!("{n} {}", if n == 1 { one } else { many })
}

fn destinations(stages: &[String]) -> &'static str {
    if stages.len() == 1 {
        "destination"
    } else {
        "destinations"
    }
}

pub(super) fn made_calls_line(sink: &crate::journal::read::SinkTally, reach: ShareReach) -> String {
    let system = format!("the system of {}", sink.stage);
    match (sink.made, reach) {
        (0, ShareReach::Reached) => format!("The rebuild made no successful call to {system}."),
        (0, ShareReach::Short) => {
            format!("The rebuild made no successful call to {system} before it stopped.")
        }
        (made, ShareReach::Reached) => format!(
            "The rebuild made {} to {system} again. {} had the recorded request hash and got the \
             recorded reply.",
            count(made, "successful call", "successful calls"),
            if made == 1 { "The call" } else { "Each call" }
        ),
        (made, ShareReach::Short) => format!(
            "The rebuild made {} to {system} again before it stopped.",
            count(made, "successful call", "successful calls")
        ),
    }
}

fn systems(stages: &[String]) -> &'static str {
    if stages.len() == 1 {
        "system"
    } else {
        "systems"
    }
}

fn render_banner_item(out: &mut String, item: &BannerItem) {
    match item {
        BannerItem::ConfigRow { key, value } => {
            out.push_str(INDENT);
            out.push_str(key);
            out.push_str(": ");
            out.push_str(value);
            out.push('\n');
        }
        BannerItem::Block(block) => push_prefixed_lines(out, block, INDENT),
        BannerItem::Section { title, body } => {
            out.push_str(INDENT);
            out.push_str(title.trim());
            out.push_str(":\n");
            push_prefixed_lines(out, body, NESTED_INDENT);
        }
        BannerItem::Bullets { title, items } => {
            out.push_str(INDENT);
            out.push_str(title.trim());
            out.push_str(":\n");
            for item in items {
                push_bullet_item(out, item, NESTED_INDENT, BULLET_CONTINUATION_INDENT);
            }
        }
    }
}

fn push_prefixed_lines(out: &mut String, text: &str, prefix: &str) {
    if text.is_empty() {
        out.push_str(prefix);
        out.push('\n');
        return;
    }

    for line in text.lines() {
        out.push_str(prefix);
        out.push_str(line);
        out.push('\n');
    }
}

fn push_bullet_item(out: &mut String, item: &str, prefix: &str, continuation_prefix: &str) {
    let mut lines = item.lines();
    match lines.next() {
        Some(first_line) => {
            out.push_str(prefix);
            out.push_str("- ");
            out.push_str(first_line);
            out.push('\n');
            for line in lines {
                out.push_str(continuation_prefix);
                out.push_str(line);
                out.push('\n');
            }
        }
        None => {
            out.push_str(prefix);
            out.push_str("-\n");
        }
    }
}

fn normalize_art_text(raw: &str) -> String {
    let without_first_newline = raw.strip_prefix('\n').unwrap_or(raw);
    let without_last_newline = without_first_newline
        .strip_suffix('\n')
        .unwrap_or(without_first_newline);
    without_last_newline.to_string()
}

fn validate_art_size(kind: &'static str, art: &str) -> Vec<String> {
    let visible = match kind {
        "ANSI" => strip_ansi_escape_codes(art),
        _ => art.to_string(),
    };
    let normalized = normalize_art_text(&visible);

    let mut max_width = 0usize;
    let mut height = 0usize;

    for line in normalized.lines() {
        height += 1;
        max_width = max_width.max(line.len());
    }

    if height == 0 && !normalized.is_empty() {
        height = 1;
        max_width = normalized.len();
    }

    let mut warnings = Vec::new();
    if max_width > MAX_VISIBLE_COLUMNS {
        warnings.push(format!(
            "{kind} banner art is {max_width} visible columns (recommended max {MAX_VISIBLE_COLUMNS})",
        ));
    }
    if height > MAX_LINES {
        warnings.push(format!(
            "{kind} banner art is {height} lines (recommended max {MAX_LINES})",
        ));
    }
    warnings
}

fn strip_ansi_escape_codes(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut idx = 0usize;

    while idx < bytes.len() {
        if bytes[idx] == 0x1b {
            // ESC + [ ... (CSI)
            if idx + 1 < bytes.len() && bytes[idx + 1] == b'[' {
                idx += 2;
                while idx < bytes.len() {
                    let b = bytes[idx];
                    // CSI terminator byte.
                    if (0x40..=0x7E).contains(&b) {
                        idx += 1;
                        break;
                    }
                    idx += 1;
                }
                continue;
            }

            // ESC + ] ... (OSC)
            if idx + 1 < bytes.len() && bytes[idx + 1] == b']' {
                idx += 2;
                while idx < bytes.len() {
                    // BEL
                    if bytes[idx] == 0x07 {
                        idx += 1;
                        break;
                    }
                    // ESC \\
                    if bytes[idx] == 0x1b && idx + 1 < bytes.len() && bytes[idx + 1] == b'\\' {
                        idx += 2;
                        break;
                    }
                    idx += 1;
                }
                continue;
            }

            // Other escape sequences: best-effort drop ESC and continue.
            idx += 1;
            continue;
        }

        out.push(bytes[idx]);
        idx += 1;
    }

    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    #[test]
    fn plain_title_renders_with_separator() {
        let rendered = Banner::new("Hello").render_with_stdout_is_tty(false);
        assert_eq!(rendered.text, "Hello\n=====\n\n");
        assert!(rendered.warnings.is_empty());
    }

    #[test]
    fn description_and_config_are_indented_and_separated() {
        let rendered = Banner::new("Title")
            .description("Desc")
            .config("mode", "test")
            .config_block("line1\nline2")
            .render_with_stdout_is_tty(false);

        assert_eq!(
            rendered.text,
            "Title\n=====\nDesc\n\n  mode: test\n\n  line1\n  line2\n\n"
        );
    }

    #[test]
    fn banner_preserves_item_order_across_rows_sections_and_blocks() {
        let rendered = Banner::new("Title")
            .config("first", "1")
            .section("Second", "two")
            .config("third", "3")
            .render_with_stdout_is_tty(false);

        assert_eq!(
            rendered.text,
            "Title\n=====\n  first: 1\n\n  Second:\n    two\n\n  third: 3\n\n"
        );
    }

    #[test]
    fn banner_sections_and_bullets_render_structured_content() {
        let rendered = Banner::new("Title")
            .section("Notes", "line1\nline2")
            .bullets("Highlights", ["first", "second\ncontinued"])
            .render_with_stdout_is_tty(false);

        assert_eq!(
            rendered.text,
            "Title\n=====\n  Notes:\n    line1\n    line2\n\n  Highlights:\n    - first\n    - second\n      continued\n\n"
        );
    }

    #[test]
    fn ascii_art_replaces_title_and_separator() {
        let rendered = Banner::new("Title")
            .art("ASCII")
            .render_with_stdout_is_tty(false);
        assert_eq!(rendered.text, "ASCII\n\n");
    }

    #[test]
    fn ansi_art_only_renders_when_stdout_is_a_tty() {
        let banner = Banner::new("Title")
            .art("ASCII")
            .ansi_art("\x1b[31mANSI\x1b[0m");

        let tty_rendered = banner.render_with_stdout_is_tty(true);
        assert!(tty_rendered.text.starts_with("\x1b[31mANSI\x1b[0m\n"));

        let non_tty_rendered = banner.render_with_stdout_is_tty(false);
        assert!(non_tty_rendered.text.starts_with("ASCII\n"));
        assert!(!non_tty_rendered.text.contains("\x1b["));
    }

    #[test]
    fn normalize_art_strips_single_leading_and_trailing_newline() {
        assert_eq!(normalize_art_text("\nhello\n"), "hello");
        assert_eq!(normalize_art_text("\n\nhi\n\n"), "\nhi\n");
    }

    #[test]
    fn strip_ansi_escape_codes_strips_csi_and_osc_sequences() {
        assert_eq!(
            strip_ansi_escape_codes("\x1b[31mRED\x1b[0m"),
            "RED".to_string()
        );

        let hyperlink = format!("\x1b]8;;{}\x07Hi\x1b]8;;\x07", "a".repeat(200));
        assert_eq!(strip_ansi_escape_codes(&hyperlink), "Hi".to_string());
    }

    #[test]
    fn art_size_warnings_trigger_for_wide_and_tall_art() {
        let mut lines = Vec::new();
        lines.push("X".repeat(81));
        for _ in 0..25 {
            lines.push("x".to_string());
        }
        let art = lines.join("\n");

        let warnings = validate_art_size("ASCII", &art);
        assert_eq!(warnings.len(), 2);
        assert!(warnings[0].contains("ASCII banner art is 81 visible columns"));
        assert!(warnings[1].contains("ASCII banner art is 26 lines"));
    }

    #[test]
    fn ansi_size_warnings_are_based_on_visible_width() {
        let art = format!("\x1b]8;;{}\x07Hi\x1b]8;;\x07", "a".repeat(200));

        let warnings = validate_art_size("ANSI", &art);
        assert!(warnings.is_empty());
    }

    const BOTH: ArchiveOffers = ArchiveOffers {
        replay: true,
        resume: true,
        verify: false,
    };
    const REPLAY_ONLY: ArchiveOffers = ArchiveOffers {
        replay: true,
        resume: false,
        verify: false,
    };
    const REPLAY_AND_VERIFY: ArchiveOffers = ArchiveOffers {
        replay: true,
        resume: false,
        verify: true,
    };

    #[test]
    fn default_footer_matches_outcomes() {
        let completed = RunPresentationOutcome::Completed {
            flow_name: "flow".to_string(),
            location: None,
            run_mode: RunMode::Live,
            offers: ArchiveOffers::default(),
        };
        assert_eq!(completed.footer(), "flow completed.");

        let location = CurrentRunLocator::new(PathBuf::from("tmp/run"));
        let completed_with_journal = RunPresentationOutcome::Completed {
            flow_name: "flow".to_string(),
            location: Some(location.clone()),
            run_mode: RunMode::Live,
            offers: REPLAY_ONLY,
        };
        assert_eq!(
            completed_with_journal.footer(),
            "flow completed. Journal: tmp/run\nTo verify with a bounded replay, add: --replay-from tmp/run\n(Source settings are ignored during replay and catch-up)"
        );

        let stopped_with_journal = RunPresentationOutcome::Stopped {
            flow_name: "flow".to_string(),
            location: Some(CurrentRunLocator::new(PathBuf::from("tmp/run"))),
            run_mode: RunMode::Live,
            offers: BOTH,
        };
        assert_eq!(
            stopped_with_journal.footer(),
            "flow stopped. Journal: tmp/run\nTo verify with a bounded replay, add: --replay-from tmp/run\nTo continue this run live from where it left off, add: --resume-from tmp/run\n(Source settings are ignored during replay and catch-up)"
        );

        let early_stop = RunPresentationOutcome::Stopped {
            flow_name: "flow".to_string(),
            location: Some(location.clone()),
            run_mode: RunMode::Live,
            offers: REPLAY_ONLY,
        };
        assert!(!early_stop.footer().contains("--resume-from"));
        let nothing = RunPresentationOutcome::Stopped {
            flow_name: "flow".to_string(),
            location: Some(location.clone()),
            run_mode: RunMode::Live,
            offers: ArchiveOffers::default(),
        };
        assert_eq!(nothing.footer(), "flow stopped. Journal: tmp/run");

        let stopped = RunPresentationOutcome::Stopped {
            flow_name: "flow".to_string(),
            location: None,
            run_mode: RunMode::Live,
            offers: ArchiveOffers::default(),
        };
        assert_eq!(stopped.footer(), "flow stopped.");

        let failed = RunPresentationOutcome::Failed {
            flow_name: Some("flow".to_string()),
            error: "err".to_string(),
            location: None,
            run_mode: RunMode::Live,
        };
        assert_eq!(failed.footer(), "flow failed: err");

        let failed_without_name = RunPresentationOutcome::Failed {
            flow_name: None,
            error: "err".to_string(),
            location: Some(location),
            run_mode: RunMode::Live,
        };
        assert_eq!(
            failed_without_name.footer(),
            "Flow failed: err\nJournal: tmp/run"
        );
    }

    fn rebuild_mode(reach: ShareReach, made: u64, unsettled: u64) -> RunMode {
        RunMode::Rebuild(super::super::run_mode::RebuildRunContext {
            source: super::super::run_mode::ReplayRunContext {
                archive_path: PathBuf::from("runs/r1"),
                archive_flow_id: None,
                verify: false,
            },
            stages: vec!["case_register".to_string()],
            tally: Some(crate::journal::read::RebuildTally {
                reach,
                sinks: vec![crate::journal::read::SinkTally {
                    stage: "case_register".to_string(),
                    made,
                    unsettled,
                }],
            }),
            advice: Some("Resume runs/r1 to complete the work of this run.".to_string()),
        })
    }

    fn rebuild_footer(run_mode: RunMode) -> String {
        RunPresentationOutcome::Stopped {
            flow_name: "aml_overnight_monitoring".to_string(),
            location: Some(CurrentRunLocator::new(PathBuf::from("runs/b"))),
            run_mode,
            offers: ArchiveOffers::default(),
        }
        .footer()
    }

    #[test]
    fn completed_unreached_rebuild_prints_stopped() {
        let footer = RunPresentationOutcome::Completed {
            flow_name: "aml_overnight_monitoring".to_string(),
            location: Some(CurrentRunLocator::new(PathBuf::from("runs/b"))),
            run_mode: rebuild_mode(ShareReach::Short, 3, 2),
            offers: ArchiveOffers::default(),
        }
        .footer();
        assert_eq!(
            footer,
            "aml_overnight_monitoring stopped (rebuild from runs/r1).\n\
             The rebuild made 3 successful calls to the system of case_register again before it \
             stopped.\n\
             Journal: runs/b"
        );
    }

    #[test]
    fn unfinished_rebuild_prints_stopped_footer() {
        assert_eq!(
            rebuild_footer(rebuild_mode(ShareReach::Short, 3, 2)),
            "aml_overnight_monitoring stopped (rebuild from runs/r1).\n\
             The rebuild made 3 successful calls to the system of case_register again before it \
             stopped.\n\
             Journal: runs/b"
        );
        assert_eq!(
            rebuild_footer(rebuild_mode(ShareReach::Reached, 3, 2)),
            "aml_overnight_monitoring reached the last recorded outcome of case_register (rebuild \
             from runs/r1).\n\
             The rebuild called only the system of case_register. It gave every other effect its \
             recorded outcome.\n\
             The rebuild made 3 successful calls to the system of case_register again. Each call \
             had the recorded request hash and got the recorded reply.\n\
             The recording contains no outcome for 2 more inputs of case_register. A rebuild does \
             not make the calls of these inputs.\n\
             Resume runs/r1 to complete the work of this run.\n\
             Journal: runs/b"
        );
        assert!(rebuild_footer(rebuild_mode(ShareReach::Reached, 1, 2)).contains(
            "The rebuild made 1 successful call to the system of case_register again. The call \
             had the recorded request hash and got the recorded reply."
        ));
    }

    #[test]
    fn rebuild_footer_zero_pending_omits_advice() {
        assert_eq!(
            rebuild_footer(rebuild_mode(ShareReach::Reached, 0, 0)),
            "aml_overnight_monitoring reached the last recorded outcome of case_register (rebuild \
             from runs/r1).\n\
             The rebuild called only the system of case_register. It gave every other effect its \
             recorded outcome.\n\
             The rebuild made no successful call to the system of case_register.\n\
             Journal: runs/b"
        );
    }

    #[test]
    fn default_footer_announces_strict_replay() {
        let replay_mode = RunMode::Replay(super::super::run_mode::ReplayRunContext {
            archive_path: PathBuf::from("tmp/archive"),
            archive_flow_id: Some("flow_01SOURCE".to_string()),
            verify: false,
        });

        let completed = RunPresentationOutcome::Completed {
            flow_name: "flow".to_string(),
            location: Some(CurrentRunLocator::new(PathBuf::from("tmp/replay-run"))),
            run_mode: replay_mode.clone(),
            offers: REPLAY_AND_VERIFY,
        };
        let footer = completed.footer();
        assert!(
            footer.contains("strict replay of flow_01SOURCE at tmp/archive"),
            "replay footer must name the source archive: {footer}"
        );
        assert!(
            footer.contains("source config ignored, effects suppressed, recorded facts reused"),
            "replay footer must state what was reconstructed: {footer}"
        );
        assert!(
            footer.contains("--replay-from tmp/archive --verify"),
            "replay footer must teach the --verify verb against the source archive (FLOWIP-095j): {footer}"
        );
        assert!(
            footer.contains("--replay-from tmp/replay-run"),
            "replay footer must offer replay-of-replay on the new journal: {footer}"
        );
        assert!(
            !footer.contains("(Source settings are ignored during replay)"),
            "replay footer must not reuse the live-run hint copy: {footer}"
        );

        let failed = RunPresentationOutcome::Failed {
            flow_name: Some("flow".to_string()),
            error: "err".to_string(),
            location: None,
            run_mode: replay_mode,
        };
        assert_eq!(
            failed.footer(),
            "flow failed (strict replay of flow_01SOURCE at tmp/archive): err"
        );
    }

    #[test]
    fn failed_footer_trailing_stop_prints_once() {
        let failed = RunPresentationOutcome::Failed {
            flow_name: Some("flow".to_string()),
            error: "ObzenFlow cannot resume tmp/parent, because the run failed. Start a new run."
                .to_string(),
            location: Some(CurrentRunLocator::new(PathBuf::from("tmp/run"))),
            run_mode: RunMode::Live,
        };
        let footer = failed.footer();
        assert_eq!(
            footer,
            "flow failed: ObzenFlow cannot resume tmp/parent, because the run failed. Start a \
             new run.\nJournal: tmp/run"
        );
        assert!(!footer.contains(".."), "{footer}");
    }

    #[test]
    fn a_verifying_replay_footer_does_not_suggest_verify_again() {
        let completed = RunPresentationOutcome::Completed {
            flow_name: "flow".to_string(),
            location: Some(CurrentRunLocator::new(PathBuf::from("tmp/replay-run"))),
            run_mode: RunMode::Replay(super::super::run_mode::ReplayRunContext {
                archive_path: PathBuf::from("tmp/archive"),
                archive_flow_id: Some("flow_01SOURCE".to_string()),
                verify: true,
            }),
            offers: REPLAY_ONLY,
        };
        let footer = completed.footer();
        assert!(
            !footer.contains("--verify"),
            "the comparison result follows; the footer must not suggest it: {footer}"
        );
        assert!(
            footer.contains("Replay journal: tmp/replay-run\nReplay this replay with: --replay-from tmp/replay-run"),
            "the replay-of-replay line follows the journal directly: {footer}"
        );
    }

    #[test]
    fn footer_resume_names_commit_boundary() {
        let resume_mode = RunMode::Resume(super::super::run_mode::ReplayRunContext {
            archive_path: PathBuf::from("tmp/archive"),
            archive_flow_id: Some("flow_01SOURCE".to_string()),
            verify: false,
        });

        let stopped = RunPresentationOutcome::Stopped {
            flow_name: "flow".to_string(),
            location: Some(CurrentRunLocator::new(PathBuf::from("tmp/resume-run"))),
            run_mode: resume_mode.clone(),
            offers: BOTH,
        };
        let footer = stopped.footer();
        assert!(
            footer.contains("resumed from flow_01SOURCE at tmp/archive"),
            "resume footer must name the source archive: {footer}"
        );
        assert!(
            footer.contains(
                "The run caught up on the recorded facts and executed no effects. Then it \
                 continued with live work from the last fact that the recorded run committed."
            ),
            "resume footer must state catch-up then live continuation: {footer}"
        );
        assert!(
            footer.contains("--replay-from tmp/resume-run"),
            "resume footer must offer replay of the new journal: {footer}"
        );
        assert!(
            footer.contains("--resume-from tmp/resume-run"),
            "resume footer must offer resuming the resumed run (closure): {footer}"
        );
        assert!(
            !footer.contains("--verify"),
            "a resume cannot be verified as a bounded replay: {footer}"
        );

        let completed = RunPresentationOutcome::Completed {
            flow_name: "flow".to_string(),
            location: Some(CurrentRunLocator::new(PathBuf::from("tmp/resume-run"))),
            run_mode: resume_mode.clone(),
            offers: REPLAY_ONLY,
        };
        assert!(completed.footer().ends_with(
            "Journal: tmp/resume-run\nReplay this run with: --replay-from tmp/resume-run"
        ));

        let failed = RunPresentationOutcome::Failed {
            flow_name: Some("flow".to_string()),
            error: "err".to_string(),
            location: None,
            run_mode: resume_mode,
        };
        assert_eq!(
            failed.footer(),
            "flow failed (resumed from flow_01SOURCE at tmp/archive): err"
        );
    }

    /// FLOWIP-120n: the resume announcement rides the banner even when the
    /// application banner does not branch on mode.
    #[test]
    fn banner_resume_names_commit_boundary() {
        let resume_mode = RunMode::Resume(super::super::run_mode::ReplayRunContext {
            archive_path: PathBuf::from("tmp/archive"),
            archive_flow_id: Some("flow_01SOURCE".to_string()),
            verify: false,
        });

        let presentation = Presentation::new(Banner::new("Start"));
        let rendered = presentation.render_banner(&resume_mode);
        assert!(
            rendered.text.contains(
                "This run resumes flow_01SOURCE at tmp/archive. It catches up on the recorded facts, and then it continues with live work from the last fact that the recorded run committed."
            ),
            "resume banner must announce catch-up then live: {}",
            rendered.text
        );

        let live = presentation.render_banner(&RunMode::Live);
        assert!(!live.text.contains("Resuming"));
    }

    #[test]
    fn banner_replay_names_source_archive() {
        let replay_mode = RunMode::Replay(super::super::run_mode::ReplayRunContext {
            archive_path: PathBuf::from("tmp/archive"),
            archive_flow_id: Some("flow_01SOURCE".to_string()),
            verify: false,
        });

        let rendered = Presentation::new(Banner::new("Start")).render_banner(&replay_mode);
        assert!(
            rendered.text.ends_with(
                "This run replays flow_01SOURCE at tmp/archive. It reads the recorded facts, executes no effects and ignores the source settings.\n"
            ),
            "{}",
            rendered.text
        );
    }
}
