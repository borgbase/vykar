/// `text` made safe for a tinyfiledialogs message. It replaces the whole
/// message when it holds an ASCII quote, and on Linux it passes the text to a
/// shell inside double quotes, so backticks and `$` must not reach it either.
/// The replacements are typographic so names stay readable.
pub(crate) fn dialog_text(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut open = true;
    for c in text.chars() {
        match c {
            '\'' | '\x60' => out.push('’'),
            '"' => {
                out.push(if open { '“' } else { '”' });
                open = !open;
            }
            '$' => out.push('＄'),
            c => out.push(c),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dialog_text_replaces_quotes_and_shell_characters() {
        let text = dialog_text("Sam's \"docs\" at \x60/x\x60 with ${HOME}");
        assert_eq!(text, "Sam’s “docs” at ’/x’ with ＄{HOME}");
        assert!(!text.contains(['\'', '"', '\x60', '$']));
        assert_eq!(dialog_text("plain “text”"), "plain “text”");
    }
}
