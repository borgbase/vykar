/// Parse an HTTP `Range` header of the one form the client sends,
/// `bytes=<start>-<end>` (inclusive), into `(start, length)`.
///
/// # Errors
///
/// Returns a message for any other form, `end < start`, or a length that
/// overflows `u64`.
pub fn parse_byte_range(header: &str) -> Result<(u64, u64), String> {
    let range = header
        .strip_prefix("bytes=")
        .ok_or_else(|| "invalid Range header".to_string())?;
    let mut iter = range.split('-');
    let (Some(start), Some(end), None) = (iter.next(), iter.next(), iter.next()) else {
        return Err("invalid Range header".into());
    };
    let start: u64 = start
        .parse()
        .map_err(|_| "invalid range start".to_string())?;
    let end: u64 = end.parse().map_err(|_| "invalid range end".to_string())?;
    if end < start {
        return Err("invalid Range header: end before start".into());
    }
    let length = (end - start)
        .checked_add(1)
        .ok_or_else(|| "invalid Range header".to_string())?;
    Ok((start, length))
}

/// Format the `Content-Range` header of a 206 answer: `bytes <start>-<end>/<total>`,
/// `end` inclusive.
pub fn format_content_range(start: u64, end: u64, total: u64) -> String {
    format!("bytes {start}-{end}/{total}")
}

/// Parse a `Content-Range` header of the form `bytes <start>-<end>/<total>`
/// (`end` inclusive) into `(start, length, total)`. `total` is returned
/// unparsed: the client checks only the range it asked for.
///
/// # Errors
///
/// Returns a static description of what is wrong: the overall form, the start,
/// the end, or `end < start` (also a length that overflows `u64`).
pub fn parse_content_range(header: &str) -> Result<(u64, u64, &str), &'static str> {
    const MALFORMED: &str = "malformed Content-Range header";
    let rest = header.strip_prefix("bytes ").ok_or(MALFORMED)?;
    let (range, total) = rest.split_once('/').ok_or(MALFORMED)?;
    let (start, end) = range.split_once('-').ok_or(MALFORMED)?;
    let start: u64 = start.parse().map_err(|_| "malformed Content-Range start")?;
    let end: u64 = end.parse().map_err(|_| "malformed Content-Range end")?;
    let length = end
        .checked_sub(start)
        .and_then(|d| d.checked_add(1))
        .ok_or("Content-Range overflow or end < start")?;
    Ok((start, length, total))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn format_content_range_pins_header_bytes() {
        assert_eq!(format_content_range(0, 99, 1000), "bytes 0-99/1000");
        assert_eq!(format_content_range(7, 7, 8), "bytes 7-7/8");
        assert_eq!(
            format_content_range(0, u64::MAX - 1, u64::MAX),
            format!("bytes 0-{}/{}", u64::MAX - 1, u64::MAX)
        );
    }

    #[test]
    fn parse_content_range_reads_start_length_total() {
        assert_eq!(parse_content_range("bytes 0-99/1000"), Ok((0, 100, "1000")));
        assert_eq!(parse_content_range("bytes 5-5/*"), Ok((5, 1, "*")));
        assert_eq!(
            parse_content_range(&format_content_range(10, 59, 1000)),
            Ok((10, 50, "1000"))
        );
        for (bad, err) in [
            ("", "malformed Content-Range header"),
            ("0-99/1000", "malformed Content-Range header"),
            ("bytes=0-99/1000", "malformed Content-Range header"),
            ("bytes 0-99", "malformed Content-Range header"),
            ("bytes 99/1000", "malformed Content-Range header"),
            ("bytes */1000", "malformed Content-Range header"),
            ("bytes x-99/1000", "malformed Content-Range start"),
            ("bytes -99/1000", "malformed Content-Range start"),
            ("bytes 0-/1000", "malformed Content-Range end"),
            ("bytes 1-2-3/9", "malformed Content-Range end"),
            ("bytes 10-5/1000", "Content-Range overflow or end < start"),
        ] {
            assert_eq!(parse_content_range(bad), Err(err), "{bad}");
        }
        assert_eq!(
            parse_content_range(&format!("bytes 0-{}/9", u64::MAX)),
            Err("Content-Range overflow or end < start")
        );
    }

    #[test]
    fn parse_byte_range_accepts_only_bytes_start_end() {
        assert_eq!(parse_byte_range("bytes=0-0"), Ok((0, 1)));
        assert_eq!(parse_byte_range("bytes=200-299"), Ok((200, 100)));
        assert_eq!(
            parse_byte_range(&format!("bytes=1-{}", u64::MAX)),
            Ok((1, u64::MAX))
        );
        for bad in [
            "",
            "bytes=",
            "bytes=5",
            "bytes=-5",
            "bytes=5-",
            "bytes=1-2-3",
            "bytes=9-8",
            "items=0-1",
            "bytes=0-1,4-5",
        ] {
            assert!(parse_byte_range(bad).is_err(), "{bad}");
        }
        assert!(parse_byte_range(&format!("bytes=0-{}", u64::MAX)).is_err());
    }
}
