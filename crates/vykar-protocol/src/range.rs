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

#[cfg(test)]
mod tests {
    use super::*;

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
