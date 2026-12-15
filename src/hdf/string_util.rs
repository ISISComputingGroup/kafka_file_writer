use log::warn;

/// Force a string to be ASCII-encoded: if the input string is not ascii-encoded,
/// escape characters using their unicode representations.
pub fn substitute_non_ascii_characters(s: &str) -> String {
    if s.is_ascii() {
        s.to_owned()
    } else {
        let result = s.chars().flat_map(|c| c.escape_default()).collect();
        warn!("Non-ASCII string '{s}' substituted for ASCII string '{result}'");
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_substitute_non_ascii_characters() {
        assert_eq!(substitute_non_ascii_characters("Zoë"), "Zo\\u{eb}");
        assert_eq!(substitute_non_ascii_characters("μA"), "\\u{3bc}A");
    }

    #[test]
    fn test_substitute_non_ascii_characters_already_ascii() {
        let s = "abc123";
        assert_eq!(substitute_non_ascii_characters(s), "abc123");
    }
}
