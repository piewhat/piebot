//! A cursor over command arguments.
//!
//! Commands receive the raw argument string after the command name. This
//! cursor splits it into whitespace-separated tokens with a few typed accessors,
//! so each command's argument handling is a small sequence of `next()`/`rest()`
//! calls instead of ad-hoc `split_once` chains.

/// A cursor over whitespace-separated command arguments.
#[derive(Debug, Clone)]
pub struct Args<'a> {
    input: &'a str,
}

impl<'a> Args<'a> {
    /// Creates a cursor over the raw argument string.
    #[must_use]
    pub fn new(input: &'a str) -> Self {
        Self { input }
    }

    /// The next token, or `None` if the input is exhausted.
    #[must_use]
    pub fn next(&mut self) -> Option<&'a str> {
        let input = self.input.trim_start();
        let end = input.find(char::is_whitespace).unwrap_or(input.len());
        if end == 0 {
            self.input = input;
            return None;
        }
        let token = &input[..end];
        self.input = &input[end..];
        Some(token)
    }

    /// All remaining input, trimmed.
    #[must_use]
    pub fn rest(&mut self) -> &'a str {
        let rest = self.input.trim();
        self.input = "";
        rest
    }

    /// Whether any input remains. Currently only exercised by tests; kept as
    /// part of the cursor API for phase 2.
    #[cfg(test)]
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.input.trim().is_empty()
    }

    /// The next token, lowercased and ASCII-case-folded.
    #[must_use]
    pub fn next_lower(&mut self) -> Option<String> {
        self.next().map(str::to_ascii_lowercase)
    }

    /// The next token as a validated `http(s)` URL.
    ///
    /// URLs carrying credentials (`https://user:pw@host/...`) are rejected, so
    /// a user cannot plant a credentialed link in a stored quote or have the
    /// bot echo the secret back. The token is consumed either way; `None` means
    /// "not a usable URL" and callers treat it as invalid input.
    #[must_use]
    pub fn next_url(&mut self) -> Option<reqwest::Url> {
        self.next()
            .and_then(|s| reqwest::Url::parse(s).ok())
            .filter(|url| matches!(url.scheme(), "http" | "https"))
            .filter(|url| url.username().is_empty() && url.password().is_none())
    }
}

#[cfg(test)]
mod tests {
    use super::Args;

    #[test]
    fn iterates_tokens() {
        let mut args = Args::new("  alpha   beta gamma  ");
        assert_eq!(args.next(), Some("alpha"));
        assert_eq!(args.next(), Some("beta"));
        assert_eq!(args.next(), Some("gamma"));
        assert_eq!(args.next(), None);
        assert!(args.is_empty());
    }

    #[test]
    fn empty_input_yields_nothing() {
        let mut args = Args::new("   ");
        assert_eq!(args.next(), None);
        assert!(args.is_empty());
        assert_eq!(args.rest(), "");
    }

    #[test]
    fn rest_consumes_everything() {
        let mut args = Args::new("alpha beta gamma delta");
        assert_eq!(args.next(), Some("alpha"));
        assert_eq!(args.rest(), "beta gamma delta");
        assert_eq!(args.next(), None);
        assert_eq!(args.rest(), "");
    }

    #[test]
    fn rest_of_empty_is_empty() {
        let mut args = Args::new("");
        assert_eq!(args.rest(), "");
        assert!(args.is_empty());
    }

    #[test]
    fn lowercases_tokens() {
        let mut args = Args::new("WiSdOm");
        assert_eq!(args.next_lower(), Some("wisdom".to_string()));
        assert_eq!(args.next_lower(), None);
    }

    #[test]
    fn validates_urls() {
        let mut args = Args::new("https://example.com/a.mp3 not-a-url");
        assert!(args.next_url().is_some());
        assert!(args.next_url().is_none());
        assert_eq!(args.rest(), "");
    }

    #[test]
    fn next_url_rejects_non_http() {
        let mut args = Args::new("ftp://example.com/file");
        assert!(args.next_url().is_none());
    }

    #[test]
    fn next_url_rejects_credentials() {
        // `https://user:pw@host/x` must not become a stored quote URL: the
        // token is consumed and reported as not-a-URL.
        let mut args = Args::new("https://user:hunter2@example.com/pie.mp3");
        assert!(args.next_url().is_none());
        let mut args = Args::new("https://user@example.com/pie.mp3");
        assert!(args.next_url().is_none());
        // A bare `@` in the path is not a credential and still passes.
        let mut args = Args::new("https://example.com/@pie.mp3");
        assert!(args.next_url().is_some());
    }
}
