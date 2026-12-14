//! Log / error redaction: the userinfo of a NATS URL (token or user:pass) never reaches the logs.
//! Same rules as the Go version's `redaction.go` / `redactURL`.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, LazyLock, RwLock};

/// Replaces the credentials in a NATS URL (token / user:pass in the userinfo segment) with `***`.
/// Supports comma-separated multi-server URLs; a malformed entry that looks like it carries
/// credentials is masked entirely: better to show less than to leak.
pub fn redact_url(raw: &str) -> String {
    let parts: Vec<&str> = raw.split(',').collect();
    let multi = parts.len() > 1;
    let mut out = Vec::with_capacity(parts.len());
    for p in parts {
        let p = p.trim();
        match p.rfind('@') {
            None => {
                if multi && raw.contains('@') {
                    out.push("(redacted)".to_string()); // a malformed comma list may split credentials across entries; mask generously
                } else {
                    out.push(p.to_string());
                }
            }
            Some(at) => match p.find("://") {
                Some(scheme) if scheme + 3 <= at => {
                    out.push(format!("{}***{}", &p[..scheme + 3], &p[at..]));
                }
                _ => out.push("(redacted)".to_string()),
            },
        }
    }
    out.join(",")
}

/// Precomputed redaction material for one configured URL. Stored directly on each `Link` and
/// cached globally for free-standing `redact_error` calls so error/disconnect windows never
/// re-parse URLs or rebuild escaped credential permutations on every failure.
pub(crate) struct Redactor {
    raw_url: String,
    redacted_url: String,
    quoted_raw: Vec<String>,
    secrets: Vec<String>,
}

static REDACTOR_CACHE: LazyLock<RwLock<HashMap<String, Arc<Redactor>>>> =
    LazyLock::new(|| RwLock::new(HashMap::new()));

impl Redactor {
    pub(crate) fn for_url(raw_url: &str) -> Arc<Self> {
        if let Some(existing) = REDACTOR_CACHE.read().unwrap().get(raw_url) {
            return Arc::clone(existing);
        }
        let built = Arc::new(Self::build(raw_url));
        REDACTOR_CACHE
            .write()
            .unwrap()
            .entry(raw_url.to_owned())
            .or_insert_with(|| Arc::clone(&built))
            .clone()
    }

    fn build(raw_url: &str) -> Self {
        let redacted_url = redact_url(raw_url);
        let quoted_raw = if raw_url.is_empty() {
            Vec::new()
        } else {
            escaped_forms(raw_url)
                .into_iter()
                .filter(|q| q != raw_url)
                .collect()
        };
        Self {
            raw_url: raw_url.to_owned(),
            redacted_url,
            quoted_raw,
            secrets: secrets_of(raw_url),
        }
    }

    pub(crate) fn scrub(&self, message: &str) -> String {
        let mut m: Option<String> = None;

        if !self.raw_url.is_empty() {
            let cur = m.as_deref().unwrap_or(message);
            if cur.contains(&self.raw_url) {
                m = Some(cur.replace(&self.raw_url, &self.redacted_url));
            }
            for q in &self.quoted_raw {
                let cur = m.as_deref().unwrap_or(message);
                if cur.contains(q.as_str()) {
                    m = Some(cur.replace(q.as_str(), &self.redacted_url));
                }
            }
        }

        let cur = m.as_deref().unwrap_or(message);
        if cur.contains("://") {
            let scrubbed = redact_urls_in_text(cur);
            if scrubbed != cur {
                m = Some(scrubbed);
            }
        }

        for secret in &self.secrets {
            let cur = m.as_deref().unwrap_or(message);
            if cur.contains(secret.as_str()) {
                m = Some(cur.replace(secret.as_str(), "***"));
            }
        }

        m.unwrap_or_else(|| message.to_owned())
    }
}

/// Extracts every secret that must be masked from the raw URL (verbatim, URL-decoded,
/// percent-encoded, escaped, and the two halves of a split `user:pass`).
fn secrets_of(raw_url: &str) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut secrets = Vec::new();
    let mut record = |s: String| {
        if !s.is_empty() && seen.insert(s.clone()) {
            secrets.push(s);
        }
    };

    for part in raw_url.split(',') {
        let part = part.trim();
        let Some(at) = part.rfind('@') else { continue };
        let start = match part.find("://") {
            Some(i) if i + 3 <= at => i + 3,
            _ => 0,
        };
        let auth = &part[start..at];
        let mut base = vec![auth.to_string()];
        // Split before decoding, just like authentication: a percent-escaped
        // colon is part of a username or token, not the password separator.
        if let Some((user, password)) = auth.split_once(':') {
            base.push(user.to_string());
            base.push(password.to_string());
        }
        let mut cands = base.clone();
        for candidate in &base {
            if let Some(decoded) = percent_decode(candidate) {
                cands.push(decoded);
            }
        }
        // Also generate percent-encoded forms (matching Go's PathEscape / QueryEscape)
        // so raw special characters or non-canonical hex case re-rendered by a URL parser
        // never slip past redaction.
        let snapshot = cands.clone();
        for candidate in &snapshot {
            let upper = percent_encode_userinfo(candidate, true);
            if upper != *candidate {
                cands.push(upper);
            }
            let lower = percent_encode_userinfo(candidate, false);
            if lower != *candidate {
                cands.push(lower);
            }
        }
        // Errors may quote a credential independently of its URL. Cover the
        // runtime's escaped forms, including a second layer of Debug wrapping.
        let snapshot = cands.clone();
        for candidate in &snapshot {
            for escaped in escaped_forms(candidate) {
                for twice in escaped_forms(&escaped) {
                    record(twice);
                }
                record(escaped);
            }
            record(candidate.clone());
        }
    }
    // Mask the whole credential before any shorter username/password fragment.
    secrets.sort_by_key(|secret| std::cmp::Reverse(secret.len()));
    secrets
}

fn escaped_forms(value: &str) -> [String; 3] {
    let debug = format!("{value:?}");
    [
        debug[1..debug.len() - 1].to_owned(),
        value.escape_default().to_string(),
        value.escape_unicode().to_string(),
    ]
}

fn percent_encode_userinfo(value: &str, upper_hex: bool) -> String {
    let mut out = String::with_capacity(value.len());
    for &b in value.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else if upper_hex {
            out.push_str(&format!("%{b:02X}"));
        } else {
            out.push_str(&format!("%{b:02x}"));
        }
    }
    out
}

pub(crate) fn percent_decode(s: &str) -> Option<String> {
    if !s.contains('%') {
        return None;
    }
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return None;
            }
            let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).ok()?;
            let v = u8::from_str_radix(hex, 16).ok()?;
            out.push(v);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// Masks every URL and credential in an underlying error message. First the whole URL (and its
/// quoted forms), then any URL of the form `nats://` / `tls://` / `ws(s)://`, and finally the
/// credentials on their own (parse errors from an invalid port / percent sign echo the raw input
/// back, so masking the outer URL alone is not enough).
pub fn redact_error(raw_url: &str, message: &str) -> String {
    Redactor::for_url(raw_url).scrub(message)
}

/// Masks the userinfo of any `scheme://...@host` URL in the text (hand-written scan, no regex
/// dependency). Quotes and backslashes are deliberately NOT delimiters: stopping at `"` or `'`
/// would cut short a quoted or escaped credential before reaching `@` and leak it (matching Go's
/// `(?:nats|tls|wss?)://[^\s<>]+` rule). `redact_url` only rewrites between `://` and the last
/// `@`, preserving any trailing punctuation after the host/port.
fn redact_urls_in_text(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    loop {
        let Some(pos) = find_scheme(rest) else {
            out.push_str(rest);
            return out;
        };
        out.push_str(&rest[..pos]);
        let tail = &rest[pos..];
        let end = tail
            .find(|c: char| c.is_whitespace() || matches!(c, '<' | '>'))
            .unwrap_or(tail.len());
        out.push_str(&redact_url(&tail[..end]));
        rest = &tail[end..];
    }
}

fn find_scheme(s: &str) -> Option<usize> {
    ["nats://", "tls://", "wss://", "ws://"]
        .iter()
        .filter_map(|p| s.find(p))
        .min()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redact_url_hides_token_and_userpass() {
        assert_eq!(
            redact_url("nats://tok3n@10.0.0.1:4222"),
            "nats://***@10.0.0.1:4222"
        );
        assert_eq!(
            redact_url("nats://u:p@h:4222,nats://q@h2:4222"),
            "nats://***@h:4222,nats://***@h2:4222"
        );
        assert_eq!(redact_url("nats://h:4222"), "nats://h:4222");
        assert_eq!(redact_url("tok3n@h:4222"), "(redacted)");
    }

    #[test]
    fn redact_error_hides_every_form() {
        let raw = "nats://tok%2Den:pw123@h:4222";
        let msg = format!(
            "dial {raw} failed: invalid port for tok-en / pw123 / tok%2Den / tok%2Den:pw123"
        );
        let r = redact_error(raw, &msg);
        for leak in ["tok-en", "pw123", "tok%2Den"] {
            assert!(!r.contains(leak), "{leak} leaked: {r}");
        }
        assert!(r.contains("nats://***@h:4222"), "{r}");
        // other URLs in the text are masked too, even when their userinfo carries quotes
        assert_eq!(
            redact_error("nats://h", "see nats://abc@x:1 now"),
            "see nats://***@x:1 now"
        );
        assert_eq!(
            redact_error("nats://h", r#"dial "nats://sec"ret@x:1": refused"#),
            r#"dial "nats://***@x:1": refused"#
        );
        assert_eq!(
            redact_error("nats://h", "dial 'nats://sec'ret@x:1': refused"),
            "dial 'nats://***@x:1': refused"
        );
        // raw special characters re-rendered in percent-encoded form are masked too
        let raw_quote = "nats://Q1\"\nQ2@localhost:4222";
        let r_enc = redact_error(raw_quote, "rejected userinfo Q1%22%0AQ2 and Q1%22%0aQ2");
        assert!(!r_enc.contains("Q1") && !r_enc.contains("Q2"), "{r_enc}");
        assert_eq!(redact_error("nats://h", "plain"), "plain");
    }

    #[test]
    fn short_and_encoded_credentials_are_not_exempt_from_redaction() {
        for (url, text, secrets) in [
            ("nats://Q@localhost:4222", "token Q rejected", vec!["Q"]),
            ("nats://XY@localhost:4222", "token XY rejected", vec!["XY"]),
            (
                "nats://Q:XY@localhost:4222",
                "user Q password XY",
                vec!["Q", "XY"],
            ),
            (
                "nats://%51:%58%59@localhost:4222",
                "user Q password XY",
                vec!["Q", "XY"],
            ),
        ] {
            let redacted = redact_error(url, text);
            for secret in secrets {
                assert!(!redacted.contains(secret), "credential survived redaction");
            }
        }
    }

    #[test]
    fn standalone_quoted_credentials_are_redacted() {
        for (raw, decoded) in [
            ("token%22value", "token\"value"),
            ("token%5Cvalue", "token\\value"),
            ("token%0Avalue", "token\nvalue"),
            ("token%C3%A9value", "token\u{e9}value"),
        ] {
            let url = format!("nats://{raw}@localhost:4222");
            for secret in [raw, decoded] {
                for escaped in escaped_forms(secret) {
                    for form in std::iter::once(escaped.clone()).chain(escaped_forms(&escaped)) {
                        assert_eq!(
                            redact_error(&url, &format!("credential {form} rejected")),
                            "credential *** rejected",
                        );
                    }
                }
            }
        }
    }
}
