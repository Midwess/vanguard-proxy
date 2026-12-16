//! The reserved path: `/_vanguard/` is where services serve Vanguard's own middleware
//! callbacks, so a client request must never be forwarded there.
//!
//! The check runs on the final upstream path, after stripping, the request-transformer
//! rewrite and the replica base path. It refuses `/_vanguard/` at the root and right after
//! the replica's base path, where callbacks are served.

/// The reserved namespace, with its trailing slash: `/_vanguard` alone is an ordinary path.
pub const RESERVED_PREFIX: &str = "/_vanguard/";

/// Whether a final upstream path (without its query) reaches Vanguard's reserved namespace
/// on the replica: `/_vanguard/`, or the replica's `base_path` followed by `/_vanguard/`.
///
/// Before comparing, the path is percent-decoded once, repeated slashes are collapsed, and
/// dot segments are removed (RFC 3986 §5.2.4), so the result does not depend on whether
/// the replica merges slashes before resolving dot segments. Paths with no `%`, no `//`
/// and no dot segment are compared without allocating.
pub fn is_reserved(path: &str, base_path: &str) -> bool {
    if is_plain(path) {
        return reserved_after(path.as_bytes(), base_path);
    }
    reserved_after(&normalize(path), base_path)
}

/// Whether `path` (already normalized) is under the reserved prefix at the root or after
/// `base_path`.
fn reserved_after(path: &[u8], base_path: &str) -> bool {
    if path.starts_with(RESERVED_PREFIX.as_bytes()) {
        return true;
    }
    if base_path.is_empty() {
        return false;
    }
    let base = if is_plain(base_path) {
        std::borrow::Cow::Borrowed(base_path.as_bytes())
    } else {
        std::borrow::Cow::Owned(normalize(base_path))
    };
    // A normalized base path of `/` adds nothing to the root form.
    let base = base.strip_suffix(b"/").unwrap_or(&base);
    path.strip_prefix(base)
        .is_some_and(|rest| rest.starts_with(RESERVED_PREFIX.as_bytes()))
}

/// True when normalizing would not change `path`: no percent-encoding, no empty segment
/// inside it, and no `.` or `..` segment.
fn is_plain(path: &str) -> bool {
    !path.contains('%')
        && !path.contains("//")
        && !path
            .split('/')
            .any(|segment| segment == "." || segment == "..")
}

/// Decodes once, then resolves the segments: empty and `.` segments are dropped, `..`
/// removes the previous one. The result starts with `/` and ends with `/` when the last
/// segment was empty, `.` or `..`.
fn normalize(path: &str) -> Vec<u8> {
    let decoded: Vec<u8> = percent_encoding::percent_decode_str(path).collect();
    let mut segments: Vec<&[u8]> = Vec::new();
    let mut trailing = false;
    // The empty piece before a leading `/` is dropped like any empty segment.
    for segment in decoded.split(|&byte| byte == b'/') {
        match segment {
            b"" | b"." => trailing = true,
            b".." => {
                segments.pop();
                trailing = true;
            }
            segment => {
                segments.push(segment);
                trailing = false;
            }
        }
    }
    let mut normalized = Vec::with_capacity(decoded.len() + 1);
    for segment in &segments {
        normalized.push(b'/');
        normalized.extend_from_slice(segment);
    }
    if trailing || segments.is_empty() {
        normalized.push(b'/');
    }
    normalized
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_root_namespace_is_reserved() {
        assert!(is_reserved("/_vanguard/middleware/auth", ""));
        assert!(is_reserved("/_vanguard/", ""));
        assert!(is_reserved("/_vanguard/middleware/auth", "/app"));
    }

    #[test]
    fn the_namespace_after_the_base_path_is_reserved() {
        assert!(is_reserved("/app/_vanguard/middleware/auth", "/app"));
        assert!(is_reserved("/app/v1/_vanguard/x", "/app/v1"));
        assert!(!is_reserved("/app/_vanguard/middleware/auth", ""));
        assert!(!is_reserved("/other/_vanguard/x", "/app"));
        // Only directly after the base path, not anywhere below it.
        assert!(!is_reserved("/app/x/_vanguard/y", "/app"));
    }

    #[test]
    fn percent_encoding_is_decoded_once() {
        assert!(is_reserved("/%5Fvanguard/middleware/auth", ""));
        assert!(is_reserved("/%5fvanguard/middleware/auth", ""));
        assert!(is_reserved("/_vanguard%2Fmiddleware%2Fauth", ""));
        assert!(is_reserved("%2F_vanguard/x", ""));
        assert!(is_reserved("/app%2F_vanguard/x", "/app"));
        // Decoded once only: a double encoding is an ordinary path.
        assert!(!is_reserved("/%255Fvanguard/x", ""));
    }

    #[test]
    fn dot_segments_are_removed() {
        assert!(is_reserved("/public/../_vanguard/middleware/auth", ""));
        assert!(is_reserved("/public/%2E%2E/_vanguard/middleware/auth", ""));
        assert!(is_reserved("/public/%2e%2e/_vanguard/x", ""));
        assert!(is_reserved("/./_vanguard/x", ""));
        assert!(is_reserved("/_vanguard/./x", ""));
        assert!(is_reserved("/../_vanguard/x", ""));
        assert!(is_reserved("/app/public/../_vanguard/x", "/app"));
        assert!(!is_reserved("/_vanguard/..", ""));
        assert!(!is_reserved("/_vanguard/../x", ""));
    }

    #[test]
    fn repeated_slashes_are_collapsed() {
        assert!(is_reserved("//_vanguard//middleware/auth", ""));
        assert!(is_reserved("/app//_vanguard/x", "/app"));
        assert!(is_reserved("/x//../_vanguard/a", ""));
        assert!(is_reserved("/_vanguard//", ""));
    }

    #[test]
    fn lookalikes_are_ordinary_paths() {
        for path in [
            "/_vanguardian/x",
            "/_vanguardx/",
            "/_vanguard",
            "/_vanguard%2",
            "/_VANGUARD/x",
            "/x/_vanguard/y",
            "/_vanguard\\x",
            "/_vanguard;x/y",
            "/",
            "",
        ] {
            assert!(!is_reserved(path, ""), "{path:?}");
        }
        assert!(!is_reserved("/app/_vanguard", "/app"));
        assert!(!is_reserved("/application/_vanguard/x", "/app"));
    }

    #[test]
    fn an_encoded_base_path_is_compared_decoded() {
        assert!(is_reserved("/a%20b/_vanguard/x", "/a%20b"));
        assert!(is_reserved("/a b/_vanguard/x", "/a%20b"));
    }

    #[test]
    fn only_irregular_paths_are_normalized() {
        assert!(is_plain("/orders/7"));
        assert!(is_plain("/.well-known/x"));
        assert!(is_plain("/a..b/c"));
        for path in ["/a%20b", "//a", "/a/./b", "/a/../b", "/a/.", "/.."] {
            assert!(!is_plain(path), "{path:?}");
        }
        assert_eq!(normalize("/a//b/../c/."), b"/a/c/");
        assert_eq!(normalize("/.."), b"/");
        assert_eq!(normalize("/%61"), b"/a");
    }
}
