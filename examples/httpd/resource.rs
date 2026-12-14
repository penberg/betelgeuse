//! What a request target names on disk.
//!
//! Everything here is a pure function, so it is unit-tested without a socket
//! or a file.

use std::path::{Component, Path, PathBuf};

/// File served for a target that names a directory.
const INDEX: &str = "index.html";

/// The file a request target names, relative to the document root.
#[derive(Debug, PartialEq, Eq)]
pub struct Resource {
    /// A path made only of normal components: joining it to the document
    /// root cannot name anything above the root.
    pub path: PathBuf,
    /// The target named a directory, and `path` is the index file inside it.
    pub index: bool,
}

/// Maps a request target to a path under the document root, or to `None` for
/// a target that does not name one.
///
/// The path is percent-decoded before it is split, so an encoded `/` or `..`
/// is checked the same way as a literal one. A `..` segment is refused
/// outright: clients normalize dot segments before sending, so one that
/// arrives is an attempt to climb out of the root.
pub fn resolve(target: &str) -> Option<Resource> {
    let raw = target.split_once('?').map_or(target, |(path, _)| path);
    if !raw.starts_with('/') {
        return None;
    }
    let decoded = String::from_utf8(percent_decode(raw)?).ok()?;
    if decoded.contains('\0') {
        return None;
    }

    let mut path = PathBuf::new();
    for segment in decoded.split('/').filter(|s| !matches!(*s, "" | ".")) {
        path.push(segment);
    }
    // One rule covers `..`, and anything else a platform reads as more than a
    // plain name, such as a drive prefix.
    if !path
        .components()
        .all(|part| matches!(part, Component::Normal(_)))
    {
        return None;
    }

    let index = decoded.ends_with('/');
    if index {
        path.push(INDEX);
    }
    Some(Resource { path, index })
}

/// The `Location` for a target that named a directory without a trailing `/`.
///
/// Leading slashes are collapsed to one, so the result is always a path on
/// this server and never a `//host` reference to another one.
pub fn directory_location(target: &str) -> String {
    let (path, query) = match target.split_once('?') {
        Some((path, query)) => (path, Some(query)),
        None => (target, None),
    };
    let path = path.trim_matches('/');
    let mut location = if path.is_empty() {
        "/".to_string()
    } else {
        format!("/{path}/")
    };
    if let Some(query) = query {
        location.push('?');
        location.push_str(query);
    }
    location
}

/// Picks a `Content-Type` from the file extension.
pub fn content_type(path: &Path) -> &'static str {
    let extension = path
        .extension()
        .and_then(|extension| extension.to_str())
        .unwrap_or_default()
        .to_ascii_lowercase();
    match extension.as_str() {
        "html" | "htm" => "text/html; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "js" | "mjs" => "text/javascript; charset=utf-8",
        "txt" | "md" => "text/plain; charset=utf-8",
        "json" => "application/json",
        "xml" => "application/xml",
        "pdf" => "application/pdf",
        "wasm" => "application/wasm",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "ico" => "image/x-icon",
        "woff2" => "font/woff2",
        _ => "application/octet-stream",
    }
}

fn percent_decode(raw: &str) -> Option<Vec<u8>> {
    let mut decoded = Vec::with_capacity(raw.len());
    let mut bytes = raw.bytes();
    while let Some(byte) = bytes.next() {
        if byte == b'%' {
            let high = hex_value(bytes.next()?)?;
            let low = hex_value(bytes.next()?)?;
            decoded.push(high << 4 | low);
        } else {
            decoded.push(byte);
        }
    }
    Some(decoded)
}

fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn path(target: &str) -> PathBuf {
        resolve(target).expect("valid target").path
    }

    #[test]
    fn resolves_targets_to_relative_paths() {
        assert_eq!(path("/a/b.txt"), Path::new("a/b.txt"));
        assert_eq!(path("/a/b.txt?download=1"), Path::new("a/b.txt"));
        assert_eq!(path("//a/./b.txt"), Path::new("a/b.txt"));
        assert_eq!(path("/hello%20world.txt"), Path::new("hello world.txt"));
        assert_eq!(path("/caf%C3%A9.txt"), Path::new("café.txt"));
        assert_eq!(path("/a%2Fb.txt"), Path::new("a/b.txt"));
    }

    #[test]
    fn a_trailing_slash_names_the_index_file() {
        assert_eq!(
            resolve("/"),
            Some(Resource {
                path: PathBuf::from("index.html"),
                index: true,
            })
        );
        assert_eq!(path("/docs/"), Path::new("docs/index.html"));
        assert_eq!(path("/docs/?page=2"), Path::new("docs/index.html"));
        assert!(!resolve("/docs").unwrap().index);
    }

    #[test]
    fn refuses_to_climb_out_of_the_root() {
        for target in [
            "/..",
            "/../secret.txt",
            "/a/../../secret.txt",
            "/%2e%2e/secret.txt",
            "/%2E%2E%2Fsecret.txt",
            "/a/..%2f..%2fsecret.txt",
            "/a/..",
        ] {
            assert_eq!(resolve(target), None, "{target}");
        }
    }

    #[test]
    fn resolved_paths_never_escape_when_joined() {
        for target in ["/", "//etc/passwd", "/a//b", "/./a", "/%2Fetc%2Fpasswd"] {
            let path = path(target);
            assert!(path.is_relative(), "{target}");
            assert!(
                path.components()
                    .all(|part| matches!(part, Component::Normal(_))),
                "{target}"
            );
        }
    }

    #[test]
    fn rejects_targets_that_do_not_name_a_file() {
        for target in [
            "*",
            "http://example/",
            "/a%",
            "/a%2",
            "/a%zz",
            "/a%00b",
            "/a%ffb",
        ] {
            assert_eq!(resolve(target), None, "{target}");
        }
    }

    #[test]
    fn directory_redirects_stay_on_this_server() {
        assert_eq!(directory_location("/docs"), "/docs/");
        assert_eq!(directory_location("/a/b?x=1"), "/a/b/?x=1");
        assert_eq!(directory_location("//evil.example"), "/evil.example/");
        assert_eq!(directory_location("/."), "/./");
    }

    #[test]
    fn content_type_comes_from_the_extension() {
        assert_eq!(
            content_type(Path::new("index.html")),
            "text/html; charset=utf-8"
        );
        assert_eq!(content_type(Path::new("a/LOGO.PNG")), "image/png");
        assert_eq!(
            content_type(Path::new("archive.tar.gz")),
            "application/octet-stream"
        );
        assert_eq!(
            content_type(Path::new("Makefile")),
            "application/octet-stream"
        );
    }
}
