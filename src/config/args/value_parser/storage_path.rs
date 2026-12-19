use regex::Regex;
use url::{ParseError, Url};

use crate::types::StoragePath;

const INVALID_SCHEME: &str = "scheme must be s3:// .";
const INVALID_PATH: &str = "path must be a valid URL or a local path.";
const NO_BUCKET_NAME_SPECIFIED: &str = "bucket name must be specified.";
const NO_PATH_SPECIFIED: &str = "path must be specified.";
const INVALID_BUCKET_NAME: &str =
    "bucket name must not contain user info ('@'), a port (':') or control characters.";
// An access point ARN used as the bucket: capture 1 is the ARN, capture 2 the key.
// Covers every partition (`aws`, `aws-cn`, `aws-us-gov`, ...), multi-region
// access points (empty region) and S3 on Outposts, whose ARN carries
// `outpost/<outpost-id>/` before `accesspoint/<name>`.
const MULTI_REGION_ARN_REGEX: &str = r"(?s)^s3://(arn:aws[a-z-]*:s3:[^/]*:accesspoint/[^/]+|arn:aws[a-z-]*:s3-outposts:[^/]*:outpost/[^/]+/accesspoint/[^/]+)(?:/(.*))?$";
// An access point for directory buckets (S3 Express One Zone), e.g.
// "s3://arn:aws:s3express:us-east-1:111111111111:accesspoint/name--use1-az4--xa-s3/key":
// capture 1 is the access point name, capture 2 the key. The AWS SDK does not
// accept this ARN as a bucket name, so the access point name is used instead.
const EXPRESS_ONEZONE_ACCESS_POINT_ARN_REGEX: &str =
    r"(?s)^s3://arn:aws[a-z-]*:s3express:[^:/]+:[^:/]+:accesspoint/([^/]+--xa-s3)(?:/(.*))?$";

const STDIO_PATH: &str = "-";

pub fn check_storage_path(path: &str) -> Result<String, String> {
    if path == STDIO_PATH {
        return Ok(path.to_string());
    }

    if is_multi_region_arn(path) || parse_express_onezone_access_point_arn(path).is_some() {
        return Ok(path.to_string());
    }

    if path.is_empty() {
        return Err(NO_PATH_SPECIFIED.to_string());
    }

    if !looks_like_url(path) {
        return Ok(path.to_string());
    }

    let result = Url::parse(path);
    if result == Err(ParseError::RelativeUrlWithoutBase) {
        return Ok(path.to_string());
    }

    if result.is_err() {
        return Err(INVALID_PATH.to_string());
    }

    let parsed = result.unwrap();
    match parsed.scheme() {
        "s3" => {
            if parsed.host_str().is_none() {
                return Err(NO_BUCKET_NAME_SPECIFIED.to_string());
            }
            if !is_bucket_followed_by_prefix(path) {
                return Err(INVALID_PATH.to_string());
            }
            if parsed.host_str() != Some(raw_authority(path)) {
                return Err(INVALID_BUCKET_NAME.to_string());
            }
        }
        _ => {
            if !is_windows_absolute_path(path) {
                return Err(INVALID_SCHEME.to_string());
            }
        }
    }

    Ok(path.to_string())
}

/// Whether `path` is meant as a URL rather than a local path.
///
/// `Url::parse` accepts any `<letters>:<rest>` as a URL, so a local file such
/// as `report:2024.txt` would be read as scheme `report` and rejected. Only an
/// explicit `<scheme>://` at the start, or a prefix the user plausibly meant as a remote location
/// (`s3:`, `arn:`, `http:`, `https:`, any case), marks a URL; everything else
/// is a local path, like the AWS CLI. An ARN typed without `s3://` is thus
/// still rejected instead of being written to a local directory named `arn:...`.
fn looks_like_url(path: &str) -> bool {
    const URL_PREFIXES: [&str; 4] = ["s3:", "arn:", "http:", "https:"];
    URL_PREFIXES.iter().any(|prefix| {
        path.get(..prefix.len())
            .is_some_and(|head| head.eq_ignore_ascii_case(prefix))
    }) || has_scheme_separator(path)
}

/// Whether `path` starts with `<scheme>://` (RFC 3986 scheme characters), so
/// a `://` later in a local path such as `./dir/a://b` does not count.
fn has_scheme_separator(path: &str) -> bool {
    let Some((scheme, _)) = path.split_once("://") else {
        return false;
    };
    let mut chars = scheme.chars();
    chars.next().is_some_and(|c| c.is_ascii_alphabetic())
        && chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
}

fn is_multi_region_arn(path: &str) -> bool {
    Regex::new(MULTI_REGION_ARN_REGEX).unwrap().is_match(path)
}

/// The access point name and the key of an `s3express` access point ARN.
fn parse_express_onezone_access_point_arn(path: &str) -> Option<(String, String)> {
    Regex::new(EXPRESS_ONEZONE_ACCESS_POINT_ARN_REGEX)
        .unwrap()
        .captures(path)
        .map(|captures| {
            let name = captures[1].to_string();
            let key = captures.get(2).map_or("", |key| key.as_str()).to_string();
            (name, key)
        })
}

pub fn parse_storage_path(path: &str) -> StoragePath {
    check_storage_path(path).unwrap();

    if path == STDIO_PATH {
        return StoragePath::Stdio;
    }

    if is_multi_region_arn(path) {
        return StoragePath::S3 {
            bucket: extract_multi_region_arn(path),
            prefix: extract_prefix(path),
        };
    }

    if let Some((bucket, prefix)) = parse_express_onezone_access_point_arn(path) {
        return StoragePath::S3 { bucket, prefix };
    }

    if !looks_like_url(path) {
        return parse_local_path(path);
    }
    let result = Url::parse(path);
    if result == Err(ParseError::RelativeUrlWithoutBase) {
        return parse_local_path(path);
    }
    if is_windows_absolute_path(path) {
        return parse_local_path(path);
    }

    parse_s3_path(path)
}

fn extract_multi_region_arn(path: &str) -> String {
    match Regex::new(MULTI_REGION_ARN_REGEX).unwrap().captures(path) {
        Some(captures) => captures[1].to_string(),
        None => path.strip_prefix("s3://").unwrap_or(path).to_string(),
    }
}

fn extract_prefix(path: &str) -> String {
    Regex::new(MULTI_REGION_ARN_REGEX)
        .unwrap()
        .captures(path)
        .and_then(|captures| captures.get(2))
        .map_or("", |key| key.as_str())
        .to_string()
}

pub fn is_both_storage_local(source: &StoragePath, target: &StoragePath) -> bool {
    let source_local = matches!(source, StoragePath::Local(_));
    let target_local = matches!(target, StoragePath::Local(_));
    source_local && target_local
}

pub fn is_both_storage_s3(source: &StoragePath, target: &StoragePath) -> bool {
    let source_s3 = matches!(source, StoragePath::S3 { .. });
    let target_s3 = matches!(target, StoragePath::S3 { .. });
    source_s3 && target_s3
}

fn parse_local_path(path: &str) -> StoragePath {
    StoragePath::Local(path.into())
}

fn parse_s3_path(path: &str) -> StoragePath {
    let bucket = Url::parse(path).unwrap().host_str().unwrap().to_string();

    // Extract the prefix from the raw string rather than `Url::path()`. The url
    // crate follows the WHATWG URL standard and would (1) normalize "." and ".."
    // path segments (e.g. `s3://bucket/..` collapses to an empty prefix and
    // `s3://bucket/a/../b` collapses to `b`) and (2) percent-decode the path.
    // S3 is object storage, not a filesystem: "." and ".." are ordinary
    // characters in a key. Like the AWS CLI, the key is taken verbatim and is
    // NOT percent-decoded, so `s3://bucket/my%20key` stores the literal key
    // `my%20key`.
    //
    // The authority is located via `://` (the scheme is case-insensitive, so a
    // literal `s3://` strip would mishandle `S3://...`); the prefix is whatever
    // follows the first '/' after the authority.
    let after_authority = path.find("://").map(|i| &path[i + 3..]).unwrap_or(path);
    let prefix = match after_authority.find('/') {
        Some(i) => &after_authority[i + 1..],
        None => "",
    }
    .to_string();

    StoragePath::S3 { bucket, prefix }
}

/// Whether the bucket name of an `s3://` path ends at a `/` or at the end of the path.
///
/// `?` and `#` are ordinary characters in a key, so they are allowed after the
/// first `/`. Directly after the bucket name (e.g. `s3://bucket?x`) there is no
/// key to attach them to: the url crate would drop them as a query or fragment,
/// and `s3://bucket?a/b` would silently address the key `b`.
fn is_bucket_followed_by_prefix(path: &str) -> bool {
    let after_authority = path.find("://").map(|i| &path[i + 3..]).unwrap_or(path);
    match after_authority.find(['/', '?', '#']) {
        Some(i) => after_authority[i..].starts_with('/'),
        None => true,
    }
}

/// The text between `://` and the first `/`, `?` or `#`, exactly as typed.
///
/// The url crate builds the host from a normalized form of this text: it drops
/// user info (`user@`), a port (`:9000`) and any tab or newline. The bucket is
/// taken from that host, so `s3://staging@prod-bucket/key` would address
/// `prod-bucket`. Comparing the host with this raw text rejects such a path
/// instead of running the command on a bucket the user did not write.
fn raw_authority(path: &str) -> &str {
    let after_authority = path.find("://").map(|i| &path[i + 3..]).unwrap_or(path);
    match after_authority.find(['/', '?', '#']) {
        Some(i) => &after_authority[..i],
        None => after_authority,
    }
}

fn is_windows_absolute_path(path: &str) -> bool {
    if !cfg!(windows) {
        return false;
    }

    let re = Regex::new(r"^[a-zA-Z]:\\").unwrap();
    re.is_match(path)
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;

    #[test]
    fn check_valid_url() {
        check_storage_path("/etc/").unwrap();
        check_storage_path("etc/dir").unwrap();
        check_storage_path("s3://my-bucket").unwrap();
        check_storage_path("s3://my-bucket/").unwrap();
        check_storage_path("s3://my-bucket/xyz.dat").unwrap();
        check_storage_path("-").unwrap();
    }

    #[test]
    fn check_valid_url_error() {
        assert!(check_storage_path("s3://arn:aws").is_err());
    }

    #[test]
    fn s3_url_whose_bucket_differs_from_the_typed_text_is_rejected() {
        for url in [
            "s3://staging@prod-bucket/key",
            "s3://user:pass@prod-bucket/key",
            "s3://prod-bucket:9000",
            "s3://prod-bucket:9000/key",
            "s3://prod-\nbucket/key",
            "s3://prod-\tbucket/key",
            "s3://prod-\rbucket",
        ] {
            assert_eq!(
                check_storage_path(url),
                Err(INVALID_BUCKET_NAME.to_string()),
                "url: {url:?}"
            );
        }
    }

    #[test]
    fn s3_url_bucket_is_kept_as_typed() {
        for bucket in [
            "my-bucket",
            "my.bucket.name",
            "My_Legacy.Bucket",
            "base--usw2-az1--x-s3",
            "alias-0123456789abcdef-s3alias",
        ] {
            for suffix in ["", "/", "/key", "/dir/key?a#b"] {
                let url = format!("s3://{bucket}{suffix}");
                check_storage_path(&url).unwrap();
                match parse_storage_path(&url) {
                    StoragePath::S3 { bucket: parsed, .. } => assert_eq!(parsed, bucket),
                    _ => panic!("expected S3 path for {url}"),
                }
            }
        }
    }

    #[test]
    fn parse_stdio_path() {
        assert!(matches!(parse_storage_path("-"), StoragePath::Stdio));
    }

    #[test]
    fn parse_local() {
        let local_path = "dir1/";
        if let StoragePath::Local(path) = parse_storage_path(local_path) {
            assert_eq!(path, PathBuf::from("dir1/"));
        } else {
            panic!("local path not found");
        }
    }

    #[test]
    fn parse_s3_url_with_key() {
        let s3_url = "s3://test-bucket/my_key";
        if let StoragePath::S3 { bucket, prefix } = parse_storage_path(s3_url) {
            assert_eq!(bucket, "test-bucket");
            assert_eq!(prefix, "my_key");
        } else {
            panic!("s3 url not found");
        }
    }

    #[test]
    fn parse_s3_url_preserves_dot_segments() {
        // S3 keys treat "." and ".." as ordinary characters; they must NOT be
        // normalized away the way a filesystem (or the url crate) would.
        let cases = [
            ("s3://bucket/..", ".."),
            ("s3://bucket/../x", "../x"),
            ("s3://bucket/a/../b", "a/../b"),
            ("s3://bucket/./x", "./x"),
            ("s3://bucket/.", "."),
            ("s3://bucket/a/.", "a/."),
        ];
        for (url, expected_prefix) in cases {
            match parse_storage_path(url) {
                StoragePath::S3 { bucket, prefix } => {
                    assert_eq!(bucket, "bucket", "bucket mismatch for {url}");
                    assert_eq!(prefix, expected_prefix, "prefix mismatch for {url}");
                }
                _ => panic!("expected S3 path for {url}"),
            }
        }
    }

    #[test]
    fn parse_s3_url_empty_and_root_prefix() {
        for url in ["s3://bucket", "s3://bucket/"] {
            match parse_storage_path(url) {
                StoragePath::S3 { bucket, prefix } => {
                    assert_eq!(bucket, "bucket");
                    assert_eq!(prefix, "");
                }
                _ => panic!("expected S3 path for {url}"),
            }
        }
    }

    #[test]
    fn parse_s3_url_does_not_percent_decode_prefix() {
        // Like the AWS CLI, the key is stored verbatim and is NOT percent-decoded.
        match parse_storage_path("s3://bucket/my%20key") {
            StoragePath::S3 { prefix, .. } => assert_eq!(prefix, "my%20key"),
            _ => panic!("expected S3 path"),
        }
    }

    #[test]
    fn parse_s3_url_with_question_mark_and_hash() {
        // '?' and '#' are valid in S3 keys and must not be treated as URL query/fragment delimiters.
        let cases = [
            ("s3://test-bucket/data#old/", "data#old/"),
            ("s3://test-bucket/data?old/", "data?old/"),
            ("s3://test-bucket/data#", "data#"),
            ("s3://test-bucket/data?", "data?"),
            ("s3://test-bucket/a?b#c?d#e/", "a?b#c?d#e/"),
            ("s3://test-bucket/a#b?c/", "a#b?c/"),
            ("s3://test-bucket/#top", "#top"),
            ("s3://test-bucket/?top", "?top"),
            (
                "s3://test-bucket/dir/こんにちは#☃?x y/",
                "dir/こんにちは#☃?x y/",
            ),
            ("s3://test-bucket/a%23b%3Fc#d", "a%23b%3Fc#d"),
            ("s3://test-bucket/%FF", "%FF"),
            ("s3://test-bucket/100%", "100%"),
            ("s3://test-bucket/a?x/../y#%2e%2e/z", "a?x/../y#%2e%2e/z"),
            ("s3://test-bucket/dir\\file", "dir\\file"),
            ("s3://test-bucket/a%20b c", "a%20b c"),
            ("s3://test-bucket/a/../b", "a/../b"),
            ("s3://test-bucket/./a/./b/", "./a/./b/"),
            ("s3://test-bucket//", "/"),
            ("s3://test-bucket/", ""),
            ("s3://test-bucket", ""),
        ];

        for (s3_url, expected_prefix) in cases {
            check_storage_path(s3_url).unwrap();
            match parse_storage_path(s3_url) {
                StoragePath::S3 { bucket, prefix } => {
                    assert_eq!(bucket, "test-bucket", "url: {s3_url}");
                    assert_eq!(prefix, expected_prefix, "url: {s3_url}");
                }
                _ => panic!("expected S3 path for {s3_url}"),
            }
        }
    }

    #[test]
    fn check_s3_url_with_query_or_fragment_after_bucket_error() {
        // Without '/' after the bucket name, there is no key to attach '?' or '#' to.
        for s3_url in [
            "s3://my-bucket?old",
            "s3://my-bucket#old",
            "s3://my-bucket?a/b",
            "s3://my-bucket#a/b",
            "S3://my-bucket?old",
        ] {
            assert_eq!(
                check_storage_path(s3_url).unwrap_err(),
                INVALID_PATH,
                "url: {s3_url}"
            );
        }
    }

    #[test]
    fn bucket_followed_by_prefix() {
        for s3_url in [
            "s3://my-bucket",
            "s3://my-bucket/",
            "s3://my-bucket/key",
            "s3://my-bucket/?key",
            "s3://my-bucket/#key",
            "s3://my-bucket/a?b#c",
            "S3://my-bucket/a?b",
        ] {
            assert!(is_bucket_followed_by_prefix(s3_url), "url: {s3_url}");
        }

        for s3_url in [
            "s3://my-bucket?",
            "s3://my-bucket#",
            "s3://my-bucket?key",
            "s3://my-bucket#key",
            "s3://my-bucket?a/b",
            "s3://my-bucket#a/b",
            "s3://my-bucket?a#b/c",
        ] {
            assert!(!is_bucket_followed_by_prefix(s3_url), "url: {s3_url}");
        }
    }

    #[test]
    fn check_s3_url_with_empty_query_or_fragment_after_bucket_error() {
        // A bare trailing '?' or '#' is dropped by the url crate as well.
        for s3_url in ["s3://my-bucket?", "s3://my-bucket#"] {
            assert_eq!(
                check_storage_path(s3_url).unwrap_err(),
                INVALID_PATH,
                "url: {s3_url}"
            );
        }
    }

    #[test]
    fn parse_s3_url_scheme_is_case_insensitive() {
        // The URL scheme is case-insensitive; an uppercase/mixed-case scheme must
        // resolve the bucket and key the same as lowercase `s3://`.
        for url in ["S3://bucket/a/../b", "S3://bucket/key", "s3://bucket/key"] {
            match parse_storage_path(url) {
                StoragePath::S3 { bucket, .. } => assert_eq!(bucket, "bucket", "{url}"),
                _ => panic!("expected S3 path for {url}"),
            }
        }
        match parse_storage_path("S3://bucket/a/../b") {
            StoragePath::S3 { prefix, .. } => assert_eq!(prefix, "a/../b"),
            _ => panic!("expected S3 path"),
        }
    }

    #[test]
    fn empty_local_path() {
        let result = check_storage_path("");
        assert!(result.is_err());
    }

    #[test]
    fn invalid_scheme() {
        let result = check_storage_path("https://my-bucket");
        assert!(result.is_err());
    }

    #[test]
    fn local_path_with_colon_is_accepted() {
        for path in [
            "report:2024.txt",
            "dir/a:b",
            "./c:d",
            "/tmp/x:y",
            "foo:/bar",
            "C:file",
        ] {
            assert_eq!(check_storage_path(path).unwrap(), path, "{path}");
            match parse_storage_path(path) {
                StoragePath::Local(p) => assert_eq!(p, PathBuf::from(path)),
                _ => panic!("expected local path for {path}"),
            }
        }
    }

    #[test]
    fn double_slash_colon_inside_a_local_path_is_local() {
        for path in ["./dir/x://y", "dir/a://b", "/tmp/a://b"] {
            assert_eq!(check_storage_path(path).unwrap(), path, "{path}");
            assert!(
                matches!(parse_storage_path(path), StoragePath::Local(_)),
                "{path}"
            );
        }
    }

    #[test]
    fn arn_or_web_scheme_without_s3_prefix_is_rejected() {
        for path in [
            "arn:aws:s3:us-east-1:123456789012:accesspoint/ap/key",
            "ARN:aws:s3:::bucket/key",
            "http:example.com/key",
            "https:example.com/key",
        ] {
            assert!(check_storage_path(path).is_err(), "{path}");
        }
    }

    #[test]
    fn s3_scheme_without_slashes_is_still_validated_as_url() {
        // `s3:bucket` is a mistyped S3 URL, not a local file.
        assert!(check_storage_path("s3:bucket").is_err());
        assert!(check_storage_path("S3:bucket").is_err());
    }

    #[test]
    fn non_s3_url_with_double_slash_is_rejected() {
        assert!(check_storage_path("gs://bucket/key").is_err());
    }

    #[test]
    fn no_bucket_name() {
        let result = check_storage_path("s3://");
        assert!(result.is_err());
    }

    #[test]
    fn both_storage_local() {
        assert!(is_both_storage_local(
            &StoragePath::Local("/source".into()),
            &StoragePath::Local("/target".into()),
        ));
    }

    #[test]
    fn both_storage_s3() {
        assert!(is_both_storage_s3(
            &StoragePath::S3 {
                bucket: "source-bucket".to_string(),
                prefix: "source-prefix".to_string(),
            },
            &StoragePath::S3 {
                bucket: "target-bucket".to_string(),
                prefix: "target-prefix".to_string(),
            },
        ));
    }

    #[test]
    fn is_both_storage_s3_false_for_mixed() {
        let s3 = StoragePath::S3 {
            bucket: "b".to_string(),
            prefix: String::new(),
        };
        let local = StoragePath::Local("/x".into());
        assert!(!is_both_storage_s3(&s3, &local));
        assert!(!is_both_storage_s3(&local, &s3));
        assert!(!is_both_storage_s3(&local, &local));
    }

    #[test]
    fn is_both_storage_local_false_for_mixed() {
        let s3 = StoragePath::S3 {
            bucket: "b".to_string(),
            prefix: String::new(),
        };
        let local = StoragePath::Local("/x".into());
        assert!(!is_both_storage_local(&s3, &local));
        assert!(!is_both_storage_local(&local, &s3));
        assert!(!is_both_storage_local(&s3, &s3));
    }

    #[test]
    fn extract_prefix_returns_key_after_access_point_name() {
        // extract_prefix is only called from the access-point-ARN branch of
        // parse_storage_path. For ARN-style input
        // `s3://arn:.../accesspoint/<ap-name>/<key>` it returns the key.
        let path = "s3://arn:aws:s3::123456789012:accesspoint/my-ap/some/key";
        assert_eq!(extract_prefix(path), "some/key");
    }

    #[test]
    fn extract_prefix_returns_empty_without_a_key() {
        // Not an access point ARN, or an ARN with no key → empty prefix.
        assert_eq!(extract_prefix("s3://bucket"), "");
        assert_eq!(extract_prefix("s3://bucket/"), "");
        assert_eq!(extract_prefix("s3://arn:aws:s3::123:accesspoint/ap"), "");
    }

    #[test]
    fn extract_multi_region_arn_strips_path_after_arn() {
        // Returns the ARN portion only, without trailing key/path.
        let path = "s3://arn:aws:s3::123456789012:accesspoint/my-ap/some/key";
        let arn = extract_multi_region_arn(path);
        // Trailing key is dropped; the ARN itself is preserved minus the s3:// scheme.
        assert!(!arn.contains("/some"));
        assert!(!arn.contains("/key"));
        assert!(arn.starts_with("arn:aws:s3"));
    }

    #[test]
    fn extract_multi_region_arn_no_path_returns_full_minus_scheme() {
        // No slash after s3://… → returns input minus s3:// prefix.
        let path = "s3://bucket-only";
        assert_eq!(extract_multi_region_arn(path), "bucket-only");
    }

    #[test]
    fn check_storage_path_accepts_multi_region_arn() {
        // Multi-region ARN is recognized by the dedicated regex branch and
        // returned verbatim; it must not fall into the Url::parse path where
        // "arn:aws" would look like a scheme and fail validation.
        let path = "s3://arn:aws:s3::123456789012:accesspoint/my-ap/some/key";
        assert_eq!(check_storage_path(path).unwrap(), path);
    }

    #[test]
    fn parse_storage_path_returns_s3_for_multi_region_arn() {
        let path = "s3://arn:aws:s3::123456789012:accesspoint/my-ap/some/key";
        match parse_storage_path(path) {
            StoragePath::S3 { bucket, prefix } => {
                assert!(bucket.starts_with("arn:aws:s3"));
                assert!(bucket.contains("accesspoint/my-ap"));
                assert_eq!(prefix, "some/key");
            }
            _ => panic!("expected multi-region ARN to parse as S3"),
        }
    }

    #[test]
    fn parse_storage_path_accepts_access_point_arn_in_other_partitions() {
        // Table of (path, bucket, prefix): the bucket is the ARN the SDK needs,
        // the prefix is the key. A hard-coded `arn:aws:` rejected every
        // partition but the commercial one.
        let cases = [
            (
                "s3://arn:aws-us-gov:s3:us-gov-west-1:123456789012:accesspoint/my-ap/dir/key",
                "arn:aws-us-gov:s3:us-gov-west-1:123456789012:accesspoint/my-ap",
                "dir/key",
            ),
            (
                "s3://arn:aws-cn:s3:cn-north-1:123456789012:accesspoint/my-ap/key",
                "arn:aws-cn:s3:cn-north-1:123456789012:accesspoint/my-ap",
                "key",
            ),
            (
                "s3://arn:aws-iso-b:s3:us-isob-east-1:123456789012:accesspoint/my-ap",
                "arn:aws-iso-b:s3:us-isob-east-1:123456789012:accesspoint/my-ap",
                "",
            ),
        ];

        for (path, expected_bucket, expected_prefix) in cases {
            assert_eq!(check_storage_path(path).unwrap(), path);
            match parse_storage_path(path) {
                StoragePath::S3 { bucket, prefix } => {
                    assert_eq!(bucket, expected_bucket, "{path}");
                    assert_eq!(prefix, expected_prefix, "{path}");
                }
                _ => panic!("expected {path} to parse as S3"),
            }
        }
    }

    #[test]
    fn parse_storage_path_accepts_outposts_access_point_arn() {
        // An Outposts access point ARN has two more path segments
        // (`outpost/<id>/`) before `accesspoint/<name>`.
        let cases = [
            (
                "s3://arn:aws:s3-outposts:us-west-2:123456789012:outpost/op-01ac5d28a6a232904/accesspoint/my-ap/dir/key",
                "arn:aws:s3-outposts:us-west-2:123456789012:outpost/op-01ac5d28a6a232904/accesspoint/my-ap",
                "dir/key",
            ),
            (
                "s3://arn:aws-us-gov:s3-outposts:us-gov-west-1:123456789012:outpost/op-01ac5d28a6a232904/accesspoint/my-ap",
                "arn:aws-us-gov:s3-outposts:us-gov-west-1:123456789012:outpost/op-01ac5d28a6a232904/accesspoint/my-ap",
                "",
            ),
        ];

        for (path, expected_bucket, expected_prefix) in cases {
            assert_eq!(check_storage_path(path).unwrap(), path);
            match parse_storage_path(path) {
                StoragePath::S3 { bucket, prefix } => {
                    assert_eq!(bucket, expected_bucket, "{path}");
                    assert_eq!(prefix, expected_prefix, "{path}");
                }
                _ => panic!("expected {path} to parse as S3"),
            }
        }
    }

    #[test]
    fn parse_storage_path_uses_the_name_of_an_express_onezone_access_point_arn() {
        // The SDK rejects an `s3express` ARN as a bucket name, so the bucket is
        // the access point name and the rest is the key, taken verbatim.
        const ARN: &str =
            "s3://arn:aws:s3express:us-east-1:111111111111:accesspoint/name--use1-az4--xa-s3";

        for (suffix, expected_prefix) in [
            ("", ""),
            ("/", ""),
            ("//", "/"),
            ("/my_key", "my_key"),
            ("/dir1/dir2/", "dir1/dir2/"),
            (
                "/dir1/../--xa-s3/my%20key?x#y",
                "dir1/../--xa-s3/my%20key?x#y",
            ),
            // Any UTF-8 string is a valid S3 key, including a line feed.
            ("/dir1\nfile", "dir1\nfile"),
            ("/\n", "\n"),
        ] {
            let path = format!("{ARN}{suffix}");
            assert_eq!(check_storage_path(&path).unwrap(), path);
            match parse_storage_path(&path) {
                StoragePath::S3 { bucket, prefix } => {
                    assert_eq!(bucket, "name--use1-az4--xa-s3", "{path:?}");
                    assert_eq!(prefix, expected_prefix, "{path:?}");
                }
                _ => panic!("expected {path:?} to parse as S3"),
            }
        }

        match parse_storage_path(
            "s3://arn:aws-cn:s3express:cn-north-1:111111111111:accesspoint/name--cnn1-az1--xa-s3/key",
        ) {
            StoragePath::S3 { bucket, prefix } => {
                assert_eq!(bucket, "name--cnn1-az1--xa-s3");
                assert_eq!(prefix, "key");
            }
            _ => panic!("expected an ARN of another partition to parse as S3"),
        }
    }

    #[test]
    fn check_storage_path_rejects_other_express_onezone_arns() {
        for path in [
            // Not an access point for directory buckets (no `--xa-s3` suffix).
            "s3://arn:aws:s3express:us-east-1:111111111111:accesspoint/name",
            "s3://arn:aws:s3express:us-east-1:111111111111:accesspoint/name--use1-az4--x-s3",
            "s3://arn:aws:s3express:us-east-1:111111111111:accesspoint/name--use1-az4--xa-s3s/key",
            // A directory bucket ARN.
            "s3://arn:aws:s3express:us-east-1:111111111111:bucket/name--use1-az4--xa-s3",
            // Region or account ID missing.
            "s3://arn:aws:s3express::111111111111:accesspoint/name--use1-az4--xa-s3",
            "s3://arn:aws:s3express:us-east-1::accesspoint/name--use1-az4--xa-s3",
            // Without `s3://`.
            "arn:aws:s3express:us-east-1:111111111111:accesspoint/name--use1-az4--xa-s3/key",
        ] {
            assert!(check_storage_path(path).is_err(), "{path}");
        }
    }

    #[test]
    fn check_storage_path_rejects_arn_of_another_service() {
        assert!(
            check_storage_path("s3://arn:aws:ec2:us-east-1:123456789012:accesspoint/ap/key")
                .is_err()
        );
    }
}
