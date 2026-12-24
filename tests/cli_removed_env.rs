//! Process-level tests for the environment variables that are no longer read
//! into options: s3util must exit with an error instead of ignoring them.
//!
//! Every command runs with `--dry-run`, or against a closed local port, so no
//! AWS credentials or network access are required.

use std::process::{Command, Output, Stdio};

const BUCKET: &str = "s3://nonexistent-bucket-for-s3util-removed-env-tests";

fn s3util(args: &[&str], envs: &[(&str, &str)]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_s3util"))
        .args(args)
        .envs(envs.iter().copied())
        .stdin(Stdio::null())
        .output()
        .expect("failed to spawn s3util binary")
}

fn cp_dry_run(envs: &[(&str, &str)]) -> Output {
    let source = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(source.path(), b"hello world").unwrap();
    s3util(
        &[
            "cp",
            "--dry-run",
            source.path().to_str().unwrap(),
            &format!("{BUCKET}/key"),
        ],
        envs,
    )
}

fn assert_rejected(output: &Output, expected: &[&str]) {
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(2), "{stderr}");
    assert!(output.stdout.is_empty());
    assert!(!stderr.contains("[dry-run]"), "{stderr}");
    for line in expected {
        assert!(
            stderr.contains(&format!("  {line}\n")),
            "{line} not found in: {stderr}"
        );
    }
}

#[test]
fn removed_env_vars_exit_with_error() {
    let output = cp_dry_run(&[
        ("DISABLE_ETAG_VERIFY", "true"),
        ("WEBSITE_REDIRECT", "secret-value"),
    ]);

    assert_rejected(
        &output,
        &[
            "DISABLE_ETAG_VERIFY (--disable-etag-verify)",
            "WEBSITE_REDIRECT (--website-redirect)",
        ],
    );
    assert!(!String::from_utf8_lossy(&output.stderr).contains("secret-value"));
}

#[test]
fn removed_env_vars_with_generic_names_exit_with_error() {
    for (name, option) in [
        ("DRY_RUN", "--dry-run"),
        ("IF_NONE_MATCH", "--if-none-match"),
        ("CONTENT_TYPE", "--content-type"),
        ("CONTENT_ENCODING", "--content-encoding"),
        ("CONTENT_LANGUAGE", "--content-language"),
        ("CONTENT_DISPOSITION", "--content-disposition"),
        ("CACHE_CONTROL", "--cache-control"),
        ("EXPIRES", "--expires"),
        ("METADATA", "--metadata"),
        ("TAGGING", "--tagging"),
        ("ACL", "--acl"),
        ("SSE", "--sse"),
    ] {
        assert_rejected(
            &cp_dry_run(&[(name, "true")]),
            &[&format!("{name} ({option})")],
        );
    }
}

#[test]
fn removed_env_var_with_empty_value_exits_with_error() {
    assert_rejected(
        &cp_dry_run(&[("SKIP_EXISTING", "")]),
        &["SKIP_EXISTING (--skip-existing)"],
    );
}

#[test]
fn removed_env_var_is_rejected_even_with_the_option() {
    let output = s3util(
        &[
            "rm",
            "--dry-run",
            "--source-version-id",
            "v1",
            &format!("{BUCKET}/key"),
        ],
        &[("SOURCE_VERSION_ID", "v2")],
    );
    assert_rejected(&output, &["SOURCE_VERSION_ID (--source-version-id)"]);
}

#[test]
fn removed_env_vars_are_rejected_by_other_subcommands() {
    let key = format!("{BUCKET}/key");
    let express_source = "s3://bucket--usw2-az1--x-s3/a";
    let express_target = "s3://bucket--usw2-az1--x-s3/b";

    for (args, name, expected) in [
        (
            vec!["mv", "--dry-run", express_source, &key],
            "NO_FAIL_ON_VERIFY_ERROR",
            "NO_FAIL_ON_VERIFY_ERROR (--no-fail-on-verify-error)",
        ),
        (
            vec!["rename", "--dry-run", express_source, express_target],
            "TARGET_IF_NONE_MATCH",
            "TARGET_IF_NONE_MATCH (--target-if-none-match)",
        ),
        (
            vec!["rm", "--dry-run", &key],
            "AUTO_COMPLETE_SHELL",
            "AUTO_COMPLETE_SHELL (--auto-complete-shell)",
        ),
        (
            vec!["presign", &key],
            "EXPIRES_IN",
            "EXPIRES_IN (--expires-in)",
        ),
        // The JSON file is a positional argument.
        (
            vec!["put-bucket-policy", "--dry-run", BUCKET, "policy.json"],
            "POLICY",
            "POLICY (<POLICY>)",
        ),
        (
            vec!["put-bucket-cors", "--dry-run", BUCKET, "cors.json"],
            "CORS_CONFIGURATION",
            "CORS_CONFIGURATION (<CORS_CONFIGURATION>)",
        ),
    ] {
        assert_rejected(&s3util(&args, &[(name, "bash")]), &[expected]);
    }
}

// A subcommand never read the variables of options it does not have.
#[test]
fn removed_env_var_of_another_subcommand_is_accepted() {
    let output = cp_dry_run(&[("POLICY", "policy.json"), ("DAYS", "1")]);
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn auto_complete_shell_ignores_removed_env_vars() {
    for subcommand in ["cp", "rm"] {
        let output = s3util(
            &[subcommand, "--auto-complete-shell", "bash"],
            &[("DRY_RUN", "true")],
        );
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(!output.stdout.is_empty());
    }
}

#[test]
fn supported_and_aws_sdk_env_vars_are_accepted() {
    let output = cp_dry_run(&[
        ("MAX_PARALLEL_UPLOADS", "4"),
        ("TARGET_REGION", "us-east-1"),
        // Read by the AWS SDK.
        ("AWS_CONFIG_FILE", "/nonexistent/config"),
        ("AWS_SHARED_CREDENTIALS_FILE", "/nonexistent/credentials"),
        ("JSON_TRACING", "true"),
        ("AWS_MAX_ATTEMPTS", "5"),
        ("READ_TIMEOUT_MILLISECONDS", "1000"),
    ]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(0), "{stderr}");
    // JSON_TRACING is applied, not only tolerated.
    assert!(stderr.contains(r#""level":"INFO""#), "{stderr}");
}

// The names are listed here again on purpose, so that deleting one from the library is noticed.
#[test]
fn every_removed_env_var_exits_with_error() {
    // Nothing listens there, in case a command is not rejected.
    const CLOSED: &str = "http://127.0.0.1:1";
    let key = format!("{BUCKET}/key");

    let options: &[(&[&str], &[&str])] = &[
        (
            &["cp", "--dry-run", "s3://src/k", &key],
            &[
                "DRY_RUN",
                "IF_NONE_MATCH",
                "CONTENT_TYPE",
                "CONTENT_ENCODING",
                "CONTENT_LANGUAGE",
                "CONTENT_DISPOSITION",
                "CACHE_CONTROL",
                "EXPIRES",
                "METADATA",
                "TAGGING",
                "ACL",
                "SSE",
                "SHOW_PROGRESS",
                "SERVER_SIDE_COPY",
                "ADDITIONAL_CHECKSUM_ALGORITHM",
                "FULL_OBJECT_CHECKSUM",
                "ENABLE_ADDITIONAL_CHECKSUM",
                "DISABLE_DEFAULT_CHECKSUM",
                "DISABLE_MULTIPART_VERIFY",
                "DISABLE_ETAG_VERIFY",
                "DISABLE_ADDITIONAL_CHECKSUM_VERIFY",
                "MULTIPART_THRESHOLD",
                "MULTIPART_CHUNKSIZE",
                "AUTO_CHUNKSIZE",
                "WEBSITE_REDIRECT",
                "NO_SYNC_SYSTEM_METADATA",
                "NO_SYNC_USER_DEFINED_METADATA",
                "DISABLE_TAGGING",
                "SOURCE_VERSION_ID",
                "ENABLE_SYNC_OBJECT_ANNOTATIONS",
                "DISABLE_CHECK_ANNOTATION_ETAG",
                "NO_GUESS_MIME_TYPE",
                "PUT_LAST_MODIFIED_METADATA",
                "AUTO_COMPLETE_SHELL",
                "DISABLE_STALLED_STREAM_PROTECTION",
                "DISABLE_PAYLOAD_SIGNING",
                "DISABLE_CONTENT_MD5_HEADER",
                "DISABLE_EXPRESS_ONE_ZONE_ADDITIONAL_CHECKSUM",
                "SKIP_EXISTING",
            ],
        ),
        (&["presign", &key], &["EXPIRES_IN"]),
        (&["restore-object", "--dry-run", &key], &["DAYS", "TIER"]),
        (
            &["create-bucket", "--dry-run", BUCKET],
            &[
                "BUCKET_NAMESPACE",
                "CREATE_BUCKET_CONFIGURATION",
                "IF_NOT_EXISTS",
            ],
        ),
        (
            &[
                "put-object-annotation",
                "--dry-run",
                "--annotation-name",
                "a",
                "--annotation-payload",
                "p",
                &key,
            ],
            &["ANNOTATION_NAME", "TARGET_VERSION_ID", "ANNOTATION_PAYLOAD"],
        ),
        (
            &["get-bucket-policy", "--target-endpoint-url", CLOSED, BUCKET],
            &["POLICY_ONLY"],
        ),
        (
            &[
                "list-object-annotations",
                "--target-endpoint-url",
                CLOSED,
                &key,
            ],
            &["ANNOTATION_PREFIX"],
        ),
        (
            &["mv", "--dry-run", "s3://src/k", &key],
            &["NO_FAIL_ON_VERIFY_ERROR"],
        ),
        (
            &[
                "put-bucket-lifecycle-configuration",
                "--dry-run",
                BUCKET,
                "c.json",
            ],
            &["TRANSITION_DEFAULT_MINIMUM_OBJECT_SIZE"],
        ),
        (
            &[
                "rename",
                "--dry-run",
                "s3://b--usw2-az1--x-s3/a",
                "s3://b--usw2-az1--x-s3/b",
            ],
            &[
                "SOURCE_IF_MATCH",
                "SOURCE_IF_NONE_MATCH",
                "TARGET_IF_MATCH",
                "TARGET_IF_NONE_MATCH",
            ],
        ),
    ];
    let files = [
        ("put-bucket-policy", "POLICY"),
        ("put-bucket-cors", "CORS_CONFIGURATION"),
        (
            "put-bucket-encryption",
            "SERVER_SIDE_ENCRYPTION_CONFIGURATION",
        ),
        (
            "put-bucket-lifecycle-configuration",
            "LIFECYCLE_CONFIGURATION",
        ),
        ("put-bucket-logging", "BUCKET_LOGGING_STATUS"),
        (
            "put-bucket-notification-configuration",
            "NOTIFICATION_CONFIGURATION",
        ),
        ("put-bucket-replication", "REPLICATION_CONFIGURATION"),
        ("put-bucket-website", "WEBSITE_CONFIGURATION"),
        (
            "put-public-access-block",
            "PUBLIC_ACCESS_BLOCK_CONFIGURATION",
        ),
    ];

    let mut checked = 0;
    for (args, names) in options {
        for name in *names {
            let option = name.to_lowercase().replace('_', "-");
            assert_rejected(
                &s3util(args, &[(name, "true")]),
                &[&format!("{name} (--{option})")],
            );
            checked += 1;
        }
    }
    // The JSON file is a positional argument.
    for (subcommand, name) in files {
        assert_rejected(
            &s3util(
                &[subcommand, "--dry-run", BUCKET, "c.json"],
                &[(name, "true")],
            ),
            &[&format!("{name} (<{name}>)")],
        );
        checked += 1;
    }
    assert_eq!(checked, 65);
}
