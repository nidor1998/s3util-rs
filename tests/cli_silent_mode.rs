//! Process-level tests for `-qqq` (tracing fully silenced) on every
//! thin-wrapper subcommand.
//!
//! `-qqq` lowers the verbosity below `Error`, so `build_tracing_config`
//! returns `None` and `main.rs` must skip `init_tracing` for that subcommand.
//! Each subcommand has its own copy of that branch, so each one is driven
//! here: the command still has to run to its normal outcome (exit 1 against
//! an unreachable endpoint, exit 0 for the offline `presign`) while writing
//! nothing at all to stderr.
//!
//! Like `cli_unreachable_endpoint.rs`, the SDK is pointed at
//! `http://127.0.0.1:1` (connect refused immediately) with static dummy
//! credentials and `--aws-max-attempts 1`, so no AWS access is needed.

use std::collections::BTreeSet;
use std::process::{Command, Stdio};

use clap::CommandFactory;
use s3util_rs::config::args::Cli;

const BUCKET: &str = "s3://cov-bucket";
const OBJECT: &str = "s3://cov-bucket/key";

/// Placeholder replaced by the path of a per-case temporary file holding
/// the case's `file_content`.
const FILE: &str = "{file}";

struct SilentCase {
    /// Arguments after the binary name, subcommand first.
    args: &'static [&'static str],
    /// Content of the file substituted for [`FILE`], when the command reads one.
    file_content: Option<&'static str>,
    /// `rename` takes its client options with the `--source-` prefix.
    client_prefix: &'static str,
    expected_exit: i32,
}

const fn target_case(args: &'static [&'static str]) -> SilentCase {
    SilentCase {
        args,
        file_content: None,
        client_prefix: "target",
        expected_exit: 1,
    }
}

const fn target_case_with_file(
    args: &'static [&'static str],
    file_content: &'static str,
) -> SilentCase {
    SilentCase {
        args,
        file_content: Some(file_content),
        client_prefix: "target",
        expected_exit: 1,
    }
}

const POLICY: &str = r#"{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Principal": "*",
            "Action": "s3:GetObject",
            "Resource": "arn:aws:s3:::cov-bucket/*"
        }
    ]
}"#;

const LIFECYCLE: &str = r#"{
    "Rules": [
        {
            "ID": "rule-1",
            "Status": "Enabled",
            "Filter": { "Prefix": "logs/" },
            "Expiration": { "Days": 30 }
        }
    ]
}"#;

const ENCRYPTION: &str = r#"{
    "Rules": [
        { "ApplyServerSideEncryptionByDefault": { "SSEAlgorithm": "AES256" } }
    ]
}"#;

const CORS: &str = r#"{
    "CORSRules": [
        { "AllowedMethods": ["GET"], "AllowedOrigins": ["*"] }
    ]
}"#;

const PUBLIC_ACCESS_BLOCK: &str = r#"{
    "BlockPublicAcls": true,
    "IgnorePublicAcls": true,
    "BlockPublicPolicy": true,
    "RestrictPublicBuckets": true
}"#;

const WEBSITE: &str = r#"{ "IndexDocument": { "Suffix": "index.html" } }"#;

const LOGGING: &str = r#"{
    "LoggingEnabled": { "TargetBucket": "cov-log-bucket", "TargetPrefix": "logs/" }
}"#;

const NOTIFICATION: &str = r#"{ "EventBridgeConfiguration": {} }"#;

const REPLICATION: &str = r#"{
    "Role": "arn:aws:iam::000000000000:role/s3-replication-test",
    "Rules": [
        {
            "ID": "rule-1",
            "Priority": 1,
            "Filter": {},
            "Status": "Enabled",
            "DeleteMarkerReplication": { "Status": "Disabled" },
            "Destination": { "Bucket": "arn:aws:s3:::cov-dest-bucket" }
        }
    ]
}"#;

/// One entry per subcommand that initializes tracing from
/// `build_tracing_config` in `main.rs`. `cp` and `mv` are not listed: they
/// build their tracing config from the full transfer `Config` instead.
const CASES: &[SilentCase] = &[
    // rename only accepts an S3 Express One Zone bucket name (…--x-s3).
    SilentCase {
        args: &[
            "rename",
            "s3://cov-bucket--apne1-az4--x-s3/src-key",
            "s3://cov-bucket--apne1-az4--x-s3/dst-key",
        ],
        file_content: None,
        client_prefix: "source",
        expected_exit: 1,
    },
    // presign signs locally and never contacts the endpoint.
    SilentCase {
        args: &["presign", OBJECT],
        file_content: None,
        client_prefix: "target",
        expected_exit: 0,
    },
    target_case(&["create-bucket", BUCKET]),
    target_case(&["delete-bucket", BUCKET]),
    target_case(&["rm", OBJECT]),
    target_case(&["head-object", OBJECT]),
    target_case(&["head-bucket", BUCKET]),
    target_case(&["list-object-annotations", OBJECT]),
    target_case(&[
        "get-object-annotation",
        OBJECT,
        "-",
        "--annotation-name",
        "cov_annotation",
    ]),
    target_case(&["get-object-tagging", OBJECT]),
    target_case(&["put-object-tagging", OBJECT, "--tagging", "k=v"]),
    target_case(&["delete-bucket-tagging", BUCKET]),
    target_case(&["delete-object-tagging", OBJECT]),
    target_case(&["get-bucket-tagging", BUCKET]),
    target_case(&["put-bucket-versioning", BUCKET, "--enabled"]),
    target_case_with_file(&["put-bucket-policy", BUCKET, FILE], POLICY),
    target_case(&["get-bucket-policy", BUCKET]),
    target_case(&["delete-bucket-policy", BUCKET]),
    target_case_with_file(
        &["put-bucket-lifecycle-configuration", BUCKET, FILE],
        LIFECYCLE,
    ),
    target_case(&["get-bucket-lifecycle-configuration", BUCKET]),
    target_case(&["delete-bucket-lifecycle-configuration", BUCKET]),
    target_case_with_file(&["put-bucket-encryption", BUCKET, FILE], ENCRYPTION),
    target_case(&["get-bucket-encryption", BUCKET]),
    target_case(&["delete-bucket-encryption", BUCKET]),
    target_case_with_file(&["put-bucket-cors", BUCKET, FILE], CORS),
    target_case(&["get-bucket-cors", BUCKET]),
    target_case(&["delete-bucket-cors", BUCKET]),
    target_case_with_file(
        &["put-public-access-block", BUCKET, FILE],
        PUBLIC_ACCESS_BLOCK,
    ),
    target_case(&["get-public-access-block", BUCKET]),
    target_case(&["delete-public-access-block", BUCKET]),
    target_case(&["get-bucket-versioning", BUCKET]),
    target_case(&["put-bucket-tagging", BUCKET, "--tagging", "k=v"]),
    target_case_with_file(&["put-bucket-website", BUCKET, FILE], WEBSITE),
    target_case(&["get-bucket-website", BUCKET]),
    target_case(&["delete-bucket-website", BUCKET]),
    target_case_with_file(&["put-bucket-logging", BUCKET, FILE], LOGGING),
    target_case(&["get-bucket-logging", BUCKET]),
    target_case_with_file(
        &["put-bucket-notification-configuration", BUCKET, FILE],
        NOTIFICATION,
    ),
    target_case(&["get-bucket-notification-configuration", BUCKET]),
    target_case_with_file(&["put-bucket-replication", BUCKET, FILE], REPLICATION),
    target_case(&["get-bucket-replication", BUCKET]),
    target_case(&["delete-bucket-replication", BUCKET]),
    target_case(&["put-bucket-accelerate-configuration", BUCKET, "--enabled"]),
    target_case(&["get-bucket-accelerate-configuration", BUCKET]),
    target_case(&["put-bucket-request-payment", BUCKET, "--requester"]),
    target_case(&["get-bucket-request-payment", BUCKET]),
    target_case(&["get-bucket-policy-status", BUCKET]),
    target_case(&[
        "delete-object-annotation",
        OBJECT,
        "--annotation-name",
        "cov_annotation",
    ]),
    target_case_with_file(
        &[
            "put-object-annotation",
            OBJECT,
            "--annotation-name",
            "cov_annotation",
            "--annotation-payload",
            FILE,
        ],
        "payload",
    ),
    target_case(&["restore-object", OBJECT, "--days", "1"]),
];

/// Run one case against the unreachable endpoint with `extra` appended.
fn run_case(case: &SilentCase, extra: &[&str]) -> std::process::Output {
    let file = case.file_content.map(|content| {
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), content).unwrap();
        file
    });
    let file_path = file
        .as_ref()
        .map(|f| f.path().to_string_lossy().to_string());

    let args: Vec<&str> = case
        .args
        .iter()
        .map(|arg| match (*arg, &file_path) {
            (FILE, Some(path)) => path.as_str(),
            (other, _) => other,
        })
        .collect();

    let prefix = case.client_prefix;
    Command::new(env!("CARGO_BIN_EXE_s3util"))
        .args(&args)
        .args([
            format!("--{prefix}-endpoint-url"),
            "http://127.0.0.1:1".to_string(),
            format!("--{prefix}-access-key"),
            "AKIAIOSFODNN7EXAMPLE".to_string(),
            format!("--{prefix}-secret-access-key"),
            "wJalrXUtnFEMIK7MDENGbPxRfiCYEXAMPLEKEY".to_string(),
            format!("--{prefix}-region"),
            "us-east-1".to_string(),
            "--aws-max-attempts".to_string(),
            "1".to_string(),
        ])
        .args(extra)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .expect("failed to spawn s3util binary")
}

#[test]
fn qqq_silences_stderr_and_keeps_the_exit_code_for_every_subcommand() {
    for case in CASES {
        let output = run_case(case, &["-qqq"]);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(
            output.status.code(),
            Some(case.expected_exit),
            "unexpected exit code for {:?} with -qqq; stderr: {stderr}",
            case.args
        );
        assert!(
            stderr.is_empty(),
            "-qqq must leave stderr empty for {:?}; got: {stderr}",
            case.args
        );
    }
}

/// Without `-qqq` every failing case must report the connection failure
/// itself. This proves the cases above get past argument and input-file
/// validation, so the silent run fails for the same reason rather than on a
/// rejected argument.
#[test]
fn the_same_invocations_report_a_dispatch_failure_without_qqq() {
    for case in CASES.iter().filter(|case| case.expected_exit != 0) {
        let output = run_case(case, &[]);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(
            output.status.code(),
            Some(1),
            "unexpected exit code for {:?}; stderr: {stderr}",
            case.args
        );
        assert!(
            stderr.contains("dispatch failure") || stderr.contains("Connection refused"),
            "expected a dispatch failure on stderr for {:?}; got: {stderr}",
            case.args
        );
    }
}

#[test]
fn every_thin_wrapper_subcommand_has_a_silent_case() {
    let covered: BTreeSet<&str> = CASES.iter().map(|case| case.args[0]).collect();
    let expected: BTreeSet<String> = Cli::command()
        .get_subcommands()
        .map(|sub| sub.get_name().to_string())
        .filter(|name| name != "cp" && name != "mv")
        .collect();
    let covered: BTreeSet<String> = covered.into_iter().map(str::to_string).collect();
    assert_eq!(
        covered, expected,
        "CASES must list every subcommand except cp and mv"
    );
}
