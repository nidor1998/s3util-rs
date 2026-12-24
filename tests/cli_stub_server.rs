//! Process-level CLI tests backed by a minimal local stub S3 endpoint.
//!
//! `cli_unreachable_endpoint.rs` drives every wrapper's `Other` arm with a
//! dead endpoint (connect refused — no S3 error code at all). These tests
//! complete the matrix with arms that need a *live* answer carrying a
//! specific S3 error code or success body that real AWS cannot be made to
//! produce on demand:
//!
//! - `NoSuchAnnotation` from delete-object-annotation: real S3 answers
//!   success (idempotent delete), so the CLI's AnnotationNotFound arms are
//!   unreachable in e2e (see `e2e_delete_object_annotation.rs`).
//! - `ServerSideEncryptionConfigurationNotFoundError`: since 2023 every real
//!   bucket has default encryption, so GetBucketEncryption never 404s.
//! - `NoSuchBucket` from rename: needs an S3 Express directory-bucket
//!   endpoint to answer with that code.
//! - put-bucket-replication success: real success requires fully provisioned
//!   IAM + versioned buckets (out of scope for e2e, which asserts failure).
//! - Crafted get-object-annotation responses (SSE, ETag, checksum-type and
//!   oversized payloads) that drive the integrity-verification branches.
//!
//! The stub answers **every** request on its listener with one canned
//! response; most commands under test issue exactly one S3 API call.
//! `spawn_stub_by_method` answers HEAD requests differently from the rest,
//! for commands that probe with HeadBucket before acting.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;

/// Canned HTTP response served for every request the stub receives.
#[derive(Clone)]
struct StubResponse {
    status: u16,
    /// Extra headers beyond content-length / connection.
    headers: Vec<(&'static str, String)>,
    body: Vec<u8>,
}

impl StubResponse {
    fn xml_error(status: u16, code: &str) -> Self {
        let body = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
             <Error><Code>{code}</Code><Message>stub error for {code}</Message>\
             <RequestId>stub-request-id</RequestId></Error>"
        )
        .into_bytes();
        StubResponse {
            status,
            headers: vec![("content-type", "application/xml".to_string())],
            body,
        }
    }

    fn ok_empty() -> Self {
        StubResponse {
            status: 200,
            headers: vec![],
            body: Vec::new(),
        }
    }
}

/// Serve one HTTP/1.1 request on `stream` with the response `respond`
/// picks for the request's method.
/// The request (headers + body per content-length) is fully read first so
/// the client never sees a connection reset while still writing.
fn serve_one(stream: TcpStream, respond: &(dyn Fn(&str) -> StubResponse + Send + Sync)) {
    let mut reader = BufReader::new(stream);

    let mut line = String::new();
    if reader.read_line(&mut line).is_err() || line.is_empty() {
        return;
    }
    let method = line
        .split_whitespace()
        .next()
        .unwrap_or_default()
        .to_string();
    let mut content_length: usize = 0;
    loop {
        let mut header = String::new();
        match reader.read_line(&mut header) {
            Ok(0) => return,
            Ok(_) => {
                let header = header.trim_end();
                if header.is_empty() {
                    break;
                }
                if let Some((name, value)) = header.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                    && let Ok(len) = value.trim().parse()
                {
                    content_length = len;
                }
            }
            Err(_) => return,
        }
    }
    if content_length > 0 {
        let mut body = vec![0u8; content_length];
        if reader.read_exact(&mut body).is_err() {
            return;
        }
    }

    let response = respond(&method);
    let mut stream = reader.into_inner();
    let mut head = format!(
        "HTTP/1.1 {} stub\r\ncontent-length: {}\r\nconnection: close\r\n",
        response.status,
        response.body.len()
    );
    for (name, value) in &response.headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    head.push_str("\r\n");
    let _ = stream.write_all(head.as_bytes());
    let _ = stream.write_all(&response.body);
    let _ = stream.flush();
}

/// Start a stub S3 endpoint answering each request with what `respond`
/// returns for its HTTP method. Returns `host:port`. The accept loop runs on
/// a detached thread for the rest of the test process's lifetime (each test
/// binds its own port 0).
fn spawn_stub_with(respond: impl Fn(&str) -> StubResponse + Send + Sync + 'static) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind stub listener");
    let addr = listener.local_addr().expect("stub local addr").to_string();
    let respond = Arc::new(respond);
    thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(stream) = stream else { continue };
            let respond = Arc::clone(&respond);
            thread::spawn(move || serve_one(stream, &*respond));
        }
    });
    addr
}

/// Start a stub S3 endpoint answering every request with `response`.
fn spawn_stub(response: StubResponse) -> String {
    spawn_stub_with(move |_| response.clone())
}

/// Start a stub S3 endpoint answering HEAD requests with `head` and every
/// other request with `other`.
fn spawn_stub_by_method(head: StubResponse, other: StubResponse) -> String {
    spawn_stub_with(move |method| {
        if method == "HEAD" {
            head.clone()
        } else {
            other.clone()
        }
    })
}

/// Build the s3util command for the stub endpoint with static dummy
/// credentials (no profile / IMDS lookup) and no retries. `side` selects the
/// client-config flag family the subcommand exposes (`target` for most
/// commands, `source` for rename). `-v` raises logging to info so success
/// logs are observable on stderr. Only stdout is left for the caller to
/// wire up, so the closed-pipe variant below can share this setup.
fn stub_command(side: &str, addr: &str, args: &[&str]) -> Command {
    let endpoint = format!("http://{addr}");
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_s3util"));
    // Directory-bucket (…--x-s3) requests would otherwise trigger the S3
    // Express CreateSession auth flow before the operation under test,
    // wrapping the stub's answer in an identity-resolution dispatch error.
    cmd.env("AWS_S3_DISABLE_EXPRESS_SESSION_AUTH", "true")
        .args(args)
        .args([
            &format!("--{side}-endpoint-url"),
            &endpoint,
            &format!("--{side}-access-key"),
            "AKIAIOSFODNN7EXAMPLE",
            &format!("--{side}-secret-access-key"),
            "wJalrXUtnFEMIK7MDENGbPxRfiCYEXAMPLEKEY",
            &format!("--{side}-region"),
            "us-east-1",
            "--aws-max-attempts",
            "1",
            "-v",
        ])
        .stdin(Stdio::null())
        .stderr(Stdio::piped());
    cmd
}

/// Run the s3util binary against the stub endpoint, capturing stdout.
fn run_side_against_stub(side: &str, addr: &str, args: &[&str]) -> (Option<i32>, String, String) {
    let output = stub_command(side, addr, args)
        .stdout(Stdio::piped())
        .output()
        .expect("failed to spawn s3util binary");
    (
        output.status.code(),
        String::from_utf8_lossy(&output.stdout).to_string(),
        String::from_utf8_lossy(&output.stderr).to_string(),
    )
}

fn run_against_stub(addr: &str, args: &[&str]) -> (Option<i32>, String, String) {
    run_side_against_stub("target", addr, args)
}

/// Run the s3util binary against the stub endpoint with a stdout whose read
/// end is already closed, so every stdout write in the child fails with
/// `BrokenPipe` from the first byte. Returns (exit_code, stderr). This is
/// the `tests/cli_broken_pipe.rs` helper for the paths that need a live S3
/// answer before they reach their stdout write.
fn run_against_stub_with_closed_stdout(addr: &str, args: &[&str]) -> (Option<i32>, String) {
    let (reader, writer) = std::io::pipe().expect("failed to create pipe");
    // Close the read end before the child even starts: with no readers left,
    // every stdout write in the child fails with EPIPE immediately.
    drop(reader);

    let output = stub_command("target", addr, args)
        .stdout(Stdio::from(writer))
        .output()
        .expect("failed to spawn s3util binary");
    (
        output.status.code(),
        String::from_utf8_lossy(&output.stderr).to_string(),
    )
}

// ---------------------------------------------------------------------------
// delete-object-annotation: NoSuchAnnotation → AnnotationNotFound arm.
// Real S3 treats deleting a missing annotation as idempotent success, so
// this arm is reachable only from a service that does report the code.
// ---------------------------------------------------------------------------

#[test]
fn delete_object_annotation_no_such_annotation_exits_4() {
    let addr = spawn_stub(StubResponse::xml_error(404, "NoSuchAnnotation"));
    let (code, stdout, stderr) = run_against_stub(
        &addr,
        &[
            "delete-object-annotation",
            "s3://cov-bucket/key",
            "--annotation-name",
            "cov_note",
        ],
    );
    assert_eq!(
        code,
        Some(4),
        "NoSuchAnnotation must exit 4; stderr: {stderr}"
    );
    assert!(stdout.is_empty(), "stdout must be empty; got: {stdout}");
    assert!(
        stderr.contains("annotation cov_note not found for s3://cov-bucket/key"),
        "expected 'annotation … not found' on stderr; got: {stderr}"
    );
    assert!(
        !stderr.contains("versionId="),
        "no version was requested, so the message must not carry one; got: {stderr}"
    );
}

#[test]
fn delete_object_annotation_no_such_annotation_with_version_id_exits_4() {
    let addr = spawn_stub(StubResponse::xml_error(404, "NoSuchAnnotation"));
    let (code, _stdout, stderr) = run_against_stub(
        &addr,
        &[
            "delete-object-annotation",
            "s3://cov-bucket/key",
            "--annotation-name",
            "cov_note",
            "--target-version-id",
            "cov-version-1",
        ],
    );
    assert_eq!(
        code,
        Some(4),
        "NoSuchAnnotation must exit 4; stderr: {stderr}"
    );
    assert!(
        stderr.contains(
            "annotation cov_note not found for s3://cov-bucket/key (versionId=cov-version-1)"
        ),
        "expected the versioned 'annotation … not found' message; got: {stderr}"
    );
}

// ---------------------------------------------------------------------------
// get-bucket-encryption: ServerSideEncryptionConfigurationNotFoundError →
// HeadError::NotFound arm ("encryption configuration … not found").
// ---------------------------------------------------------------------------

#[test]
fn get_bucket_encryption_configuration_not_found_exits_4() {
    let addr = spawn_stub(StubResponse::xml_error(
        404,
        "ServerSideEncryptionConfigurationNotFoundError",
    ));
    let (code, stdout, stderr) =
        run_against_stub(&addr, &["get-bucket-encryption", "s3://cov-bucket"]);
    assert_eq!(
        code,
        Some(4),
        "missing encryption configuration must exit 4; stderr: {stderr}"
    );
    assert!(stdout.is_empty(), "stdout must be empty; got: {stdout}");
    assert!(
        stderr.contains("encryption configuration for s3://cov-bucket not found"),
        "expected 'encryption configuration … not found' on stderr; got: {stderr}"
    );
}

// ---------------------------------------------------------------------------
// rename: NoSuchBucket → HeadError::BucketNotFound arm (exit 1 with a
// "bucket … not found" message, not the NotFound exit 4).
// ---------------------------------------------------------------------------

#[test]
fn rename_no_such_bucket_exits_1_with_bucket_message() {
    let addr = spawn_stub(StubResponse::xml_error(404, "NoSuchBucket"));
    // rename requires an S3 Express One Zone bucket name (…--x-s3) and
    // exposes the source-side client flags.
    let (code, _stdout, stderr) = run_side_against_stub(
        "source",
        &addr,
        &[
            "rename",
            "s3://cov-bucket--apne1-az4--x-s3/src-key",
            "s3://cov-bucket--apne1-az4--x-s3/dst-key",
        ],
    );
    assert_eq!(code, Some(1), "NoSuchBucket must exit 1; stderr: {stderr}");
    assert!(
        stderr.contains("bucket s3://cov-bucket--apne1-az4--x-s3 not found"),
        "expected 'bucket … not found' on stderr; got: {stderr}"
    );
}

// ---------------------------------------------------------------------------
// put-bucket-replication: success path ("Bucket replication set." + exit 0).
// Real success needs provisioned IAM + versioning, so e2e only pins the
// failure shape; the stub answers 200 like S3 would after full setup.
// ---------------------------------------------------------------------------

#[test]
fn put_bucket_replication_success_exits_0_and_logs() {
    let addr = spawn_stub(StubResponse::ok_empty());

    let config = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(
        config.path(),
        r#"{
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
        }"#,
    )
    .unwrap();
    let config_path = config.path().to_string_lossy().to_string();

    let (code, stdout, stderr) = run_against_stub(
        &addr,
        &["put-bucket-replication", "s3://cov-bucket", &config_path],
    );
    assert_eq!(
        code,
        Some(0),
        "stubbed success must exit 0; stderr: {stderr}"
    );
    assert!(stdout.is_empty(), "stdout must be empty; got: {stdout}");
    assert!(
        stderr.contains("Bucket replication set."),
        "expected the success log on stderr; got: {stderr}"
    );
}

// ---------------------------------------------------------------------------
// get-object-annotation: crafted 200 responses driving the integrity
// verification branches that real AWS answers cannot reach on demand.
// The payload "hello" has MD5 5d41402abc4b2a76b9719d911017c592.
// ---------------------------------------------------------------------------

const HELLO_MD5_ETAG: &str = "\"5d41402abc4b2a76b9719d911017c592\"";

fn annotation_response(
    body: &[u8],
    e_tag: &str,
    sse: Option<&str>,
    extra: Vec<(&'static str, String)>,
) -> StubResponse {
    let mut headers = vec![("etag", e_tag.to_string())];
    if let Some(sse) = sse {
        headers.push(("x-amz-server-side-encryption", sse.to_string()));
    }
    headers.extend(extra);
    StubResponse {
        status: 200,
        headers,
        body: body.to_vec(),
    }
}

/// SSE-KMS payload: `verify_etag_md5` only applies to AES256, and with no
/// additional checksum present nothing else can verify the payload — the CLI
/// must warn, still write the file, and exit 0. Real AWS cannot produce this
/// response anymore: it computes and stores a CRC64NVME for uploads that
/// carry no client checksum (see the KMS test in
/// `e2e_multipart_verify_variants.rs`), so the branch is pinned here.
#[test]
fn get_object_annotation_kms_payload_unverifiable_warns_and_exits_0() {
    let addr = spawn_stub(annotation_response(
        b"hello",
        HELLO_MD5_ETAG,
        Some("aws:kms"),
        vec![],
    ));

    let dir = tempfile::tempdir().unwrap();
    let outfile = dir.path().join("annotation.bin");
    let outfile_path = outfile.to_string_lossy().to_string();

    let (code, stdout, stderr) = run_against_stub(
        &addr,
        &[
            "get-object-annotation",
            "s3://cov-bucket/key",
            &outfile_path,
            "--annotation-name",
            "cov_note",
        ],
    );
    assert_eq!(
        code,
        Some(0),
        "unverifiable payload still exits 0; stderr: {stderr}"
    );
    assert!(
        stderr.contains("payload integrity could not be verified"),
        "expected the unverifiable warning; got: {stderr}"
    );
    assert!(
        stderr.contains("written, but integrity could NOT be verified"),
        "expected the unverified outcome log; got: {stderr}"
    );
    assert_eq!(
        std::fs::read(&outfile).unwrap(),
        b"hello",
        "payload must still be written"
    );
    assert!(
        stdout.contains("ContentLength"),
        "metadata JSON must be printed to stdout; got: {stdout}"
    );
}

/// AES256 + an ETag that is not the payload's MD5: the pre-write integrity
/// check must fail hard (exit 1) and nothing may be written.
#[test]
fn get_object_annotation_etag_mismatch_exits_1() {
    let addr = spawn_stub(annotation_response(
        b"hello",
        "\"00000000000000000000000000000000\"",
        Some("AES256"),
        vec![],
    ));

    let dir = tempfile::tempdir().unwrap();
    let outfile = dir.path().join("annotation.bin");
    let outfile_path = outfile.to_string_lossy().to_string();

    let (code, _stdout, stderr) = run_against_stub(
        &addr,
        &[
            "get-object-annotation",
            "s3://cov-bucket/key",
            &outfile_path,
            "--annotation-name",
            "cov_note",
        ],
    );
    assert_eq!(code, Some(1), "ETag mismatch must exit 1; stderr: {stderr}");
    assert!(
        stderr.contains("ETag (MD5) verification failed for s3://cov-bucket/key"),
        "expected the ETag mismatch error; got: {stderr}"
    );
    assert!(
        !outfile.exists(),
        "a payload that failed pre-write verification must not be written"
    );
}

/// COMPOSITE checksum type: the composite value cannot be recomputed from the
/// payload alone, so it must be ignored, and verification falls back to the
/// AES256 ETag (which matches here) — success end-to-end.
#[test]
fn get_object_annotation_composite_checksum_verifies_via_etag() {
    let addr = spawn_stub(annotation_response(
        b"hello",
        HELLO_MD5_ETAG,
        Some("AES256"),
        vec![
            ("x-amz-checksum-type", "COMPOSITE".to_string()),
            ("x-amz-checksum-crc32", "AAAAAA==-2".to_string()),
        ],
    ));

    let dir = tempfile::tempdir().unwrap();
    let outfile = dir.path().join("annotation.bin");
    let outfile_path = outfile.to_string_lossy().to_string();

    let (code, _stdout, stderr) = run_against_stub(
        &addr,
        &[
            "get-object-annotation",
            "s3://cov-bucket/key",
            &outfile_path,
            "--annotation-name",
            "cov_note",
        ],
    );
    assert_eq!(
        code,
        Some(0),
        "composite checksum must be skipped and the ETag must verify; stderr: {stderr}"
    );
    assert!(
        stderr.contains("written and verified"),
        "expected the verified outcome log; got: {stderr}"
    );
    assert_eq!(std::fs::read(&outfile).unwrap(), b"hello");
}

/// A payload larger than the 1 MiB annotation limit must be rejected while
/// streaming (bounded read), before anything is written.
#[test]
fn get_object_annotation_payload_over_limit_exits_1() {
    let oversized = vec![b'x'; 1024 * 1024 + 1];
    let addr = spawn_stub(annotation_response(
        &oversized,
        HELLO_MD5_ETAG,
        Some("AES256"),
        vec![],
    ));

    let dir = tempfile::tempdir().unwrap();
    let outfile = dir.path().join("annotation.bin");
    let outfile_path = outfile.to_string_lossy().to_string();

    let (code, _stdout, stderr) = run_against_stub(
        &addr,
        &[
            "get-object-annotation",
            "s3://cov-bucket/key",
            &outfile_path,
            "--annotation-name",
            "cov_note",
        ],
    );
    assert_eq!(
        code,
        Some(1),
        "oversized payload must exit 1; stderr: {stderr}"
    );
    assert!(
        stderr.contains("exceeds the 1 MiB limit"),
        "expected the 1 MiB limit error; got: {stderr}"
    );
    assert!(!outfile.exists(), "oversized payload must not be written");
}

// ---------------------------------------------------------------------------
// get-object-annotation with `-` as <OUTFILE>: the payload goes to stdout
// instead of a file. The single byte "x" (MD5
// 9dd4e461268c8034f5c8564e155c67a6) is the worst case for stdout buffering:
// it fits entirely inside stdout's 1 KiB `LineWriter` buffer and contains no
// newline, so nothing reaches the file descriptor until an explicit flush.
// ---------------------------------------------------------------------------

const ONE_BYTE_MD5_ETAG: &str = "\"9dd4e461268c8034f5c8564e155c67a6\"";

/// The deliberate counter-case to `tests/cli_broken_pipe.rs`: report output
/// swallows `BrokenPipe` because the S3 operation has already completed, but
/// the annotation payload *is* the object's bytes, so a vanished reader means
/// the payload was lost and the command must fail loudly. `write_all` alone
/// returns `Ok` here — the byte never leaves the `LineWriter`, and the error
/// from the runtime's exit-time flush is discarded after `main`'s `ExitCode`
/// is already fixed, so the command exited 0 having delivered nothing.
#[test]
fn get_object_annotation_payload_to_closed_stdout_exits_1() {
    let addr = spawn_stub(annotation_response(
        b"x",
        ONE_BYTE_MD5_ETAG,
        Some("AES256"),
        vec![],
    ));

    let (code, stderr) = run_against_stub_with_closed_stdout(
        &addr,
        &[
            "get-object-annotation",
            "s3://cov-bucket/key",
            "-",
            "--annotation-name",
            "cov_note",
        ],
    );
    assert!(
        !stderr.contains("panicked"),
        "annotation payload output must not panic on a closed stdout pipe; \
         stderr: {stderr}"
    );
    assert_eq!(
        code,
        Some(1),
        "a lost annotation payload must exit 1, not report success \
         (None = killed by SIGPIPE); stderr: {stderr}"
    );
    assert!(
        stderr.contains("writing annotation payload to stdout"),
        "expected the payload write error on stderr; got: {stderr}"
    );
}

/// The success side of the same path, so a fix for the closed-pipe case
/// cannot pass by dropping or swallowing the payload: with a live reader the
/// byte must arrive verbatim, with no trailing newline and no JSON report
/// (the report is file-mode only).
#[test]
fn get_object_annotation_payload_to_stdout_is_delivered_verbatim() {
    let addr = spawn_stub(annotation_response(
        b"x",
        ONE_BYTE_MD5_ETAG,
        Some("AES256"),
        vec![],
    ));

    let (code, stdout, stderr) = run_against_stub(
        &addr,
        &[
            "get-object-annotation",
            "s3://cov-bucket/key",
            "-",
            "--annotation-name",
            "cov_note",
        ],
    );
    assert_eq!(
        code,
        Some(0),
        "payload to stdout must exit 0; stderr: {stderr}"
    );
    assert_eq!(stdout, "x", "the payload must reach stdout verbatim");
}

/// A verified payload whose output directory does not exist: the temp file
/// next to the outfile cannot be created, so the command must exit 1 naming
/// the outfile and must not create the directory or the file.
#[test]
fn get_object_annotation_outfile_in_missing_directory_exits_1() {
    let addr = spawn_stub(annotation_response(
        b"hello",
        HELLO_MD5_ETAG,
        Some("AES256"),
        vec![],
    ));

    let dir = tempfile::tempdir().unwrap();
    let missing_dir = dir.path().join("no-such-dir");
    let outfile = missing_dir.join("annotation.bin");
    let outfile_path = outfile.to_string_lossy().to_string();

    let (code, _stdout, stderr) = run_against_stub(
        &addr,
        &[
            "get-object-annotation",
            "s3://cov-bucket/key",
            &outfile_path,
            "--annotation-name",
            "cov_note",
        ],
    );
    assert_eq!(
        code,
        Some(1),
        "an unwritable outfile must exit 1; stderr: {stderr}"
    );
    // The path is not matched as a whole: the error is logged as a quoted
    // field, which doubles the backslashes of a Windows path.
    assert!(
        stderr.contains("creating temp file next to ") && stderr.contains("annotation.bin"),
        "expected the temp file error naming the outfile; got: {stderr}"
    );
    assert!(
        !missing_dir.exists(),
        "the missing directory must not be created"
    );
}

// ---------------------------------------------------------------------------
// create-bucket --tagging on a bucket that already exists.
// In us-east-1, CreateBucket answers 200 for a bucket the caller already
// owns. The stub answers 200 to everything, as S3 does there, so without the
// HeadBucket probe the command would go on to replace the bucket's tags.
// ---------------------------------------------------------------------------

#[test]
fn create_bucket_with_tagging_refuses_an_existing_bucket() {
    let addr = spawn_stub(StubResponse::ok_empty());

    let (code, _stdout, stderr) = run_against_stub(
        &addr,
        &["create-bucket", "s3://existing-bucket", "--tagging", "a=b"],
    );

    assert_eq!(code, Some(1), "stderr: {stderr}");
    assert!(stderr.contains("already exists"), "stderr: {stderr}");
    assert!(!stderr.contains("Bucket created."), "stderr: {stderr}");
    assert!(!stderr.contains("Bucket tagging set."), "stderr: {stderr}");
}

#[test]
fn create_bucket_with_tagging_creates_and_tags_a_new_bucket() {
    // HeadBucket answers 404 with no body, as S3 does for a missing bucket;
    // CreateBucket and PutBucketTagging then succeed.
    let not_found = StubResponse {
        status: 404,
        headers: vec![],
        body: Vec::new(),
    };
    let addr = spawn_stub_by_method(not_found, StubResponse::ok_empty());

    let (code, _stdout, stderr) = run_against_stub(
        &addr,
        &["create-bucket", "s3://new-bucket", "--tagging", "a=b"],
    );

    assert_eq!(code, Some(0), "stderr: {stderr}");
    assert!(stderr.contains("Bucket created."), "stderr: {stderr}");
    assert!(stderr.contains("Bucket tagging set."), "stderr: {stderr}");
}

#[test]
fn create_bucket_with_tagging_stops_when_the_probe_is_denied() {
    // HeadBucket needs s3:ListBucket. A caller without it gets 403 and cannot
    // tell whether the bucket exists, while CreateBucket and PutBucketTagging
    // still succeed for a bucket it already owns in us-east-1.
    let forbidden = StubResponse {
        status: 403,
        headers: vec![],
        body: Vec::new(),
    };
    let addr = spawn_stub_by_method(forbidden, StubResponse::ok_empty());

    let (code, _stdout, stderr) = run_against_stub(
        &addr,
        &["create-bucket", "s3://existing-bucket", "--tagging", "a=b"],
    );

    assert_eq!(code, Some(1), "stderr: {stderr}");
    assert!(
        stderr.contains("could not confirm that bucket s3://existing-bucket does not exist"),
        "stderr: {stderr}"
    );
    assert!(!stderr.contains("Bucket created."), "stderr: {stderr}");
    assert!(!stderr.contains("Bucket tagging set."), "stderr: {stderr}");
}

#[test]
fn create_bucket_without_tagging_does_not_probe() {
    let addr = spawn_stub(StubResponse::ok_empty());

    let (code, _stdout, stderr) = run_against_stub(&addr, &["create-bucket", "s3://some-bucket"]);

    assert_eq!(code, Some(0), "stderr: {stderr}");
    assert!(stderr.contains("Bucket created."), "stderr: {stderr}");
}

// ---------------------------------------------------------------------------
// mv onto itself: mv is copy-then-delete, so on an unversioned bucket the
// delete destroys the only copy. The guard has to compare the endpoints the
// SDK resolves, as `endpoint_url` can also come from the AWS config file.
// ---------------------------------------------------------------------------

/// Start a stub that serves a 5-byte object and records the method of each
/// request, so a test can assert that nothing was transferred or deleted.
fn spawn_object_stub() -> (String, Arc<Mutex<Vec<String>>>) {
    let methods = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&methods);
    let addr = spawn_stub_with(move |method| {
        recorded.lock().unwrap().push(method.to_string());
        let headers = vec![
            ("etag", "\"5d41402abc4b2a76b9719d911017c592\"".to_string()),
            ("last-modified", "Wed, 01 Jan 2025 00:00:00 GMT".to_string()),
        ];
        match method {
            "GET" | "HEAD" => StubResponse {
                status: 200,
                headers,
                body: b"hello".to_vec(),
            },
            "PUT" => StubResponse {
                status: 200,
                headers,
                body: Vec::new(),
            },
            _ => StubResponse {
                status: 204,
                headers: vec![],
                body: Vec::new(),
            },
        }
    });
    (addr, methods)
}

/// Run `mv s3://b/k s3://b/k` with `config` as the AWS config file. Tagging is
/// disabled as the stub does not implement it.
fn run_self_move(config: &str, args: &[&str]) -> (Option<i32>, String) {
    let dir = tempfile::tempdir().unwrap();
    let config_file = dir.path().join("config");
    let credentials_file = dir.path().join("credentials");
    std::fs::write(&config_file, config).unwrap();
    std::fs::write(
        &credentials_file,
        "[default]\naws_access_key_id = a\naws_secret_access_key = b\n\
         [src]\naws_access_key_id = a\naws_secret_access_key = b\n\
         [dst]\naws_access_key_id = a\naws_secret_access_key = b\n",
    )
    .unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_s3util"))
        .env_remove("AWS_PROFILE")
        .env_remove("AWS_ENDPOINT_URL")
        .env_remove("AWS_ENDPOINT_URL_S3")
        .args(["mv", "s3://b/k", "s3://b/k", "--disable-tagging"])
        .args(["--source-region", "us-east-1"])
        .args(["--target-region", "us-east-1"])
        .args(["--source-force-path-style", "--target-force-path-style"])
        .args(["--aws-max-attempts", "1"])
        .arg("--aws-config-file")
        .arg(&config_file)
        .arg("--aws-shared-credentials-file")
        .arg(&credentials_file)
        .args(args)
        .stdin(Stdio::null())
        .output()
        .expect("failed to spawn s3util binary");
    (
        output.status.code(),
        String::from_utf8_lossy(&output.stderr).to_string(),
    )
}

fn assert_self_move_rejected((code, stderr): (Option<i32>, String), methods: &Mutex<Vec<String>>) {
    assert_eq!(
        *methods.lock().unwrap(),
        Vec::<String>::new(),
        "no request must be sent; stderr: {stderr}"
    );
    assert_eq!(code, Some(1), "stderr: {stderr}");
    assert!(stderr.contains("onto itself"), "stderr: {stderr}");
}

#[test]
fn self_move_with_access_keys_and_endpoint_from_config_file_is_rejected() {
    let (addr, methods) = spawn_object_stub();
    let endpoint = format!("http://{addr}");
    let result = run_self_move(
        &format!("[default]\nendpoint_url = {endpoint}\n"),
        &[
            "--source-access-key",
            "a",
            "--source-secret-access-key",
            "b",
            "--target-access-key",
            "a",
            "--target-secret-access-key",
            "b",
            "--target-endpoint-url",
            &endpoint,
        ],
    );
    assert_self_move_rejected(result, &methods);
}

#[test]
fn self_move_with_profile_and_endpoint_from_config_file_is_rejected() {
    let (addr, methods) = spawn_object_stub();
    let endpoint = format!("http://{addr}");
    let result = run_self_move(
        &format!("[profile src]\nendpoint_url = {endpoint}\n[profile dst]\n"),
        &[
            "--source-profile",
            "src",
            "--target-profile",
            "dst",
            "--target-endpoint-url",
            &endpoint,
        ],
    );
    assert_self_move_rejected(result, &methods);
}

#[test]
fn same_names_on_different_profile_endpoints_are_moved() {
    let (source_addr, source_methods) = spawn_object_stub();
    let (target_addr, target_methods) = spawn_object_stub();
    let (code, stderr) = run_self_move(
        &format!(
            "[profile src]\nendpoint_url = http://{source_addr}\n\
             [profile dst]\nendpoint_url = http://{target_addr}\n"
        ),
        &["--source-profile", "src", "--target-profile", "dst"],
    );
    assert_eq!(code, Some(0), "stderr: {stderr}");
    assert!(source_methods.lock().unwrap().contains(&"DELETE".into()));
    let target_methods = target_methods.lock().unwrap();
    assert!(target_methods.contains(&"PUT".into()));
    assert!(!target_methods.contains(&"DELETE".into()));
}

/// Rejected while parsing the arguments, before the self-move check.
#[test]
fn self_move_with_empty_version_id_is_rejected() {
    let (addr, methods) = spawn_object_stub();
    let (code, stderr) = run_self_move(
        &format!("[default]\nendpoint_url = http://{addr}\n"),
        &["--source-version-id", ""],
    );
    assert_eq!(*methods.lock().unwrap(), Vec::<String>::new());
    assert_eq!(code, Some(2), "stderr: {stderr}");
}
