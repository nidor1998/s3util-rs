#![cfg(e2e_test)]
#[cfg(test)]
mod common;

#[cfg(test)]
mod tests {
    use common::*;

    use super::*;

    /// Test uploading from stdin to S3 using a child process.
    #[tokio::test]
    async fn stdin_to_s3() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let bucket = TestHelper::generate_bucket_name();
        helper.create_bucket(&bucket, REGION).await;

        let target = format!("s3://{}/stdin_test.txt", bucket);

        // Use a child process to pipe data through s3util
        let child = std::process::Command::new(env!("CARGO_BIN_EXE_s3util"))
            .args(["cp", "--target-profile", "s3util-e2e-test", "-", &target])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn();

        if let Ok(mut child) = child {
            if let Some(ref mut stdin) = child.stdin {
                use std::io::Write;
                let _ = stdin.write_all(b"stdin data for s3");
            }
            // Drop stdin to close the pipe
            child.stdin.take();
            let status = child.wait().unwrap();
            assert!(status.success() || status.code() == Some(0));

            assert!(
                helper
                    .is_object_exist(&bucket, "stdin_test.txt", None)
                    .await
            );
        }

        helper.delete_bucket_with_cascade(&bucket).await;
    }

    /// Test downloading from S3 to stdout using a child process.
    #[tokio::test]
    async fn s3_to_stdout() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let bucket = TestHelper::generate_bucket_name();
        helper.create_bucket(&bucket, REGION).await;

        let test_content = b"content for stdout test";
        helper
            .put_object(&bucket, "stdout_test.txt", test_content.to_vec())
            .await;

        let source = format!("s3://{}/stdout_test.txt", bucket);

        let output = std::process::Command::new(env!("CARGO_BIN_EXE_s3util"))
            .args(["cp", "--source-profile", "s3util-e2e-test", &source, "-"])
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .output();

        if let Ok(output) = output {
            assert!(output.status.success());
            assert_eq!(output.stdout, test_content);
        }

        helper.delete_bucket_with_cascade(&bucket).await;
    }

    /// In-process smoke: verifies `cp_test_data_stdin_to_s3` works end-to-end
    /// with StatsCount collection. Does not assert any checksum/ETag — that is
    /// covered by `e2e_stdio_integrity_check.rs`.
    #[tokio::test]
    async fn stdin_to_s3_basic_smoke() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let bucket = TestHelper::generate_bucket_name();
        helper.create_bucket(&bucket, REGION).await;

        let target = format!("s3://{}/smoke.txt", bucket);
        let stdin_bytes = b"stdin smoke test".to_vec();

        let stats = helper
            .cp_test_data_stdin_to_s3(
                vec![
                    "s3util",
                    "cp",
                    "--disable-default-checksum",
                    "--target-profile",
                    "s3util-e2e-test",
                    "-",
                    &target,
                ],
                stdin_bytes.clone(),
            )
            .await;

        assert_eq!(stats.sync_complete, 1);
        assert_eq!(stats.sync_error, 0);
        assert_eq!(stats.sync_warning, 0);
        assert_eq!(stats.e_tag_verified, 1);
        assert_eq!(stats.checksum_verified, 0);
        assert!(helper.is_object_exist(&bucket, "smoke.txt", None).await);

        helper.delete_bucket_with_cascade(&bucket).await;
    }

    /// In-process smoke: verifies `cp_test_data_s3_to_stdout` captures stdout
    /// and returns StatsCount.
    #[tokio::test]
    async fn s3_to_stdout_basic_smoke() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let bucket = TestHelper::generate_bucket_name();
        helper.create_bucket(&bucket, REGION).await;

        let test_content = b"stdout smoke test";
        helper
            .put_object(&bucket, "smoke.txt", test_content.to_vec())
            .await;

        let source = format!("s3://{}/smoke.txt", bucket);

        let (stats, stdout_bytes) = helper
            .cp_test_data_s3_to_stdout(vec![
                "s3util",
                "cp",
                "--disable-default-checksum",
                "--source-profile",
                "s3util-e2e-test",
                &source,
                "-",
            ])
            .await;

        assert_eq!(stats.sync_complete, 1);
        assert_eq!(stats.sync_error, 0);
        assert_eq!(stats.sync_warning, 0);
        assert_eq!(stats.e_tag_verified, 1);
        assert_eq!(stats.checksum_verified, 0);
        assert_eq!(stdout_bytes, test_content);

        helper.delete_bucket_with_cascade(&bucket).await;
    }

    #[tokio::test]
    async fn s3_to_stdout_with_source_version_id() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let bucket = TestHelper::generate_bucket_name();
        helper.create_bucket(&bucket, REGION).await;
        helper.enable_bucket_versioning(&bucket).await;

        let v1_content = b"v1 content";
        let v2_content = b"v2 content";
        let v1_id = helper
            .put_object_with_version(&bucket, "ver_test.txt", v1_content.to_vec())
            .await;
        helper
            .put_object(&bucket, "ver_test.txt", v2_content.to_vec())
            .await;

        let source = format!("s3://{}/ver_test.txt", bucket);

        let (stats, stdout_bytes) = helper
            .cp_test_data_s3_to_stdout(vec![
                "s3util",
                "cp",
                "--disable-default-checksum",
                "--source-profile",
                "s3util-e2e-test",
                "--source-version-id",
                &v1_id,
                &source,
                "-",
            ])
            .await;

        assert_eq!(stats.sync_complete, 1);
        assert_eq!(stats.sync_error, 0);
        assert_eq!(stats.sync_warning, 0);
        assert_eq!(stats.e_tag_verified, 1);
        assert_eq!(stats.checksum_verified, 0);
        assert_eq!(stdout_bytes, v1_content);

        helper.delete_bucket_with_cascade(&bucket).await;
    }

    /// `--source-version-id` with an XXHASH128 additional checksum on a
    /// non-current version (small object → serial GET path). Both versions
    /// carry an XXHASH128 checksum of a different body, so the checksum s3util
    /// verifies against and the bytes it streams must both come from v1.
    #[tokio::test]
    async fn s3_to_stdout_with_source_version_id_and_checksum_xxhash128() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let bucket = TestHelper::generate_bucket_name();
        helper.create_bucket(&bucket, REGION).await;
        helper.enable_bucket_versioning(&bucket).await;

        let key = "ver_xxhash128.txt";
        let v1_content = b"v1 content with an XXHASH128 checksum";
        let v2_content = b"v2 content, also with an XXHASH128 checksum";
        let v1_id = helper
            .put_versioned_object_with_additional_checksum(
                &bucket,
                key,
                v1_content,
                "XXHASH128",
                None,
            )
            .await;
        let v2_id = helper
            .put_versioned_object_with_additional_checksum(
                &bucket,
                key,
                v2_content,
                "XXHASH128",
                None,
            )
            .await;
        assert_ne!(v1_id, v2_id);

        let source = format!("s3://{bucket}/{key}");
        let (stats, stdout_bytes) = helper
            .cp_test_data_s3_to_stdout(vec![
                "s3util",
                "cp",
                "--disable-default-checksum",
                "--source-profile",
                "s3util-e2e-test",
                "--enable-additional-checksum",
                "--source-version-id",
                &v1_id,
                &source,
                "-",
            ])
            .await;

        assert_eq!(stats.sync_complete, 1);
        assert_eq!(stats.sync_error, 0);
        assert_eq!(stats.sync_warning, 0);
        assert_eq!(stats.e_tag_verified, 1);
        assert_eq!(stats.checksum_verified, 1);
        assert_eq!(stdout_bytes, v1_content);

        helper.delete_bucket_with_cascade(&bucket).await;
    }

    /// Multipart `--source-version-id` with an MD5 composite checksum
    /// (parallel ranged-GET path). v1 (requested, non-current) is 9 MiB in
    /// 5 MiB parts; v2 (latest) is a different 9 MiB body in 8 MiB parts.
    /// `--auto-chunksize` reads the part layout from the source, so the HEAD,
    /// the part lookups and every ranged GET must target v1, or the composite
    /// checksum, the ETag or the streamed bytes no longer match.
    #[tokio::test]
    async fn s3_to_stdout_multipart_with_source_version_id_and_checksum_md5() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let bucket = TestHelper::generate_bucket_name();
        helper.create_bucket(&bucket, REGION).await;
        helper.enable_bucket_versioning(&bucket).await;

        let key = "ver_mp_md5.bin";
        let v1_content = vec![0x01_u8; 9 * 1024 * 1024];
        let v2_content = vec![0x02_u8; 9 * 1024 * 1024];
        let v1_id = helper
            .put_versioned_object_with_additional_checksum(
                &bucket,
                key,
                &v1_content,
                "MD5",
                Some(5),
            )
            .await;
        let v2_id = helper
            .put_versioned_object_with_additional_checksum(
                &bucket,
                key,
                &v2_content,
                "MD5",
                Some(8),
            )
            .await;
        assert_ne!(v1_id, v2_id);

        let source = format!("s3://{bucket}/{key}");
        let (stats, stdout_bytes) = helper
            .cp_test_data_s3_to_stdout(vec![
                "s3util",
                "cp",
                "--disable-default-checksum",
                "--source-profile",
                "s3util-e2e-test",
                "--auto-chunksize",
                "--enable-additional-checksum",
                "--source-version-id",
                &v1_id,
                &source,
                "-",
            ])
            .await;

        assert_eq!(stats.sync_complete, 1);
        assert_eq!(stats.sync_error, 0);
        assert_eq!(stats.sync_warning, 0);
        assert_eq!(stats.e_tag_verified, 1);
        assert_eq!(stats.checksum_verified, 1);
        assert_eq!(
            TestHelper::get_sha256_from_bytes(&stdout_bytes),
            TestHelper::get_sha256_from_bytes(&v1_content),
            "stdout must be v1"
        );

        helper.delete_bucket_with_cascade(&bucket).await;
    }

    /// Streaming stdin upload (above the multipart threshold) with
    /// --disable-etag-verify: the streamed multipart completes and the
    /// post-complete verification is skipped.
    #[tokio::test]
    async fn stdin_to_s3_streaming_with_disable_etag_verify() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let bucket = TestHelper::generate_bucket_name();
        helper.create_bucket(&bucket, REGION).await;

        let target = format!("s3://{}/stdin_no_verify.bin", bucket);
        let payload = vec![0x5A_u8; 9 * 1024 * 1024];

        let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_s3util"))
            .args([
                "cp",
                "--target-profile",
                "s3util-e2e-test",
                "--multipart-threshold",
                "5MiB",
                "--multipart-chunksize",
                "5MiB",
                "--disable-etag-verify",
                "-",
                &target,
            ])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .expect("spawn s3util");

        {
            use std::io::Write;
            let mut stdin = child.stdin.take().expect("stdin must be piped");
            stdin.write_all(&payload).expect("write payload");
        }
        let output = child.wait_with_output().expect("wait for s3util");

        let uploaded = helper
            .is_object_exist(&bucket, "stdin_no_verify.bin", None)
            .await;
        helper.delete_bucket_with_cascade(&bucket).await;

        assert_eq!(
            output.status.code(),
            Some(0),
            "streaming stdin upload with --disable-etag-verify must exit 0; stderr: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(uploaded, "the streamed object must exist");
    }
}
