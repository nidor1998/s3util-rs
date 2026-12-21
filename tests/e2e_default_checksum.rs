#![cfg(e2e_test)]
#[cfg(test)]
mod common;

/// The default additional checksum (CRC64NVME, full object) of `cp` and `mv`.
///
/// The other e2e suites pass `--disable-default-checksum` to keep testing the
/// verification they were written for; these tests run without it.
#[cfg(test)]
mod tests {
    use std::process::{Command, Output, Stdio};

    use aws_sdk_s3::types::ChecksumType;

    use super::*;
    use common::*;

    const EXIT_CODE_SUCCESS: i32 = 0;
    const MULTIPART_FILE_SIZE: usize = 9 * 1024 * 1024;

    fn run_s3util(args: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_s3util"))
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .output()
            .unwrap()
    }

    fn assert_no_problem(stats: &StatsCount) {
        assert_eq!(stats.sync_complete, 1);
        assert_eq!(stats.sync_error, 0);
        assert_eq!(stats.sync_warning, 0);
        assert!(!stats.has_warning_flag);
    }

    // ---------------------------------------------------------------
    // Local to S3
    // ---------------------------------------------------------------

    #[tokio::test]
    async fn local_to_s3_uses_crc64nvme_by_default() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let bucket = TestHelper::generate_bucket_name();
        helper.create_bucket(&bucket, REGION).await;

        let local_dir = TestHelper::create_temp_dir();
        let content = b"default checksum local to s3";
        let test_file = TestHelper::create_test_file(&local_dir, "default.dat", content);

        let target = format!("s3://{}/default.dat", bucket);
        let stats = helper
            .cp_test_data(vec![
                "s3util",
                "cp",
                "--target-profile",
                "s3util-e2e-test",
                test_file.to_str().unwrap(),
                &target,
            ])
            .await;

        assert_no_problem(&stats);
        assert_eq!(stats.e_tag_verified, 1);
        assert_eq!(stats.checksum_verified, 1);

        let head = helper.head_object(&bucket, "default.dat", None).await;
        assert_eq!(
            head.checksum_crc64_nvme().unwrap(),
            TestHelper::compute_additional_checksum("CRC64NVME", content)
        );
        assert_eq!(head.checksum_type(), Some(&ChecksumType::FullObject));

        helper.delete_bucket_with_cascade(&bucket).await;
        let _ = std::fs::remove_dir_all(&local_dir);
    }

    #[tokio::test]
    async fn local_to_s3_multipart_uses_crc64nvme_by_default() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let bucket = TestHelper::generate_bucket_name();
        helper.create_bucket(&bucket, REGION).await;

        let local_dir = TestHelper::create_temp_dir();
        let test_file =
            TestHelper::create_sized_file(&local_dir, "default_mpu.dat", MULTIPART_FILE_SIZE);
        let content = std::fs::read(&test_file).unwrap();

        let target = format!("s3://{}/default_mpu.dat", bucket);
        let stats = helper
            .cp_test_data(vec![
                "s3util",
                "cp",
                "--target-profile",
                "s3util-e2e-test",
                test_file.to_str().unwrap(),
                &target,
            ])
            .await;

        assert_no_problem(&stats);
        assert_eq!(stats.e_tag_verified, 1);
        assert_eq!(stats.checksum_verified, 1);

        let head = helper.head_object(&bucket, "default_mpu.dat", None).await;
        assert_eq!(
            head.checksum_crc64_nvme().unwrap(),
            TestHelper::compute_additional_checksum("CRC64NVME", &content)
        );
        assert_eq!(head.checksum_type(), Some(&ChecksumType::FullObject));

        helper.delete_bucket_with_cascade(&bucket).await;
        let _ = std::fs::remove_dir_all(&local_dir);
    }

    #[tokio::test]
    async fn local_to_s3_disable_default_checksum_stores_no_crc64nvme() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let bucket = TestHelper::generate_bucket_name();
        helper.create_bucket(&bucket, REGION).await;

        let local_dir = TestHelper::create_temp_dir();
        let content = b"default checksum disabled";
        let test_file = TestHelper::create_test_file(&local_dir, "disabled.dat", content);

        let target = format!("s3://{}/disabled.dat", bucket);
        let stats = helper
            .cp_test_data(vec![
                "s3util",
                "cp",
                "--disable-default-checksum",
                "--target-profile",
                "s3util-e2e-test",
                test_file.to_str().unwrap(),
                &target,
            ])
            .await;

        assert_no_problem(&stats);
        assert_eq!(stats.e_tag_verified, 1);
        assert_eq!(stats.checksum_verified, 0);

        helper.delete_bucket_with_cascade(&bucket).await;
        let _ = std::fs::remove_dir_all(&local_dir);
    }

    #[tokio::test]
    async fn local_to_s3_explicit_algorithm_is_not_replaced_by_the_default() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let bucket = TestHelper::generate_bucket_name();
        helper.create_bucket(&bucket, REGION).await;

        let local_dir = TestHelper::create_temp_dir();
        let content = b"default checksum explicit sha256";
        let test_file = TestHelper::create_test_file(&local_dir, "sha256.dat", content);

        let target = format!("s3://{}/sha256.dat", bucket);
        let stats = helper
            .cp_test_data(vec![
                "s3util",
                "cp",
                "--target-profile",
                "s3util-e2e-test",
                "--additional-checksum-algorithm",
                "SHA256",
                test_file.to_str().unwrap(),
                &target,
            ])
            .await;

        assert_no_problem(&stats);
        assert_eq!(stats.checksum_verified, 1);

        let head = helper.head_object(&bucket, "sha256.dat", None).await;
        assert_eq!(
            head.checksum_sha256().unwrap(),
            TestHelper::compute_additional_checksum("SHA256", content)
        );
        assert!(head.checksum_crc64_nvme().is_none());

        helper.delete_bucket_with_cascade(&bucket).await;
        let _ = std::fs::remove_dir_all(&local_dir);
    }

    #[tokio::test]
    async fn local_to_s3_disable_additional_checksum_verify_keeps_the_default_upload() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let bucket = TestHelper::generate_bucket_name();
        helper.create_bucket(&bucket, REGION).await;

        let local_dir = TestHelper::create_temp_dir();
        let content = b"default checksum without verification";
        let test_file = TestHelper::create_test_file(&local_dir, "noverify.dat", content);

        let target = format!("s3://{}/noverify.dat", bucket);
        let stats = helper
            .cp_test_data(vec![
                "s3util",
                "cp",
                "--target-profile",
                "s3util-e2e-test",
                "--disable-additional-checksum-verify",
                test_file.to_str().unwrap(),
                &target,
            ])
            .await;

        assert_no_problem(&stats);
        assert_eq!(stats.checksum_verified, 0);

        // The checksum is still stored in the target object.
        let head = helper.head_object(&bucket, "noverify.dat", None).await;
        assert_eq!(
            head.checksum_crc64_nvme().unwrap(),
            TestHelper::compute_additional_checksum("CRC64NVME", content)
        );

        helper.delete_bucket_with_cascade(&bucket).await;
        let _ = std::fs::remove_dir_all(&local_dir);
    }

    // ---------------------------------------------------------------
    // stdin to S3, S3 to stdout
    // ---------------------------------------------------------------

    #[tokio::test]
    async fn stdin_to_s3_uses_crc64nvme_by_default() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let bucket = TestHelper::generate_bucket_name();
        helper.create_bucket(&bucket, REGION).await;

        let content = b"default checksum stdin to s3".to_vec();
        let target = format!("s3://{}/stdin.dat", bucket);
        let stats = helper
            .cp_test_data_stdin_to_s3(
                vec![
                    "s3util",
                    "cp",
                    "--target-profile",
                    "s3util-e2e-test",
                    "-",
                    &target,
                ],
                content.clone(),
            )
            .await;

        assert_no_problem(&stats);
        assert_eq!(stats.checksum_verified, 1);

        let head = helper.head_object(&bucket, "stdin.dat", None).await;
        assert_eq!(
            head.checksum_crc64_nvme().unwrap(),
            TestHelper::compute_additional_checksum("CRC64NVME", &content)
        );

        helper.delete_bucket_with_cascade(&bucket).await;
    }

    #[tokio::test]
    async fn s3_to_stdout_verifies_full_object_checksum_by_default() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let bucket = TestHelper::generate_bucket_name();
        helper.create_bucket(&bucket, REGION).await;

        let content = b"default checksum s3 to stdout";
        helper
            .put_object_with_additional_checksum(&bucket, "stdout.dat", content, "CRC64NVME")
            .await;

        let source = format!("s3://{}/stdout.dat", bucket);
        let (stats, output) = helper
            .cp_test_data_s3_to_stdout(vec![
                "s3util",
                "cp",
                "--source-profile",
                "s3util-e2e-test",
                &source,
                "-",
            ])
            .await;

        assert_no_problem(&stats);
        assert_eq!(stats.checksum_verified, 1);
        assert_eq!(output, content);

        helper.delete_bucket_with_cascade(&bucket).await;
    }

    // ---------------------------------------------------------------
    // S3 to local
    // ---------------------------------------------------------------

    #[tokio::test]
    async fn s3_to_local_verifies_full_object_checksum_by_default() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let bucket = TestHelper::generate_bucket_name();
        helper.create_bucket(&bucket, REGION).await;

        let content = b"default checksum s3 to local";
        helper
            .put_object_with_additional_checksum(&bucket, "download.dat", content, "CRC64NVME")
            .await;

        let local_dir = TestHelper::create_temp_dir();
        let local_file = local_dir.join("download.dat");
        let source = format!("s3://{}/download.dat", bucket);
        let stats = helper
            .cp_test_data(vec![
                "s3util",
                "cp",
                "--source-profile",
                "s3util-e2e-test",
                &source,
                local_file.to_str().unwrap(),
            ])
            .await;

        assert_no_problem(&stats);
        assert_eq!(stats.e_tag_verified, 1);
        assert_eq!(stats.checksum_verified, 1);
        TestHelper::verify_downloaded_file_md5(local_file.to_str().unwrap(), content);

        helper.delete_bucket_with_cascade(&bucket).await;
        let _ = std::fs::remove_dir_all(&local_dir);
    }

    /// A composite checksum needs the object parts (s3:GetObjectAttributes), which a
    /// default transfer does not ask for: the object is downloaded without additional
    /// checksum verification, and without a warning.
    #[tokio::test]
    async fn s3_to_local_does_not_verify_composite_checksum_by_default() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let bucket = TestHelper::generate_bucket_name();
        helper.create_bucket(&bucket, REGION).await;

        let local_dir = TestHelper::create_temp_dir();
        let test_file =
            TestHelper::create_sized_file(&local_dir, "composite.dat", MULTIPART_FILE_SIZE);
        let content = std::fs::read(&test_file).unwrap();

        let object = format!("s3://{}/composite.dat", bucket);
        let stats = helper
            .cp_test_data(vec![
                "s3util",
                "cp",
                "--target-profile",
                "s3util-e2e-test",
                "--additional-checksum-algorithm",
                "SHA256",
                test_file.to_str().unwrap(),
                &object,
            ])
            .await;
        assert_no_problem(&stats);
        let head = helper.head_object(&bucket, "composite.dat", None).await;
        assert!(head.checksum_sha256().unwrap().contains('-'));

        let local_file = local_dir.join("composite_downloaded.dat");
        let stats = helper
            .cp_test_data(vec![
                "s3util",
                "cp",
                "--source-profile",
                "s3util-e2e-test",
                &object,
                local_file.to_str().unwrap(),
            ])
            .await;

        assert_no_problem(&stats);
        assert_eq!(stats.e_tag_verified, 1);
        assert_eq!(stats.checksum_verified, 0);
        TestHelper::verify_downloaded_file_md5(local_file.to_str().unwrap(), &content);

        // Asked for, the composite checksum is verified as before.
        let local_file = local_dir.join("composite_verified.dat");
        let stats = helper
            .cp_test_data(vec![
                "s3util",
                "cp",
                "--source-profile",
                "s3util-e2e-test",
                "--enable-additional-checksum",
                &object,
                local_file.to_str().unwrap(),
            ])
            .await;

        assert_no_problem(&stats);
        assert_eq!(stats.checksum_verified, 1);

        helper.delete_bucket_with_cascade(&bucket).await;
        let _ = std::fs::remove_dir_all(&local_dir);
    }

    // ---------------------------------------------------------------
    // S3 to S3
    // ---------------------------------------------------------------

    #[tokio::test]
    async fn s3_to_s3_verifies_crc64nvme_by_default() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let bucket1 = TestHelper::generate_bucket_name();
        let bucket2 = TestHelper::generate_bucket_name();
        helper.create_bucket(&bucket1, REGION).await;
        helper.create_bucket(&bucket2, REGION).await;

        let content = b"default checksum s3 to s3";
        helper
            .put_object_with_additional_checksum(&bucket1, "copy.dat", content, "CRC64NVME")
            .await;

        let source = format!("s3://{}/copy.dat", bucket1);
        let target = format!("s3://{}/copy.dat", bucket2);

        for extra in [None, Some("--server-side-copy")] {
            let mut args = vec![
                "s3util",
                "cp",
                "--source-profile",
                "s3util-e2e-test",
                "--target-profile",
                "s3util-e2e-test",
            ];
            args.extend(extra);
            args.push(&source);
            args.push(&target);
            let stats = helper.cp_test_data(args).await;

            assert_no_problem(&stats);
            assert_eq!(stats.e_tag_verified, 1);
            assert_eq!(stats.checksum_verified, 1, "extra option: {extra:?}");

            let head = helper.head_object(&bucket2, "copy.dat", None).await;
            assert_eq!(
                head.checksum_crc64_nvme().unwrap(),
                TestHelper::compute_additional_checksum("CRC64NVME", content)
            );
        }

        helper.delete_bucket_with_cascade(&bucket1).await;
        helper.delete_bucket_with_cascade(&bucket2).await;
    }

    /// A source object with another algorithm has no CRC64NVME checksum to compare with:
    /// it is copied without additional checksum verification, and without a warning. The
    /// target object still gets its CRC64NVME checksum.
    #[tokio::test]
    async fn s3_to_s3_source_without_crc64nvme_is_copied_without_warning() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let bucket1 = TestHelper::generate_bucket_name();
        let bucket2 = TestHelper::generate_bucket_name();
        helper.create_bucket(&bucket1, REGION).await;
        helper.create_bucket(&bucket2, REGION).await;

        let content = b"default checksum source with sha256";
        helper
            .put_object_with_additional_checksum(&bucket1, "sha256.dat", content, "SHA256")
            .await;

        let source = format!("s3://{}/sha256.dat", bucket1);
        let target = format!("s3://{}/sha256.dat", bucket2);
        let stats = helper
            .cp_test_data(vec![
                "s3util",
                "cp",
                "--source-profile",
                "s3util-e2e-test",
                "--target-profile",
                "s3util-e2e-test",
                &source,
                &target,
            ])
            .await;

        assert_no_problem(&stats);
        assert_eq!(stats.e_tag_verified, 1);
        assert_eq!(stats.checksum_verified, 0);

        let head = helper.head_object(&bucket2, "sha256.dat", None).await;
        assert_eq!(
            head.checksum_crc64_nvme().unwrap(),
            TestHelper::compute_additional_checksum("CRC64NVME", content)
        );

        helper.delete_bucket_with_cascade(&bucket1).await;
        helper.delete_bucket_with_cascade(&bucket2).await;
    }

    // ---------------------------------------------------------------
    // mv (the released binary, including the custom endpoint detection)
    // ---------------------------------------------------------------

    #[tokio::test]
    async fn mv_local_to_s3_uses_crc64nvme_by_default() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let bucket = TestHelper::generate_bucket_name();
        helper.create_bucket(&bucket, REGION).await;

        let local_dir = TestHelper::create_temp_dir();
        let content = b"default checksum mv local to s3";
        let test_file = TestHelper::create_test_file(&local_dir, "mv.dat", content);
        let target = format!("s3://{}/mv.dat", bucket);

        let output = run_s3util(&[
            "mv",
            "--target-profile",
            "s3util-e2e-test",
            test_file.to_str().unwrap(),
            &target,
        ]);

        assert_eq!(
            output.status.code(),
            Some(EXIT_CODE_SUCCESS),
            "stdout={}, stderr={}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
        );
        assert!(!TestHelper::is_file_exist(test_file.to_str().unwrap()));

        let head = helper.head_object(&bucket, "mv.dat", None).await;
        assert_eq!(
            head.checksum_crc64_nvme().unwrap(),
            TestHelper::compute_additional_checksum("CRC64NVME", content)
        );

        helper.delete_bucket_with_cascade(&bucket).await;
        let _ = std::fs::remove_dir_all(&local_dir);
    }

    #[tokio::test]
    async fn mv_s3_to_s3_uses_crc64nvme_by_default() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let bucket1 = TestHelper::generate_bucket_name();
        let bucket2 = TestHelper::generate_bucket_name();
        helper.create_bucket(&bucket1, REGION).await;
        helper.create_bucket(&bucket2, REGION).await;

        let content = b"default checksum mv s3 to s3";
        helper
            .put_object_with_additional_checksum(&bucket1, "mv.dat", content, "SHA256")
            .await;

        let source = format!("s3://{}/mv.dat", bucket1);
        let target = format!("s3://{}/mv.dat", bucket2);
        let output = run_s3util(&[
            "mv",
            "--source-profile",
            "s3util-e2e-test",
            "--target-profile",
            "s3util-e2e-test",
            &source,
            &target,
        ]);

        // The source has no CRC64NVME checksum: that is not a warning, so the source
        // is deleted.
        assert_eq!(
            output.status.code(),
            Some(EXIT_CODE_SUCCESS),
            "stdout={}, stderr={}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
        );
        assert!(!helper.is_object_exist(&bucket1, "mv.dat", None).await);

        let head = helper.head_object(&bucket2, "mv.dat", None).await;
        assert_eq!(
            head.checksum_crc64_nvme().unwrap(),
            TestHelper::compute_additional_checksum("CRC64NVME", content)
        );

        helper.delete_bucket_with_cascade(&bucket1).await;
        helper.delete_bucket_with_cascade(&bucket2).await;
    }
}
