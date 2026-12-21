#![cfg(e2e_test)]
#[cfg(test)]
mod common;

#[cfg(test)]
mod tests {
    use common::*;

    use super::*;

    #[tokio::test]
    async fn local_to_s3_special_chars_unicode() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let bucket = TestHelper::generate_bucket_name();
        helper.create_bucket(&bucket, REGION).await;

        let local_dir = TestHelper::create_temp_dir();
        let test_file =
            TestHelper::create_test_file(&local_dir, "unicode_file.txt", b"unicode content");

        let key = "dir/\u{2603}\u{2603}\u{1F46A}";
        let target = format!("s3://{}/{}", bucket, key);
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

        assert_eq!(stats.sync_complete, 1);
        assert_eq!(stats.sync_error, 0);
        assert_eq!(stats.sync_warning, 0);
        assert_eq!(stats.e_tag_verified, 1);
        assert_eq!(stats.checksum_verified, 0);

        assert!(helper.is_object_exist(&bucket, key, None).await);

        helper.delete_bucket_with_cascade(&bucket).await;
        let _ = std::fs::remove_dir_all(&local_dir);
    }

    #[tokio::test]
    async fn local_to_s3_special_chars_plus_signs() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let bucket = TestHelper::generate_bucket_name();
        helper.create_bucket(&bucket, REGION).await;

        let local_dir = TestHelper::create_temp_dir();
        let test_file =
            TestHelper::create_test_file(&local_dir, "plus_file.txt", b"plus signs content");

        let key = "dir/c++test_file";
        let target = format!("s3://{}/{}", bucket, key);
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

        assert_eq!(stats.sync_complete, 1);
        assert_eq!(stats.sync_error, 0);
        assert_eq!(stats.sync_warning, 0);
        assert_eq!(stats.e_tag_verified, 1);
        assert_eq!(stats.checksum_verified, 0);

        assert!(helper.is_object_exist(&bucket, key, None).await);

        helper.delete_bucket_with_cascade(&bucket).await;
        let _ = std::fs::remove_dir_all(&local_dir);
    }

    #[tokio::test]
    async fn s3_to_local_special_chars_unicode() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let bucket = TestHelper::generate_bucket_name();
        helper.create_bucket(&bucket, REGION).await;

        let key = "special/\u{2603}\u{2603}\u{1F46A}";
        let test_content = b"unicode content test";
        helper.put_object(&bucket, key, test_content.to_vec()).await;

        let local_dir = TestHelper::create_temp_dir();
        let local_file = local_dir.join("unicode_downloaded.txt");

        let source = format!("s3://{}/{}", bucket, key);
        let stats = helper
            .cp_test_data(vec![
                "s3util",
                "cp",
                "--disable-default-checksum",
                "--source-profile",
                "s3util-e2e-test",
                &source,
                local_file.to_str().unwrap(),
            ])
            .await;

        assert_eq!(stats.sync_complete, 1);
        assert_eq!(stats.sync_error, 0);
        assert_eq!(stats.sync_warning, 0);
        assert_eq!(stats.e_tag_verified, 1);
        assert_eq!(stats.checksum_verified, 0);

        assert!(local_file.exists());
        let content = std::fs::read(&local_file).unwrap();
        assert_eq!(content, test_content);

        helper.delete_bucket_with_cascade(&bucket).await;
        let _ = std::fs::remove_dir_all(&local_dir);
    }

    // '?' and '#' are ordinary key characters, and percent escapes are not decoded:
    // the key is used exactly as given, in every transfer direction.
    #[tokio::test]
    async fn question_mark_hash_and_percent_in_key_are_literal() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let bucket1 = TestHelper::generate_bucket_name();
        let bucket2 = TestHelper::generate_bucket_name();
        helper.create_bucket(&bucket1, REGION).await;
        helper.create_bucket(&bucket2, REGION).await;

        let key = "dir/data#old?x%20y";
        let test_content = b"literal key test";
        let local_dir = TestHelper::create_temp_dir();
        let test_file = TestHelper::create_test_file(&local_dir, "literal.txt", test_content);

        let path1 = format!("s3://{}/{}", bucket1, key);
        let path2 = format!("s3://{}/{}", bucket2, key);

        // local -> S3
        let stats = helper
            .cp_test_data(vec![
                "s3util",
                "cp",
                "--disable-default-checksum",
                "--target-profile",
                "s3util-e2e-test",
                test_file.to_str().unwrap(),
                &path1,
            ])
            .await;
        assert_eq!(stats.sync_complete, 1);
        assert_eq!(stats.sync_error, 0);
        assert_eq!(stats.sync_warning, 0);
        assert!(helper.is_object_exist(&bucket1, key, None).await);
        // Neither truncated at '#'/'?' nor percent-decoded.
        assert!(!helper.is_object_exist(&bucket1, "dir/data", None).await);
        assert!(!helper.is_object_exist(&bucket1, "dir/data#old", None).await);
        assert!(
            !helper
                .is_object_exist(&bucket1, "dir/data#old?x y", None)
                .await
        );

        // S3 -> S3, download and upload, then server-side copy
        for (extra_args, target_bucket, target_path) in [
            (vec![], &bucket2, path2.clone()),
            (
                vec!["--server-side-copy"],
                &bucket2,
                format!("{path2}#ssc?"),
            ),
        ] {
            let mut args = vec![
                "s3util",
                "cp",
                "--disable-default-checksum",
                "--source-profile",
                "s3util-e2e-test",
                "--target-profile",
                "s3util-e2e-test",
            ];
            args.extend(extra_args);
            args.push(&path1);
            args.push(&target_path);
            let stats = helper.cp_test_data(args).await;
            assert_eq!(stats.sync_complete, 1);
            assert_eq!(stats.sync_error, 0);
            assert_eq!(stats.sync_warning, 0);

            let target_key = target_path
                .strip_prefix(&format!("s3://{}/", target_bucket))
                .unwrap();
            helper
                .verify_object_content_md5(target_bucket, target_key, test_content)
                .await;
        }

        // S3 -> local
        let local_file = local_dir.join("literal_downloaded.txt");
        let stats = helper
            .cp_test_data(vec![
                "s3util",
                "cp",
                "--disable-default-checksum",
                "--source-profile",
                "s3util-e2e-test",
                &path2,
                local_file.to_str().unwrap(),
            ])
            .await;
        assert_eq!(stats.sync_complete, 1);
        assert_eq!(stats.sync_error, 0);
        assert_eq!(stats.sync_warning, 0);
        assert_eq!(std::fs::read(&local_file).unwrap(), test_content);

        helper.delete_bucket_with_cascade(&bucket1).await;
        helper.delete_bucket_with_cascade(&bucket2).await;
        let _ = std::fs::remove_dir_all(&local_dir);
    }

    #[tokio::test]
    async fn s3_to_s3_server_side_copy_special_chars() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let bucket1 = TestHelper::generate_bucket_name();
        let bucket2 = TestHelper::generate_bucket_name();
        helper.create_bucket(&bucket1, REGION).await;
        helper.create_bucket(&bucket2, REGION).await;

        let key = "dir/c++\u{2603}test";
        helper
            .put_object(&bucket1, key, b"special chars ssc test".to_vec())
            .await;

        let source = format!("s3://{}/{}", bucket1, key);
        let target = format!("s3://{}/{}", bucket2, key);
        let stats = helper
            .cp_test_data(vec![
                "s3util",
                "cp",
                "--disable-default-checksum",
                "--source-profile",
                "s3util-e2e-test",
                "--target-profile",
                "s3util-e2e-test",
                "--server-side-copy",
                &source,
                &target,
            ])
            .await;

        assert_eq!(stats.sync_complete, 1);
        assert_eq!(stats.sync_error, 0);
        assert_eq!(stats.sync_warning, 0);
        assert_eq!(stats.e_tag_verified, 1);
        assert_eq!(stats.checksum_verified, 0);

        assert!(helper.is_object_exist(&bucket2, key, None).await);

        helper.delete_bucket_with_cascade(&bucket1).await;
        helper.delete_bucket_with_cascade(&bucket2).await;
    }

    #[tokio::test]
    async fn s3_to_s3_download_upload_special_chars() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let bucket1 = TestHelper::generate_bucket_name();
        let bucket2 = TestHelper::generate_bucket_name();
        helper.create_bucket(&bucket1, REGION).await;
        helper.create_bucket(&bucket2, REGION).await;

        let key = "path/to/\u{2603}++data";
        let test_content = b"special chars dl-ul";
        helper
            .put_object(&bucket1, key, test_content.to_vec())
            .await;

        let source = format!("s3://{}/{}", bucket1, key);
        let target = format!("s3://{}/{}", bucket2, key);
        let stats = helper
            .cp_test_data(vec![
                "s3util",
                "cp",
                "--disable-default-checksum",
                "--source-profile",
                "s3util-e2e-test",
                "--target-profile",
                "s3util-e2e-test",
                &source,
                &target,
            ])
            .await;

        assert_eq!(stats.sync_complete, 1);
        assert_eq!(stats.sync_error, 0);
        assert_eq!(stats.sync_warning, 0);
        assert_eq!(stats.e_tag_verified, 1);
        assert_eq!(stats.checksum_verified, 0);

        let get_output = helper.get_object(&bucket2, key, None).await;
        let body = get_output
            .body
            .collect()
            .await
            .unwrap()
            .into_bytes()
            .to_vec();
        assert_eq!(body, test_content);

        helper.delete_bucket_with_cascade(&bucket1).await;
        helper.delete_bucket_with_cascade(&bucket2).await;
    }

    #[tokio::test]
    async fn local_to_s3_special_chars_multipart() {
        TestHelper::init_dummy_tracing_subscriber();

        let helper = TestHelper::new().await;
        let bucket = TestHelper::generate_bucket_name();
        helper.create_bucket(&bucket, REGION).await;

        let local_dir = TestHelper::create_temp_dir();
        let file_size = 9 * 1024 * 1024;
        TestHelper::create_sized_file(&local_dir, "large_special.bin", file_size);
        let local_file = local_dir.join("large_special.bin");

        let key = "multipart/c++\u{2603}large";
        let target = format!("s3://{}/{}", bucket, key);
        let stats = helper
            .cp_test_data(vec![
                "s3util",
                "cp",
                "--disable-default-checksum",
                "--target-profile",
                "s3util-e2e-test",
                local_file.to_str().unwrap(),
                &target,
            ])
            .await;

        assert_eq!(stats.sync_complete, 1);
        assert_eq!(stats.sync_error, 0);
        assert_eq!(stats.sync_warning, 0);
        assert_eq!(stats.e_tag_verified, 1);
        assert_eq!(stats.checksum_verified, 0);

        let head = helper.head_object(&bucket, key, None).await;
        assert_eq!(head.content_length().unwrap(), file_size as i64);

        helper.delete_bucket_with_cascade(&bucket).await;
        let _ = std::fs::remove_dir_all(&local_dir);
    }
}
