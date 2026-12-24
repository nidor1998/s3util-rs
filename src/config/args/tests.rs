#[cfg(test)]
#[allow(clippy::module_inception)]
mod tests {
    use crate::config::Config;
    use crate::config::args::{Cli, Commands, build_config_from_args, parse_from_args};
    use crate::types::{S3Credentials, StoragePath};
    use aws_sdk_s3::types::ChecksumAlgorithm;

    fn args_with(source: &str, target: &str) -> Vec<String> {
        vec![
            "s3util".to_string(),
            "cp".to_string(),
            source.to_string(),
            target.to_string(),
        ]
    }

    fn args_with_extra(source: &str, target: &str, extra: &[&str]) -> Vec<String> {
        let mut args = args_with(source, target);
        for e in extra {
            args.push(e.to_string());
        }
        args
    }

    #[test]
    fn both_stdio_rejected() {
        let result = build_config_from_args(args_with("-", "-"));
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .contains("source and target cannot both be stdin/stdout")
        );
    }

    #[test]
    fn both_local_rejected() {
        let result = build_config_from_args(args_with("/tmp/source", "/tmp/target"));
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("both be local"));
    }

    #[test]
    fn check_at_least_one_s3_or_stdio_rejects_both_local_direct() {
        // check_at_least_one_s3_or_stdio is normally preempted by
        // check_both_local in the validation chain, so the NO_S3_STORAGE
        // branch is defensive. Call the method directly on a CpArgs with
        // two local paths to exercise that branch.
        let cli = parse_from_args(args_with("/tmp/a", "/tmp/b")).unwrap();
        let Commands::Cp(cp_args) = cli.command else {
            panic!("expected Cp variant");
        };
        let err = cp_args.check_at_least_one_s3_or_stdio().unwrap_err();
        assert!(
            err.contains("either SOURCE or TARGET must be s3://"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn server_side_copy_requires_both_s3() {
        let result = build_config_from_args(args_with_extra(
            "/tmp/source",
            "s3://my-bucket/prefix",
            &["--server-side-copy"],
        ));
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .contains("--server-side-copy, both source and target must be s3://")
        );
    }

    #[test]
    fn stdio_incompatible_with_server_side_copy() {
        let result = build_config_from_args(args_with_extra(
            "-",
            "s3://my-bucket/prefix",
            &["--server-side-copy"],
        ));
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .contains("incompatible with --server-side-copy")
        );
    }

    #[test]
    fn version_id_requires_s3_source() {
        let result = build_config_from_args(args_with_extra(
            "/tmp/source",
            "s3://my-bucket/prefix",
            &["--source-version-id", "abc123"],
        ));
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .contains("--source-version-id, source must be s3://")
        );
    }

    #[test]
    fn valid_local_to_s3() {
        let result = build_config_from_args(args_with("/tmp", "s3://my-bucket/prefix"));
        assert!(result.is_ok());
    }

    #[test]
    fn valid_s3_to_local() {
        let result = build_config_from_args(args_with("s3://my-bucket/prefix", "/tmp"));
        assert!(result.is_ok());
    }

    #[test]
    fn valid_stdio_to_s3() {
        let result = build_config_from_args(args_with("-", "s3://my-bucket/key"));
        assert!(result.is_ok());
        let config = result.unwrap();
        assert!(config.is_stdio_source);
        assert!(!config.is_stdio_target);
    }

    #[test]
    fn valid_s3_to_stdio() {
        let result = build_config_from_args(args_with("s3://my-bucket/key", "-"));
        assert!(result.is_ok());
        let config = result.unwrap();
        assert!(!config.is_stdio_source);
        assert!(config.is_stdio_target);
    }

    #[test]
    fn rate_limit_bandwidth_parsed_mib() {
        let result = build_config_from_args(args_with_extra(
            "/tmp/source",
            "s3://my-bucket/key",
            &["--rate-limit-bandwidth", "10MiB"],
        ));
        assert!(result.is_ok());
        assert_eq!(result.unwrap().rate_limit_bandwidth, Some(10 * 1024 * 1024),);
    }

    #[test]
    fn rate_limit_bandwidth_below_min_rejected() {
        let result = build_config_from_args(args_with_extra(
            "/tmp/source",
            "s3://my-bucket/key",
            &["--rate-limit-bandwidth", "512KiB"],
        ));
        assert!(result.is_err());
    }

    #[test]
    fn rate_limit_defaults_none() {
        let result = build_config_from_args(args_with("/tmp/source", "s3://my-bucket/key"));
        assert!(result.is_ok());
        let config = result.unwrap();
        assert_eq!(config.rate_limit_bandwidth, None);
    }

    #[test]
    fn storage_class_requires_s3_target() {
        let result = build_config_from_args(args_with_extra(
            "s3://b/k",
            "/tmp/dst",
            &["--storage-class", "STANDARD"],
        ));
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .contains("--storage-class, target storage must be s3://")
        );
    }

    #[test]
    fn storage_credentials_rejected_on_local_source() {
        let result = build_config_from_args(args_with_extra(
            "/tmp/src",
            "s3://b/k",
            &["--source-profile", "p"],
        ));
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .contains("no source credential required")
        );
    }

    #[test]
    fn storage_credentials_rejected_on_local_target() {
        let result = build_config_from_args(args_with_extra(
            "s3://b/k",
            "/tmp/dst",
            &["--target-profile", "p"],
        ));
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .contains("no target credential required")
        );
    }

    #[test]
    fn sse_requires_s3_target() {
        let result = build_config_from_args(args_with_extra(
            "s3://b/k",
            "/tmp/dst",
            &["--sse", "AES256"],
        ));
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .contains("--sse/--sse-kms-key-id, target storage must be s3://")
        );
    }

    #[test]
    fn sse_kms_key_id_requires_aws_kms_sse() {
        let result = build_config_from_args(args_with_extra(
            "/tmp/src",
            "s3://b/k",
            &["--sse", "AES256", "--sse-kms-key-id", "alias/my-key"],
        ));
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .contains("--sse-kms-key-id must be used with --sse aws:kms")
        );
    }

    #[test]
    fn sse_c_requires_s3_source() {
        let result = build_config_from_args(args_with_extra(
            "/tmp/src",
            "s3://b/k",
            &[
                "--source-sse-c",
                "AES256",
                "--source-sse-c-key",
                "MDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDA=",
                "--source-sse-c-key-md5",
                "zZ5FnqcIqUjVwvWmyog4zw==",
            ],
        ));
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .contains("--source-sse-c/--target-sse-c, remote storage must be s3://")
        );
    }

    #[test]
    fn sse_c_requires_s3_target() {
        let result = build_config_from_args(args_with_extra(
            "s3://b/k",
            "/tmp/dst",
            &[
                "--target-sse-c",
                "AES256",
                "--target-sse-c-key",
                "MDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDA=",
                "--target-sse-c-key-md5",
                "zZ5FnqcIqUjVwvWmyog4zw==",
            ],
        ));
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .contains("--source-sse-c/--target-sse-c, remote storage must be s3://")
        );
    }

    #[test]
    fn acl_requires_s3_target() {
        let result = build_config_from_args(args_with_extra(
            "s3://b/k",
            "/tmp/dst",
            &["--acl", "private"],
        ));
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .contains("--acl, target storage must be s3://")
        );
    }

    #[test]
    fn additional_checksum_algorithm_requires_s3_target() {
        let result = build_config_from_args(args_with_extra(
            "s3://b/k",
            "/tmp/dst",
            &["--additional-checksum-algorithm", "SHA1"],
        ));
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .contains("--additional-checksum-algorithm, target storage must be s3://")
        );
    }

    #[test]
    fn enable_additional_checksum_requires_s3_source() {
        let result = build_config_from_args(args_with_extra(
            "/tmp/src",
            "s3://b/k",
            &["--enable-additional-checksum"],
        ));
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .contains("--enable-additional-checksum, source storage must be s3://")
        );
    }

    #[test]
    fn auto_chunksize_requires_s3_source() {
        let result = build_config_from_args(args_with_extra(
            "/tmp/src",
            "s3://b/k",
            &["--auto-chunksize"],
        ));
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .contains("--auto-chunksize, source storage must be s3://")
        );
    }

    #[test]
    fn metadata_option_requires_s3_target() {
        let result = build_config_from_args(args_with_extra(
            "s3://b/k",
            "/tmp/dst",
            &["--cache-control", "no-cache"],
        ));
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .contains("metadata related option, target storage must be s3://")
        );
    }

    #[test]
    fn source_endpoint_url_requires_s3_source() {
        let result = build_config_from_args(args_with_extra(
            "/tmp/src",
            "s3://b/k",
            &["--source-endpoint-url", "http://localhost:9000"],
        ));
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .contains("--source-endpoint-url, source storage must be s3://")
        );
    }

    #[test]
    fn target_endpoint_url_requires_s3_target() {
        let result = build_config_from_args(args_with_extra(
            "s3://b/k",
            "/tmp/dst",
            &["--target-endpoint-url", "http://localhost:9000"],
        ));
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .contains("--target-endpoint-url, target storage must be s3://")
        );
    }

    #[test]
    fn disable_payload_signing_requires_s3_target() {
        let result = build_config_from_args(args_with_extra(
            "s3://b/k",
            "/tmp/dst",
            &["--disable-payload-signing"],
        ));
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .contains("--disable-payload-signing, target storage must be s3://")
        );
    }

    #[test]
    fn if_none_match_requires_s3_target() {
        for target in ["/tmp/dst", "-"] {
            let result =
                build_config_from_args(args_with_extra("s3://b/k", target, &["--if-none-match"]));
            assert!(
                result
                    .unwrap_err()
                    .contains("--if-none-match, target storage must be s3://"),
                "target: {target}"
            );
        }
    }

    #[test]
    fn if_none_match_is_accepted_for_s3_target() {
        let result = build_config_from_args(args_with_extra(
            "/tmp/src",
            "s3://b/k",
            &["--if-none-match"],
        ));
        assert!(result.unwrap().if_none_match);
    }

    #[test]
    fn metadata_requires_s3_target() {
        let result = build_config_from_args(args_with_extra(
            "s3://b/k",
            "/tmp/dst",
            &["--metadata", "key1=value1"],
        ));
        assert!(
            result
                .unwrap_err()
                .contains("metadata related option, target storage must be s3://")
        );
    }

    #[test]
    fn disable_content_md5_header_requires_s3_target() {
        let result = build_config_from_args(args_with_extra(
            "s3://b/k",
            "/tmp/dst",
            &["--disable-content-md5-header"],
        ));
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .contains("--disable-content-md5-header, target storage must be s3://")
        );
    }

    #[test]
    fn full_object_checksum_requires_s3_target() {
        let result = build_config_from_args(args_with_extra(
            "s3://b/k",
            "/tmp/dst",
            &["--full-object-checksum"],
        ));
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .contains("--full-object-checksum, target storage must be s3://")
        );
    }

    #[test]
    fn full_object_checksum_rejects_sha1() {
        let result = build_config_from_args(args_with_extra(
            "/tmp/src",
            "s3://b/k",
            &[
                "--full-object-checksum",
                "--additional-checksum-algorithm",
                "SHA1",
            ],
        ));
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .contains("Only CRC32/CRC32C/CRC64NVME supports full object checksum")
        );
    }

    #[test]
    fn full_object_checksum_accepts_crc32() {
        // Positive case: --full-object-checksum + CRC32 must build successfully,
        // exercising the CRC-only allow-list (CRC32/CRC32C/CRC64NVME pass).
        let result = build_config_from_args(args_with_extra(
            "/tmp/src",
            "s3://b/k",
            &[
                "--full-object-checksum",
                "--additional-checksum-algorithm",
                "CRC32",
            ],
        ));
        assert!(result.is_ok(), "{:?}", result.err());
    }

    #[test]
    fn full_object_checksum_accepts_crc32c() {
        let result = build_config_from_args(args_with_extra(
            "/tmp/src",
            "s3://b/k",
            &[
                "--full-object-checksum",
                "--additional-checksum-algorithm",
                "CRC32C",
            ],
        ));
        assert!(result.is_ok(), "{:?}", result.err());
    }

    #[test]
    fn full_object_checksum_accepts_crc64nvme() {
        let result = build_config_from_args(args_with_extra(
            "/tmp/src",
            "s3://b/k",
            &[
                "--full-object-checksum",
                "--additional-checksum-algorithm",
                "CRC64NVME",
            ],
        ));
        assert!(result.is_ok(), "{:?}", result.err());
    }

    #[test]
    fn full_object_checksum_rejects_sha256() {
        let result = build_config_from_args(args_with_extra(
            "/tmp/src",
            "s3://b/k",
            &[
                "--full-object-checksum",
                "--additional-checksum-algorithm",
                "SHA256",
            ],
        ));
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .contains("Only CRC32/CRC32C/CRC64NVME supports full object checksum")
        );
    }

    #[test]
    fn full_object_checksum_rejects_every_hash_algorithm() {
        // Only the CRC family has a full object checksum type.
        for algorithm in ["SHA512", "MD5", "XXHASH128", "XXHASH3", "XXHASH64"] {
            let result = build_config_from_args(args_with_extra(
                "/tmp/src",
                "s3://b/k",
                &[
                    "--full-object-checksum",
                    "--additional-checksum-algorithm",
                    algorithm,
                ],
            ));
            assert!(result.is_err(), "{algorithm} must be rejected");
            assert!(
                result
                    .unwrap_err()
                    .contains("Only CRC32/CRC32C/CRC64NVME supports full object checksum"),
                "{algorithm}"
            );
        }
    }

    #[test]
    fn additional_checksum_algorithm_builds_every_algorithm() {
        for (value, expected) in [
            ("CRC32", ChecksumAlgorithm::Crc32),
            ("CRC32C", ChecksumAlgorithm::Crc32C),
            ("CRC64NVME", ChecksumAlgorithm::Crc64Nvme),
            ("SHA1", ChecksumAlgorithm::Sha1),
            ("SHA256", ChecksumAlgorithm::Sha256),
            ("SHA512", ChecksumAlgorithm::Sha512),
            ("MD5", ChecksumAlgorithm::Md5),
            ("XXHASH128", ChecksumAlgorithm::Xxhash128),
            ("XXHASH3", ChecksumAlgorithm::Xxhash3),
            ("XXHASH64", ChecksumAlgorithm::Xxhash64),
        ] {
            let config = build_config_from_args(args_with_extra(
                "/tmp/src",
                "s3://b/k",
                &["--additional-checksum-algorithm", value],
            ))
            .unwrap();
            assert_eq!(
                config.additional_checksum_algorithm,
                Some(expected.clone()),
                "{value}"
            );
            // Only CRC64NVME forces the full object checksum.
            assert_eq!(
                config.full_object_checksum,
                expected == ChecksumAlgorithm::Crc64Nvme,
                "{value}"
            );
        }
    }

    #[test]
    fn additional_checksum_algorithm_rejects_unknown_value() {
        for value in ["SHA3", "md5", "XXHASH32"] {
            let result = parse_from_args(args_with_extra(
                "/tmp/src",
                "s3://b/k",
                &["--additional-checksum-algorithm", value],
            ));
            assert!(result.is_err(), "{value} must be rejected");
        }
    }

    // The valid choices are written out twice: in the `--help` text of
    // `--additional-checksum-algorithm` and in the parser's error message.
    // Both lists must be the same, and must match what the parser accepts.
    #[test]
    fn additional_checksum_algorithm_help_lists_exactly_the_parser_choices() {
        use crate::config::args::value_parser::checksum_algorithm::parse_checksum_algorithm;
        use clap::CommandFactory;

        fn split_choices(list: &str) -> Vec<String> {
            list.split('|').map(|c| c.trim().to_string()).collect()
        }

        // The list in the parser's error message: "... valid choices: A | B ."
        let parser_error = parse_checksum_algorithm("").unwrap_err();
        let parser_choices = split_choices(
            parser_error
                .split_once("valid choices:")
                .expect("parser error must list the valid choices")
                .1
                .trim()
                .trim_end_matches('.'),
        );

        fn check(cmd: &clap::Command, path: &str, parser_choices: &[String], checked: &mut usize) {
            for arg in cmd.get_arguments() {
                if arg.get_id().as_str() != "additional_checksum_algorithm" {
                    continue;
                }
                *checked += 1;
                let long_help = arg
                    .get_long_help()
                    .unwrap_or_else(|| {
                        panic!("{path}: --additional-checksum-algorithm has no long help")
                    })
                    .to_string();
                let help_choices = split_choices(
                    long_help
                        .lines()
                        .find_map(|line| line.trim().strip_prefix("Valid choices:"))
                        .unwrap_or_else(|| {
                            panic!("{path}: help must list the valid choices: {long_help}")
                        }),
                );

                assert_eq!(
                    help_choices, parser_choices,
                    "{path}: --help and the parser error list different choices"
                );
                for choice in &help_choices {
                    assert!(
                        parse_checksum_algorithm(choice).is_ok(),
                        "{path}: --help lists {choice}, but the parser rejects it"
                    );
                }
                for algo in ChecksumAlgorithm::values() {
                    assert!(
                        help_choices.iter().any(|c| c == algo),
                        "{path}: the parser accepts {algo}, but --help does not list it"
                    );
                }
            }
            for sub in cmd.get_subcommands() {
                check(
                    sub,
                    &format!("{path} {}", sub.get_name()),
                    parser_choices,
                    checked,
                );
            }
        }

        let cmd = Cli::command();
        let mut checked = 0;
        check(&cmd, cmd.get_name(), &parser_choices, &mut checked);
        // At least `cp` and `mv` take the option; zero means the walk went wrong.
        assert!(
            checked >= 2,
            "found --additional-checksum-algorithm on only {checked} subcommand(s)"
        );
    }

    #[test]
    fn source_accelerate_requires_s3_source() {
        let result = build_config_from_args(args_with_extra(
            "/tmp/src",
            "s3://b/k",
            &["--source-accelerate"],
        ));
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .contains("--source-accelerate, source storage must be s3://")
        );
    }

    #[test]
    fn target_accelerate_requires_s3_target() {
        let result = build_config_from_args(args_with_extra(
            "s3://b/k",
            "/tmp/dst",
            &["--target-accelerate"],
        ));
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .contains("--target-accelerate, target storage must be s3://")
        );
    }

    #[test]
    fn source_request_payer_requires_s3_source() {
        let result = build_config_from_args(args_with_extra(
            "/tmp/src",
            "s3://b/k",
            &["--source-request-payer"],
        ));
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .contains("--source-request-payer, source storage must be s3://")
        );
    }

    #[test]
    fn target_request_payer_requires_s3_target() {
        let result = build_config_from_args(args_with_extra(
            "s3://b/k",
            "/tmp/dst",
            &["--target-request-payer"],
        ));
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .contains("--target-request-payer, target storage must be s3://")
        );
    }

    #[test]
    fn source_access_key_builds_credentials_variant() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("dst").to_string_lossy().to_string();
        let result = build_config_from_args(args_with_extra(
            "s3://src/k",
            &target,
            &[
                "--source-access-key",
                "AKIATEST",
                "--source-secret-access-key",
                "SECRET",
            ],
        ));
        let config = result.unwrap();
        match config.source_client_config.unwrap().credential {
            S3Credentials::Credentials { access_keys } => {
                assert_eq!(access_keys.access_key, "AKIATEST");
                assert_eq!(access_keys.secret_access_key, "SECRET");
                assert!(access_keys.session_token.is_none());
            }
            other => panic!("expected Credentials variant, got {:?}", other),
        }
    }

    #[test]
    fn target_access_key_builds_credentials_variant() {
        let result = build_config_from_args(args_with_extra(
            "/tmp/src",
            "s3://tgt/k",
            &[
                "--target-access-key",
                "AKIATGT",
                "--target-secret-access-key",
                "SECRET2",
            ],
        ));
        let config = result.unwrap();
        match config.target_client_config.unwrap().credential {
            S3Credentials::Credentials { access_keys } => {
                assert_eq!(access_keys.access_key, "AKIATGT");
                assert_eq!(access_keys.secret_access_key, "SECRET2");
                assert!(access_keys.session_token.is_none());
            }
            other => panic!("expected Credentials variant, got {:?}", other),
        }
    }

    #[test]
    fn missing_target_rejected() {
        let result = build_config_from_args(vec![
            "s3util".to_string(),
            "cp".to_string(),
            "s3://bucket/key".to_string(),
        ]);
        assert!(result.is_err());
    }

    #[test]
    fn missing_source_and_target_rejected() {
        let result = build_config_from_args(vec!["s3util".to_string(), "cp".to_string()]);
        assert!(result.is_err());
    }

    #[test]
    fn auto_complete_shell_allows_missing_source_and_target() {
        // Clap must accept --auto-complete-shell without source/target so
        // main.rs can short-circuit into completion generation before
        // Config::try_from runs.
        let result = parse_from_args(vec![
            "s3util".to_string(),
            "cp".to_string(),
            "--auto-complete-shell".to_string(),
            "bash".to_string(),
        ]);
        assert!(result.is_ok());
    }

    #[test]
    fn target_in_existing_directory_passes() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("out.bin").to_string_lossy().to_string();
        let result = build_config_from_args(args_with("s3://my-bucket/key", &target));
        assert!(result.is_ok(), "expected Ok, got {:?}", result.err());
    }

    #[test]
    fn target_inside_nonexistent_directory_rejected() {
        let target = format!(
            "/definitely/does/not/exist/abc123{}out.bin",
            std::path::MAIN_SEPARATOR
        );
        let result = build_config_from_args(args_with("s3://my-bucket/key", &target));
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(
            err.contains(crate::config::args::TARGET_LOCAL_DIRECTORY_DOES_NOT_EXIST_PREFIX),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn target_existing_directory_trailing_separator_passes() {
        let dir = tempfile::tempdir().unwrap();
        let target = format!(
            "{}{}",
            dir.path().to_string_lossy(),
            std::path::MAIN_SEPARATOR
        );
        let result = build_config_from_args(args_with("s3://my-bucket/key", &target));
        assert!(result.is_ok(), "{:?}", result.err());
    }

    #[test]
    fn target_nonexistent_directory_trailing_separator_rejected() {
        let target = format!(
            "/definitely/does/not/exist/abc123{}",
            std::path::MAIN_SEPARATOR
        );
        let result = build_config_from_args(args_with("s3://my-bucket/key", &target));
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(
            err.contains(crate::config::args::TARGET_LOCAL_DIRECTORY_DOES_NOT_EXIST_PREFIX),
            "unexpected error: {err}"
        );
    }

    /// Same as above but spelled with a forward slash rather than the platform
    /// separator. Windows accepts `/` as a separator and the storage layer treats
    /// a trailing `/` as a directory on every platform, so validation must too —
    /// otherwise `out/` is validated as a file, resolved to the literal key
    /// `out/`, and then silently written as nothing (and `mv` deletes the source).
    #[test]
    fn target_nonexistent_directory_forward_slash_rejected_on_every_platform() {
        let result = build_config_from_args(args_with(
            "s3://my-bucket/key",
            "/definitely/does/not/exist/abc123/",
        ));
        assert!(
            result.is_err(),
            "a forward-slash directory target that does not exist must be rejected"
        );
        let err = result.unwrap_err();
        assert!(
            err.contains(crate::config::args::TARGET_LOCAL_DIRECTORY_DOES_NOT_EXIST_PREFIX),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn target_existing_directory_forward_slash_passes_on_every_platform() {
        let dir = tempfile::tempdir().unwrap();
        let target = format!("{}/", dir.path().to_string_lossy());
        let result = build_config_from_args(args_with("s3://my-bucket/key", &target));
        assert!(result.is_ok(), "{:?}", result.err());
    }

    #[test]
    fn target_existing_directory_no_trailing_separator_passes() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().to_string_lossy().to_string();
        let result = build_config_from_args(args_with("s3://my-bucket/key", &target));
        assert!(result.is_ok(), "{:?}", result.err());
    }

    #[test]
    fn target_relative_filename_no_parent_passes() {
        // Bare filename → parent is "" → treated as cwd → check skipped.
        let result = build_config_from_args(args_with("s3://my-bucket/key", "out.bin"));
        assert!(result.is_ok(), "{:?}", result.err());
    }

    #[test]
    fn target_root_separator_alone_passes() {
        // Degenerate input "/": ends with separator, pops to empty string,
        // which short-circuits to Ok before any try_exists call. Verifies
        // the early-return guard for the root directory.
        if cfg!(unix) {
            let result = build_config_from_args(args_with("s3://my-bucket/key", "/"));
            assert!(result.is_ok(), "{:?}", result.err());
        }
    }

    #[test]
    fn target_s3_skips_directory_check() {
        // S3→S3 transfer — local directory logic not exercised.
        let result = build_config_from_args(args_with("s3://src-bucket/k", "s3://dst-bucket/k"));
        assert!(result.is_ok(), "{:?}", result.err());
    }

    #[test]
    fn target_stdio_skips_directory_check() {
        // Stdio target (`-`) — local directory logic not exercised.
        let result = build_config_from_args(args_with("s3://my-bucket/key", "-"));
        assert!(result.is_ok(), "{:?}", result.err());
    }

    #[test]
    fn target_parent_dir_slash_accepted_when_parent_exists() {
        // Regression guard for the user-reported command:
        // `s3util cp s3://bucket/key ../` must pass arg validation.
        // `..` (parent of CWD) is a real directory on every platform we
        // run on; the defer branch previously short-circuited this —
        // now the standard existence check handles it uniformly.
        let result = build_config_from_args(args_with("s3://my-bucket/key", "../"));
        assert!(result.is_ok(), "{:?}", result.err());
    }

    #[test]
    fn source_s3_url_trailing_slash_rejected() {
        let result = build_config_from_args(args_with("s3://b/dir/", "/tmp/dst"));
        let err = result.unwrap_err();
        assert!(err.contains("URL ending in '/'"), "unexpected error: {err}");
    }

    #[test]
    fn source_s3_url_trailing_dot_rejected() {
        let result = build_config_from_args(args_with("s3://b/foo/.", "/tmp/dst"));
        let err = result.unwrap_err();
        assert!(
            err.contains("invalid final segment"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn source_s3_url_trailing_dotdot_rejected() {
        let result = build_config_from_args(args_with("s3://b/foo/..", "/tmp/dst"));
        let err = result.unwrap_err();
        assert!(
            err.contains("invalid final segment"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn source_s3_url_bare_dot_rejected() {
        let result = build_config_from_args(args_with("s3://b/.", "/tmp/dst"));
        let err = result.unwrap_err();
        assert!(
            err.contains("invalid final segment"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn source_s3_url_bare_dotdot_rejected() {
        let result = build_config_from_args(args_with("s3://b/..", "/tmp/dst"));
        let err = result.unwrap_err();
        assert!(
            err.contains("invalid final segment"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn source_s3_url_mid_path_dotdot_accepted() {
        let tmp = tempfile::tempdir().unwrap();
        let dst = tmp.path().to_string_lossy().to_string();
        let result = build_config_from_args(args_with("s3://b/foo/../etc/passwd", &dst));
        assert!(result.is_ok(), "{:?}", result.err());
    }

    #[test]
    fn source_s3_url_filename_ending_in_dot_accepted() {
        // `foo.` is a legitimate filename ending in `.` (not a path
        // segment equal to `.`). Raw `ends_with("/.")` does NOT match.
        let tmp = tempfile::tempdir().unwrap();
        let dst = tmp.path().to_string_lossy().to_string();
        let result = build_config_from_args(args_with("s3://b/foo.", &dst));
        assert!(result.is_ok(), "{:?}", result.err());
    }

    #[test]
    fn source_no_sign_request_produces_no_sign_request_credential() {
        let tmp = tempfile::tempdir().unwrap();
        let dst = tmp.path().join("out").to_string_lossy().to_string();
        let config = build_config_from_args(args_with_extra(
            "s3://public-bucket/key",
            &dst,
            &["--source-no-sign-request"],
        ))
        .unwrap();

        let source_credential = config.source_client_config.unwrap().credential;
        assert!(
            matches!(source_credential, S3Credentials::NoSignRequest),
            "expected NoSignRequest, got {source_credential:?}"
        );
    }

    #[test]
    fn source_no_sign_request_conflicts_with_source_profile() {
        let err = build_config_from_args(args_with_extra(
            "s3://b/k",
            "/tmp/out",
            &["--source-no-sign-request", "--source-profile", "myprofile"],
        ))
        .unwrap_err();
        assert!(
            err.contains("cannot be used with"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn source_no_sign_request_conflicts_with_source_access_key() {
        let err = build_config_from_args(args_with_extra(
            "s3://b/k",
            "/tmp/out",
            &[
                "--source-no-sign-request",
                "--source-access-key",
                "AKIA...",
                "--source-secret-access-key",
                "secret",
            ],
        ))
        .unwrap_err();
        assert!(
            err.contains("cannot be used with"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn source_no_sign_request_conflicts_with_source_session_token() {
        let err = build_config_from_args(args_with_extra(
            "s3://b/k",
            "/tmp/out",
            &[
                "--source-no-sign-request",
                "--source-access-key",
                "AKIA...",
                "--source-secret-access-key",
                "secret",
                "--source-session-token",
                "token",
            ],
        ))
        .unwrap_err();
        assert!(
            err.contains("cannot be used with"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn source_no_sign_request_conflicts_with_source_request_payer() {
        let err = build_config_from_args(args_with_extra(
            "s3://b/k",
            "/tmp/out",
            &["--source-no-sign-request", "--source-request-payer"],
        ))
        .unwrap_err();
        assert!(
            err.contains("cannot be used with"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn source_no_sign_request_requires_s3_source() {
        // Local source + --source-no-sign-request is nonsensical; reject at
        // parse-time with a clear message (mirrors --source-endpoint-url).
        let err = build_config_from_args(args_with_extra(
            "/tmp/local-source",
            "s3://my-bucket/key",
            &["--source-no-sign-request"],
        ))
        .unwrap_err();
        assert!(
            err.contains("--source-no-sign-request, source must be s3://"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn source_no_sign_request_rejects_stdio_source() {
        // `is_source_s3()` returns false for Stdio just as it does for Local;
        // the guard should apply uniformly. Target must be S3 so we don't trip
        // the "both stdio" check first.
        let err = build_config_from_args(args_with_extra(
            "-",
            "s3://my-bucket/key",
            &["--source-no-sign-request"],
        ))
        .unwrap_err();
        assert!(
            err.contains("--source-no-sign-request, source must be s3://"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn mv_parses_with_local_to_s3() {
        let cli = parse_from_args(vec!["s3util", "mv", "/tmp/a", "s3://b/k"]).unwrap();
        let Commands::Mv(mv_args) = cli.command else {
            panic!("expected Mv variant");
        };
        let config = Config::try_from(mv_args).unwrap();
        assert!(matches!(config.source, StoragePath::Local(_)));
        assert!(matches!(config.target, StoragePath::S3 { .. }));
        assert!(!config.no_fail_on_verify_error);
    }

    #[test]
    fn mv_no_fail_on_verify_error_default_false() {
        let cli = parse_from_args(vec!["s3util", "mv", "/tmp/a", "s3://b/k"]).unwrap();
        let Commands::Mv(mv_args) = cli.command else {
            panic!("expected Mv variant");
        };
        let config = Config::try_from(mv_args).unwrap();
        assert!(!config.no_fail_on_verify_error);
    }

    #[test]
    fn mv_no_fail_on_verify_error_can_be_set() {
        let cli = parse_from_args(vec![
            "s3util",
            "mv",
            "--no-fail-on-verify-error",
            "/tmp/a",
            "s3://b/k",
        ])
        .unwrap();
        let Commands::Mv(mv_args) = cli.command else {
            panic!("expected Mv variant");
        };
        let config = Config::try_from(mv_args).unwrap();
        assert!(config.no_fail_on_verify_error);
    }

    #[test]
    fn mv_rejects_stdio_source() {
        let cli = parse_from_args(vec!["s3util", "mv", "-", "s3://b/k"]).unwrap();
        let Commands::Mv(mv_args) = cli.command else {
            panic!("expected Mv variant");
        };
        let err = Config::try_from(mv_args).unwrap_err();
        assert!(
            err.contains("stdin/stdout (-) is not supported by mv"),
            "actual: {err}"
        );
    }

    #[test]
    fn mv_rejects_stdio_target() {
        let cli = parse_from_args(vec!["s3util", "mv", "s3://b/k", "-"]).unwrap();
        let Commands::Mv(mv_args) = cli.command else {
            panic!("expected Mv variant");
        };
        let err = Config::try_from(mv_args).unwrap_err();
        assert!(
            err.contains("stdin/stdout (-) is not supported by mv"),
            "actual: {err}"
        );
    }

    #[test]
    fn mv_rejects_both_local() {
        let cli = parse_from_args(vec!["s3util", "mv", "/tmp/a", "/tmp/b"]).unwrap();
        let Commands::Mv(mv_args) = cli.command else {
            panic!("expected Mv variant");
        };
        let err = Config::try_from(mv_args).unwrap_err();
        assert!(err.contains("source and target cannot both be local"));
    }

    #[test]
    fn mv_inherits_storage_class_validation() {
        let cli = parse_from_args(vec![
            "s3util",
            "mv",
            "--storage-class",
            "STANDARD",
            "s3://b/k",
            "/tmp/a",
        ])
        .unwrap();
        let Commands::Mv(mv_args) = cli.command else {
            panic!("expected Mv variant");
        };
        let err = Config::try_from(mv_args).unwrap_err();
        assert!(err.contains("--storage-class"));
    }

    #[test]
    fn parses_head_bucket_subcommand() {
        use clap::Parser;
        let cli = Cli::try_parse_from(["s3util", "head-bucket", "s3://my-bucket"]).unwrap();
        assert!(matches!(cli.command, Commands::HeadBucket(_)));
    }

    // build_config_from_args should reject every thin-wrapper subcommand with
    // a clear Err message — those commands are dispatched in main.rs without
    // going through Config. Each arm asserted individually so a regression
    // produces a precise, actionable failure (rather than a single test that
    // dumps fourteen subcommands' output).
    //
    // Keeps the message contract stable: it must mention the subcommand name
    // and route the operator to main.rs so the next maintainer can navigate
    // from the error to the actual dispatch site.

    fn assert_rejects_with(args: &[&str], cmd_name: &str) {
        let err = build_config_from_args(args.iter().map(|s| s.to_string())).unwrap_err();
        assert!(
            err.contains(cmd_name),
            "expected error to mention subcommand `{cmd_name}`, got: {err}"
        );
        assert!(
            err.contains("dispatched in main.rs"),
            "expected error to point at main.rs, got: {err}"
        );
    }

    #[test]
    fn build_config_rejects_create_bucket() {
        assert_rejects_with(&["s3util", "create-bucket", "s3://b"], "create-bucket");
    }

    #[test]
    fn build_config_rejects_delete_bucket() {
        assert_rejects_with(&["s3util", "delete-bucket", "s3://b"], "delete-bucket");
    }

    #[test]
    fn build_config_rejects_delete_bucket_policy() {
        assert_rejects_with(
            &["s3util", "delete-bucket-policy", "s3://b"],
            "delete-bucket-policy",
        );
    }

    #[test]
    fn build_config_rejects_delete_bucket_tagging() {
        assert_rejects_with(
            &["s3util", "delete-bucket-tagging", "s3://b"],
            "delete-bucket-tagging",
        );
    }

    #[test]
    fn build_config_rejects_delete_object_tagging() {
        assert_rejects_with(
            &["s3util", "delete-object-tagging", "s3://b/k"],
            "delete-object-tagging",
        );
    }

    #[test]
    fn build_config_rejects_get_bucket_policy() {
        assert_rejects_with(
            &["s3util", "get-bucket-policy", "s3://b"],
            "get-bucket-policy",
        );
    }

    #[test]
    fn build_config_rejects_get_bucket_tagging() {
        assert_rejects_with(
            &["s3util", "get-bucket-tagging", "s3://b"],
            "get-bucket-tagging",
        );
    }

    #[test]
    fn build_config_rejects_get_bucket_versioning() {
        assert_rejects_with(
            &["s3util", "get-bucket-versioning", "s3://b"],
            "get-bucket-versioning",
        );
    }

    #[test]
    fn build_config_rejects_get_object_tagging() {
        assert_rejects_with(
            &["s3util", "get-object-tagging", "s3://b/k"],
            "get-object-tagging",
        );
    }

    #[test]
    fn build_config_rejects_head_bucket() {
        assert_rejects_with(&["s3util", "head-bucket", "s3://b"], "head-bucket");
    }

    #[test]
    fn build_config_rejects_head_object() {
        assert_rejects_with(&["s3util", "head-object", "s3://b/k"], "head-object");
    }

    #[test]
    fn build_config_rejects_put_bucket_policy() {
        // put-bucket-policy needs a second positional (policy file path or `-`);
        // we don't read the file in arg-parsing, so a non-existent path is fine.
        assert_rejects_with(
            &["s3util", "put-bucket-policy", "s3://b", "/tmp/policy.json"],
            "put-bucket-policy",
        );
    }

    #[test]
    fn build_config_rejects_put_bucket_tagging() {
        assert_rejects_with(
            &["s3util", "put-bucket-tagging", "--tagging", "k=v", "s3://b"],
            "put-bucket-tagging",
        );
    }

    #[test]
    fn build_config_rejects_put_bucket_versioning() {
        assert_rejects_with(
            &["s3util", "put-bucket-versioning", "--enabled", "s3://b"],
            "put-bucket-versioning",
        );
    }

    #[test]
    fn build_config_rejects_put_object_tagging() {
        assert_rejects_with(
            &[
                "s3util",
                "put-object-tagging",
                "--tagging",
                "k=v",
                "s3://b/k",
            ],
            "put-object-tagging",
        );
    }

    #[test]
    fn build_config_rejects_rm() {
        assert_rejects_with(&["s3util", "rm", "s3://b/k"], "rm");
    }

    // The remaining bucket-config CRUD subcommands. Same contract as the
    // tests above: build_config_from_args must reject every thin-wrapper
    // subcommand with a message naming the subcommand and pointing at
    // main.rs. put-* commands take a JSON-file positional that is not read
    // at parse time, so a placeholder path is fine.

    #[test]
    fn build_config_rejects_delete_bucket_cors() {
        assert_rejects_with(
            &["s3util", "delete-bucket-cors", "s3://b"],
            "delete-bucket-cors",
        );
    }

    #[test]
    fn build_config_rejects_delete_bucket_encryption() {
        assert_rejects_with(
            &["s3util", "delete-bucket-encryption", "s3://b"],
            "delete-bucket-encryption",
        );
    }

    #[test]
    fn build_config_rejects_delete_bucket_lifecycle_configuration() {
        assert_rejects_with(
            &["s3util", "delete-bucket-lifecycle-configuration", "s3://b"],
            "delete-bucket-lifecycle-configuration",
        );
    }

    #[test]
    fn build_config_rejects_delete_bucket_website() {
        assert_rejects_with(
            &["s3util", "delete-bucket-website", "s3://b"],
            "delete-bucket-website",
        );
    }

    #[test]
    fn build_config_rejects_delete_public_access_block() {
        assert_rejects_with(
            &["s3util", "delete-public-access-block", "s3://b"],
            "delete-public-access-block",
        );
    }

    #[test]
    fn build_config_rejects_get_bucket_cors() {
        assert_rejects_with(&["s3util", "get-bucket-cors", "s3://b"], "get-bucket-cors");
    }

    #[test]
    fn build_config_rejects_get_bucket_encryption() {
        assert_rejects_with(
            &["s3util", "get-bucket-encryption", "s3://b"],
            "get-bucket-encryption",
        );
    }

    #[test]
    fn build_config_rejects_get_bucket_lifecycle_configuration() {
        assert_rejects_with(
            &["s3util", "get-bucket-lifecycle-configuration", "s3://b"],
            "get-bucket-lifecycle-configuration",
        );
    }

    #[test]
    fn build_config_rejects_get_bucket_logging() {
        assert_rejects_with(
            &["s3util", "get-bucket-logging", "s3://b"],
            "get-bucket-logging",
        );
    }

    #[test]
    fn build_config_rejects_get_bucket_notification_configuration() {
        assert_rejects_with(
            &["s3util", "get-bucket-notification-configuration", "s3://b"],
            "get-bucket-notification-configuration",
        );
    }

    #[test]
    fn build_config_rejects_get_bucket_website() {
        assert_rejects_with(
            &["s3util", "get-bucket-website", "s3://b"],
            "get-bucket-website",
        );
    }

    #[test]
    fn build_config_rejects_get_public_access_block() {
        assert_rejects_with(
            &["s3util", "get-public-access-block", "s3://b"],
            "get-public-access-block",
        );
    }

    #[test]
    fn build_config_rejects_put_bucket_cors() {
        assert_rejects_with(
            &["s3util", "put-bucket-cors", "s3://b", "/tmp/cors.json"],
            "put-bucket-cors",
        );
    }

    #[test]
    fn build_config_rejects_put_bucket_encryption() {
        assert_rejects_with(
            &[
                "s3util",
                "put-bucket-encryption",
                "s3://b",
                "/tmp/encryption.json",
            ],
            "put-bucket-encryption",
        );
    }

    #[test]
    fn build_config_rejects_put_bucket_lifecycle_configuration() {
        assert_rejects_with(
            &[
                "s3util",
                "put-bucket-lifecycle-configuration",
                "s3://b",
                "/tmp/lifecycle.json",
            ],
            "put-bucket-lifecycle-configuration",
        );
    }

    #[test]
    fn build_config_rejects_put_bucket_logging() {
        assert_rejects_with(
            &[
                "s3util",
                "put-bucket-logging",
                "s3://b",
                "/tmp/logging.json",
            ],
            "put-bucket-logging",
        );
    }

    #[test]
    fn build_config_rejects_put_bucket_notification_configuration() {
        assert_rejects_with(
            &[
                "s3util",
                "put-bucket-notification-configuration",
                "s3://b",
                "/tmp/notification.json",
            ],
            "put-bucket-notification-configuration",
        );
    }

    #[test]
    fn build_config_rejects_put_bucket_website() {
        assert_rejects_with(
            &[
                "s3util",
                "put-bucket-website",
                "s3://b",
                "/tmp/website.json",
            ],
            "put-bucket-website",
        );
    }

    #[test]
    fn build_config_rejects_put_public_access_block() {
        assert_rejects_with(
            &[
                "s3util",
                "put-public-access-block",
                "s3://b",
                "/tmp/pab.json",
            ],
            "put-public-access-block",
        );
    }

    // -----------------------------------------------------------------
    // dry-run plumbing: build_config_from_common must (a) propagate the
    // dry_run bool into Config and (b) force tracing_level to >= Info so
    // the [dry-run] log line is visible at the default WarnLevel. The
    // bump must NOT downgrade levels already above info (debug/trace).
    // -----------------------------------------------------------------

    fn cp_config(extra: &[&str]) -> Config {
        let cli =
            parse_from_args(args_with_extra("/tmp/source.txt", "s3://bucket/key", extra)).unwrap();
        let Commands::Cp(cp_args) = cli.command else {
            panic!("expected Cp variant");
        };
        Config::try_from(cp_args).unwrap()
    }

    #[test]
    fn cp_dry_run_false_leaves_tracing_at_warn() {
        let config = cp_config(&[]);
        assert!(!config.dry_run);
        assert_eq!(
            config.tracing_config.unwrap().tracing_level,
            log::Level::Warn
        );
    }

    #[test]
    fn cp_dry_run_true_bumps_warn_to_info() {
        let config = cp_config(&["--dry-run"]);
        assert!(config.dry_run);
        assert_eq!(
            config.tracing_config.unwrap().tracing_level,
            log::Level::Info
        );
    }

    #[test]
    fn cp_dry_run_true_keeps_explicit_info() {
        let config = cp_config(&["--dry-run", "-v"]);
        assert!(config.dry_run);
        assert_eq!(
            config.tracing_config.unwrap().tracing_level,
            log::Level::Info
        );
    }

    #[test]
    fn cp_dry_run_true_preserves_debug() {
        let config = cp_config(&["--dry-run", "-vv"]);
        assert!(config.dry_run);
        assert_eq!(
            config.tracing_config.unwrap().tracing_level,
            log::Level::Debug,
            "debug must not be downgraded to info"
        );
    }

    #[test]
    fn cp_dry_run_true_preserves_trace() {
        let config = cp_config(&["--dry-run", "-vvv"]);
        assert!(config.dry_run);
        assert_eq!(
            config.tracing_config.unwrap().tracing_level,
            log::Level::Trace,
            "trace must not be downgraded to info"
        );
    }

    #[test]
    fn cp_dry_run_true_bumps_error_to_info() {
        let config = cp_config(&["--dry-run", "-q"]);
        assert!(config.dry_run);
        assert_eq!(
            config.tracing_config.unwrap().tracing_level,
            log::Level::Info
        );
    }

    #[test]
    fn cp_dry_run_true_overrides_silenced_qqq() {
        // Without --dry-run, -qqq returns None (no global subscriber). With
        // --dry-run, the bump produces Some(Info) so the [dry-run] line
        // remains visible even when the user asked for full silence.
        let config = cp_config(&["--dry-run", "-qqq"]);
        assert!(config.dry_run);
        let tc = config.tracing_config.expect("dry_run must override -qqq");
        assert_eq!(tc.tracing_level, log::Level::Info);
    }

    #[test]
    fn cp_dry_run_false_silenced_returns_none() {
        let config = cp_config(&["-qqq"]);
        assert!(!config.dry_run);
        assert!(
            config.tracing_config.is_none(),
            "without dry_run, -qqq must still silence tracing"
        );
    }

    #[test]
    fn mv_dry_run_propagates_via_build_config() {
        // mv has its own TryFrom that goes through build_config_from_common
        // — confirm dry_run reaches Config on that path too.
        let cli = parse_from_args(vec![
            "s3util".to_string(),
            "mv".to_string(),
            "s3://src/k".to_string(),
            "s3://dst/k".to_string(),
            "--dry-run".to_string(),
        ])
        .unwrap();
        let Commands::Mv(mv_args) = cli.command else {
            panic!("expected Mv variant");
        };
        let config = Config::try_from(mv_args).unwrap();
        assert!(config.dry_run);
        assert_eq!(
            config.tracing_config.unwrap().tracing_level,
            log::Level::Info
        );
    }

    #[test]
    fn cp_skip_existing_propagates_to_config() {
        let config = build_config_from_args(args_with_extra(
            "/tmp/source",
            "s3://my-bucket/key",
            &["--skip-existing"],
        ))
        .unwrap();
        assert!(config.skip_existing);
    }

    #[test]
    fn cp_skip_existing_default_false() {
        let config =
            build_config_from_args(args_with("/tmp/source", "s3://my-bucket/key")).unwrap();
        assert!(!config.skip_existing);
    }

    #[test]
    fn mv_skip_existing_default_false() {
        // mv has no --skip-existing flag; the underlying Config field stays at
        // its default value of false.
        let cli = parse_from_args(vec!["s3util", "mv", "/tmp/a", "s3://b/k"]).unwrap();
        let Commands::Mv(mv_args) = cli.command else {
            panic!("expected Mv variant");
        };
        let config = Config::try_from(mv_args).unwrap();
        assert!(!config.skip_existing);
    }

    #[test]
    fn build_config_clap_parse_error_propagates() {
        // A non-existent subcommand is a clap parse error, surfaced as Err
        // via `Cli::try_parse_from(...).map_err(...)?` at the top of
        // build_config_from_args.
        let err = build_config_from_args(
            ["s3util", "no-such-subcommand"]
                .iter()
                .map(|s| s.to_string()),
        )
        .unwrap_err();
        assert!(!err.is_empty());
    }

    // Remaining thin-wrapper subcommands not covered by the reject tests above.
    // Same contract as `assert_rejects_with`: build_config_from_args must reject
    // each with a message naming the subcommand and pointing at main.rs. Valid,
    // parseable args are supplied so execution reaches the match arm (a clap
    // parse failure would short-circuit before it and prove nothing). put-* /
    // file positionals are not read at parse time, so placeholder paths are fine.

    #[test]
    fn build_config_rejects_delete_bucket_replication() {
        assert_rejects_with(
            &["s3util", "delete-bucket-replication", "s3://b"],
            "delete-bucket-replication",
        );
    }

    #[test]
    fn build_config_rejects_delete_object_annotation() {
        assert_rejects_with(
            &[
                "s3util",
                "delete-object-annotation",
                "s3://b/k",
                "--annotation-name",
                "note",
            ],
            "delete-object-annotation",
        );
    }

    #[test]
    fn build_config_rejects_get_bucket_accelerate_configuration() {
        assert_rejects_with(
            &["s3util", "get-bucket-accelerate-configuration", "s3://b"],
            "get-bucket-accelerate-configuration",
        );
    }

    #[test]
    fn build_config_rejects_get_bucket_policy_status() {
        assert_rejects_with(
            &["s3util", "get-bucket-policy-status", "s3://b"],
            "get-bucket-policy-status",
        );
    }

    #[test]
    fn build_config_rejects_get_bucket_replication() {
        assert_rejects_with(
            &["s3util", "get-bucket-replication", "s3://b"],
            "get-bucket-replication",
        );
    }

    #[test]
    fn build_config_rejects_get_bucket_request_payment() {
        assert_rejects_with(
            &["s3util", "get-bucket-request-payment", "s3://b"],
            "get-bucket-request-payment",
        );
    }

    #[test]
    fn build_config_rejects_get_object_annotation() {
        assert_rejects_with(
            &[
                "s3util",
                "get-object-annotation",
                "s3://b/k",
                "/tmp/out.bin",
                "--annotation-name",
                "note",
            ],
            "get-object-annotation",
        );
    }

    #[test]
    fn build_config_rejects_list_object_annotations() {
        assert_rejects_with(
            &["s3util", "list-object-annotations", "s3://b/k"],
            "list-object-annotations",
        );
    }

    #[test]
    fn build_config_rejects_rename() {
        assert_rejects_with(&["s3util", "rename", "s3://b/k", "s3://b/k2"], "rename");
    }

    #[test]
    fn build_config_rejects_presign() {
        assert_rejects_with(&["s3util", "presign", "s3://b/k"], "presign");
    }

    #[test]
    fn build_config_rejects_put_bucket_accelerate_configuration() {
        assert_rejects_with(
            &[
                "s3util",
                "put-bucket-accelerate-configuration",
                "--enabled",
                "s3://b",
            ],
            "put-bucket-accelerate-configuration",
        );
    }

    #[test]
    fn build_config_rejects_put_bucket_replication() {
        assert_rejects_with(
            &[
                "s3util",
                "put-bucket-replication",
                "s3://b",
                "/tmp/replication.json",
            ],
            "put-bucket-replication",
        );
    }

    #[test]
    fn build_config_rejects_put_bucket_request_payment() {
        assert_rejects_with(
            &[
                "s3util",
                "put-bucket-request-payment",
                "--requester",
                "s3://b",
            ],
            "put-bucket-request-payment",
        );
    }

    #[test]
    fn build_config_rejects_put_object_annotation() {
        assert_rejects_with(
            &[
                "s3util",
                "put-object-annotation",
                "s3://b/k",
                "--annotation-name",
                "note",
                "--annotation-payload",
                "/tmp/payload.bin",
            ],
            "put-object-annotation",
        );
    }

    #[test]
    fn build_config_rejects_restore_object() {
        assert_rejects_with(&["s3util", "restore-object", "s3://b/k"], "restore-object");
    }

    #[test]
    fn build_config_accepts_mv() {
        // The Mv arm is the only Ok arm besides Cp. Every other mv test calls
        // `Config::try_from(mv_args)` directly, so this is the one case that
        // exercises the Mv branch *inside* build_config_from_args.
        let result = build_config_from_args(
            ["s3util", "mv", "/tmp/a", "s3://b/k"]
                .iter()
                .map(|s| s.to_string()),
        );
        assert!(result.is_ok(), "{:?}", result.err());
    }

    #[test]
    fn annotation_flags_default_to_false() {
        let config = build_config_from_args(args_with("s3://src/k", "s3://dst/k")).unwrap();
        assert!(!config.enable_sync_object_annotations);
        assert!(!config.disable_check_annotation_etag);
    }

    #[test]
    fn enable_sync_object_annotations_parses_true() {
        let config = build_config_from_args(args_with_extra(
            "s3://src/k",
            "s3://dst/k",
            &["--enable-sync-object-annotations"],
        ))
        .unwrap();
        assert!(config.enable_sync_object_annotations);
    }

    #[test]
    fn disable_check_annotation_etag_parses_true_standalone() {
        // No `requires` coupling: accepted without the enable flag (s3sync parity).
        let config = build_config_from_args(args_with_extra(
            "s3://src/k",
            "s3://dst/k",
            &["--disable-check-annotation-etag"],
        ))
        .unwrap();
        assert!(config.disable_check_annotation_etag);
        assert!(!config.enable_sync_object_annotations);
    }

    #[test]
    fn annotation_flags_together_accepted() {
        let config = build_config_from_args(args_with_extra(
            "s3://src/k",
            "s3://dst/k",
            &[
                "--enable-sync-object-annotations",
                "--disable-check-annotation-etag",
            ],
        ))
        .unwrap();
        assert!(config.enable_sync_object_annotations);
        assert!(config.disable_check_annotation_etag);
    }

    #[test]
    fn enable_sync_object_annotations_local_source_rejected() {
        let result = build_config_from_args(args_with_extra(
            "/tmp/source_file",
            "s3://dst/k",
            &["--enable-sync-object-annotations"],
        ));
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("both storage must be s3://"));
    }

    #[test]
    fn enable_sync_object_annotations_local_target_rejected() {
        let result = build_config_from_args(args_with_extra(
            "s3://src/k",
            "/tmp/",
            &["--enable-sync-object-annotations"],
        ));
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("both storage must be s3://"));
    }

    #[test]
    fn enable_sync_object_annotations_stdio_source_rejected() {
        let result = build_config_from_args(args_with_extra(
            "-",
            "s3://dst/k",
            &["--enable-sync-object-annotations"],
        ));
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("both storage must be s3://"));
    }

    #[test]
    fn enable_sync_object_annotations_stdio_target_rejected() {
        let result = build_config_from_args(args_with_extra(
            "s3://src/k",
            "-",
            &["--enable-sync-object-annotations"],
        ));
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("both storage must be s3://"));
    }

    #[test]
    fn enable_sync_object_annotations_express_onezone_source_rejected() {
        let result = build_config_from_args(args_with_extra(
            "s3://bucket--usw2-az1--x-s3/k",
            "s3://dst/k",
            &["--enable-sync-object-annotations"],
        ));
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .contains("not supported with express onezone")
        );
    }

    #[test]
    fn enable_sync_object_annotations_express_onezone_target_rejected() {
        let result = build_config_from_args(args_with_extra(
            "s3://src/k",
            "s3://bucket--usw2-az1--x-s3/k",
            &["--enable-sync-object-annotations"],
        ));
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .contains("not supported with express onezone")
        );
    }

    #[test]
    fn enable_sync_object_annotations_both_s3_accepted() {
        let config = build_config_from_args(args_with_extra(
            "s3://src/k",
            "s3://dst/k",
            &["--enable-sync-object-annotations"],
        ))
        .unwrap();
        assert!(config.enable_sync_object_annotations);
    }

    #[test]
    fn mv_enable_sync_object_annotations_both_s3_accepted() {
        let config = build_config_from_args(vec![
            "s3util".to_string(),
            "mv".to_string(),
            "--enable-sync-object-annotations".to_string(),
            "s3://src/k".to_string(),
            "s3://dst/k".to_string(),
        ])
        .unwrap();
        assert!(config.enable_sync_object_annotations);
    }

    #[test]
    fn mv_enable_sync_object_annotations_local_source_rejected() {
        let result = build_config_from_args(vec![
            "s3util".to_string(),
            "mv".to_string(),
            "--enable-sync-object-annotations".to_string(),
            "/tmp/source_file".to_string(),
            "s3://dst/k".to_string(),
        ]);
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("both storage must be s3://"));
    }

    #[test]
    fn credential_args_hide_env_values_in_every_subcommand() {
        use clap::CommandFactory;

        fn check(cmd: &clap::Command, path: &str, checked: &mut usize) {
            for arg in cmd.get_arguments() {
                let id = arg.get_id().as_str();
                let sensitive = id.contains("access_key")
                    || id.contains("session_token")
                    || id.contains("sse_c_key");
                if sensitive && arg.get_env().is_some() {
                    *checked += 1;
                    assert!(
                        arg.is_hide_env_values_set() || arg.is_hide_env_set(),
                        "{path} --{id}: env-backed credential arg must hide its env value in help output"
                    );
                }
            }
            for sub in cmd.get_subcommands() {
                check(sub, &format!("{path} {}", sub.get_name()), checked);
            }
        }

        let cmd = Cli::command();
        let mut checked = 0;
        check(&cmd, cmd.get_name(), &mut checked);
        // CommonArgs alone contributes 10 credential args per subcommand that
        // flattens it; a low count means the walk went wrong.
        assert!(checked >= 18, "only {checked} credential args found");
    }

    // Only the options for connecting to the storages, performance, encryption, logging, retries and
    // timeouts are read from the environment. The others decide what is transferred, verified or
    // deleted, so a variable set for an unrelated purpose must not silently change them.
    #[test]
    fn only_options_of_allowed_categories_are_read_from_env_in_any_subcommand() {
        use clap::CommandFactory;

        const ENV_CATEGORIES: [&str; 8] = [
            "AWS Configuration",
            "Source Options",
            "Target Options",
            "Performance",
            "Encryption",
            "Tracing/Logging",
            "Retry Options",
            "Timeout Options",
        ];
        // The variable name SSE is too generic. AWS_CONFIG_FILE and AWS_SHARED_CREDENTIALS_FILE are
        // read by the SDK itself, which expands `~` and ignores a missing file.
        const NO_ENV_OPTIONS: [&str; 3] = ["sse", "aws_config_file", "aws_shared_credentials_file"];

        let command = Cli::command();
        let mut unexpected = vec![];
        for subcommand in command.get_subcommands() {
            for arg in subcommand.get_arguments() {
                let id = arg.get_id().as_str();
                let expected = arg
                    .get_help_heading()
                    .is_some_and(|heading| ENV_CATEGORIES.contains(&heading))
                    && !NO_ENV_OPTIONS.contains(&id);
                if arg.get_env().is_some() != expected {
                    unexpected.push(format!("{} {id}", subcommand.get_name()));
                }
            }
        }
        assert!(
            unexpected.is_empty(),
            "unexpected environment variable support: {unexpected:?}"
        );
    }

    // An option must not be read from the environment by one subcommand and rejected by another.
    #[test]
    fn env_support_of_an_option_is_the_same_in_every_subcommand() {
        use clap::CommandFactory;
        use std::collections::HashMap;

        let command = Cli::command();
        let mut support: HashMap<String, bool> = HashMap::new();
        for subcommand in command.get_subcommands() {
            for arg in subcommand.get_arguments() {
                let id = arg.get_id().to_string();
                let has_env = arg.get_env().is_some();
                assert_eq!(
                    *support.entry(id.clone()).or_insert(has_env),
                    has_env,
                    "{} {id}",
                    subcommand.get_name()
                );
            }
        }
    }

    #[test]
    fn full_object_checksum_without_algorithm_builds() {
        // --full-object-checksum with no --additional-checksum-algorithm at
        // all: the CRC-only allow-list check must be skipped entirely.
        let result = build_config_from_args(args_with_extra(
            "/tmp/src",
            "s3://b/k",
            &["--full-object-checksum"],
        ));
        assert!(result.is_ok(), "{:?}", result.err());
    }

    #[test]
    fn annotation_sync_accepts_regular_buckets_on_both_sides() {
        // Neither side is an express one-zone bucket, so both express checks
        // fall through and the build succeeds.
        let result = build_config_from_args(args_with_extra(
            "s3://src-bucket/k",
            "s3://dst-bucket/k",
            &["--enable-sync-object-annotations"],
        ));
        assert!(result.is_ok(), "{:?}", result.err());
    }

    #[test]
    fn cp_try_from_propagates_validation_failure() {
        // Config::try_from(CpArgs) must surface validate_storage_config's
        // rejection (full-object checksum with SHA256), not swallow it.
        // (build_config_from_common itself cannot fail: its three fallible
        // inputs — metadata, threshold, chunksize — are all clap-validated.)
        let cli = parse_from_args(args_with_extra(
            "/tmp/src",
            "s3://b/k",
            &[
                "--full-object-checksum",
                "--additional-checksum-algorithm",
                "SHA256",
            ],
        ))
        .unwrap();
        let Commands::Cp(cp_args) = cli.command else {
            panic!("expected Cp variant");
        };
        let err = Config::try_from(cp_args).unwrap_err();
        assert!(
            err.contains("full object checksum"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn mv_try_from_propagates_validation_failure() {
        let cli = parse_from_args(vec![
            "s3util".to_string(),
            "mv".to_string(),
            "/tmp/src".to_string(),
            "s3://b/k".to_string(),
            "--full-object-checksum".to_string(),
            "--additional-checksum-algorithm".to_string(),
            "SHA256".to_string(),
        ])
        .unwrap();
        let Commands::Mv(mv_args) = cli.command else {
            panic!("expected Mv variant");
        };
        let err = Config::try_from(mv_args).unwrap_err();
        assert!(
            err.contains("full object checksum"),
            "unexpected error: {err}"
        );
    }

    // An Express One Zone source has no usable ETag, so the copy can only be
    // verified by an additional checksum. Towards a general purpose bucket no
    // algorithm used to be chosen: nothing was verified, every copy ended with
    // a warning (exit 3) and `mv` kept the source.
    #[test]
    fn express_onezone_source_to_general_purpose_bucket_verifies_with_crc64nvme() {
        let config =
            build_config_from_args(args_with("s3://src--usw2-az1--x-s3/k", "s3://dst/k")).unwrap();

        assert_eq!(
            config.additional_checksum_algorithm,
            Some(ChecksumAlgorithm::Crc64Nvme)
        );
        assert!(config.full_object_checksum);
        assert_eq!(
            config.additional_checksum_mode,
            Some(aws_sdk_s3::types::ChecksumMode::Enabled)
        );
    }

    #[test]
    fn express_onezone_source_keeps_a_configured_checksum_algorithm() {
        let config = build_config_from_args(args_with_extra(
            "s3://src--usw2-az1--x-s3/k",
            "s3://dst/k",
            &["--additional-checksum-algorithm", "SHA256"],
        ))
        .unwrap();

        assert_eq!(
            config.additional_checksum_algorithm,
            Some(ChecksumAlgorithm::Sha256)
        );
        assert!(!config.full_object_checksum);
    }

    #[test]
    fn express_onezone_source_checksum_default_can_be_disabled() {
        let config = build_config_from_args(args_with_extra(
            "s3://src--usw2-az1--x-s3/k",
            "s3://dst/k",
            &["--disable-express-one-zone-additional-checksum"],
        ))
        .unwrap();

        // Without the Express One Zone default, the general purpose target gets the default
        // additional checksum, like any other general purpose bucket.
        assert_eq!(
            config.additional_checksum_algorithm,
            Some(ChecksumAlgorithm::Crc64Nvme)
        );
        assert!(config.enable_default_checksum);
        assert_eq!(config.additional_checksum_mode, None);

        let config = build_config_from_args(args_with_extra(
            "s3://src--usw2-az1--x-s3/k",
            "s3://dst/k",
            &[
                "--disable-express-one-zone-additional-checksum",
                "--disable-default-checksum",
            ],
        ))
        .unwrap();
        assert_eq!(config.additional_checksum_algorithm, None);
        assert_eq!(config.additional_checksum_mode, None);
        assert!(!config.enable_default_checksum);
    }

    #[test]
    fn express_onezone_source_to_local_does_not_choose_an_upload_algorithm() {
        // The target's parent directory must exist, and `/tmp` does not on Windows.
        let tmp = tempfile::tempdir().unwrap();
        let dst = tmp.path().join("target").to_string_lossy().to_string();
        let config = build_config_from_args(args_with("s3://src--usw2-az1--x-s3/k", &dst)).unwrap();

        assert_eq!(config.additional_checksum_algorithm, None);
    }

    // An access point for a directory bucket (`--xa-s3`) reaches Express One
    // Zone objects too: no verifiable ETag, so the copy needs the same
    // CRC64NVME default as the bucket name itself.
    #[test]
    fn express_onezone_access_point_target_verifies_with_crc64nvme() {
        let config = build_config_from_args(args_with(
            "test_data/5byte.dat",
            "s3://myap--usw2-az1--xa-s3/k",
        ))
        .unwrap();

        assert_eq!(
            config.additional_checksum_algorithm,
            Some(ChecksumAlgorithm::Crc64Nvme)
        );
        assert!(config.full_object_checksum);
    }

    #[test]
    fn express_onezone_access_point_source_verifies_with_crc64nvme() {
        let config =
            build_config_from_args(args_with("s3://myap--usw2-az1--xa-s3/k", "s3://dst/k"))
                .unwrap();

        assert_eq!(
            config.additional_checksum_algorithm,
            Some(ChecksumAlgorithm::Crc64Nvme)
        );
        assert!(config.full_object_checksum);
        assert_eq!(
            config.additional_checksum_mode,
            Some(aws_sdk_s3::types::ChecksumMode::Enabled)
        );
    }

    // The same access point given as an ARN: the access point name is the
    // bucket, so it is detected as Express One Zone like the name itself.
    #[test]
    fn express_onezone_access_point_arn_verifies_with_crc64nvme() {
        const ARN: &str =
            "s3://arn:aws:s3express:us-west-2:111111111111:accesspoint/myap--usw2-az1--xa-s3/k";

        for (source, target) in [("test_data/5byte.dat", ARN), (ARN, "s3://dst/k")] {
            let config = build_config_from_args(args_with(source, target)).unwrap();

            assert_eq!(
                config.additional_checksum_algorithm,
                Some(ChecksumAlgorithm::Crc64Nvme),
                "{source} -> {target}"
            );
            assert!(config.full_object_checksum, "{source} -> {target}");

            let s3_path = if source == ARN {
                &config.source
            } else {
                &config.target
            };
            match s3_path {
                StoragePath::S3 { bucket, prefix } => {
                    assert_eq!(bucket, "myap--usw2-az1--xa-s3");
                    assert_eq!(prefix, "k");
                }
                _ => panic!("expected {ARN} to parse as S3"),
            }
        }
    }

    #[test]
    fn enable_sync_object_annotations_express_onezone_access_point_rejected() {
        for (source, target) in [
            ("s3://myap--usw2-az1--xa-s3/k", "s3://dst/k"),
            ("s3://src/k", "s3://myap--usw2-az1--xa-s3/k"),
        ] {
            let result = build_config_from_args(args_with_extra(
                source,
                target,
                &["--enable-sync-object-annotations"],
            ));
            assert!(
                result
                    .unwrap_err()
                    .contains("not supported with express onezone"),
                "{source} -> {target}"
            );
        }
    }

    // ----- default additional checksum (CRC64NVME) -----

    use aws_sdk_s3::types::ChecksumMode;
    use aws_smithy_types::checksum_config::RequestChecksumCalculation;

    fn local_target() -> (tempfile::TempDir, String) {
        // The target's parent directory must exist, and `/tmp` does not on Windows.
        let tmp = tempfile::tempdir().unwrap();
        let dst = tmp.path().join("target").to_string_lossy().to_string();
        (tmp, dst)
    }

    fn assert_default_checksum_off(config: &Config) {
        assert_eq!(config.additional_checksum_algorithm, None);
        assert_eq!(config.additional_checksum_mode, None);
        assert!(!config.full_object_checksum);
        assert!(!config.enable_default_checksum);
        assert!(!config.additional_checksum_mode_by_default);
        assert!(!config.full_object_checksum_by_default);
        for client_config in [&config.source_client_config, &config.target_client_config]
            .into_iter()
            .flatten()
        {
            assert_eq!(
                client_config.request_checksum_calculation,
                RequestChecksumCalculation::WhenRequired
            );
        }
    }

    #[test]
    fn default_checksum_s3_to_s3() {
        let config = build_config_from_args(args_with("s3://src/k", "s3://dst/k")).unwrap();

        assert_eq!(
            config.additional_checksum_algorithm,
            Some(ChecksumAlgorithm::Crc64Nvme)
        );
        assert_eq!(config.additional_checksum_mode, Some(ChecksumMode::Enabled));
        assert!(config.full_object_checksum);
        assert!(config.full_object_checksum_by_default);
        assert!(config.enable_default_checksum);
        assert!(config.additional_checksum_mode_by_default);
        assert_eq!(
            config
                .target_client_config
                .as_ref()
                .unwrap()
                .request_checksum_calculation,
            RequestChecksumCalculation::WhenSupported
        );
    }

    #[test]
    fn default_checksum_local_to_s3() {
        let config =
            build_config_from_args(args_with("test_data/5byte.dat", "s3://dst/k")).unwrap();

        assert_eq!(
            config.additional_checksum_algorithm,
            Some(ChecksumAlgorithm::Crc64Nvme)
        );
        assert_eq!(config.additional_checksum_mode, None);
        assert!(config.full_object_checksum);
        assert!(config.enable_default_checksum);
        assert!(!config.additional_checksum_mode_by_default);
        assert_eq!(
            config
                .target_client_config
                .as_ref()
                .unwrap()
                .request_checksum_calculation,
            RequestChecksumCalculation::WhenSupported
        );
    }

    #[test]
    fn default_checksum_stdin_to_s3() {
        let config = build_config_from_args(args_with("-", "s3://dst/k")).unwrap();

        assert_eq!(
            config.additional_checksum_algorithm,
            Some(ChecksumAlgorithm::Crc64Nvme)
        );
        assert!(config.full_object_checksum);
        assert!(config.enable_default_checksum);
        assert!(!config.additional_checksum_mode_by_default);
    }

    #[test]
    fn default_checksum_s3_to_local() {
        let (_tmp, dst) = local_target();
        let config = build_config_from_args(args_with("s3://src/k", &dst)).unwrap();

        assert_eq!(config.additional_checksum_algorithm, None);
        assert_eq!(config.additional_checksum_mode, Some(ChecksumMode::Enabled));
        assert!(!config.full_object_checksum);
        assert!(!config.enable_default_checksum);
        assert!(config.additional_checksum_mode_by_default);
    }

    #[test]
    fn default_checksum_s3_to_stdout() {
        let config = build_config_from_args(args_with("s3://src/k", "-")).unwrap();

        assert_eq!(config.additional_checksum_algorithm, None);
        assert_eq!(config.additional_checksum_mode, Some(ChecksumMode::Enabled));
        assert!(!config.enable_default_checksum);
        assert!(config.additional_checksum_mode_by_default);
    }

    #[test]
    fn default_checksum_mv_resolves_like_cp() {
        let mut args = args_with("s3://src/k", "s3://dst/k");
        args[1] = "mv".to_string();
        let config = build_config_from_args(args).unwrap();

        assert_eq!(
            config.additional_checksum_algorithm,
            Some(ChecksumAlgorithm::Crc64Nvme)
        );
        assert_eq!(config.additional_checksum_mode, Some(ChecksumMode::Enabled));
        assert!(config.full_object_checksum);
        assert!(config.enable_default_checksum);
        assert!(config.additional_checksum_mode_by_default);
    }

    #[test]
    fn disable_default_checksum_turns_the_default_off() {
        let (_tmp, dst) = local_target();
        for (source, target) in [
            ("s3://src/k", "s3://dst/k"),
            ("test_data/5byte.dat", "s3://dst/k"),
            ("-", "s3://dst/k"),
            ("s3://src/k", dst.as_str()),
            ("s3://src/k", "-"),
        ] {
            let config = build_config_from_args(args_with_extra(
                source,
                target,
                &["--disable-default-checksum"],
            ))
            .unwrap();
            assert_default_checksum_off(&config);
        }
    }

    #[test]
    fn endpoint_url_options_turn_the_default_off() {
        for extra in [
            ["--source-endpoint-url", "https://my.endpoint.local"],
            ["--target-endpoint-url", "https://my.endpoint.local"],
        ] {
            let config =
                build_config_from_args(args_with_extra("s3://src/k", "s3://dst/k", &extra))
                    .unwrap();
            assert_default_checksum_off(&config);
        }

        let config = build_config_from_args(args_with_extra(
            "test_data/5byte.dat",
            "s3://dst/k",
            &["--target-endpoint-url", "https://my.endpoint.local"],
        ))
        .unwrap();
        assert_default_checksum_off(&config);

        let (_tmp, dst) = local_target();
        let config = build_config_from_args(args_with_extra(
            "s3://src/k",
            &dst,
            &["--source-endpoint-url", "https://my.endpoint.local"],
        ))
        .unwrap();
        assert_default_checksum_off(&config);
    }

    #[test]
    fn explicit_algorithm_is_not_the_default_checksum() {
        let config = build_config_from_args(args_with_extra(
            "s3://src/k",
            "s3://dst/k",
            &["--additional-checksum-algorithm", "SHA256"],
        ))
        .unwrap();

        assert_eq!(
            config.additional_checksum_algorithm,
            Some(ChecksumAlgorithm::Sha256)
        );
        assert!(!config.full_object_checksum);
        assert!(!config.enable_default_checksum);
        // The checksum mode of the source is still only enabled by default.
        assert_eq!(config.additional_checksum_mode, Some(ChecksumMode::Enabled));
        assert!(config.additional_checksum_mode_by_default);
        assert_eq!(
            config
                .target_client_config
                .as_ref()
                .unwrap()
                .request_checksum_calculation,
            RequestChecksumCalculation::WhenSupported
        );
    }

    #[test]
    fn explicit_checksum_mode_is_not_enabled_by_default() {
        let (_tmp, dst) = local_target();
        let config = build_config_from_args(args_with_extra(
            "s3://src/k",
            &dst,
            &["--enable-additional-checksum"],
        ))
        .unwrap();

        assert_eq!(config.additional_checksum_mode, Some(ChecksumMode::Enabled));
        assert!(!config.additional_checksum_mode_by_default);
    }

    #[test]
    fn express_onezone_target_keeps_its_own_default() {
        let config = build_config_from_args(args_with(
            "test_data/5byte.dat",
            "s3://dst--usw2-az1--x-s3/k",
        ))
        .unwrap();

        assert_eq!(
            config.additional_checksum_algorithm,
            Some(ChecksumAlgorithm::Crc64Nvme)
        );
        assert!(config.full_object_checksum);
        assert!(!config.enable_default_checksum);
        assert!(!config.additional_checksum_mode_by_default);

        // --disable-default-checksum does not touch the Express One Zone default.
        let config = build_config_from_args(args_with_extra(
            "test_data/5byte.dat",
            "s3://dst--usw2-az1--x-s3/k",
            &["--disable-default-checksum"],
        ))
        .unwrap();
        assert_eq!(
            config.additional_checksum_algorithm,
            Some(ChecksumAlgorithm::Crc64Nvme)
        );
        assert!(!config.enable_default_checksum);

        // And its own option still turns it off, without the default taking over.
        let config = build_config_from_args(args_with_extra(
            "test_data/5byte.dat",
            "s3://dst--usw2-az1--x-s3/k",
            &["--disable-express-one-zone-additional-checksum"],
        ))
        .unwrap();
        assert_eq!(config.additional_checksum_algorithm, None);
        assert!(!config.enable_default_checksum);
    }

    #[test]
    fn express_onezone_source_keeps_its_own_default() {
        let config =
            build_config_from_args(args_with("s3://src--usw2-az1--x-s3/k", "s3://dst/k")).unwrap();

        assert_eq!(
            config.additional_checksum_algorithm,
            Some(ChecksumAlgorithm::Crc64Nvme)
        );
        assert_eq!(config.additional_checksum_mode, Some(ChecksumMode::Enabled));
        assert!(!config.enable_default_checksum);
        assert!(!config.additional_checksum_mode_by_default);

        let (_tmp, dst) = local_target();
        let config = build_config_from_args(args_with_extra(
            "s3://src--usw2-az1--x-s3/k",
            &dst,
            &["--disable-express-one-zone-additional-checksum"],
        ))
        .unwrap();
        assert_default_checksum_off(&config);
    }

    #[test]
    fn disable_additional_checksum_verify_does_not_require_an_algorithm() {
        let config = build_config_from_args(args_with_extra(
            "s3://src/k",
            "s3://dst/k",
            &["--disable-additional-checksum-verify"],
        ))
        .unwrap();

        assert!(config.disable_additional_checksum_verify);
        assert_eq!(
            config.additional_checksum_algorithm,
            Some(ChecksumAlgorithm::Crc64Nvme)
        );
    }
}
