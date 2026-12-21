use crate::types::{ClientConfigLocation, S3Credentials, SseCustomerKey, SseKmsKeyId, StoragePath};
use aws_sdk_s3::types::{
    ChecksumAlgorithm, ChecksumMode, ObjectCannedAcl, RequestPayer, ServerSideEncryption,
    StorageClass,
};
use aws_smithy_types::checksum_config::RequestChecksumCalculation;
use std::collections::HashMap;
use std::sync::Arc;
use time::OffsetDateTime;
use tokio::sync::Semaphore;

pub mod args;

#[derive(Debug, Clone)]
pub struct Config {
    pub source: StoragePath,
    pub target: StoragePath,
    pub show_progress: bool,
    pub source_client_config: Option<ClientConfig>,
    pub target_client_config: Option<ClientConfig>,
    pub tracing_config: Option<TracingConfig>,
    pub transfer_config: TransferConfig,
    pub disable_tagging: bool,
    pub server_side_copy: bool,
    pub no_guess_mime_type: bool,
    pub disable_multipart_verify: bool,
    pub disable_etag_verify: bool,
    pub disable_additional_checksum_verify: bool,
    pub storage_class: Option<StorageClass>,
    pub sse: Option<ServerSideEncryption>,
    pub sse_kms_key_id: SseKmsKeyId,
    pub source_sse_c: Option<String>,
    pub source_sse_c_key: SseCustomerKey,
    pub source_sse_c_key_md5: Option<String>,
    pub target_sse_c: Option<String>,
    pub target_sse_c_key: SseCustomerKey,
    pub target_sse_c_key_md5: Option<String>,
    pub canned_acl: Option<ObjectCannedAcl>,
    pub additional_checksum_mode: Option<ChecksumMode>,
    pub additional_checksum_algorithm: Option<ChecksumAlgorithm>,
    pub cache_control: Option<String>,
    pub content_disposition: Option<String>,
    pub content_encoding: Option<String>,
    pub content_language: Option<String>,
    pub content_type: Option<String>,
    pub expires: Option<OffsetDateTime>,
    pub metadata: Option<HashMap<String, String>>,
    pub no_sync_system_metadata: bool,
    pub no_sync_user_defined_metadata: bool,
    pub website_redirect: Option<String>,
    pub tagging: Option<String>,
    pub put_last_modified_metadata: bool,
    pub disable_payload_signing: bool,
    pub disable_content_md5_header: bool,
    pub full_object_checksum: bool,
    pub source_accelerate: bool,
    pub target_accelerate: bool,
    pub source_request_payer: bool,
    pub target_request_payer: bool,
    pub if_none_match: bool,
    pub disable_stalled_stream_protection: bool,
    pub disable_express_one_zone_additional_checksum: bool,
    pub max_parallel_uploads: u16,
    pub rate_limit_bandwidth: Option<u64>,
    pub version_id: Option<String>,
    pub is_stdio_source: bool,
    pub is_stdio_target: bool,
    pub no_fail_on_verify_error: bool,
    /// Fail an S3-to-S3 transfer, before writing the target, when the source
    /// tags cannot be read for lack of permission. Set by `mv`, which deletes
    /// the source afterwards and would otherwise lose the tags for good.
    pub fail_on_unreadable_source_tags: bool,
    pub skip_existing: bool,
    pub dry_run: bool,
    pub enable_sync_object_annotations: bool,
    pub disable_check_annotation_etag: bool,
    pub enable_default_checksum: bool,
    pub additional_checksum_mode_by_default: bool,
    /// `full_object_checksum` was set only by the default checksum, not by
    /// `--full-object-checksum`.
    pub full_object_checksum_by_default: bool,
}

impl Config {
    /// Turns the default CRC64NVME checksum off if the source or the target uses a custom
    /// endpoint URL that is not visible in the arguments (`AWS_ENDPOINT_URL`,
    /// `AWS_ENDPOINT_URL_S3` or `endpoint_url` in the profile), as S3-compatible storage may
    /// not support it. Checksum options given explicitly are kept.
    pub async fn disable_default_checksum_if_custom_endpoint(&mut self) {
        if !self.enable_default_checksum && !self.additional_checksum_mode_by_default {
            return;
        }

        // A local or stdio side also has a client config, which is never used. It must not be
        // probed: it would resolve an endpoint (and a region) from the default credential chain
        // that has nothing to do with the S3 side.
        let mut has_custom_endpoint_url = false;
        for (storage_path, client_config) in [
            (&self.source, &self.source_client_config),
            (&self.target, &self.target_client_config),
        ] {
            let (StoragePath::S3 { .. }, Some(client_config)) = (storage_path, client_config)
            else {
                continue;
            };

            if client_config.has_custom_endpoint_url().await {
                has_custom_endpoint_url = true;
                break;
            }
        }
        if !has_custom_endpoint_url {
            return;
        }

        tracing::debug!("custom endpoint url detected. default checksum is disabled.");

        if self.additional_checksum_mode_by_default {
            self.additional_checksum_mode = None;
            self.additional_checksum_mode_by_default = false;
        }

        if self.enable_default_checksum {
            // With the default checksum enabled, the algorithm of the S3 target is the default.
            self.additional_checksum_algorithm = None;
            if self.full_object_checksum_by_default {
                self.full_object_checksum = false;
                self.full_object_checksum_by_default = false;
            }
            for client_config in [
                &mut self.source_client_config,
                &mut self.target_client_config,
            ]
            .into_iter()
            .flatten()
            {
                client_config.request_checksum_calculation =
                    RequestChecksumCalculation::WhenRequired;
            }
            self.enable_default_checksum = false;
        }
    }
}

#[derive(Debug, Clone)]
pub struct ClientConfig {
    pub client_config_location: ClientConfigLocation,
    pub credential: S3Credentials,
    pub region: Option<String>,
    pub endpoint_url: Option<String>,
    pub force_path_style: bool,
    pub accelerate: bool,
    pub request_payer: Option<RequestPayer>,
    pub retry_config: RetryConfig,
    pub cli_timeout_config: CLITimeoutConfig,
    pub disable_stalled_stream_protection: bool,
    pub request_checksum_calculation: RequestChecksumCalculation,
    pub parallel_upload_semaphore: Arc<Semaphore>,
}

#[derive(Debug, Clone)]
pub struct RetryConfig {
    pub aws_max_attempts: u32,
    pub initial_backoff_milliseconds: u64,
}

#[derive(Debug, Clone)]
pub struct CLITimeoutConfig {
    pub operation_timeout_milliseconds: Option<u64>,
    pub operation_attempt_timeout_milliseconds: Option<u64>,
    pub connect_timeout_milliseconds: Option<u64>,
    pub read_timeout_milliseconds: Option<u64>,
}

#[derive(Debug, Clone, Copy)]
pub struct TracingConfig {
    pub tracing_level: log::Level,
    pub json_tracing: bool,
    pub aws_sdk_tracing: bool,
    pub span_events_tracing: bool,
    pub disable_color_tracing: bool,
}

#[derive(Debug, Clone, Copy)]
pub struct TransferConfig {
    pub multipart_threshold: u64,
    pub multipart_chunksize: u64,
    pub auto_chunksize: bool,
}

impl TransferConfig {
    pub fn is_multipart_upload_required(&self, content_length: u64) -> bool {
        self.multipart_threshold <= content_length
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_is_multipart_upload_necessary() {
        let transfer_config = TransferConfig {
            multipart_threshold: 8 * 1024 * 1024,
            multipart_chunksize: 8 * 1024 * 1024,
            auto_chunksize: false,
        };

        assert!(transfer_config.is_multipart_upload_required(8 * 1024 * 1024));
        assert!(transfer_config.is_multipart_upload_required((8 * 1024 * 1024) + 1));
        assert!(!transfer_config.is_multipart_upload_required((8 * 1024 * 1024) - 1));
    }

    fn build_config(args: &[&str]) -> Config {
        let mut all = vec!["s3util", "cp"];
        all.extend_from_slice(args);
        // A region keeps the SDK from looking for one elsewhere, and the test profile files
        // keep ~/.aws (e.g. `endpoint_url` of its default profile) out of the tests.
        all.extend_from_slice(&[
            "--source-region",
            "us-east-1",
            "--target-region",
            "us-east-1",
            "--aws-config-file",
            "./test_data/test_config/config",
            "--aws-shared-credentials-file",
            "./test_data/test_config/credentials",
        ]);
        crate::config::args::build_config_from_args(all).unwrap()
    }

    #[tokio::test]
    async fn default_checksum_is_kept_without_custom_endpoint() {
        let mut config = build_config(&["s3://src/k", "s3://dst/k"]);
        if config
            .target_client_config
            .as_ref()
            .unwrap()
            .has_custom_endpoint_url()
            .await
        {
            // AWS_ENDPOINT_URL or AWS_ENDPOINT_URL_S3 is set in this environment. It is left
            // alone: tests share the process environment.
            return;
        }

        config.disable_default_checksum_if_custom_endpoint().await;

        assert!(config.enable_default_checksum);
        assert!(config.additional_checksum_mode_by_default);
        assert!(config.full_object_checksum_by_default);
        assert_eq!(
            config.additional_checksum_algorithm,
            Some(ChecksumAlgorithm::Crc64Nvme)
        );
        assert_eq!(config.additional_checksum_mode, Some(ChecksumMode::Enabled));
        assert!(config.full_object_checksum);
    }

    #[tokio::test]
    async fn default_checksum_is_disabled_with_custom_endpoint() {
        for custom_source in [true, false] {
            let mut config = build_config(&["s3://src/k", "s3://dst/k"]);
            assert!(config.enable_default_checksum);
            // The endpoint is set behind the arguments, like AWS_ENDPOINT_URL or a profile does.
            let client_config = if custom_source {
                config.source_client_config.as_mut().unwrap()
            } else {
                config.target_client_config.as_mut().unwrap()
            };
            client_config.endpoint_url = Some("https://my.endpoint.local".to_string());

            config.disable_default_checksum_if_custom_endpoint().await;

            assert!(!config.enable_default_checksum);
            assert!(!config.additional_checksum_mode_by_default);
            assert_eq!(config.additional_checksum_algorithm, None);
            assert_eq!(config.additional_checksum_mode, None);
            assert!(!config.full_object_checksum);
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
    }

    #[tokio::test]
    async fn custom_endpoint_of_local_side_keeps_default_checksum() {
        // The client config of a local source or target is never used, so an endpoint URL
        // it resolves (e.g. from the default profile) must not turn the default checksum off.
        let mut config = build_config(&["./test_data/5byte.dat", "s3://dst/k"]);
        if config
            .target_client_config
            .as_ref()
            .unwrap()
            .has_custom_endpoint_url()
            .await
        {
            // AWS_ENDPOINT_URL or AWS_ENDPOINT_URL_S3 is set in this environment. It is left
            // alone: tests share the process environment.
            return;
        }
        assert!(config.enable_default_checksum);
        let additional_checksum_algorithm = config.additional_checksum_algorithm.clone();

        config.source_client_config.as_mut().unwrap().endpoint_url =
            Some("https://my.endpoint.local".to_string());
        config.disable_default_checksum_if_custom_endpoint().await;

        assert!(config.enable_default_checksum);
        assert_eq!(
            config.additional_checksum_algorithm,
            additional_checksum_algorithm
        );

        let mut config = build_config(&["s3://src/k", "./test_data/5byte.dat"]);
        assert!(config.additional_checksum_mode_by_default);

        config.target_client_config.as_mut().unwrap().endpoint_url =
            Some("https://my.endpoint.local".to_string());
        config.disable_default_checksum_if_custom_endpoint().await;

        assert!(config.additional_checksum_mode_by_default);
        assert!(config.additional_checksum_mode.is_some());
    }

    #[tokio::test]
    async fn explicit_checksum_options_are_kept_with_custom_endpoint() {
        let mut config = build_config(&[
            "--enable-additional-checksum",
            "--additional-checksum-algorithm",
            "SHA256",
            "s3://src/k",
            "s3://dst/k",
        ]);
        config.target_client_config.as_mut().unwrap().endpoint_url =
            Some("https://my.endpoint.local".to_string());

        config.disable_default_checksum_if_custom_endpoint().await;

        assert_eq!(
            config.additional_checksum_algorithm,
            Some(ChecksumAlgorithm::Sha256)
        );
        assert_eq!(config.additional_checksum_mode, Some(ChecksumMode::Enabled));
        assert_eq!(
            config
                .target_client_config
                .as_ref()
                .unwrap()
                .request_checksum_calculation,
            RequestChecksumCalculation::WhenSupported
        );
    }

    #[tokio::test]
    async fn explicit_full_object_checksum_is_kept_with_custom_endpoint() {
        let mut config = build_config(&["--full-object-checksum", "s3://src/k", "s3://dst/k"]);
        assert!(config.enable_default_checksum);
        assert!(config.full_object_checksum);
        assert!(!config.full_object_checksum_by_default);
        config.target_client_config.as_mut().unwrap().endpoint_url =
            Some("https://my.endpoint.local".to_string());

        config.disable_default_checksum_if_custom_endpoint().await;

        // Only the default algorithm is removed, as with --target-endpoint-url.
        assert!(!config.enable_default_checksum);
        assert_eq!(config.additional_checksum_algorithm, None);
        assert!(config.full_object_checksum);
    }
}
