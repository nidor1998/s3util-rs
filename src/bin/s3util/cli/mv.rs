use anyhow::{Result, anyhow};
use tracing::{error, info};
use url::Url;

use s3util_rs::Config;
use s3util_rs::config::ClientConfig;
use s3util_rs::types::StoragePath;

use crate::cli::{CopyPhase, ExitStatus, extract_keys, run_copy_phase};

pub async fn run_mv(config: Config) -> Result<ExitStatus> {
    check_not_self_move(&config).await?;

    let phase = run_copy_phase(config.clone()).await?;
    apply_mv_decision_tree(config, phase).await
}

/// Reject `mv` when source and target resolve to the same S3 object.
///
/// `mv` is copy-then-delete, so a self-move deletes what the copy just wrote.
/// On an unversioned bucket that destroys the object outright and still exits 0;
/// on a versioned bucket it survives only because the delete happens to target
/// the pre-copy version. The target key is resolved the same way the transfer
/// resolves it, so directory-style targets are caught too:
/// `mv s3://b/dir/file s3://b/dir/` resolves to the source key itself.
///
/// Two escapes keep legitimate moves working:
/// - Different source/target endpoints (as resolved by the SDK, see
///   `resolve_endpoint`) are different services, where equal bucket and key
///   names still name two distinct objects (e.g. migrating between two MinIO
///   instances that share a bucket name). So are two AWS partitions (e.g.
///   `aws` and `aws-cn`), but not two endpoints or regions of one partition.
///   Credentials and profiles are deliberately NOT compared: two profiles can
///   address the same object, and the guard must still fire then.
/// - An explicit `--source-version-id` turns the same-key `mv` into "promote
///   that version": the copy publishes it as the newest version and the
///   delete removes only the copied version, so nothing is destroyed. The
///   `null` pseudo-version is excluded — on an unversioned or suspended
///   bucket the copy overwrites the `null` version itself, and the delete
///   would then remove the object the copy just wrote.
///   An empty version ID is excluded as well, as it names no version.
///
/// Checked before the copy runs, so nothing is transferred or deleted.
async fn check_not_self_move(config: &Config) -> Result<()> {
    let (
        StoragePath::S3 {
            bucket: source_bucket,
            ..
        },
        StoragePath::S3 {
            bucket: target_bucket,
            ..
        },
    ) = (&config.source, &config.target)
    else {
        return Ok(());
    };

    if source_bucket != target_bucket {
        return Ok(());
    }

    let (source_key, target_key) = extract_keys(config)?;
    if source_key != target_key {
        return Ok(());
    }

    if config
        .version_id
        .as_deref()
        .is_some_and(|version_id| !version_id.is_empty() && version_id != "null")
    {
        return Ok(());
    }

    // Compared last, as resolving the endpoints reads the AWS config files.
    if resolve_endpoint(config.source_client_config.as_ref()).await
        != resolve_endpoint(config.target_client_config.as_ref()).await
    {
        return Ok(());
    }

    Err(anyhow!(
        "cannot mv an object onto itself: source and target both resolve to \
         s3://{source_bucket}/{source_key}. mv is copy-then-delete, so this \
         would delete the object it just wrote; use cp to rewrite an object \
         in place"
    ))
}

/// The service an S3 client talks to. Within one service, a bucket name
/// identifies one bucket.
#[derive(Debug, PartialEq, Eq)]
enum ServiceEndpoint {
    /// An AWS partition: bucket names are unique within it, whichever region or
    /// endpoint is used, but not across partitions.
    Aws(&'static str),
    Custom(String),
}

const DEFAULT_PARTITION: &str = "aws";

/// Returns the service the S3 client will use, comparable between source and
/// target.
///
/// The endpoint is resolved as the SDK does, because it can come from a profile
/// or an environment variable as well as from the command line. The partition of
/// AWS is taken from the endpoint host, or from the region with the default
/// endpoint. Two host names of one custom service (e.g. `localhost` and
/// `127.0.0.1`) are not recognised as the same endpoint.
async fn resolve_endpoint(client_config: Option<&ClientConfig>) -> ServiceEndpoint {
    let (endpoint_url, region) = match client_config {
        Some(client_config) => client_config.custom_endpoint_url_and_region().await,
        None => (None, None),
    };

    service_endpoint(endpoint_url.as_deref(), region.as_deref())
}

/// Returns the service at a resolved custom endpoint URL, or at the default
/// endpoint of the region if there is none.
fn service_endpoint(endpoint_url: Option<&str>, region: Option<&str>) -> ServiceEndpoint {
    let Some(endpoint_url) = endpoint_url else {
        return ServiceEndpoint::Aws(region.map_or(DEFAULT_PARTITION, partition_of_region));
    };

    // Parsing normalizes the case of the scheme and the host, the default port
    // and an empty path. The SDK reports an invalid URL when it is used.
    let Ok(url) = Url::parse(endpoint_url) else {
        return ServiceEndpoint::Custom(endpoint_url.to_string());
    };

    match url.host_str().and_then(partition_of_aws_host) {
        Some(partition) => ServiceEndpoint::Aws(partition),
        None => ServiceEndpoint::Custom(url.as_str().trim_end_matches('/').to_string()),
    }
}

/// Returns the partition of a region. As in the SDK, a region of no known
/// partition belongs to the default one.
///
/// This table and the one in `partition_of_aws_host` mirror the partitions
/// embedded in the SDK (`endpoint_lib.rs` of `aws-sdk-s3`), which it does not
/// expose. A partition missing here can let a self-move through.
fn partition_of_region(region: &str) -> &'static str {
    [
        ("cn-", "aws-cn"),
        ("us-gov-", "aws-us-gov"),
        ("us-iso-", "aws-iso"),
        ("us-isob-", "aws-iso-b"),
        ("eu-isoe-", "aws-iso-e"),
        ("us-isof-", "aws-iso-f"),
        ("eusc-", "aws-eusc"),
    ]
    .into_iter()
    .find(|(prefix, _)| region.starts_with(prefix))
    .map_or(DEFAULT_PARTITION, |(_, partition)| partition)
}

/// Returns the partition of an AWS endpoint host, or `None` if the host is not
/// in an AWS domain or names a customer's own server.
fn partition_of_aws_host(host: &str) -> Option<&'static str> {
    let (suffix, partition) = [
        (".amazonaws.com", DEFAULT_PARTITION),
        (".api.aws", DEFAULT_PARTITION),
        (".amazonaws.com.cn", "aws-cn"),
        (".api.amazonwebservices.com.cn", "aws-cn"),
        (".c2s.ic.gov", "aws-iso"),
        (".api.aws.ic.gov", "aws-iso"),
        (".sc2s.sgov.gov", "aws-iso-b"),
        (".api.aws.scloud", "aws-iso-b"),
        (".cloud.adc-e.uk", "aws-iso-e"),
        (".api.cloud-aws.adc-e.uk", "aws-iso-e"),
        (".csp.hci.ic.gov", "aws-iso-f"),
        (".api.aws.hci.ic.gov", "aws-iso-f"),
        (".amazonaws.eu", "aws-eusc"),
        (".api.amazonwebservices.eu", "aws-eusc"),
    ]
    .into_iter()
    .find(|(suffix, _)| host.ends_with(suffix))?;

    if is_customer_host(host.strip_suffix(suffix)?) {
        return None;
    }

    // GovCloud shares its domains with the default partition, so only the region
    // in the host tells them apart. Legacy hosts join it to the service name
    // (e.g. `s3-us-gov-west-1.amazonaws.com`).
    let is_gov_cloud = partition == DEFAULT_PARTITION
        && host.split('.').any(|label| {
            let region = label
                .strip_prefix("s3-fips-")
                .or_else(|| label.strip_prefix("s3-"))
                .unwrap_or(label);
            partition_of_region(region) == "aws-us-gov"
        });

    Some(if is_gov_cloud {
        "aws-us-gov"
    } else {
        partition
    })
}

/// Returns true if a host in an AWS domain, given without the domain, is the
/// public DNS name of an EC2 instance or a load balancer, which can serve any
/// S3-compatible storage.
///
/// Only these names are excluded, rather than accepting only known S3 names: an
/// S3 endpoint missing from such a list could let a self-move through.
fn is_customer_host(host: &str) -> bool {
    let mut labels = host.rsplit('.');
    match (labels.next(), labels.next()) {
        // `ec2-*.compute-1` (us-east-1) and `ec2-*.<region>.compute`
        (Some("compute-1" | "compute"), Some(_)) => true,
        // `<name>.<region>.elb` (Application and Classic Load Balancer)
        (Some("elb"), Some(_)) => true,
        // `<name>.elb.<region>` (Network Load Balancer), but not a bucket named
        // `elb` at a legacy endpoint (`elb.s3`, `elb.s3-<region>`)
        (Some(region), Some("elb")) => !region.starts_with("s3") && labels.next().is_some(),
        _ => false,
    }
}

async fn apply_mv_decision_tree(config: Config, phase: CopyPhase) -> Result<ExitStatus> {
    // Gate 1: cancellation observed during/after transfer
    if phase.cancelled {
        return Ok(ExitStatus::Cancelled);
    }

    // Gate 2: transfer error
    let outcome = match phase.transfer_result {
        Ok(o) => o,
        Err(e) => {
            error!(error = format!("{e:#}"), "copy failed; source not deleted.");
            return Err(e);
        }
    };

    // Gate 3: verification warning
    if phase.has_warning && !config.no_fail_on_verify_error {
        let msg =
            "verification failed; source not deleted (use --no-fail-on-verify-error to override)";
        error!("{msg}");
        return Err(anyhow!(msg));
    }

    // Gate 4: defensive cancellation re-check (token may have flipped between
    // gate 1 and now if a SIGINT arrived while gate 2/3 were evaluating).
    if phase.cancellation_token.is_cancelled() {
        return Ok(ExitStatus::Cancelled);
    }

    // Resolve version-id: explicit user-supplied --source-version-id wins;
    // otherwise fall back to the value captured by the transfer.
    let version_id = config.version_id.clone().or(outcome.source_version_id);

    let version_id_for_log = version_id.clone().unwrap_or_default();

    if config.dry_run {
        info!(
            key = %phase.source_key,
            version_id = %version_id_for_log,
            "[dry-run] would delete source object."
        );
        return Ok(ExitStatus::Success);
    }

    match phase
        .source_storage
        .delete_object(&phase.source_key, version_id)
        .await
    {
        Ok(_) => {
            info!(
                key = %phase.source_key,
                version_id = %version_id_for_log,
                "Source delete completed."
            );
            Ok(ExitStatus::Success)
        }
        Err(e) => {
            error!(error = format!("{e:#}"), "source delete failed.");
            Err(e)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::CopyPhase;
    use anyhow::anyhow;
    use async_channel::Sender;
    use async_trait::async_trait;
    use aws_sdk_s3::Client;
    use aws_sdk_s3::operation::delete_object::DeleteObjectOutput;
    use aws_sdk_s3::operation::get_object::GetObjectOutput;
    use aws_sdk_s3::operation::get_object_tagging::GetObjectTaggingOutput;
    use aws_sdk_s3::operation::head_object::HeadObjectOutput;
    use aws_sdk_s3::operation::put_object::PutObjectOutput;
    use aws_sdk_s3::operation::put_object_tagging::PutObjectTaggingOutput;
    use aws_sdk_s3::types::{ChecksumMode, ObjectPart, Tagging};
    use aws_smithy_types::checksum_config::RequestChecksumCalculation;
    use leaky_bucket::RateLimiter;
    use s3util_rs::config::{CLITimeoutConfig, RetryConfig, TransferConfig};
    use s3util_rs::storage::{Storage, StorageTrait};
    use s3util_rs::transfer::TransferOutcome;
    use s3util_rs::types::token::{PipelineCancellationToken, create_pipeline_cancellation_token};
    use s3util_rs::types::{
        ClientConfigLocation, ObjectChecksum, S3Credentials, SseCustomerKey, StoragePath,
        SyncStatistics,
    };
    use std::path::PathBuf;
    use std::sync::{Arc, Mutex};
    use tokio::sync::Semaphore;

    /// Recorded `(key, version_id)` pair from a `delete_object` invocation.
    type DeleteCall = (String, Option<String>);

    /// Configurable result for `FakeSourceStorage::delete_object`.
    #[derive(Clone, Debug)]
    enum DeleteResult {
        Ok,
        Err(String),
    }

    /// Fake `Storage` impl that records every `delete_object` call and returns
    /// a configurable result. Every other StorageTrait method is
    /// `unimplemented!()` since `apply_mv_decision_tree` only calls
    /// `delete_object`.
    #[derive(Clone, Debug)]
    struct FakeSourceStorage {
        delete_calls: Arc<Mutex<Vec<DeleteCall>>>,
        delete_result: Arc<Mutex<DeleteResult>>,
    }

    impl FakeSourceStorage {
        fn new(delete_result: DeleteResult) -> Self {
            Self {
                delete_calls: Arc::new(Mutex::new(Vec::new())),
                delete_result: Arc::new(Mutex::new(delete_result)),
            }
        }

        fn recorded_calls(&self) -> Vec<DeleteCall> {
            self.delete_calls.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl StorageTrait for FakeSourceStorage {
        fn is_local_storage(&self) -> bool {
            false
        }
        fn is_express_onezone_storage(&self) -> bool {
            false
        }
        async fn get_object(
            &self,
            _key: &str,
            _version_id: Option<String>,
            _checksum_mode: Option<ChecksumMode>,
            _range: Option<String>,
            _sse_c: Option<String>,
            _sse_c_key: SseCustomerKey,
            _sse_c_key_md5: Option<String>,
        ) -> Result<GetObjectOutput> {
            unimplemented!()
        }
        async fn get_object_tagging(
            &self,
            _key: &str,
            _version_id: Option<String>,
        ) -> Result<GetObjectTaggingOutput> {
            unimplemented!()
        }
        async fn head_object(
            &self,
            _key: &str,
            _version_id: Option<String>,
            _checksum_mode: Option<ChecksumMode>,
            _range: Option<String>,
            _sse_c: Option<String>,
            _sse_c_key: SseCustomerKey,
            _sse_c_key_md5: Option<String>,
        ) -> Result<HeadObjectOutput> {
            unimplemented!()
        }
        async fn head_object_first_part(
            &self,
            _key: &str,
            _version_id: Option<String>,
            _checksum_mode: Option<ChecksumMode>,
            _sse_c: Option<String>,
            _sse_c_key: SseCustomerKey,
            _sse_c_key_md5: Option<String>,
        ) -> Result<HeadObjectOutput> {
            unimplemented!()
        }
        async fn get_object_parts(
            &self,
            _key: &str,
            _version_id: Option<String>,
            _sse_c: Option<String>,
            _sse_c_key: SseCustomerKey,
            _sse_c_key_md5: Option<String>,
        ) -> Result<Vec<ObjectPart>> {
            unimplemented!()
        }
        async fn get_object_parts_attributes(
            &self,
            _key: &str,
            _version_id: Option<String>,
            _max_parts: i32,
            _sse_c: Option<String>,
            _sse_c_key: SseCustomerKey,
            _sse_c_key_md5: Option<String>,
        ) -> Result<Vec<ObjectPart>> {
            unimplemented!()
        }
        async fn put_object(
            &self,
            _key: &str,
            _source: Storage,
            _source_key: &str,
            _source_size: u64,
            _source_additional_checksum: Option<String>,
            _get_object_output_first_chunk: GetObjectOutput,
            _tagging: Option<String>,
            _object_checksum: Option<ObjectChecksum>,
            _if_none_match: Option<String>,
        ) -> Result<PutObjectOutput> {
            unimplemented!()
        }
        async fn put_object_tagging(
            &self,
            _key: &str,
            _version_id: Option<String>,
            _tagging: Tagging,
        ) -> Result<PutObjectTaggingOutput> {
            unimplemented!()
        }
        async fn delete_object(
            &self,
            key: &str,
            version_id: Option<String>,
        ) -> Result<DeleteObjectOutput> {
            self.delete_calls
                .lock()
                .unwrap()
                .push((key.to_string(), version_id));
            match &*self.delete_result.lock().unwrap() {
                DeleteResult::Ok => Ok(DeleteObjectOutput::builder().build()),
                DeleteResult::Err(msg) => Err(anyhow!(msg.clone())),
            }
        }
        fn get_client(&self) -> Option<Arc<Client>> {
            None
        }
        fn get_stats_sender(&self) -> Sender<SyncStatistics> {
            async_channel::unbounded().0
        }
        async fn send_stats(&self, _stats: SyncStatistics) {}
        fn get_local_path(&self) -> PathBuf {
            PathBuf::new()
        }
        fn get_rate_limit_bandwidth(&self) -> Option<Arc<RateLimiter>> {
            None
        }
        fn generate_copy_source_key(&self, _key: &str, _version_id: Option<String>) -> String {
            unimplemented!()
        }
        fn set_warning(&self) {}
    }

    /// Build a minimal Config sufficient for `apply_mv_decision_tree`. The
    /// gate logic only reads `no_fail_on_verify_error` and `version_id`; every
    /// other field can stay at a default value.
    fn minimal_config() -> Config {
        Config {
            source: StoragePath::S3 {
                bucket: "src".to_string(),
                prefix: "k".to_string(),
            },
            target: StoragePath::S3 {
                bucket: "dst".to_string(),
                prefix: "k".to_string(),
            },
            show_progress: false,
            source_client_config: None,
            target_client_config: None,
            tracing_config: None,
            transfer_config: TransferConfig {
                multipart_threshold: 8 * 1024 * 1024,
                multipart_chunksize: 8 * 1024 * 1024,
                auto_chunksize: false,
            },
            disable_tagging: false,
            server_side_copy: false,
            no_guess_mime_type: false,
            disable_multipart_verify: false,
            disable_etag_verify: false,
            disable_additional_checksum_verify: false,
            storage_class: None,
            sse: None,
            sse_kms_key_id: s3util_rs::types::SseKmsKeyId { id: None },
            source_sse_c: None,
            source_sse_c_key: SseCustomerKey { key: None },
            source_sse_c_key_md5: None,
            target_sse_c: None,
            target_sse_c_key: SseCustomerKey { key: None },
            target_sse_c_key_md5: None,
            canned_acl: None,
            additional_checksum_mode: None,
            additional_checksum_algorithm: None,
            cache_control: None,
            content_disposition: None,
            content_encoding: None,
            content_language: None,
            content_type: None,
            expires: None,
            metadata: None,
            no_sync_system_metadata: false,
            no_sync_user_defined_metadata: false,
            website_redirect: None,
            tagging: None,
            put_last_modified_metadata: false,
            disable_payload_signing: false,
            disable_content_md5_header: false,
            full_object_checksum: false,
            source_accelerate: false,
            target_accelerate: false,
            source_request_payer: false,
            target_request_payer: false,
            if_none_match: false,
            disable_stalled_stream_protection: false,
            disable_express_one_zone_additional_checksum: false,
            max_parallel_uploads: 1,
            rate_limit_bandwidth: None,
            version_id: None,
            is_stdio_source: false,
            is_stdio_target: false,
            no_fail_on_verify_error: false,
            fail_on_unreadable_source_tags: false,
            skip_existing: false,
            dry_run: false,
            enable_sync_object_annotations: false,
            disable_check_annotation_etag: false,
            enable_default_checksum: false,
            additional_checksum_mode_by_default: false,
            full_object_checksum_by_default: false,
        }
    }

    /// Synthesize a `CopyPhase` directly so tests can drive
    /// `apply_mv_decision_tree` without ever calling `run_copy_phase`.
    fn synth_phase(
        transfer_result: Result<TransferOutcome>,
        has_warning: bool,
        cancelled: bool,
        fake_source: Storage,
        token: PipelineCancellationToken,
    ) -> CopyPhase {
        CopyPhase {
            transfer_result,
            source_storage: fake_source,
            source_key: "key".to_string(),
            cancellation_token: token,
            cancelled,
            has_warning,
        }
    }

    /// `mv s3://b/k s3://b/k` is copy-then-delete onto the same object, which
    /// destroys it on an unversioned bucket. It must be rejected before the
    /// copy runs.
    #[tokio::test]
    async fn self_move_identical_keys_is_rejected() {
        let mut config = minimal_config();
        config.source = StoragePath::S3 {
            bucket: "b".to_string(),
            prefix: "dir/file.txt".to_string(),
        };
        config.target = StoragePath::S3 {
            bucket: "b".to_string(),
            prefix: "dir/file.txt".to_string(),
        };

        let err = check_not_self_move(&config)
            .await
            .expect_err("self-move must be rejected");
        assert!(
            err.to_string().contains("onto itself"),
            "error must explain the self-move, got: {err}"
        );
    }

    /// The directory-style form resolves to the source key by appending the
    /// basename, so it is the same data-loss case spelled differently.
    #[tokio::test]
    async fn self_move_via_directory_style_target_is_rejected() {
        let mut config = minimal_config();
        config.source = StoragePath::S3 {
            bucket: "b".to_string(),
            prefix: "dir/file.txt".to_string(),
        };
        config.target = StoragePath::S3 {
            bucket: "b".to_string(),
            prefix: "dir/".to_string(),
        };

        assert!(
            check_not_self_move(&config).await.is_err(),
            "`mv s3://b/dir/file.txt s3://b/dir/` resolves to the source key and must be rejected"
        );
    }

    /// `mv s3://b/file.txt s3://b` — a bucket-only target resolves by appending
    /// the source basename, which for a root-level source is the source key.
    #[tokio::test]
    async fn self_move_via_bucket_only_target_is_rejected() {
        let mut config = minimal_config();
        config.source = StoragePath::S3 {
            bucket: "b".to_string(),
            prefix: "file.txt".to_string(),
        };
        config.target = StoragePath::S3 {
            bucket: "b".to_string(),
            prefix: String::new(),
        };

        assert!(
            check_not_self_move(&config).await.is_err(),
            "`mv s3://b/file.txt s3://b` resolves to the source key and must be rejected"
        );
    }

    /// The same bucket-only target is a legitimate move when the source lives in
    /// a subdirectory — it relocates the object to the bucket root.
    #[tokio::test]
    async fn bucket_only_target_from_subdirectory_is_allowed() {
        let mut config = minimal_config();
        config.source = StoragePath::S3 {
            bucket: "b".to_string(),
            prefix: "dir/file.txt".to_string(),
        };
        config.target = StoragePath::S3 {
            bucket: "b".to_string(),
            prefix: String::new(),
        };

        assert!(
            check_not_self_move(&config).await.is_ok(),
            "moving dir/file.txt to the bucket root is a genuine move"
        );
    }

    #[tokio::test]
    async fn genuine_moves_are_allowed() {
        // Same bucket, different key.
        let mut config = minimal_config();
        config.source = StoragePath::S3 {
            bucket: "b".to_string(),
            prefix: "a.txt".to_string(),
        };
        config.target = StoragePath::S3 {
            bucket: "b".to_string(),
            prefix: "b.txt".to_string(),
        };
        assert!(check_not_self_move(&config).await.is_ok());

        // Same key, different bucket.
        config.target = StoragePath::S3 {
            bucket: "other".to_string(),
            prefix: "a.txt".to_string(),
        };
        assert!(check_not_self_move(&config).await.is_ok());

        // Directory-style target that resolves to a different key.
        config.target = StoragePath::S3 {
            bucket: "b".to_string(),
            prefix: "dir/".to_string(),
        };
        assert!(check_not_self_move(&config).await.is_ok());

        // Non-S3 target is never a self-move.
        config.target = StoragePath::Local(PathBuf::from("/tmp/a.txt"));
        assert!(check_not_self_move(&config).await.is_ok());

        // Stdio on either side is never a self-move (rejected earlier by clap,
        // but the guard must not misfire or panic on it).
        config.target = StoragePath::Stdio;
        assert!(check_not_self_move(&config).await.is_ok());
        config.source = StoragePath::Stdio;
        config.target = StoragePath::S3 {
            bucket: "b".to_string(),
            prefix: "a.txt".to_string(),
        };
        assert!(check_not_self_move(&config).await.is_ok());

        // Local source to S3 target — different storage kinds, never a self-move.
        config.source = StoragePath::Local(PathBuf::from("/tmp/a.txt"));
        assert!(check_not_self_move(&config).await.is_ok());
    }

    /// A `ClientConfig` that matters to `check_not_self_move` only through its
    /// `endpoint_url`; every other field is a neutral default.
    fn client_config_with_endpoint(endpoint_url: Option<&str>) -> ClientConfig {
        ClientConfig {
            client_config_location: ClientConfigLocation {
                aws_config_file: None,
                aws_shared_credentials_file: None,
            },
            credential: S3Credentials::FromEnvironment,
            // Set so that loading the SDK config does not look the region up.
            region: Some("us-east-1".to_string()),
            endpoint_url: endpoint_url.map(String::from),
            force_path_style: false,
            accelerate: false,
            request_payer: None,
            retry_config: RetryConfig {
                aws_max_attempts: 1,
                initial_backoff_milliseconds: 0,
            },
            cli_timeout_config: CLITimeoutConfig {
                operation_timeout_milliseconds: None,
                operation_attempt_timeout_milliseconds: None,
                connect_timeout_milliseconds: None,
                read_timeout_milliseconds: None,
            },
            disable_stalled_stream_protection: false,
            request_checksum_calculation: RequestChecksumCalculation::WhenRequired,
            parallel_upload_semaphore: Arc::new(Semaphore::new(1)),
        }
    }

    /// Source and target spelling the same object: `s3://b/dir/file.txt` on
    /// both sides.
    fn self_move_shaped_config() -> Config {
        let mut config = minimal_config();
        config.source = StoragePath::S3 {
            bucket: "b".to_string(),
            prefix: "dir/file.txt".to_string(),
        };
        config.target = StoragePath::S3 {
            bucket: "b".to_string(),
            prefix: "dir/file.txt".to_string(),
        };
        config
    }

    /// The same bucket and key on two different endpoints are two distinct
    /// objects — e.g. migrating between two MinIO instances that share a
    /// bucket name — so the guard must not fire across endpoints.
    #[tokio::test]
    async fn same_names_on_different_endpoints_are_not_a_self_move() {
        let mut config = self_move_shaped_config();
        config.source_client_config =
            Some(client_config_with_endpoint(Some("http://old-storage:9000")));
        config.target_client_config =
            Some(client_config_with_endpoint(Some("http://new-storage:9000")));

        assert!(
            check_not_self_move(&config).await.is_ok(),
            "equal bucket/key names on two different endpoints are two different objects"
        );
    }

    /// One side on AWS (no endpoint override), the other on a custom endpoint:
    /// different services as well.
    #[test]
    fn default_and_custom_endpoints_are_different_services() {
        assert_ne!(
            service_endpoint(None, Some("us-east-1")),
            service_endpoint(Some("http://minio:9000"), Some("us-east-1"))
        );
    }

    /// Equal explicit endpoints are the same service, so the guard must still
    /// fire — the endpoint escape must not swallow the actual data-loss case.
    /// Credentials are deliberately not consulted: two different profiles can
    /// address the same object.
    #[tokio::test]
    async fn self_move_on_the_same_explicit_endpoint_is_still_rejected() {
        let mut config = self_move_shaped_config();
        config.source_client_config = Some(client_config_with_endpoint(Some("http://minio:9000")));
        config.target_client_config = Some(client_config_with_endpoint(Some("http://minio:9000")));

        assert!(check_not_self_move(&config).await.is_err());
    }

    /// Two spellings of one endpoint are the same service.
    #[tokio::test]
    async fn self_move_on_differently_spelled_endpoints_is_rejected() {
        for (source, target) in [
            ("http://minio:9000", "http://minio:9000/"),
            ("http://minio:9000", "HTTP://MinIO:9000"),
            ("https://minio", "https://minio:443"),
        ] {
            let mut config = self_move_shaped_config();
            config.source_client_config = Some(client_config_with_endpoint(Some(source)));
            config.target_client_config = Some(client_config_with_endpoint(Some(target)));

            assert!(
                check_not_self_move(&config).await.is_err(),
                "{source} and {target} are the same endpoint"
            );
        }
    }

    /// An AWS endpoint given explicitly is the same service as the default
    /// one, where a bucket name identifies one bucket.
    #[test]
    fn default_and_explicit_aws_endpoints_are_the_same_service() {
        assert_eq!(
            service_endpoint(None, Some("us-east-1")),
            service_endpoint(
                Some("https://s3.us-east-1.amazonaws.com"),
                Some("us-east-1")
            )
        );
    }

    /// EC2 instances and load balancers have names in the AWS domains, but each
    /// can serve its own S3-compatible storage.
    #[test]
    fn customer_hosts_in_aws_domains_are_custom_services() {
        for (source, target) in [
            (
                "http://ec2-203-0-113-25.compute-1.amazonaws.com:9000",
                "http://ec2-203-0-113-26.compute-1.amazonaws.com:9000",
            ),
            (
                "http://ec2-203-0-113-25.us-west-2.compute.amazonaws.com:9000",
                "http://ec2-203-0-113-26.us-west-2.compute.amazonaws.com:9000",
            ),
            (
                "http://ec2-203-0-113-25.cn-north-1.compute.amazonaws.com.cn:9000",
                "http://ec2-203-0-113-26.cn-north-1.compute.amazonaws.com.cn:9000",
            ),
            (
                "http://minio-a-1234567890.us-east-1.elb.amazonaws.com",
                "http://minio-b-1234567890.us-east-1.elb.amazonaws.com",
            ),
            (
                "http://minio-a-0123456789abcdef.elb.us-east-1.amazonaws.com",
                "http://minio-b-0123456789abcdef.elb.us-east-1.amazonaws.com",
            ),
        ] {
            let source = service_endpoint(Some(source), Some("us-east-1"));
            let target = service_endpoint(Some(target), Some("us-east-1"));

            assert!(matches!(source, ServiceEndpoint::Custom(_)), "{source:?}");
            assert_ne!(source, target);
        }
    }

    /// Every form of S3 endpoint must stay AWS: one taken for a custom service
    /// would let a self-move through.
    #[test]
    fn s3_endpoint_forms_are_aws() {
        for endpoint in [
            "https://s3-us-west-2.amazonaws.com",
            "https://s3-fips.us-east-1.amazonaws.com",
            "https://s3-accelerate.amazonaws.com",
            "https://s3-accelerate.dualstack.amazonaws.com",
            "https://bucket.vpce-1a2b3c4d-5e6f.s3.us-east-1.vpce.amazonaws.com",
            "https://ap-123456789012.s3-accesspoint.us-east-1.amazonaws.com",
            "https://s3express-use1-az4.us-east-1.amazonaws.com",
            // Buckets named like the customer hosts.
            "https://compute.s3.us-east-1.amazonaws.com",
            "https://elb.s3.amazonaws.com",
            "https://my.elb.s3.amazonaws.com",
            "https://my.elb.s3-us-west-2.amazonaws.com",
        ] {
            assert_eq!(
                service_endpoint(Some(endpoint), Some("us-east-1")),
                ServiceEndpoint::Aws("aws"),
                "{endpoint}"
            );
        }
    }

    /// Bucket names are unique only within an AWS partition, so equal names in
    /// two partitions are two distinct objects.
    #[test]
    fn aws_partitions_are_different_services() {
        for (region, endpoint) in [
            ("cn-north-1", None),
            ("cn-north-1", Some("https://s3.cn-north-1.amazonaws.com.cn")),
            (
                "cn-north-1",
                Some("https://s3.dualstack.cn-north-1.api.amazonwebservices.com.cn"),
            ),
            ("us-gov-west-1", None),
            (
                "us-gov-west-1",
                Some("https://s3.us-gov-west-1.amazonaws.com"),
            ),
            (
                "us-gov-west-1",
                Some("https://s3-fips.dualstack.us-gov-west-1.api.aws"),
            ),
            (
                "us-gov-west-1",
                Some("https://s3-us-gov-west-1.amazonaws.com"),
            ),
            (
                "us-gov-west-1",
                Some("https://s3-fips-us-gov-west-1.amazonaws.com"),
            ),
            ("us-iso-east-1", None),
            ("us-isob-east-1", None),
            ("eusc-de-east-1", None),
            ("eu-isoe-west-1", None),
            ("us-isof-south-1", None),
        ] {
            assert_ne!(
                service_endpoint(None, Some("us-east-1")),
                service_endpoint(endpoint, Some(region)),
                "{region} {endpoint:?}"
            );
        }
    }

    /// Within one partition a bucket name identifies one bucket, whichever
    /// region or endpoint of the partition is used.
    #[test]
    fn endpoints_of_one_aws_partition_are_the_same_service() {
        for (source_region, target_region, target_endpoint) in [
            ("us-east-1", "eu-west-1", None),
            ("us-east-1", "us-east-1", Some("https://s3.amazonaws.com")),
            (
                "us-east-1",
                "us-east-1",
                Some("https://s3.dualstack.us-east-1.api.aws"),
            ),
            // Only a region label selects GovCloud, not any label containing it.
            (
                "us-east-1",
                "us-east-1",
                Some("https://my-us-gov-data.s3.us-east-1.amazonaws.com"),
            ),
            ("cn-north-1", "cn-northwest-1", None),
            (
                "cn-north-1",
                "cn-north-1",
                Some("https://s3.cn-north-1.amazonaws.com.cn"),
            ),
            (
                "cn-north-1",
                "cn-north-1",
                Some("https://s3.dualstack.cn-north-1.api.amazonwebservices.com.cn"),
            ),
            (
                "us-gov-west-1",
                "us-gov-west-1",
                Some("https://s3.us-gov-west-1.amazonaws.com"),
            ),
            (
                "us-gov-west-1",
                "us-gov-east-1",
                Some("https://s3-fips.dualstack.us-gov-east-1.api.aws"),
            ),
            (
                "us-iso-east-1",
                "us-iso-east-1",
                Some("https://s3.us-iso-east-1.c2s.ic.gov"),
            ),
            (
                "us-isob-east-1",
                "us-isob-east-1",
                Some("https://s3.us-isob-east-1.sc2s.sgov.gov"),
            ),
            (
                "us-iso-east-1",
                "us-iso-east-1",
                Some("https://s3.dualstack.us-iso-east-1.api.aws.ic.gov"),
            ),
            (
                "us-isob-east-1",
                "us-isob-east-1",
                Some("https://s3.dualstack.us-isob-east-1.api.aws.scloud"),
            ),
            (
                "eusc-de-east-1",
                "eusc-de-east-1",
                Some("https://s3.eusc-de-east-1.amazonaws.eu"),
            ),
            (
                "eusc-de-east-1",
                "eusc-de-east-1",
                Some("https://s3.dualstack.eusc-de-east-1.api.amazonwebservices.eu"),
            ),
            (
                "eu-isoe-west-1",
                "eu-isoe-west-1",
                Some("https://s3.eu-isoe-west-1.cloud.adc-e.uk"),
            ),
            (
                "eu-isoe-west-1",
                "eu-isoe-west-1",
                Some("https://s3.dualstack.eu-isoe-west-1.api.cloud-aws.adc-e.uk"),
            ),
            (
                "us-isof-south-1",
                "us-isof-south-1",
                Some("https://s3.us-isof-south-1.csp.hci.ic.gov"),
            ),
            (
                "us-isof-south-1",
                "us-isof-south-1",
                Some("https://s3.dualstack.us-isof-south-1.api.aws.hci.ic.gov"),
            ),
        ] {
            assert_eq!(
                service_endpoint(None, Some(source_region)),
                service_endpoint(target_endpoint, Some(target_region)),
                "{source_region} -> {target_region} {target_endpoint:?}"
            );
        }
    }

    /// Only the AWS domains themselves are AWS, not names that contain them.
    #[test]
    fn aws_lookalike_endpoint_is_not_the_default_endpoint() {
        for endpoint in ["http://notamazonaws.com", "http://amazonaws.com.example"] {
            assert_ne!(
                service_endpoint(None, Some("us-east-1")),
                service_endpoint(Some(endpoint), Some("us-east-1")),
                "{endpoint}"
            );
        }
    }

    /// An explicit `--source-version-id` makes the same-key mv the "promote a
    /// version" operation: the copy publishes that version as the newest one
    /// and the delete removes only the copied version
    /// (`apply_mv_decision_tree` resolves the delete's version-id from
    /// `config.version_id` first), so nothing is destroyed.
    #[tokio::test]
    async fn self_move_with_explicit_version_id_is_allowed_as_version_promotion() {
        let mut config = self_move_shaped_config();
        config.version_id = Some("3sL4kqtJlcpXroDTDmJ+rmSpXd3dIbrHY".to_string());

        assert!(check_not_self_move(&config).await.is_ok());
    }

    /// ...except the `null` pseudo-version: on an unversioned or suspended
    /// bucket the copy overwrites the `null` version itself, so the delete
    /// would remove the object the copy just wrote — the original hazard.
    #[tokio::test]
    async fn self_move_with_null_pseudo_version_is_still_rejected() {
        let mut config = self_move_shaped_config();
        config.version_id = Some("null".to_string());

        assert!(check_not_self_move(&config).await.is_err());
    }

    /// An empty version ID (e.g. `--source-version-id "$UNSET"`) names no
    /// version, so the move is not a version promotion.
    #[tokio::test]
    async fn self_move_with_empty_version_id_is_still_rejected() {
        let mut config = self_move_shaped_config();
        config.version_id = Some(String::new());

        assert!(check_not_self_move(&config).await.is_err());
    }

    #[tokio::test]
    async fn gate_1_cancelled_returns_cancelled_no_delete() {
        let config = minimal_config();
        let fake = FakeSourceStorage::new(DeleteResult::Ok);
        let calls = fake.delete_calls.clone();
        let token = create_pipeline_cancellation_token();
        let phase = synth_phase(
            Ok(TransferOutcome::default()),
            false,
            true,
            Box::new(fake),
            token,
        );

        let result = apply_mv_decision_tree(config, phase).await.unwrap();
        assert!(matches!(result, ExitStatus::Cancelled));
        assert_eq!(calls.lock().unwrap().len(), 0);
    }

    #[tokio::test]
    async fn gate_2_transfer_err_returns_err_no_delete() {
        let config = minimal_config();
        let fake = FakeSourceStorage::new(DeleteResult::Ok);
        let calls = fake.delete_calls.clone();
        let token = create_pipeline_cancellation_token();
        let phase = synth_phase(
            Err(anyhow!("transfer failed")),
            false,
            false,
            Box::new(fake),
            token,
        );

        let err = apply_mv_decision_tree(config, phase).await.unwrap_err();
        assert!(err.to_string().contains("transfer failed"));
        assert_eq!(calls.lock().unwrap().len(), 0);
    }

    #[tokio::test]
    async fn gate_3_warning_without_flag_returns_err_no_delete() {
        let mut config = minimal_config();
        config.no_fail_on_verify_error = false;
        let fake = FakeSourceStorage::new(DeleteResult::Ok);
        let calls = fake.delete_calls.clone();
        let token = create_pipeline_cancellation_token();
        let phase = synth_phase(
            Ok(TransferOutcome::default()),
            true,
            false,
            Box::new(fake),
            token,
        );

        let err = apply_mv_decision_tree(config, phase).await.unwrap_err();
        assert!(err.to_string().contains("verification failed"));
        assert_eq!(calls.lock().unwrap().len(), 0);
    }

    #[tokio::test]
    async fn gate_3_warning_with_flag_proceeds_to_delete() {
        let mut config = minimal_config();
        config.no_fail_on_verify_error = true;
        let fake = FakeSourceStorage::new(DeleteResult::Ok);
        let calls = fake.delete_calls.clone();
        let token = create_pipeline_cancellation_token();
        let phase = synth_phase(
            Ok(TransferOutcome::default()),
            true,
            false,
            Box::new(fake),
            token,
        );

        let result = apply_mv_decision_tree(config, phase).await.unwrap();
        assert!(matches!(result, ExitStatus::Success));
        assert_eq!(calls.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn gate_4_late_cancellation_returns_cancelled_no_delete() {
        let config = minimal_config();
        let fake = FakeSourceStorage::new(DeleteResult::Ok);
        let calls = fake.delete_calls.clone();
        let token = create_pipeline_cancellation_token();
        // Force the token into the cancelled state but leave phase.cancelled
        // = false so gate 1 doesn't trip — only gate 4 catches this case.
        token.cancel();
        let phase = synth_phase(
            Ok(TransferOutcome::default()),
            false,
            false,
            Box::new(fake),
            token,
        );

        let result = apply_mv_decision_tree(config, phase).await.unwrap();
        assert!(matches!(result, ExitStatus::Cancelled));
        assert_eq!(calls.lock().unwrap().len(), 0);
    }

    #[tokio::test]
    async fn delete_ok_returns_success() {
        let config = minimal_config();
        let fake = FakeSourceStorage::new(DeleteResult::Ok);
        let calls = fake.delete_calls.clone();
        let token = create_pipeline_cancellation_token();
        let phase = synth_phase(
            Ok(TransferOutcome::default()),
            false,
            false,
            Box::new(fake),
            token,
        );

        let result = apply_mv_decision_tree(config, phase).await.unwrap();
        assert!(matches!(result, ExitStatus::Success));
        let recorded = calls.lock().unwrap().clone();
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].0, "key");
    }

    #[tokio::test]
    async fn delete_err_returns_err() {
        let config = minimal_config();
        let fake = FakeSourceStorage::new(DeleteResult::Err("delete boom".to_string()));
        let calls = fake.delete_calls.clone();
        let token = create_pipeline_cancellation_token();
        let phase = synth_phase(
            Ok(TransferOutcome::default()),
            false,
            false,
            Box::new(fake),
            token,
        );

        let err = apply_mv_decision_tree(config, phase).await.unwrap_err();
        assert!(err.to_string().contains("delete boom"));
        assert_eq!(calls.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn version_id_precedence_explicit_wins_over_captured() {
        let mut config = minimal_config();
        config.version_id = Some("USER".to_string());
        let fake = FakeSourceStorage::new(DeleteResult::Ok);
        let recorded_calls = fake.delete_calls.clone();
        let token = create_pipeline_cancellation_token();
        let outcome = TransferOutcome {
            source_version_id: Some("CAPTURED".to_string()),
        };
        let phase = synth_phase(Ok(outcome), false, false, Box::new(fake), token);

        let _ = apply_mv_decision_tree(config, phase).await.unwrap();
        let recorded = recorded_calls.lock().unwrap().clone();
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].1, Some("USER".to_string()));
    }

    #[tokio::test]
    async fn version_id_falls_back_to_captured_when_explicit_unset() {
        let config = minimal_config();
        let fake = FakeSourceStorage::new(DeleteResult::Ok);
        let recorded_calls = fake.delete_calls.clone();
        let token = create_pipeline_cancellation_token();
        let outcome = TransferOutcome {
            source_version_id: Some("CAPTURED".to_string()),
        };
        let phase = synth_phase(Ok(outcome), false, false, Box::new(fake), token);

        let _ = apply_mv_decision_tree(config, phase).await.unwrap();
        let recorded = recorded_calls.lock().unwrap().clone();
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].1, Some("CAPTURED".to_string()));
    }

    #[tokio::test]
    async fn version_id_none_when_neither_set() {
        let config = minimal_config();
        let fake = FakeSourceStorage::new(DeleteResult::Ok);
        let recorded_calls = fake.delete_calls.clone();
        let token = create_pipeline_cancellation_token();
        let phase = synth_phase(
            Ok(TransferOutcome::default()),
            false,
            false,
            Box::new(fake),
            token,
        );

        let _ = apply_mv_decision_tree(config, phase).await.unwrap();
        let recorded = recorded_calls.lock().unwrap().clone();
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].1, None);
    }

    #[test]
    fn fake_source_storage_recorded_calls_exposes_logged_invocations() {
        let fake = FakeSourceStorage::new(DeleteResult::Ok);
        // Manually push a call so the helper has something to surface.
        fake.delete_calls
            .lock()
            .unwrap()
            .push(("k".to_string(), Some("v".to_string())));
        assert_eq!(
            fake.recorded_calls(),
            vec![("k".to_string(), Some("v".to_string()))]
        );
    }

    #[test]
    fn fake_source_storage_storage_type_flags_are_false() {
        let fake = FakeSourceStorage::new(DeleteResult::Ok);
        assert!(!fake.is_local_storage());
        assert!(!fake.is_express_onezone_storage());
    }

    #[test]
    fn fake_source_storage_simple_getters_return_defaults() {
        let fake = FakeSourceStorage::new(DeleteResult::Ok);
        assert!(fake.get_client().is_none());
        assert!(fake.get_rate_limit_bandwidth().is_none());
        assert_eq!(fake.get_local_path(), PathBuf::new());
        // set_warning is a no-op on the fake; just confirm it doesn't panic.
        fake.set_warning();
    }

    #[tokio::test]
    async fn fake_source_storage_send_stats_does_not_panic() {
        let fake = FakeSourceStorage::new(DeleteResult::Ok);
        fake.send_stats(SyncStatistics::SyncBytes(0)).await;
        // get_stats_sender returns a fresh unbounded channel — must not panic.
        let _sender = fake.get_stats_sender();
    }

    #[tokio::test]
    #[should_panic(expected = "not implemented")]
    async fn fake_source_storage_get_object_panics_unimplemented() {
        let fake = FakeSourceStorage::new(DeleteResult::Ok);
        let _ = fake
            .get_object(
                "k",
                None,
                None,
                None,
                None,
                SseCustomerKey { key: None },
                None,
            )
            .await;
    }

    #[tokio::test]
    #[should_panic(expected = "not implemented")]
    async fn fake_source_storage_get_object_tagging_panics_unimplemented() {
        let fake = FakeSourceStorage::new(DeleteResult::Ok);
        let _ = fake.get_object_tagging("k", None).await;
    }

    #[tokio::test]
    #[should_panic(expected = "not implemented")]
    async fn fake_source_storage_head_object_panics_unimplemented() {
        let fake = FakeSourceStorage::new(DeleteResult::Ok);
        let _ = fake
            .head_object(
                "k",
                None,
                None,
                None,
                None,
                SseCustomerKey { key: None },
                None,
            )
            .await;
    }

    #[tokio::test]
    #[should_panic(expected = "not implemented")]
    async fn fake_source_storage_head_object_first_part_panics_unimplemented() {
        let fake = FakeSourceStorage::new(DeleteResult::Ok);
        let _ = fake
            .head_object_first_part("k", None, None, None, SseCustomerKey { key: None }, None)
            .await;
    }

    #[tokio::test]
    #[should_panic(expected = "not implemented")]
    async fn fake_source_storage_get_object_parts_panics_unimplemented() {
        let fake = FakeSourceStorage::new(DeleteResult::Ok);
        let _ = fake
            .get_object_parts("k", None, None, SseCustomerKey { key: None }, None)
            .await;
    }

    #[tokio::test]
    #[should_panic(expected = "not implemented")]
    async fn fake_source_storage_get_object_parts_attributes_panics_unimplemented() {
        let fake = FakeSourceStorage::new(DeleteResult::Ok);
        let _ = fake
            .get_object_parts_attributes("k", None, 0, None, SseCustomerKey { key: None }, None)
            .await;
    }

    #[tokio::test]
    #[should_panic(expected = "not implemented")]
    async fn fake_source_storage_put_object_tagging_panics_unimplemented() {
        let fake = FakeSourceStorage::new(DeleteResult::Ok);
        let tagging = Tagging::builder()
            .set_tag_set(Some(vec![]))
            .build()
            .unwrap();
        let _ = fake.put_object_tagging("k", None, tagging).await;
    }

    #[tokio::test]
    #[should_panic(expected = "not implemented")]
    async fn fake_source_storage_put_object_panics_unimplemented() {
        let fake = FakeSourceStorage::new(DeleteResult::Ok);
        let inner = FakeSourceStorage::new(DeleteResult::Ok);
        let storage: Storage = Box::new(inner);
        let _ = fake
            .put_object(
                "k",
                storage,
                "src_k",
                0,
                None,
                GetObjectOutput::builder().build(),
                None,
                None,
                None,
            )
            .await;
    }

    #[test]
    #[should_panic(expected = "not implemented")]
    fn fake_source_storage_generate_copy_source_key_panics_unimplemented() {
        let fake = FakeSourceStorage::new(DeleteResult::Ok);
        let _ = fake.generate_copy_source_key("k", None);
    }

    #[tokio::test]
    async fn dry_run_skips_source_delete() {
        // With config.dry_run = true, apply_mv_decision_tree must short-circuit
        // before the source `delete_object` call and return Success — even
        // though every other gate has been satisfied. Asserts the [dry-run]
        // path leaves the source untouched.
        let mut config = minimal_config();
        config.dry_run = true;
        let fake = FakeSourceStorage::new(DeleteResult::Ok);
        let calls = fake.delete_calls.clone();
        let token = create_pipeline_cancellation_token();
        let phase = synth_phase(
            Ok(TransferOutcome::default()),
            false,
            false,
            Box::new(fake),
            token,
        );

        let result = apply_mv_decision_tree(config, phase).await.unwrap();
        assert!(matches!(result, ExitStatus::Success));
        assert_eq!(
            calls.lock().unwrap().len(),
            0,
            "dry-run must NOT call delete_object on source"
        );
    }

    #[tokio::test]
    async fn delete_call_records_explicit_version_id_value_passed_through() {
        // Defense-in-depth: the test fake must record the *exact* version_id
        // string handed to delete_object, not a normalized form.
        let mut config = minimal_config();
        config.version_id = Some("v123".to_string());
        let fake = FakeSourceStorage::new(DeleteResult::Ok);
        let calls = fake.delete_calls.clone();
        let token = create_pipeline_cancellation_token();
        let phase = synth_phase(
            Ok(TransferOutcome::default()),
            false,
            false,
            Box::new(fake),
            token,
        );

        let _ = apply_mv_decision_tree(config, phase).await.unwrap();
        let recorded = calls.lock().unwrap().clone();
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].1, Some("v123".to_string()));
    }
}
