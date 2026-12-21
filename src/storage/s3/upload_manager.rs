use anyhow::{Context, Result, anyhow};
use async_channel::Sender;
use aws_sdk_s3::Client;
use aws_sdk_s3::operation::abort_multipart_upload::AbortMultipartUploadOutput;
use aws_sdk_s3::operation::complete_multipart_upload::CompleteMultipartUploadOutput;
use aws_sdk_s3::operation::get_object::GetObjectOutput;
use aws_sdk_s3::operation::put_object::PutObjectOutput;
use aws_sdk_s3::operation::put_object::builders::PutObjectFluentBuilder;
use aws_sdk_s3::operation::upload_part::UploadPartOutput;
use aws_sdk_s3::operation::upload_part::builders::UploadPartFluentBuilder;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::primitives::{DateTime, DateTimeFormat};
use aws_sdk_s3::types::{
    ChecksumAlgorithm, ChecksumType, CompletedMultipartUpload, CompletedPart, MetadataDirective,
    ObjectCannedAcl, ObjectPart, RequestPayer, ServerSideEncryption, StorageClass,
    TaggingDirective,
};
use aws_smithy_types_convert::date_time::DateTimeExt;
use base64::{Engine as _, engine::general_purpose};
use futures::FutureExt;
use futures::stream::{FuturesUnordered, StreamExt};
use leaky_bucket::RateLimiter;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use time::OffsetDateTime;
use tokio::io::AsyncReadExt;
use tokio::task;
use tokio::task::JoinHandle;
use tracing::{debug, error, trace, warn};

use crate::config::Config;
use crate::storage;
use crate::storage::checksum::AdditionalChecksum;
use crate::storage::e_tag_verify::{generate_e_tag_hash, is_multipart_upload_e_tag};
use crate::storage::{
    Storage, check_source_e_tag_unchanged, convert_copy_to_put_object_output,
    convert_copy_to_upload_part_output, get_range_from_content_range, parse_range_header_string,
};
use crate::types::SseCustomerKey;
use crate::types::SyncStatistics::{
    ChecksumMismatch, ChecksumVerified, ETagMismatch, ETagVerified, SyncWarning,
};
use crate::types::datetime::{Rfc3339Ext, to_time_millis, unix_secs_to_rfc3339_secs};
use crate::types::error::S3syncError;
use crate::types::token::{PipelineCancellationToken, is_cancelled_within_grace};
use crate::types::{
    S3SYNC_ORIGIN_LAST_MODIFIED_METADATA_KEY, SyncStatistics, is_full_object_checksum,
};

const MISMATCH_WARNING_WITH_HELP: &str = "mismatch. object in the target storage may be corrupted. \
 or the current multipart_threshold or multipart_chunksize may be different when uploading to the source. \
 To suppress this warning, please add --disable-multipart-verify command line option. \
 To resolve this issue, please add --auto-chunksize command line option(but extra API overheads).";

#[derive(Default, Debug, Clone)]
struct UploadMetadata {
    pub acl: Option<ObjectCannedAcl>,
    pub cache_control: Option<String>,
    pub content_disposition: Option<String>,
    pub content_encoding: Option<String>,
    pub content_language: Option<String>,
    pub content_type: Option<String>,
    pub expires: Option<DateTime>,
    pub metadata: Option<HashMap<String, String>>,
    pub request_payer: Option<RequestPayer>,
    pub storage_class: Option<StorageClass>,
    pub website_redirect_location: Option<String>,
    pub tagging: Option<String>,
}

/// Convert `Config::expires` into the SDK's `DateTime` for every upload path.
/// Kept free of `Config` so the conversion is testable without an S3 client.
///
/// `--expires` is range-checked by `parse_expires`, but `Config::expires` is a
/// public field a library caller can set directly. The value is sent as an HTTP
/// date, which only supports years `0001..=9999`; anything else is rejected
/// here with a clear error rather than failing inside request serialization.
fn expires_to_sdk(expires: Option<OffsetDateTime>) -> Result<Option<DateTime>> {
    let Some(expires) = expires else {
        return Ok(None);
    };
    match expires.checked_to_offset(time::UtcOffset::UTC) {
        Some(utc) if (1..=9999).contains(&utc.year()) => Ok(Some(DateTime::from_time(utc))),
        _ => Err(anyhow!(
            "expires must be between 0001-01-01T00:00:00Z and 9999-12-31T23:59:59Z: {}",
            expires.to_rfc3339()
        )),
    }
}

/// Build the user-metadata map for a stdin-sourced streaming upload.
///
/// `--put-last-modified-metadata` normally records the source object's mtime.
/// A stream has no source object, so — matching the buffered stdin path, whose
/// synthetic `GetObjectOutput` carries the current time — `now` is recorded.
/// Taking `now` as a parameter keeps this deterministic for tests.
fn stream_upload_metadata(
    configured_metadata: Option<&HashMap<String, String>>,
    put_last_modified_metadata: bool,
    now: OffsetDateTime,
) -> Option<HashMap<String, String>> {
    if !put_last_modified_metadata {
        return configured_metadata.cloned();
    }

    let mut metadata = configured_metadata.cloned().unwrap_or_default();
    metadata.insert(
        S3SYNC_ORIGIN_LAST_MODIFIED_METADATA_KEY.to_string(),
        now.to_rfc3339_secs(),
    );
    Some(metadata)
}

/// Classify an ETag mismatch as a chunking artifact rather than corruption.
///
/// True whenever the two ETags have different SHAPES, not only when the source
/// is multipart. A single-part source at or above `multipart_threshold` (S3
/// accepts a single PUT up to 5 GiB) is re-uploaded here as multipart, so its
/// plain MD5 can never equal the composite we compute — reporting that as
/// "may be corrupted" was wrong for every such object, and the message it
/// produced offered no way forward. Two plain MD5s that differ, by contrast,
/// really are a content mismatch.
///
/// A locally-sourced object precalculates its ETag, so a mismatch there is
/// always a genuine corruption and the caller errors before consulting this.
fn is_chunksize_related_e_tag_mismatch(
    source_remote_storage: bool,
    source_e_tag: &Option<String>,
    target_e_tag: &Option<String>,
    auto_chunksize_enabled: bool,
) -> bool {
    let both_single_part =
        !is_multipart_upload_e_tag(source_e_tag) && !is_multipart_upload_e_tag(target_e_tag);
    source_remote_storage && !both_single_part && !auto_chunksize_enabled
}

pub struct MutipartEtags {
    pub digest: Vec<u8>,
    pub part_number: i32,
}
/// The part tasks of one multipart upload attempt.
///
/// A failed part makes the whole attempt fail, and the multipart upload is then aborted.
/// The other part tasks must not outlive the attempt: they would keep uploading to an aborted
/// upload ID (a part that lands after the abort is stored and billed until the upload is
/// aborted again) and keep counting their bytes. So the remaining tasks are aborted when the
/// attempt fails, and also when this is dropped by an early return.
struct UploadPartTasks {
    join_handles: FuturesUnordered<JoinHandle<Result<()>>>,
}

impl UploadPartTasks {
    fn new() -> Self {
        Self {
            join_handles: FuturesUnordered::new(),
        }
    }

    fn push(&mut self, join_handle: JoinHandle<Result<()>>) {
        self.join_handles.push(join_handle);
    }

    /// Waits for every part task. With `cancellation_token`, a cancellation seen after a part
    /// has finished fails the attempt as `Cancelled`.
    async fn join_all(
        &mut self,
        cancellation_token: Option<&PipelineCancellationToken>,
    ) -> Result<()> {
        while let Some(join_result) = self.join_handles.next().await {
            let result = match join_result {
                Err(join_error) => Err(anyhow!(join_error)),
                Ok(Err(task_error)) => Err(task_error),
                Ok(Ok(())) if cancellation_token.is_some_and(|token| token.is_cancelled()) => {
                    Err(anyhow!(S3syncError::Cancelled))
                }
                Ok(Ok(())) => Ok(()),
            };

            if result.is_err() {
                self.abort_and_wait().await;
                return result;
            }
        }

        Ok(())
    }

    /// Returns the error of a part task that has already failed, without waiting
    /// for the tasks still running.
    ///
    /// The loop that spawns the parts calls this before each new part: a failed
    /// part fails the whole upload, so reading and sending the remaining parts
    /// (possibly the rest of a huge object, or of stdin) would only delay the error.
    fn take_failure(&mut self) -> Option<anyhow::Error> {
        while let Some(Some(join_result)) = self.join_handles.next().now_or_never() {
            match join_result {
                Err(join_error) => return Some(anyhow!(join_error)),
                Ok(Err(task_error)) => return Some(task_error),
                Ok(Ok(())) => {}
            }
        }

        None
    }

    /// Waits until a part task fails and returns its error. Never returns when no
    /// task fails, so it is meant to be raced against another future.
    ///
    /// Cancel-safe: a task that finishes is only taken out of the set when its
    /// result is consumed here.
    async fn wait_for_failure(&mut self) -> anyhow::Error {
        while let Some(join_result) = self.join_handles.next().await {
            match join_result {
                Err(join_error) => return anyhow!(join_error),
                Ok(Err(task_error)) => return task_error,
                Ok(Ok(())) => {}
            }
        }

        std::future::pending().await
    }

    // Waits until the aborted tasks have actually stopped, so that the caller can abort the
    // multipart upload without a part of this attempt still being in flight.
    async fn abort_and_wait(&mut self) {
        self.abort();
        while self.join_handles.next().await.is_some() {}
    }

    fn abort(&self) {
        for join_handle in self.join_handles.iter() {
            join_handle.abort();
        }
    }
}

impl Drop for UploadPartTasks {
    fn drop(&mut self) {
        self.abort();
    }
}

pub struct UploadManager {
    client: Arc<Client>,
    config: Config,
    request_payer: Option<RequestPayer>,
    cancellation_token: PipelineCancellationToken,
    stats_sender: Sender<SyncStatistics>,
    tagging: Option<String>,
    object_parts: Option<Vec<ObjectPart>>,
    concatnated_md5_hash: Vec<u8>,
    express_onezone_storage: bool,
    source: Storage,
    source_key: String,
    source_total_size: Option<u64>,
    source_additional_checksum: Option<String>,
    if_none_match: Option<String>,
    has_warning: Arc<AtomicBool>,
}

/// Read bytes into `buf` until it is completely full or the reader signals EOF.
/// Returns the number of bytes actually read (0 <= n <= buf.len()).
///
/// `AsyncReadExt::read_exact` can't distinguish "EOF at a clean boundary" from
/// "EOF mid-read"; this helper treats any short read that terminates with
/// `read() -> Ok(0)` as a clean EOF and returns the accumulated count.
///
/// With a rate limiter, the bytes are read in slices of at most
/// `THROTTLED_READ_SLICE` and the limiter is awaited between reads.
///
/// A read can take arbitrarily long (a throttled part, or stdin waiting on
/// its producer), so cancellation is observed while a read is pending,
/// between slices and while waiting on the limiter: the read then fails with
/// `cancelled_read_error()`. Callers tell it apart from a real I/O error by
/// checking the token.
async fn read_exact_or_eof<R: tokio::io::AsyncRead + Unpin + ?Sized>(
    reader: &mut R,
    buf: &mut [u8],
    rate_limit_bandwidth: Option<&RateLimiter>,
    cancellation_token: &PipelineCancellationToken,
) -> std::io::Result<usize> {
    let mut total = 0;
    while total < buf.len() {
        if cancellation_token.is_cancelled() {
            return Err(cancelled_read_error());
        }
        let end = match rate_limit_bandwidth {
            Some(_) => buf.len().min(total + THROTTLED_READ_SLICE),
            None => buf.len(),
        };
        // A pending read (stdin whose producer keeps the pipe open) does not
        // observe cancellation on its own. `read` is cancel-safe, and the
        // buffer is discarded on cancellation anyway.
        let n = tokio::select! {
            biased;
            _ = cancellation_token.cancelled() => return Err(cancelled_read_error()),
            result = reader.read(&mut buf[total..end]) => result?,
        };
        if n == 0 {
            break;
        }
        total += n;
        if let Some(rate_limit_bandwidth) = rate_limit_bandwidth {
            tokio::select! {
                biased;
                _ = cancellation_token.cancelled() => return Err(cancelled_read_error()),
                _ = rate_limit_bandwidth.acquire(n) => {}
            }
        }
    }
    Ok(total)
}

/// Explain an HTTP 412 from a server-side copy.
///
/// `copy-source-if-match` pins CopyObject/UploadPartCopy to the ETag the first
/// HEAD saw, so an unversioned source overwritten mid-transfer is refused
/// with a bare `PreconditionFailed`. `message` is attached as context to that
/// error only; every other error passes through unchanged.
fn with_precondition_failed_context<T, E>(
    result: std::result::Result<T, aws_sdk_s3::error::SdkError<E>>,
    message: impl FnOnce() -> String,
) -> Result<T>
where
    E: std::error::Error + Send + Sync + 'static,
{
    result.map_err(|e| {
        let precondition_failed = e
            .raw_response()
            .is_some_and(|response| response.status().as_u16() == 412);
        let error = anyhow::Error::from(e);
        if precondition_failed {
            error.context(message())
        } else {
            error
        }
    })
}

/// S3 rejects a part number above this, so an upload that needs more parts
/// can never be completed.
const MAX_PARTS_COUNT: i32 = 10_000;

fn stream_part_task_error(e: anyhow::Error) -> anyhow::Error {
    if e.is::<task::JoinError>() {
        e.context("upload_parts_stream join failed")
    } else {
        e.context("upload_parts_stream task failed")
    }
}

/// Fails when `source_total_size` cannot be uploaded in [`MAX_PARTS_COUNT`]
/// parts of `multipart_chunksize` bytes.
///
/// Without this check the upload would run until S3 rejects part 10,001 —
/// after 10,000 parts have been sent.
fn check_parts_count(source_total_size: u64, multipart_chunksize: u64) -> Result<()> {
    const MIB: u64 = 1024 * 1024;

    let parts_count = source_total_size.div_ceil(multipart_chunksize);
    if parts_count <= MAX_PARTS_COUNT as u64 {
        return Ok(());
    }

    let required_chunksize_mib = source_total_size
        .div_ceil(MAX_PARTS_COUNT as u64)
        .div_ceil(MIB);
    Err(anyhow!(
        "the object of {source_total_size} bytes needs {parts_count} parts of {multipart_chunksize} bytes, \
         but S3 allows at most {MAX_PARTS_COUNT} parts for one upload. \
         Use --multipart-chunksize {required_chunksize_mib}MiB or larger."
    ))
}

fn cancelled_read_error() -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::Interrupted, "read cancelled")
}

/// Largest read made between two rate-limiter waits. It is far below the
/// smallest accepted `--rate-limit-bandwidth` (1 MiB), so a single acquire
/// never asks for more than the bucket holds.
const THROTTLED_READ_SLICE: usize = 64 * 1024;

/// `read_exact` that honours `--rate-limit-bandwidth`.
///
/// The limiter is awaited between reads as an ordinary future (not inside
/// `poll_read`), so a waiting part does not park a runtime worker thread.
/// An EOF before `buf` is full is an `UnexpectedEof` error, as with
/// `AsyncReadExt::read_exact`.
async fn read_exact_throttled<R: tokio::io::AsyncRead + Unpin + ?Sized>(
    reader: &mut R,
    buf: &mut [u8],
    rate_limit_bandwidth: Option<&RateLimiter>,
    cancellation_token: &PipelineCancellationToken,
) -> std::io::Result<()> {
    let read = read_exact_or_eof(reader, buf, rate_limit_bandwidth, cancellation_token).await?;
    if read < buf.len() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "early eof",
        ));
    }
    Ok(())
}

/// The additional checksum of one request body (a single-part object or one
/// part of a multipart upload). Only the field of the configured algorithm is
/// set.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct AdditionalChecksumValues {
    crc32: Option<String>,
    crc32_c: Option<String>,
    crc64_nvme: Option<String>,
    sha1: Option<String>,
    sha256: Option<String>,
    sha512: Option<String>,
    md5: Option<String>,
    xxhash128: Option<String>,
    xxhash3: Option<String>,
    xxhash64: Option<String>,
}

/// Calculate the additional checksum of `data` for `algorithm`.
///
/// The SDK calculates request checksums only for CRC32/CRC32C/CRC64NVME/SHA1/
/// SHA256, and it maps `MD5` to `CRC32`. So the checksum is always calculated
/// here and sent explicitly: when a checksum header is set, the SDK sends it
/// as is and does not calculate one itself.
///
/// The value is the checksum of `data` alone. For a multipart upload, S3 makes
/// the composite (or full object) checksum from these per-part values.
///
/// `md5_digest_base64` is the base64 MD5 digest of `data` if the caller has
/// already calculated it (for `Content-MD5`); it is reused for the `MD5`
/// algorithm instead of digesting the data twice.
///
/// An algorithm that s3util cannot calculate (an `Unknown` variant) gets no
/// value, and the SDK rejects the request as before.
fn calculate_additional_checksum_values(
    algorithm: Option<&ChecksumAlgorithm>,
    data: &[u8],
    md5_digest_base64: Option<&str>,
) -> AdditionalChecksumValues {
    let Some(algorithm) = algorithm else {
        return AdditionalChecksumValues::default();
    };
    if !AdditionalChecksum::is_supported(algorithm) {
        return AdditionalChecksumValues::default();
    }

    let value = match (algorithm, md5_digest_base64) {
        (ChecksumAlgorithm::Md5, Some(md5_digest_base64)) => md5_digest_base64.to_string(),
        _ => {
            // The checksum of a single body is the same with or without the
            // full object checksum type.
            let mut checksum = AdditionalChecksum::new(algorithm.clone(), false);
            checksum.update(data);
            checksum.finalize()
        }
    };

    let mut values = AdditionalChecksumValues::default();
    let field = match algorithm {
        ChecksumAlgorithm::Crc32 => &mut values.crc32,
        ChecksumAlgorithm::Crc32C => &mut values.crc32_c,
        ChecksumAlgorithm::Crc64Nvme => &mut values.crc64_nvme,
        ChecksumAlgorithm::Sha1 => &mut values.sha1,
        ChecksumAlgorithm::Sha256 => &mut values.sha256,
        ChecksumAlgorithm::Sha512 => &mut values.sha512,
        ChecksumAlgorithm::Md5 => &mut values.md5,
        ChecksumAlgorithm::Xxhash128 => &mut values.xxhash128,
        ChecksumAlgorithm::Xxhash3 => &mut values.xxhash3,
        ChecksumAlgorithm::Xxhash64 => &mut values.xxhash64,
        // Unreachable: `is_supported` returned true.
        _ => return AdditionalChecksumValues::default(),
    };
    *field = Some(value);
    values
}

fn set_upload_part_additional_checksum(
    builder: UploadPartFluentBuilder,
    values: AdditionalChecksumValues,
) -> UploadPartFluentBuilder {
    builder
        .set_checksum_crc32(values.crc32)
        .set_checksum_crc32_c(values.crc32_c)
        .set_checksum_crc64_nvme(values.crc64_nvme)
        .set_checksum_sha1(values.sha1)
        .set_checksum_sha256(values.sha256)
        .set_checksum_sha512(values.sha512)
        .set_checksum_md5(values.md5)
        .set_checksum_xxhash128(values.xxhash128)
        .set_checksum_xxhash3(values.xxhash3)
        .set_checksum_xxhash64(values.xxhash64)
}

fn set_put_object_additional_checksum(
    builder: PutObjectFluentBuilder,
    values: AdditionalChecksumValues,
) -> PutObjectFluentBuilder {
    builder
        .set_checksum_crc32(values.crc32)
        .set_checksum_crc32_c(values.crc32_c)
        .set_checksum_crc64_nvme(values.crc64_nvme)
        .set_checksum_sha1(values.sha1)
        .set_checksum_sha256(values.sha256)
        .set_checksum_sha512(values.sha512)
        .set_checksum_md5(values.md5)
        .set_checksum_xxhash128(values.xxhash128)
        .set_checksum_xxhash3(values.xxhash3)
        .set_checksum_xxhash64(values.xxhash64)
}

/// Build the `CompletedPart` for `CompleteMultipartUpload` from the response
/// of `UploadPart` (or `UploadPartCopy`). S3 requires the per-part checksum of
/// the upload's algorithm in each part, so every checksum is copied.
fn build_completed_part(upload_part_output: &UploadPartOutput, part_number: i32) -> CompletedPart {
    let to_string = |value: Option<&str>| value.map(|value| value.to_string());
    CompletedPart::builder()
        .e_tag(upload_part_output.e_tag().unwrap())
        .set_checksum_crc32(to_string(upload_part_output.checksum_crc32()))
        .set_checksum_crc32_c(to_string(upload_part_output.checksum_crc32_c()))
        .set_checksum_crc64_nvme(to_string(upload_part_output.checksum_crc64_nvme()))
        .set_checksum_sha1(to_string(upload_part_output.checksum_sha1()))
        .set_checksum_sha256(to_string(upload_part_output.checksum_sha256()))
        .set_checksum_sha512(to_string(upload_part_output.checksum_sha512()))
        .set_checksum_md5(to_string(upload_part_output.checksum_md5()))
        .set_checksum_xxhash128(to_string(upload_part_output.checksum_xxhash128()))
        .set_checksum_xxhash3(to_string(upload_part_output.checksum_xxhash3()))
        .set_checksum_xxhash64(to_string(upload_part_output.checksum_xxhash64()))
        .part_number(part_number)
        .build()
}

impl UploadManager {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        client: Arc<Client>,
        config: Config,
        request_payer: Option<RequestPayer>,
        cancellation_token: PipelineCancellationToken,
        stats_sender: Sender<SyncStatistics>,
        tagging: Option<String>,
        object_parts: Option<Vec<ObjectPart>>,
        express_onezone_storage: bool,
        source: Storage,
        source_key: String,
        source_total_size: Option<u64>,
        source_additional_checksum: Option<String>,
        if_none_match: Option<String>,
        has_warning: Arc<AtomicBool>,
    ) -> Self {
        UploadManager {
            client,
            config,
            request_payer,
            cancellation_token,
            stats_sender,
            tagging,
            object_parts,
            concatnated_md5_hash: vec![],
            express_onezone_storage,
            source,
            source_key,
            source_total_size,
            source_additional_checksum,
            if_none_match,
            has_warning,
        }
    }

    pub async fn upload(
        &mut self,
        bucket: &str,
        key: &str,
        mut get_object_output_first_chunk: GetObjectOutput,
    ) -> Result<PutObjectOutput> {
        get_object_output_first_chunk =
            Self::modify_metadata(&self.config, get_object_output_first_chunk);

        if self.is_auto_chunksize_enabled() {
            if is_multipart_upload_e_tag(
                &get_object_output_first_chunk
                    .e_tag()
                    .map(|e_tag| e_tag.to_string()),
            ) {
                return self
                    .upload_with_auto_chunksize(bucket, key, get_object_output_first_chunk)
                    .await;
            }

            let first_chunk_size = self
                .object_parts
                .as_ref()
                .unwrap()
                .first()
                .unwrap()
                .size()
                .unwrap();
            let source_total_size = self
                .source_total_size
                .expect("source_total_size is Some in non-streaming upload path");
            if source_total_size != first_chunk_size as u64 {
                return Err(anyhow!(format!(
                    "source_total_size does not match the first object part size: \
                     source_total_size = {}, first object part size = {}",
                    source_total_size, first_chunk_size
                )));
            }

            // If auto-chunksize is enabled but the ETag is not a multipart upload ETag, it should be a single part upload.
            let put_object_output = self
                .singlepart_upload(bucket, key, get_object_output_first_chunk)
                .await?;
            trace!(key = key, "{put_object_output:?}");
            return Ok(put_object_output);
        }

        let source_total_size = self
            .source_total_size
            .expect("source_total_size is Some in non-streaming upload path");
        let put_object_output = if self
            .config
            .transfer_config
            .is_multipart_upload_required(source_total_size)
        {
            check_parts_count(
                source_total_size,
                self.config.transfer_config.multipart_chunksize,
            )?;
            self.multipart_upload(bucket, key, get_object_output_first_chunk)
                .await?
        } else {
            self.singlepart_upload(bucket, key, get_object_output_first_chunk)
                .await?
        };

        trace!(key = key, "{put_object_output:?}");
        Ok(put_object_output)
    }

    fn modify_metadata(config: &Config, mut get_object_output: GetObjectOutput) -> GetObjectOutput {
        if config.no_sync_system_metadata {
            get_object_output = Self::clear_system_meta_data(get_object_output);
        }

        if config.no_sync_user_defined_metadata {
            get_object_output.metadata = None
        }

        if config.metadata.is_some() {
            get_object_output.metadata = Some(config.metadata.as_ref().unwrap().clone());
        }

        if config.put_last_modified_metadata {
            get_object_output = Self::modify_last_modified_metadata(get_object_output);
        }

        get_object_output
    }

    fn modify_last_modified_metadata(mut get_object_output: GetObjectOutput) -> GetObjectOutput {
        let mut metadata = get_object_output.metadata().cloned().unwrap_or_default();
        let source_last_modified = get_object_output.last_modified().unwrap();
        // A local file's mtime can lie outside `OffsetDateTime`'s range
        // (years -9999..=9999); format those directly instead of panicking.
        let last_modified = match to_time_millis(source_last_modified) {
            Ok(t) => t.to_rfc3339_secs(),
            Err(_) => unix_secs_to_rfc3339_secs(source_last_modified.secs()),
        };

        metadata.insert(
            S3SYNC_ORIGIN_LAST_MODIFIED_METADATA_KEY.to_string(),
            last_modified,
        );
        get_object_output.metadata = Some(metadata);

        get_object_output
    }

    fn clear_system_meta_data(mut get_object_output: GetObjectOutput) -> GetObjectOutput {
        get_object_output.content_disposition = None;
        get_object_output.content_encoding = None;
        get_object_output.content_language = None;
        get_object_output.content_type = None;
        get_object_output.cache_control = None;
        get_object_output.expires_string = None;
        get_object_output.website_redirect_location = None;

        get_object_output
    }

    pub async fn upload_with_auto_chunksize(
        &mut self,
        bucket: &str,
        key: &str,
        get_object_output_first_chunk: GetObjectOutput,
    ) -> Result<PutObjectOutput> {
        if self.object_parts.as_ref().unwrap().is_empty() {
            panic!("Illegal object_parts state");
        }

        let put_object_output = self
            .multipart_upload(bucket, key, get_object_output_first_chunk)
            .await?;

        trace!(key = key, "{put_object_output:?}");

        Ok(put_object_output)
    }

    async fn multipart_upload(
        &mut self,
        bucket: &str,
        key: &str,
        get_object_output_first_chunk: GetObjectOutput,
    ) -> Result<PutObjectOutput> {
        let storage_class =
            self.target_storage_class(get_object_output_first_chunk.storage_class());

        let checksum_type = if self.config.full_object_checksum {
            Some(ChecksumType::FullObject)
        } else {
            None
        };

        let upload_metadata = UploadMetadata {
            acl: self.config.canned_acl.clone(),
            cache_control: if self.config.cache_control.is_none() {
                get_object_output_first_chunk
                    .cache_control()
                    .map(|value| value.to_string())
            } else {
                self.config.cache_control.clone()
            },
            content_disposition: if self.config.content_disposition.is_none() {
                get_object_output_first_chunk
                    .content_disposition()
                    .map(|value| value.to_string())
            } else {
                self.config.content_disposition.clone()
            },
            content_encoding: if self.config.content_encoding.is_none() {
                get_object_output_first_chunk
                    .content_encoding()
                    .map(|value| value.to_string())
            } else {
                self.config.content_encoding.clone()
            },
            content_language: if self.config.content_language.is_none() {
                get_object_output_first_chunk
                    .content_language()
                    .map(|value| value.to_string())
            } else {
                self.config.content_language.clone()
            },
            content_type: if self.config.content_type.is_none() {
                get_object_output_first_chunk
                    .content_type()
                    .map(|value| value.to_string())
            } else {
                self.config.content_type.clone()
            },
            expires: if self.config.expires.is_none() {
                let raw_expires_string = get_object_output_first_chunk.expires_string();
                let expires = raw_expires_string.and_then(|expires_string| {
                    DateTime::from_str(expires_string, DateTimeFormat::HttpDate).ok()
                });

                if raw_expires_string.is_some() && expires.is_none() {
                    self.send_stats(SyncWarning {
                        key: key.to_string(),
                    })
                    .await;
                    self.has_warning.store(true, Ordering::SeqCst);

                    let message = format!(
                        "Invalid expires value {}, falling back to None",
                        raw_expires_string.unwrap_or_default()
                    );
                    warn!(key = &key, message);
                }

                expires
            } else {
                expires_to_sdk(self.config.expires)?
            },
            // --metadata is already applied by modify_metadata(), which also adds the s3sync origin metadata.
            metadata: get_object_output_first_chunk.metadata().cloned(),
            request_payer: self.request_payer.clone(),
            storage_class: storage_class.clone(),
            website_redirect_location: if self.config.website_redirect.is_none() {
                get_object_output_first_chunk
                    .website_redirect_location()
                    .map(|value| value.to_string())
            } else {
                self.config.website_redirect.clone()
            },
            tagging: self.tagging.clone(),
        };

        let create_multipart_upload_output = self
            .client
            .create_multipart_upload()
            .set_request_payer(upload_metadata.request_payer)
            .set_storage_class(upload_metadata.storage_class)
            .bucket(bucket)
            .key(key)
            .set_metadata(upload_metadata.metadata)
            .set_tagging(upload_metadata.tagging)
            .set_website_redirect_location(upload_metadata.website_redirect_location)
            .set_content_type(upload_metadata.content_type)
            .set_content_encoding(upload_metadata.content_encoding)
            .set_cache_control(upload_metadata.cache_control)
            .set_content_disposition(upload_metadata.content_disposition)
            .set_content_language(upload_metadata.content_language)
            .set_expires(upload_metadata.expires)
            .set_server_side_encryption(self.config.sse.clone())
            .set_ssekms_key_id(self.config.sse_kms_key_id.clone().id.clone())
            .set_sse_customer_algorithm(self.config.target_sse_c.clone())
            .set_sse_customer_key(self.config.target_sse_c_key.clone().key.clone())
            .set_sse_customer_key_md5(self.config.target_sse_c_key_md5.clone())
            .set_acl(upload_metadata.acl)
            .set_checksum_algorithm(self.config.additional_checksum_algorithm.as_ref().cloned())
            .set_checksum_type(checksum_type)
            .send()
            .await
            .context("aws_sdk_s3::client::Client create_multipart_upload() failed.")?;
        let upload_id = create_multipart_upload_output.upload_id().unwrap();

        let upload_result = self
            .upload_parts_and_complete(bucket, key, upload_id, get_object_output_first_chunk)
            .await
            .context("upload_parts() failed.");
        if upload_result.is_err() {
            // Abort is best-effort: if upload_parts_and_complete already completed the
            // multipart upload (e.g., failed during post-complete verification), the
            // abort will fail with NoSuchUpload. Don't let that mask the real error.
            if let Err(abort_err) = self.abort_multipart_upload(bucket, key, upload_id).await {
                warn!(
                    bucket = bucket,
                    key = key,
                    upload_id = upload_id,
                    "abort_multipart_upload failed: {abort_err:?}"
                );
            }
            return Err(upload_result.err().unwrap());
        }

        upload_result
    }

    #[rustfmt::skip] // For coverage tool incorrectness
    async fn abort_multipart_upload(&self, bucket: &str, key: &str, upload_id: &str) -> Result<AbortMultipartUploadOutput> {
        self.client.abort_multipart_upload().set_request_payer(self.request_payer.clone()).bucket(bucket).key(key).upload_id(upload_id).send().await.context("aws_sdk_s3::client::Client abort_multipart_upload() failed.")
    }

    async fn upload_parts_and_complete(
        &mut self,
        bucket: &str,
        key: &str,
        upload_id: &str,
        get_object_output_first_chunk: GetObjectOutput,
    ) -> Result<PutObjectOutput> {
        let source_sse = get_object_output_first_chunk
            .server_side_encryption()
            .cloned();
        let source_content_length = self
            .source_total_size
            .expect("source_total_size is Some in non-streaming upload path");
        let source_e_tag = get_object_output_first_chunk
            .e_tag()
            .map(|e_tag| e_tag.to_string());
        // Local files and stdin both arrive through a synthetic GetObjectOutput
        // that carries no ETag — a synthetic ETag is computed below from the
        // upload's per-part MD5s. Real S3 sources always populate the ETag.
        let source_remote_storage = source_e_tag.is_some();
        let source_local_storage = !source_remote_storage;
        let source_checksum = self.source_additional_checksum.clone();
        let source_storage_class = get_object_output_first_chunk.storage_class().cloned();
        let local_source_state =
            self.local_source_state(get_object_output_first_chunk.last_modified().copied());

        let upload_parts = if self.is_auto_chunksize_enabled() {
            self.upload_parts_with_auto_chunksize(
                bucket,
                key,
                upload_id,
                get_object_output_first_chunk,
            )
            .await
            .context("upload_parts_with_auto_chunksize() failed.")?
        } else {
            self.upload_parts(bucket, key, upload_id, get_object_output_first_chunk)
                .await
                .context("upload_parts() failed.")?
        };

        let checksum_type = if self.config.full_object_checksum {
            Some(ChecksumType::FullObject)
        } else {
            None
        };

        let completed_multipart_upload = CompletedMultipartUpload::builder()
            .set_parts(Some(upload_parts))
            .build();

        let complete_multipart_upload_output = self
            .client
            .complete_multipart_upload()
            .set_request_payer(self.request_payer.clone())
            .bucket(bucket)
            .key(key)
            .upload_id(upload_id)
            .multipart_upload(completed_multipart_upload)
            .set_sse_customer_algorithm(self.config.target_sse_c.clone())
            .set_sse_customer_key(self.config.target_sse_c_key.clone().key.clone())
            .set_sse_customer_key_md5(self.config.target_sse_c_key_md5.clone())
            .set_checksum_type(checksum_type)
            .set_if_none_match(self.if_none_match.clone())
            .send()
            .await
            .context("aws_sdk_s3::client::Client complete_multipart_upload() failed.")?;

        trace!(
            key = key,
            upload_id = upload_id,
            "{complete_multipart_upload_output:?}"
        );

        let source_e_tag = if source_local_storage {
            Some(self.generate_e_tag_hash(self.calculate_parts_count(source_content_length as i64)))
        } else {
            source_e_tag
        };

        if !self.config.disable_etag_verify
            && !self.express_onezone_storage
            && !self.config.disable_content_md5_header
            && source_storage_class != Some(StorageClass::ExpressOnezone)
        {
            let target_sse = complete_multipart_upload_output
                .server_side_encryption()
                .cloned();
            let target_e_tag = complete_multipart_upload_output
                .e_tag()
                .map(|e| e.to_string());

            self.verify_e_tag(
                key,
                &source_sse,
                source_remote_storage,
                &source_e_tag,
                &target_sse,
                &target_e_tag,
            )
            .await?;
        }

        if !self.config.disable_additional_checksum_verify {
            let target_checksum = get_additional_checksum_from_multipart_upload_result(
                &complete_multipart_upload_output,
                self.config.additional_checksum_algorithm.clone(),
            );

            self.validate_checksum(
                key,
                source_checksum,
                target_checksum,
                &source_e_tag,
                source_remote_storage,
                local_source_state,
            )
            .await?;
        }

        Ok(PutObjectOutput::builder()
            .e_tag(complete_multipart_upload_output.e_tag().unwrap())
            .set_version_id(
                complete_multipart_upload_output
                    .version_id()
                    .map(|v| v.to_string()),
            )
            .build())
    }

    async fn verify_e_tag(
        &mut self,
        key: &str,
        source_sse: &Option<ServerSideEncryption>,
        source_remote_storage: bool,
        source_e_tag: &Option<String>,
        target_sse: &Option<ServerSideEncryption>,
        target_e_tag: &Option<String>,
    ) -> Result<()> {
        let verify_result = storage::e_tag_verify::verify_e_tag(
            !self.config.disable_multipart_verify,
            &self.config.source_sse_c,
            &self.config.target_sse_c,
            source_sse,
            source_e_tag,
            target_sse,
            target_e_tag,
        );

        if let Some(e_tag_match) = verify_result {
            if !e_tag_match {
                if source_remote_storage
                    && is_multipart_upload_e_tag(source_e_tag)
                    && self.config.disable_multipart_verify
                {
                    debug!(
                        key = &key,
                        source_e_tag = source_e_tag,
                        target_e_tag = target_e_tag,
                        "skip e_tag verification"
                    );
                } else {
                    let chunksize_related = is_chunksize_related_e_tag_mismatch(
                        source_remote_storage,
                        source_e_tag,
                        target_e_tag,
                        self.is_auto_chunksize_enabled(),
                    );
                    let message = if chunksize_related {
                        format!("{} {}", "e_tag", MISMATCH_WARNING_WITH_HELP)
                    } else {
                        "e_tag mismatch. file in the target storage may be corrupted.".to_string()
                    };

                    let source_e_tag_str = source_e_tag.clone().unwrap();
                    let target_e_tag_str = target_e_tag.clone().unwrap();

                    // When the source precalculates its ETag (local file or stdin),
                    // a mismatch means the uploaded object is corrupted — treat as error.
                    if !source_remote_storage {
                        return Err(anyhow!(
                            "{} key={}, source_e_tag={}, target_e_tag={}",
                            message,
                            key,
                            source_e_tag_str,
                            target_e_tag_str
                        ));
                    }

                    self.send_stats(ETagMismatch {
                        key: key.to_string(),
                    })
                    .await;
                    self.has_warning.store(true, Ordering::SeqCst);

                    warn!(
                        key = &key,
                        source_e_tag = source_e_tag_str,
                        target_e_tag = target_e_tag_str,
                        message
                    );
                }
            } else {
                self.send_stats(ETagVerified {
                    key: key.to_string(),
                })
                .await;

                debug!(
                    key = &key,
                    source_e_tag = source_e_tag,
                    target_e_tag = target_e_tag,
                    "e_tag verified."
                );
            }
        }

        Ok(())
    }

    // skipcq: RS-R1000
    async fn upload_parts(
        &mut self,
        bucket: &str,
        key: &str,
        upload_id: &str,
        get_object_output_first_chunk: GetObjectOutput,
    ) -> Result<Vec<CompletedPart>> {
        let shared_source_version_id = get_object_output_first_chunk
            .version_id()
            .map(|v| v.to_string());
        let shared_multipart_etags = Arc::new(Mutex::new(Vec::new()));
        let shared_upload_parts = Arc::new(Mutex::new(Vec::new()));
        let shared_total_upload_size = Arc::new(Mutex::new(Vec::new()));

        let config_chunksize = self.config.transfer_config.multipart_chunksize as usize;
        let source_total_size = self
            .source_total_size
            .expect("source_total_size is Some in non-streaming upload path")
            as usize;
        let source_version_id = get_object_output_first_chunk
            .version_id()
            .map(|v| v.to_string());

        // First-chunk optimization: only the first chunk is in the body; parts 2+
        // are fetched from source via get_object() with ranges.
        let first_chunk_size = get_object_output_first_chunk.content_length().unwrap();
        // The ETag every later read of the source must still carry. `None`
        // for a local source, which has no ETag.
        let first_chunk_e_tag = get_object_output_first_chunk
            .e_tag()
            .map(|e_tag| e_tag.to_string());

        let mut body = get_object_output_first_chunk.body.into_async_read();

        let mut upload_part_tasks = UploadPartTasks::new();
        // An early return must not leave a part in flight when the caller aborts the
        // multipart upload, so the part tasks are stopped before the error is returned.
        let spawn_result: Result<()> = async {
        for (part_number, offset) in (1i32..).zip((0..source_total_size).step_by(config_chunksize))
        {
            if self.cancellation_token.is_cancelled() {
                return Err(anyhow!(S3syncError::Cancelled));
            }

            let source = dyn_clone::clone_box(&*(self.source));
            let source_key = self.source_key.clone();
            let copy_source = if self.config.server_side_copy {
                self.source
                    .generate_copy_source_key(source_key.as_ref(), source_version_id.clone())
            } else {
                "".to_string()
            };
            let source_version_id = shared_source_version_id.clone();
            let source_sse_c = self.config.source_sse_c.clone();
            let source_sse_c_key = self.config.source_sse_c_key.clone();
            let source_sse_c_key_string = self.config.source_sse_c_key.clone().key.clone();
            let source_sse_c_key_md5 = self.config.source_sse_c_key_md5.clone();

            let target = dyn_clone::clone_box(&*(self.client));
            let target_bucket = bucket.to_string();
            let target_key = key.to_string();
            let target_upload_id = upload_id.to_string();
            let target_sse_c = self.config.target_sse_c.clone();
            let target_sse_c_key = self.config.target_sse_c_key.clone().key.clone();
            let target_sse_c_key_md5 = self.config.target_sse_c_key_md5.clone();

            let chunksize = if offset + config_chunksize > source_total_size {
                source_total_size - offset
            } else {
                config_chunksize
            };

            let upload_parts = Arc::clone(&shared_upload_parts);
            let multipart_etags = Arc::clone(&shared_multipart_etags);
            let total_upload_size = Arc::clone(&shared_total_upload_size);

            let additional_checksum_mode = self.config.additional_checksum_mode.clone();
            let additional_checksum_algorithm = self.config.additional_checksum_algorithm.clone();
            let disable_payload_signing = self.config.disable_payload_signing;
            let multipart_chunksize = self.config.transfer_config.multipart_chunksize;
            let express_onezone_storage = self.express_onezone_storage;
            let disable_content_md5_header = self.config.disable_content_md5_header;
            let request_payer = self.request_payer.clone();
            let copy_request_payer = self.copy_request_payer();
            let server_side_copy = self.config.server_side_copy;
            let source_e_tag = first_chunk_e_tag.clone();
            let rate_limit_bandwidth = self.source.get_rate_limit_bandwidth();
            let cancellation_token = self.cancellation_token.clone();

            let stats_sender = self.stats_sender.clone();

            let mut buffer = if !server_side_copy {
                let mut buffer = Vec::<u8>::with_capacity(multipart_chunksize as usize);
                buffer.resize_with(chunksize, Default::default);
                buffer
            } else {
                Vec::new() // For server-side copy, we do not need to read the body.
            };

            // Part 1 reads from the body stream (which contains the first chunk).
            if part_number == 1 && !server_side_copy {
                let result = body.read_exact(buffer.as_mut_slice()).await;
                if let Err(e) = result {
                    warn!(
                        key = &source_key,
                        part_number = part_number,
                        "Failed to read data from the body: {e:?}"
                    );
                    return Err(anyhow!(S3syncError::DownloadForceRetryableError));
                }
            }

            let permit = self
                .config
                .clone()
                .target_client_config
                .unwrap()
                .parallel_upload_semaphore
                .acquire_owned()
                .await?;
            // The wait for a permit can be long, and a cancellation that arrives
            // during it must not start another part.
            if self.cancellation_token.is_cancelled() {
                return Err(anyhow!(S3syncError::Cancelled));
            }
            // A permit is freed when a part finishes, including when it fails.
            if let Some(e) = upload_part_tasks.take_failure() {
                return Err(e);
            }
            let task: JoinHandle<Result<()>> = task::spawn(async move {
                let _permit = permit; // Keep the semaphore permit in scope
                let range = format!("bytes={}-{}", offset, offset + chunksize - 1);

                debug!(
                    key = &target_key,
                    part_number = part_number,
                    "upload_part() start. range = {range:?}",
                );

                let upload_size;
                if part_number > 1 {
                    if !server_side_copy {
                        let get_object_output = source
                            .get_object(
                                &source_key,
                                source_version_id.clone(),
                                additional_checksum_mode,
                                Some(range.clone()),
                                source_sse_c.clone(),
                                source_sse_c_key,
                                source_sse_c_key_md5.clone(),
                            )
                            .await
                            .context("source.get_object() failed.")?;
                        upload_size = get_object_output.content_length().unwrap();

                        // An unversioned source cannot be pinned, so make sure
                        // this part still belongs to the object part 1 came from.
                        check_source_e_tag_unchanged(
                            &source_key,
                            source_e_tag.as_deref(),
                            get_object_output.e_tag(),
                        )?;

                        if get_object_output.content_range().is_none() {
                            error!("get_object() returned no content range. This is unexpected.");
                            return Err(anyhow!(
                                "get_object() returned no content range. This is unexpected. key={}.",
                                target_key
                            ));
                        }
                        let (request_start, request_end) = parse_range_header_string(&range)
                            .context("failed to parse request range header")?;
                        let (response_start, response_end) =
                            get_range_from_content_range(&get_object_output)
                                .context("get_object() returned no content range")?;
                        if (request_start != response_start) || (request_end != response_end) {
                            return Err(anyhow!(
                                "get_object() returned unexpected content range. \
                                expected: {}-{}, actual: {}-{}",
                                request_start,
                                request_end,
                                response_start,
                                response_end,
                            ));
                        }

                        // Read the body directly — SyncBytes are sent after upload_part
                        // completes, not when reading from source — but still honour
                        // --rate-limit-bandwidth for every part, not just the first.
                        let mut body = get_object_output.body.into_async_read();

                        let result = read_exact_throttled(
                            &mut body,
                            buffer.as_mut_slice(),
                            rate_limit_bandwidth.as_deref(),
                            &cancellation_token,
                        )
                        .await;
                        if let Err(e) = result {
                            if cancellation_token.is_cancelled() {
                                return Err(anyhow!(S3syncError::Cancelled));
                            }
                            warn!(
                                key = &source_key,
                                part_number = part_number,
                                "Failed to read data from the body: {e:?}"
                            );
                            return Err(anyhow!(S3syncError::DownloadForceRetryableError));
                        }
                    } else {
                        upload_size = chunksize as i64;
                    }
                } else {
                    upload_size = first_chunk_size;
                }

                let md5_digest;
                let md5_digest_base64 =
                    if !express_onezone_storage && !disable_content_md5_header && !server_side_copy
                    {
                        let md5_digest_raw = md5::compute(&buffer);
                        md5_digest = Some(md5_digest_raw);
                        Some(general_purpose::STANDARD.encode(md5_digest_raw.as_slice()))
                    } else {
                        md5_digest = None;
                        None
                    };

                let upload_part_output;
                if !server_side_copy {
                    let additional_checksum_values = calculate_additional_checksum_values(
                        additional_checksum_algorithm.as_ref(),
                        &buffer,
                        md5_digest_base64.as_deref(),
                    );
                    let builder = target
                        .upload_part()
                        .set_request_payer(request_payer)
                        .bucket(&target_bucket)
                        .key(&target_key)
                        .upload_id(target_upload_id.clone())
                        .part_number(part_number)
                        .set_content_md5(md5_digest_base64)
                        .content_length(chunksize as i64)
                        .set_checksum_algorithm(additional_checksum_algorithm)
                        .set_sse_customer_algorithm(target_sse_c)
                        .set_sse_customer_key(target_sse_c_key)
                        .set_sse_customer_key_md5(target_sse_c_key_md5)
                        .body(ByteStream::from(buffer));
                    let builder =
                        set_upload_part_additional_checksum(builder, additional_checksum_values);

                    upload_part_output = if disable_payload_signing {
                        builder
                            .customize()
                            .disable_payload_signing()
                            .send()
                            .await
                            .context("aws_sdk_s3::client::Client upload_part() failed.")?
                    } else {
                        builder
                            .send()
                            .await
                            .context("aws_sdk_s3::client::Client upload_part() failed.")?
                    };

                    debug!(
                        key = &target_key,
                        part_number = part_number,
                        "upload_part() complete",
                    );

                    trace!(key = &target_key, "{upload_part_output:?}");

                    let _ = stats_sender.send_blocking(SyncStatistics::SyncBytes(chunksize as u64));

                    #[allow(clippy::unnecessary_unwrap)]
                    if md5_digest.is_some() {
                        let mut locked_multipart_etags = multipart_etags.lock().unwrap();
                        locked_multipart_etags.push(MutipartEtags {
                            digest: md5_digest.as_ref().unwrap().as_slice().to_vec(),
                            part_number,
                        });
                    }
                } else {
                    let upload_part_copy_output = target
                        .upload_part_copy()
                        .copy_source(copy_source)
                        // Fails the part with 412 if an unversioned source was
                        // overwritten after the first HEAD.
                        .set_copy_source_if_match(source_e_tag)
                        .set_request_payer(copy_request_payer)
                        .set_copy_source_range(Some(range))
                        .bucket(&target_bucket)
                        .key(&target_key)
                        .upload_id(target_upload_id.clone())
                        .part_number(part_number)
                        .set_copy_source_sse_customer_algorithm(source_sse_c)
                        .set_copy_source_sse_customer_key(source_sse_c_key_string)
                        .set_copy_source_sse_customer_key_md5(source_sse_c_key_md5)
                        .set_sse_customer_algorithm(target_sse_c)
                        .set_sse_customer_key(target_sse_c_key)
                        .set_sse_customer_key_md5(target_sse_c_key_md5)
                        .send()
                        .await;
                    let upload_part_copy_output =
                        with_precondition_failed_context(upload_part_copy_output, || {
                            format!(
                                "source object was modified during the transfer: key={source_key}, \
                                 part_number={part_number}. the server-side copy was stopped so \
                                 the two contents are not mixed; retry it."
                            )
                        })?;

                    debug!(
                        key = &target_key,
                        part_number = part_number,
                        "upload_part_copy() complete",
                    );

                    trace!(key = &target_key, "{upload_part_copy_output:?}");

                    let _ =
                        stats_sender.send_blocking(SyncStatistics::SyncBytes(upload_size as u64));

                    upload_part_output =
                        convert_copy_to_upload_part_output(upload_part_copy_output);
                }

                let mut upload_size_vec = total_upload_size.lock().unwrap();
                upload_size_vec.push(upload_size);

                let mut locked_upload_parts = upload_parts.lock().unwrap();
                locked_upload_parts.push(build_completed_part(&upload_part_output, part_number));

                trace!(
                    key = &target_key,
                    upload_id = &target_upload_id,
                    "{locked_upload_parts:?}"
                );

                Ok(())
            });

            upload_part_tasks.push(task);
        }
            Ok(())
        }
        .await;
        if let Err(e) = spawn_result {
            upload_part_tasks.abort_and_wait().await;
            return Err(e);
        }

        upload_part_tasks
            .join_all(Some(&self.cancellation_token))
            .await?;

        let total_upload_size: i64 = shared_total_upload_size.lock().unwrap().iter().sum();
        let source_total_size = self
            .source_total_size
            .expect("source_total_size is Some in non-streaming upload path");
        if total_upload_size == source_total_size as i64 {
            debug!(
                key,
                total_upload_size, "multipart upload completed successfully."
            );
        } else {
            return Err(anyhow!(format!(
                "multipart upload size mismatch: key={key}, expected = {0}, actual {total_upload_size}",
                source_total_size
            )));
        }

        // Etags are concatenated in the order of part number. Otherwise, ETag verification will fail.
        let mut locked_multipart_etags = shared_multipart_etags.lock().unwrap();
        locked_multipart_etags.sort_by_key(|e| e.part_number);
        for etag in locked_multipart_etags.iter() {
            self.concatnated_md5_hash.append(&mut etag.digest.clone());
        }

        // CompletedParts must be sorted by part number. Otherwise, CompleteMultipartUpload will fail.
        let mut parts = shared_upload_parts.lock().unwrap().clone();
        parts.sort_by_key(|part| part.part_number.unwrap());
        Ok(parts)
    }

    pub async fn upload_stream(
        &mut self,
        bucket: &str,
        key: &str,
        reader: Box<dyn tokio::io::AsyncRead + Send + Unpin>,
    ) -> Result<PutObjectOutput> {
        let checksum_type = if self.config.full_object_checksum {
            Some(ChecksumType::FullObject)
        } else {
            None
        };

        // Build metadata from config. For stdin-sourced streams there is no
        // source GetObjectOutput to pull metadata from, so every value comes
        // from what the user configured on the CLI.
        //
        // These must match what the buffered stdin path applies via
        // `UploadMetadata` in `singlepart_upload`: the same command must not
        // produce a differently-tagged object just because the input crossed
        // --multipart-threshold and took the streaming path instead.
        let expires = expires_to_sdk(self.config.expires)?;
        let metadata = stream_upload_metadata(
            self.config.metadata.as_ref(),
            self.config.put_last_modified_metadata,
            OffsetDateTime::now_utc(),
        );

        let create_output = self
            .client
            .create_multipart_upload()
            .set_request_payer(self.request_payer.clone())
            .set_storage_class(self.config.storage_class.clone())
            .bucket(bucket)
            .key(key)
            .set_metadata(metadata)
            .set_tagging(self.tagging.clone())
            .set_content_type(self.config.content_type.clone())
            .set_cache_control(self.config.cache_control.clone())
            .set_content_disposition(self.config.content_disposition.clone())
            .set_content_encoding(self.config.content_encoding.clone())
            .set_content_language(self.config.content_language.clone())
            .set_expires(expires)
            .set_website_redirect_location(self.config.website_redirect.clone())
            .set_server_side_encryption(self.config.sse.clone())
            .set_ssekms_key_id(self.config.sse_kms_key_id.clone().id.clone())
            .set_sse_customer_algorithm(self.config.target_sse_c.clone())
            .set_sse_customer_key(self.config.target_sse_c_key.clone().key.clone())
            .set_sse_customer_key_md5(self.config.target_sse_c_key_md5.clone())
            .set_acl(self.config.canned_acl.clone())
            .set_checksum_algorithm(self.config.additional_checksum_algorithm.clone())
            .set_checksum_type(checksum_type.clone())
            .send()
            .await
            .context("aws_sdk_s3::client::Client create_multipart_upload() failed.")?;

        let upload_id = create_output.upload_id().unwrap().to_string();

        let result = self
            .upload_parts_stream(bucket, key, &upload_id, reader)
            .await;

        let (parts, total_size, source_additional_checksum) = match result {
            Ok(v) => v,
            Err(e) => {
                let _ = self.abort_multipart_upload(bucket, key, &upload_id).await;
                return Err(e);
            }
        };

        // A terminal Ctrl+C also kills the process feeding stdin, so the read
        // loop sees an ordinary EOF and returns Ok with whatever arrived
        // before the signal. Completing the upload here would commit that
        // truncated stream as the object.
        //
        // The EOF can be seen before the SIGINT handler task has cancelled
        // the token, so wait a short grace period for it before committing.
        if is_cancelled_within_grace(&self.cancellation_token).await {
            if let Err(abort_err) = self.abort_multipart_upload(bucket, key, &upload_id).await {
                warn!(
                    bucket = bucket,
                    key = key,
                    upload_id = upload_id,
                    "abort_multipart_upload failed: {abort_err:?}"
                );
            }
            return Err(anyhow!(S3syncError::Cancelled));
        }

        if parts.is_empty() {
            let _ = self.abort_multipart_upload(bucket, key, &upload_id).await;
            return Err(anyhow!(
                "upload_stream: no parts uploaded (empty stream reached streaming path)"
            ));
        }

        let completed_multipart_upload = CompletedMultipartUpload::builder()
            .set_parts(Some(parts))
            .build();

        let complete_output = match self
            .client
            .complete_multipart_upload()
            .set_request_payer(self.request_payer.clone())
            .bucket(bucket)
            .key(key)
            .upload_id(&upload_id)
            .multipart_upload(completed_multipart_upload)
            .set_sse_customer_algorithm(self.config.target_sse_c.clone())
            .set_sse_customer_key(self.config.target_sse_c_key.clone().key.clone())
            .set_sse_customer_key_md5(self.config.target_sse_c_key_md5.clone())
            .set_checksum_type(checksum_type)
            .set_if_none_match(self.if_none_match.clone())
            .send()
            .await
            .context("aws_sdk_s3::client::Client complete_multipart_upload() failed.")
        {
            Ok(output) => output,
            Err(e) => {
                let _ = self.abort_multipart_upload(bucket, key, &upload_id).await;
                return Err(e);
            }
        };

        trace!(key = key, upload_id = upload_id, "{complete_output:?}");

        // ETag verification — for stdin there's no source ETag to compare against,
        // but we compute the synthetic source ETag from the per-part MD5s (same
        // pattern as the local-source branch in upload_parts_and_complete).
        if !self.config.disable_etag_verify
            && !self.express_onezone_storage
            && !self.config.disable_content_md5_header
        {
            let parts_count = self.calculate_parts_count(total_size as i64);
            let source_e_tag = Some(self.generate_e_tag_hash(parts_count));
            let target_sse = complete_output.server_side_encryption().cloned();
            let target_e_tag = complete_output.e_tag().map(|e| e.to_string());

            self.verify_e_tag(key, &None, false, &source_e_tag, &target_sse, &target_e_tag)
                .await?;
        }

        if !self.config.disable_additional_checksum_verify {
            let target_checksum = get_additional_checksum_from_multipart_upload_result(
                &complete_output,
                self.config.additional_checksum_algorithm.clone(),
            );

            self.validate_checksum(
                key,
                source_additional_checksum,
                target_checksum,
                &None,
                false,
                // stdin cannot be read again to tell whether it was modified.
                None,
            )
            .await?;
        }

        Ok(PutObjectOutput::builder()
            .e_tag(complete_output.e_tag().unwrap())
            .build())
    }

    // skipcq: RS-R1000
    async fn upload_parts_stream(
        &mut self,
        bucket: &str,
        key: &str,
        upload_id: &str,
        mut reader: Box<dyn tokio::io::AsyncRead + Send + Unpin>,
    ) -> Result<(Vec<CompletedPart>, u64, Option<String>)> {
        let shared_multipart_etags = Arc::new(Mutex::new(Vec::<MutipartEtags>::new()));
        let shared_upload_parts = Arc::new(Mutex::new(Vec::<CompletedPart>::new()));

        let config_chunksize = self.config.transfer_config.multipart_chunksize as usize;
        let mut total_uploaded_size: u64 = 0;
        let mut part_number: i32 = 1;

        let mut additional_checksum = self
            .config
            .additional_checksum_algorithm
            .clone()
            .map(|algo| AdditionalChecksum::new(algo, self.config.full_object_checksum));

        let mut upload_part_tasks = UploadPartTasks::new();

        // An early return must not leave a part in flight when the caller aborts the
        // multipart upload, so the part tasks are stopped before the error is returned.
        let spawn_result: Result<()> = async {
            loop {
                if self.cancellation_token.is_cancelled() {
                    return Err(anyhow!(S3syncError::Cancelled));
                }

                // Read up to config_chunksize bytes for this part.
                //
                // Do not read more of the stream for an upload that has already failed,
                // and do not keep waiting for it either: a read of stdin whose producer
                // has stalled would otherwise hide the failure of a part until the
                // producer writes again or exits.
                //
                // Part 10,001 cannot be sent, so after part 10,000 a single byte is
                // enough to know that the stream is too large. Reading a whole part
                // there would wait for a producer that sends less and then stalls.
                let read_size = if part_number > MAX_PARTS_COUNT {
                    1
                } else {
                    config_chunksize
                };
                let mut buffer = vec![0u8; read_size];
                let rate_limit_bandwidth = self.source.get_rate_limit_bandwidth();
                let read_result = tokio::select! {
                    biased;
                    e = upload_part_tasks.wait_for_failure() => {
                        return Err(stream_part_task_error(e));
                    }
                    result = read_exact_or_eof(
                        &mut reader,
                        &mut buffer,
                        rate_limit_bandwidth.as_deref(),
                        &self.cancellation_token,
                    ) => result,
                };
                if read_result.is_err() && self.cancellation_token.is_cancelled() {
                    return Err(anyhow!(S3syncError::Cancelled));
                }
                let n = read_result.context("read_exact_or_eof: reader returned an error")?;
                if n == 0 {
                    // Clean EOF on a chunk boundary.
                    break;
                }
                if part_number > MAX_PARTS_COUNT {
                    return Err(anyhow!(
                        "the stream is larger than the {MAX_PARTS_COUNT} parts of {config_chunksize} bytes \
                         that S3 allows for one upload. Use a larger --multipart-chunksize."
                    ));
                }
                buffer.truncate(n);
                let is_last_chunk = n < config_chunksize;

                // Incremental additional checksum — synchronous, in part order.
                if let Some(c) = additional_checksum.as_mut() {
                    c.update(&buffer);
                    let _ = c.finalize();
                }

                total_uploaded_size += n as u64;

                // Capture per-task locals.
                let upload_parts = Arc::clone(&shared_upload_parts);
                let multipart_etags = Arc::clone(&shared_multipart_etags);
                let client = Arc::clone(&self.client);
                let target_bucket = bucket.to_string();
                let target_key = key.to_string();
                let target_upload_id = upload_id.to_string();
                let target_sse_c = self.config.target_sse_c.clone();
                let target_sse_c_key = self.config.target_sse_c_key.clone().key.clone();
                let target_sse_c_key_md5 = self.config.target_sse_c_key_md5.clone();
                let additional_checksum_algorithm =
                    self.config.additional_checksum_algorithm.clone();
                let disable_payload_signing = self.config.disable_payload_signing;
                let disable_content_md5_header = self.config.disable_content_md5_header;
                let express_onezone_storage = self.express_onezone_storage;
                let request_payer = self.request_payer.clone();
                let stats_sender = self.stats_sender.clone();
                let current_part_number = part_number;
                let part_size = n as i64;

                debug!(
                    key = key,
                    part_number = current_part_number,
                    size = part_size,
                    is_last = is_last_chunk,
                    "upload_part() start (streaming)"
                );

                let permit = self
                    .config
                    .clone()
                    .target_client_config
                    .unwrap()
                    .parallel_upload_semaphore
                    .acquire_owned()
                    .await?;
                // The wait for a permit can be long, and a cancellation that arrives
                // during it must not start another part.
                if self.cancellation_token.is_cancelled() {
                    return Err(anyhow!(S3syncError::Cancelled));
                }
                // A permit is freed when a part finishes, including when it fails.
                if let Some(e) = upload_part_tasks.take_failure() {
                    return Err(stream_part_task_error(e));
                }

                let task: JoinHandle<Result<()>> = task::spawn(async move {
                    let _permit = permit;

                    let md5_digest;
                    let md5_digest_base64 =
                        if !express_onezone_storage && !disable_content_md5_header {
                            let md5_digest_raw = md5::compute(&buffer);
                            md5_digest = Some(md5_digest_raw);
                            Some(general_purpose::STANDARD.encode(md5_digest_raw.as_slice()))
                        } else {
                            md5_digest = None;
                            None
                        };

                    // Compute per-part additional checksum for the upload_part call itself.
                    let additional_checksum_values = calculate_additional_checksum_values(
                        additional_checksum_algorithm.as_ref(),
                        &buffer,
                        md5_digest_base64.as_deref(),
                    );

                    let body = ByteStream::from(buffer);

                    let mut upload_part_builder = client
                        .upload_part()
                        .set_request_payer(request_payer.clone())
                        .bucket(&target_bucket)
                        .key(&target_key)
                        .upload_id(&target_upload_id)
                        .part_number(current_part_number)
                        .content_length(part_size)
                        .body(body)
                        .set_content_md5(md5_digest_base64)
                        .set_sse_customer_algorithm(target_sse_c.clone())
                        .set_sse_customer_key(target_sse_c_key.clone())
                        .set_sse_customer_key_md5(target_sse_c_key_md5.clone());

                    if let Some(algo) = additional_checksum_algorithm.as_ref() {
                        upload_part_builder =
                            upload_part_builder.set_checksum_algorithm(Some(algo.clone()));
                    }
                    let upload_part_builder = set_upload_part_additional_checksum(
                        upload_part_builder,
                        additional_checksum_values,
                    );

                    let upload_part_output = if disable_payload_signing {
                        upload_part_builder
                            .customize()
                            .disable_payload_signing()
                            .send()
                            .await
                            .context("aws_sdk_s3::client::Client upload_part() failed.")?
                    } else {
                        upload_part_builder
                            .send()
                            .await
                            .context("aws_sdk_s3::client::Client upload_part() failed.")?
                    };

                    debug!(
                        key = &target_key,
                        part_number = current_part_number,
                        "upload_part() complete (streaming)"
                    );
                    trace!(key = &target_key, "{upload_part_output:?}");

                    if md5_digest.is_some() {
                        let mut locked_etags = multipart_etags.lock().unwrap();
                        locked_etags.push(MutipartEtags {
                            digest: md5_digest.as_ref().unwrap().as_slice().to_vec(),
                            part_number: current_part_number,
                        });
                    }

                    let mut locked_upload_parts = upload_parts.lock().unwrap();
                    locked_upload_parts.push(build_completed_part(
                        &upload_part_output,
                        current_part_number,
                    ));
                    drop(locked_upload_parts);

                    let _ = stats_sender.send_blocking(SyncStatistics::SyncBytes(part_size as u64));

                    Ok(())
                });

                upload_part_tasks.push(task);
                part_number += 1;

                if is_last_chunk {
                    break;
                }
            }
            Ok(())
        }
        .await;
        if let Err(e) = spawn_result {
            upload_part_tasks.abort_and_wait().await;
            return Err(e);
        }

        upload_part_tasks
            .join_all(None)
            .await
            .map_err(stream_part_task_error)?;

        // Sort parts by part_number since tasks finished in arbitrary order.
        let mut parts = shared_upload_parts.lock().unwrap().clone();
        parts.sort_by_key(|p| p.part_number.unwrap_or(0));

        // Collect per-part MD5s (in part order) for composite ETag computation later.
        {
            let mut etags = shared_multipart_etags.lock().unwrap();
            etags.sort_by_key(|e| e.part_number);
            for etag in etags.iter() {
                self.concatnated_md5_hash.extend_from_slice(&etag.digest);
            }
        }

        let source_additional_checksum_string = additional_checksum.map(|mut c| c.finalize_all());

        Ok((
            parts,
            total_uploaded_size,
            source_additional_checksum_string,
        ))
    }

    // skipcq: RS-R1000
    async fn upload_parts_with_auto_chunksize(
        &mut self,
        bucket: &str,
        key: &str,
        upload_id: &str,
        get_object_output_first_chunk: GetObjectOutput,
    ) -> Result<Vec<CompletedPart>> {
        let shared_source_version_id = get_object_output_first_chunk
            .version_id()
            .map(|v| v.to_string());
        let shared_multipart_etags = Arc::new(Mutex::new(Vec::new()));
        let shared_upload_parts = Arc::new(Mutex::new(Vec::new()));
        let shared_total_upload_size = Arc::new(Mutex::new(Vec::new()));

        let source_version_id = get_object_output_first_chunk
            .version_id()
            .map(|v| v.to_string());

        let first_chunk_size = get_object_output_first_chunk.content_length().unwrap();
        // The ETag every later read of the source must still carry. `None`
        // for a local source, which has no ETag.
        let first_chunk_e_tag = get_object_output_first_chunk
            .e_tag()
            .map(|e_tag| e_tag.to_string());
        let mut body = get_object_output_first_chunk.body.into_async_read();

        let mut upload_part_tasks = UploadPartTasks::new();
        let mut part_number = 1;
        let mut offset = 0;

        // An early return must not leave a part in flight when the caller aborts the
        // multipart upload, so the part tasks are stopped before the error is returned.
        let spawn_result: Result<()> = async {
        while part_number <= self.object_parts.as_ref().unwrap().len() as i32 {
            if self.cancellation_token.is_cancelled() {
                return Err(anyhow!(S3syncError::Cancelled));
            }

            let source = dyn_clone::clone_box(&*(self.source));
            let source_key = self.source_key.clone();
            let copy_source = if self.config.server_side_copy {
                self.source
                    .generate_copy_source_key(source_key.as_ref(), source_version_id.clone())
            } else {
                "".to_string()
            };
            let source_version_id = shared_source_version_id.clone();
            let source_sse_c = self.config.source_sse_c.clone();
            let source_sse_c_key = self.config.source_sse_c_key.clone();
            let source_sse_c_key_string = self.config.source_sse_c_key.clone().key.clone();
            let source_sse_c_key_md5 = self.config.source_sse_c_key_md5.clone();

            let target = dyn_clone::clone_box(&*(self.client));
            let target_bucket = bucket.to_string();
            let target_key = key.to_string();
            let target_upload_id = upload_id.to_string();
            let target_sse_c = self.config.target_sse_c.clone();
            let target_sse_c_key = self.config.target_sse_c_key.clone().key.clone();
            let target_sse_c_key_md5 = self.config.target_sse_c_key_md5.clone();

            let object_part_chunksize = self
                .object_parts
                .as_ref()
                .unwrap()
                .get(part_number as usize - 1)
                .unwrap()
                .size()
                .unwrap();

            let upload_parts = Arc::clone(&shared_upload_parts);
            let multipart_etags = Arc::clone(&shared_multipart_etags);
            let total_upload_size = Arc::clone(&shared_total_upload_size);

            let additional_checksum_mode = self.config.additional_checksum_mode.clone();
            let additional_checksum_algorithm = self.config.additional_checksum_algorithm.clone();
            let disable_payload_signing = self.config.disable_payload_signing;
            let express_onezone_storage = self.express_onezone_storage;
            let disable_content_md5_header = self.config.disable_content_md5_header;
            let request_payer = self.request_payer.clone();
            let copy_request_payer = self.copy_request_payer();
            let server_side_copy = self.config.server_side_copy;
            let source_e_tag = first_chunk_e_tag.clone();
            let rate_limit_bandwidth = self.source.get_rate_limit_bandwidth();
            let cancellation_token = self.cancellation_token.clone();

            let stats_sender = self.stats_sender.clone();

            let mut buffer = if !server_side_copy {
                let mut buffer = Vec::<u8>::with_capacity(object_part_chunksize as usize);
                buffer.resize_with(object_part_chunksize as usize, Default::default);
                buffer
            } else {
                Vec::new() // For server-side copy, we do not need to read the body.
            };

            // For the first part, we read the data from the supplied body.
            if part_number == 1 && !server_side_copy {
                let result = body.read_exact(buffer.as_mut_slice()).await;
                if let Err(e) = result {
                    warn!(
                        key = &source_key,
                        part_number = part_number,
                        "Failed to read data from the body: {e:?}"
                    );
                    return Err(anyhow!(S3syncError::DownloadForceRetryableError));
                }
            }

            let permit = self
                .config
                .clone()
                .target_client_config
                .unwrap()
                .parallel_upload_semaphore
                .acquire_owned()
                .await?;
            // The wait for a permit can be long, and a cancellation that arrives
            // during it must not start another part.
            if self.cancellation_token.is_cancelled() {
                return Err(anyhow!(S3syncError::Cancelled));
            }
            // A permit is freed when a part finishes, including when it fails.
            if let Some(e) = upload_part_tasks.take_failure() {
                return Err(e);
            }
            let task: JoinHandle<Result<()>> = task::spawn(async move {
                let _permit = permit; // Keep the semaphore permit in scope
                let range = format!("bytes={}-{}", offset, offset + object_part_chunksize - 1);

                debug!(
                    key = &target_key,
                    part_number = part_number,
                    "upload_part() start. range = {range:?}",
                );

                let upload_size;
                // If the part number is greater than 1, we need to get the object from the source storage.
                if part_number > 1 {
                    if !server_side_copy {
                        let get_object_output = source
                            .get_object(
                                &source_key,
                                source_version_id.clone(),
                                additional_checksum_mode,
                                Some(range.clone()),
                                source_sse_c.clone(),
                                source_sse_c_key.clone(),
                                source_sse_c_key_md5.clone(),
                            )
                            .await
                            .context("source.get_object() failed.")?;
                        upload_size = get_object_output.content_length().unwrap();

                        // An unversioned source cannot be pinned, so make sure
                        // this part still belongs to the object part 1 came from.
                        check_source_e_tag_unchanged(
                            &source_key,
                            source_e_tag.as_deref(),
                            get_object_output.e_tag(),
                        )?;

                        if get_object_output.content_range().is_none() {
                            error!(
                                "get_object() - auto-chunksize returned no content range. This is unexpected."
                            );
                            return Err(anyhow!(
                                "get_object() returned no content range. This is unexpected. key={}.",
                                target_key
                            ));
                        }
                        let (request_start, request_end) = parse_range_header_string(&range)
                            .context("failed to parse request range header")?;
                        let (response_start, response_end) =
                            get_range_from_content_range(&get_object_output)
                                .context("get_object() returned no content range")?;
                        if (request_start != response_start) || (request_end != response_end) {
                            return Err(anyhow!(
                                "get_object() - auto-chunksize returned unexpected content range. \
                                expected: {}-{}, actual: {}-{}",
                                request_start,
                                request_end,
                                response_start,
                                response_end,
                            ));
                        }

                        // Read the body directly — SyncBytes are sent after upload_part
                        // completes, not when reading from source — but still honour
                        // --rate-limit-bandwidth for every part, not just the first.
                        let mut body = get_object_output.body.into_async_read();

                        let result = read_exact_throttled(
                            &mut body,
                            buffer.as_mut_slice(),
                            rate_limit_bandwidth.as_deref(),
                            &cancellation_token,
                        )
                        .await;
                        if let Err(e) = result {
                            if cancellation_token.is_cancelled() {
                                return Err(anyhow!(S3syncError::Cancelled));
                            }
                            warn!(
                                key = &source_key,
                                part_number = part_number,
                                "Failed to read data from the body: {e:?}"
                            );
                            return Err(anyhow!(S3syncError::DownloadForceRetryableError));
                        }
                    } else {
                        upload_size = object_part_chunksize;
                    }
                } else {
                    upload_size = first_chunk_size;
                }

                let md5_digest;
                let md5_digest_base64 =
                    if !express_onezone_storage && !disable_content_md5_header && !server_side_copy
                    {
                        let md5_digest_raw = md5::compute(&buffer);
                        md5_digest = Some(md5_digest_raw);
                        Some(general_purpose::STANDARD.encode(md5_digest_raw.as_slice()))
                    } else {
                        md5_digest = None;
                        None
                    };

                let upload_part_output;
                if !server_side_copy {
                    let additional_checksum_values = calculate_additional_checksum_values(
                        additional_checksum_algorithm.as_ref(),
                        &buffer,
                        md5_digest_base64.as_deref(),
                    );
                    let builder = target
                        .upload_part()
                        .set_request_payer(request_payer)
                        .bucket(&target_bucket)
                        .key(&target_key)
                        .upload_id(target_upload_id.clone())
                        .part_number(part_number)
                        .set_content_md5(md5_digest_base64)
                        .content_length(object_part_chunksize)
                        .set_checksum_algorithm(additional_checksum_algorithm)
                        .set_sse_customer_algorithm(target_sse_c)
                        .set_sse_customer_key(target_sse_c_key)
                        .set_sse_customer_key_md5(target_sse_c_key_md5)
                        .body(ByteStream::from(buffer));
                    let builder =
                        set_upload_part_additional_checksum(builder, additional_checksum_values);

                    upload_part_output = if disable_payload_signing {
                        builder
                            .customize()
                            .disable_payload_signing()
                            .send()
                            .await
                            .context("aws_sdk_s3::client::Client upload_part() failed.")?
                    } else {
                        builder
                            .send()
                            .await
                            .context("aws_sdk_s3::client::Client upload_part() failed.")?
                    };

                    debug!(
                        key = &target_key,
                        part_number = part_number,
                        "upload_part() complete",
                    );

                    trace!(key = &target_key, "{upload_part_output:?}");

                    let _ = stats_sender
                        .send_blocking(SyncStatistics::SyncBytes(object_part_chunksize as u64));

                    if md5_digest.is_some() {
                        let mut locked_multipart_etags = multipart_etags.lock().unwrap();
                        #[allow(clippy::unnecessary_unwrap)]
                        locked_multipart_etags.push(MutipartEtags {
                            digest: md5_digest.as_ref().unwrap().as_slice().to_vec(),
                            part_number,
                        });
                    }
                } else {
                    let upload_part_copy_output = target
                        .upload_part_copy()
                        .copy_source(copy_source)
                        // Fails the part with 412 if an unversioned source was
                        // overwritten after the first HEAD.
                        .set_copy_source_if_match(source_e_tag)
                        .set_request_payer(copy_request_payer)
                        .set_copy_source_range(Some(range))
                        .bucket(&target_bucket)
                        .key(&target_key)
                        .upload_id(target_upload_id.clone())
                        .part_number(part_number)
                        .set_copy_source_sse_customer_algorithm(source_sse_c)
                        .set_copy_source_sse_customer_key(source_sse_c_key_string)
                        .set_copy_source_sse_customer_key_md5(source_sse_c_key_md5)
                        .set_sse_customer_algorithm(target_sse_c)
                        .set_sse_customer_key(target_sse_c_key)
                        .set_sse_customer_key_md5(target_sse_c_key_md5)
                        .send()
                        .await;
                    let upload_part_copy_output =
                        with_precondition_failed_context(upload_part_copy_output, || {
                            format!(
                                "source object was modified during the transfer: key={source_key}, \
                                 part_number={part_number}. the server-side copy was stopped so \
                                 the two contents are not mixed; retry it."
                            )
                        })?;

                    debug!(
                        key = &target_key,
                        part_number = part_number,
                        "upload_part_copy() complete",
                    );

                    trace!(key = &target_key, "{upload_part_copy_output:?}");

                    let _ =
                        stats_sender.send_blocking(SyncStatistics::SyncBytes(upload_size as u64));

                    upload_part_output =
                        convert_copy_to_upload_part_output(upload_part_copy_output);
                }

                let mut locked_upload_parts = upload_parts.lock().unwrap();
                locked_upload_parts.push(build_completed_part(&upload_part_output, part_number));

                let mut upload_size_vec = total_upload_size.lock().unwrap();
                upload_size_vec.push(upload_size);

                trace!(
                    key = &target_key,
                    upload_id = &target_upload_id,
                    "{locked_upload_parts:?}"
                );

                Ok(())
            });

            upload_part_tasks.push(task);

            offset += object_part_chunksize;
            part_number += 1;
        }
            Ok(())
        }
        .await;
        if let Err(e) = spawn_result {
            upload_part_tasks.abort_and_wait().await;
            return Err(e);
        }

        upload_part_tasks
            .join_all(Some(&self.cancellation_token))
            .await?;

        let total_upload_size: i64 = shared_total_upload_size.lock().unwrap().iter().sum();
        let source_total_size = self
            .source_total_size
            .expect("source_total_size is Some in non-streaming upload path");
        if total_upload_size == source_total_size as i64 {
            debug!(
                key,
                total_upload_size, "multipart upload(auto-chunksize) completed successfully."
            );
        } else {
            return Err(anyhow!(format!(
                "multipart upload(auto-chunksize) size mismatch: key={key}, expected = {0}, actual {total_upload_size}",
                source_total_size
            )));
        }

        // Etags are concatenated in the order of part number. Otherwise, ETag verification will fail.
        let mut locked_multipart_etags = shared_multipart_etags.lock().unwrap();
        locked_multipart_etags.sort_by_key(|e| e.part_number);
        for etag in locked_multipart_etags.iter() {
            self.concatnated_md5_hash.append(&mut etag.digest.clone());
        }

        // CompletedParts must be sorted by part number. Otherwise, CompleteMultipartUpload will fail.
        let mut parts = shared_upload_parts.lock().unwrap().clone();
        parts.sort_by_key(|part| part.part_number.unwrap());
        Ok(parts)
    }

    // skipcq: RS-R1000
    async fn singlepart_upload(
        &mut self,
        bucket: &str,
        key: &str,
        mut get_object_output: GetObjectOutput,
    ) -> Result<PutObjectOutput> {
        let source_sse = get_object_output.server_side_encryption().cloned();
        let source_e_tag = get_object_output.e_tag().map(|e_tag| e_tag.to_string());
        // See upload_parts_and_complete for the convention: an absent ETag
        // signals a precalculating source (local file or stdin).
        let source_remote_storage = source_e_tag.is_some();
        let source_local_storage = !source_remote_storage;
        let source_checksum = self.source_additional_checksum.clone();
        let source_storage_class = get_object_output.storage_class().cloned();
        let local_source_state =
            self.local_source_state(get_object_output.last_modified().copied());
        let source_version_id = get_object_output.version_id().map(|v| v.to_string());

        let buffer = if !self.config.server_side_copy {
            let mut body = get_object_output.body.into_async_read();
            get_object_output.body = ByteStream::from_static(b"");

            let source_total_size = self
                .source_total_size
                .expect("source_total_size is Some in non-streaming upload path")
                as usize;
            let mut buffer = Vec::<u8>::with_capacity(source_total_size);
            buffer.resize_with(source_total_size, Default::default);

            let result = body.read_exact(buffer.as_mut_slice()).await;
            if let Err(e) = result {
                warn!(key = &key, "Failed to read data from the body: {e:?}");
                return Err(anyhow!(S3syncError::DownloadForceRetryableError));
            }

            buffer
        } else {
            Vec::new() // For server-side copy, we do not need to read the body.
        };

        let md5_digest_base64 = if !self.express_onezone_storage
            && !self.config.disable_content_md5_header
            && !self.config.server_side_copy
        {
            let md5_digest = md5::compute(&buffer);

            self.concatnated_md5_hash
                .append(&mut md5_digest.as_slice().to_vec());

            Some(general_purpose::STANDARD.encode(md5_digest.as_slice()))
        } else {
            None
        };

        // Server-side copy does not read the body. S3 calculates the checksum
        // of the copy itself.
        let additional_checksum_values = if self.config.server_side_copy {
            AdditionalChecksumValues::default()
        } else {
            calculate_additional_checksum_values(
                self.config.additional_checksum_algorithm.as_ref(),
                &buffer,
                md5_digest_base64.as_deref(),
            )
        };

        let buffer_stream = ByteStream::from(buffer);

        let storage_class = self.target_storage_class(get_object_output.storage_class());

        let upload_metadata = UploadMetadata {
            acl: self.config.canned_acl.clone(),
            cache_control: if self.config.cache_control.is_none() {
                get_object_output
                    .cache_control()
                    .map(|value| value.to_string())
            } else {
                self.config.cache_control.clone()
            },
            content_disposition: if self.config.content_disposition.is_none() {
                get_object_output
                    .content_disposition()
                    .map(|value| value.to_string())
            } else {
                self.config.content_disposition.clone()
            },
            content_encoding: if self.config.content_encoding.is_none() {
                get_object_output
                    .content_encoding()
                    .map(|value| value.to_string())
            } else {
                self.config.content_encoding.clone()
            },
            content_language: if self.config.content_language.is_none() {
                get_object_output
                    .content_language()
                    .map(|value| value.to_string())
            } else {
                self.config.content_language.clone()
            },
            content_type: if self.config.content_type.is_none() {
                get_object_output
                    .content_type()
                    .map(|value| value.to_string())
            } else {
                self.config.content_type.clone()
            },
            expires: if self.config.expires.is_none() {
                let raw_expires_string = get_object_output.expires_string();
                let expires = raw_expires_string.and_then(|expires_string| {
                    DateTime::from_str(expires_string, DateTimeFormat::HttpDate).ok()
                });

                if raw_expires_string.is_some() && expires.is_none() {
                    self.send_stats(SyncWarning {
                        key: key.to_string(),
                    })
                    .await;
                    self.has_warning.store(true, Ordering::SeqCst);

                    let message = format!(
                        "Invalid expires value {}, falling back to None",
                        raw_expires_string.unwrap_or_default()
                    );
                    warn!(key = &key, message);
                }

                expires
            } else {
                expires_to_sdk(self.config.expires)?
            },
            // --metadata is already applied by modify_metadata(), which also adds the s3sync origin metadata.
            metadata: get_object_output.metadata().cloned(),
            request_payer: self.request_payer.clone(),
            storage_class: storage_class.clone(),
            website_redirect_location: if self.config.website_redirect.is_none() {
                get_object_output
                    .website_redirect_location()
                    .map(|value| value.to_string())
            } else {
                self.config.website_redirect.clone()
            },
            tagging: self.tagging.clone(),
        };

        let source_total_size = self
            .source_total_size
            .expect("source_total_size is Some in non-streaming upload path");
        let put_object_output = if self.config.server_side_copy {
            let copy_source = self
                .source
                .generate_copy_source_key(self.source_key.as_ref(), source_version_id.clone());
            let copy_object_output = self
                .client
                .copy_object()
                .copy_source(copy_source)
                // Copy only the object the HEAD described; an unversioned
                // source overwritten since then fails with 412.
                .set_copy_source_if_match(source_e_tag.clone())
                .set_request_payer(self.copy_request_payer())
                .set_storage_class(upload_metadata.storage_class)
                .bucket(bucket)
                .key(key)
                .metadata_directive(MetadataDirective::Replace)
                .tagging_directive(TaggingDirective::Replace)
                .set_metadata(upload_metadata.metadata)
                .set_tagging(upload_metadata.tagging)
                .set_website_redirect_location(upload_metadata.website_redirect_location)
                .set_content_type(upload_metadata.content_type)
                .set_content_encoding(upload_metadata.content_encoding)
                .set_cache_control(upload_metadata.cache_control)
                .set_content_disposition(upload_metadata.content_disposition)
                .set_content_language(upload_metadata.content_language)
                .set_expires(upload_metadata.expires)
                .set_server_side_encryption(self.config.sse.clone())
                .set_ssekms_key_id(self.config.sse_kms_key_id.clone().id.clone())
                .set_sse_customer_algorithm(self.config.target_sse_c.clone())
                .set_sse_customer_key(self.config.target_sse_c_key.clone().key.clone())
                .set_sse_customer_key_md5(self.config.target_sse_c_key_md5.clone())
                .set_copy_source_sse_customer_algorithm(self.config.source_sse_c.clone())
                .set_copy_source_sse_customer_key(self.config.source_sse_c_key.clone().key.clone())
                .set_copy_source_sse_customer_key_md5(self.config.source_sse_c_key_md5.clone())
                .set_acl(upload_metadata.acl)
                .set_checksum_algorithm(self.config.additional_checksum_algorithm.as_ref().cloned())
                .set_if_none_match(self.if_none_match.clone())
                .send()
                .await;
            let copy_object_output = with_precondition_failed_context(copy_object_output, || {
                // Both conditions answer 412, and S3 does not say which one failed.
                if self.if_none_match.is_some() {
                    format!(
                        "server-side copy precondition failed: key={key}. either the target \
                         object already exists (--if-none-match) or the source object was \
                         modified during the transfer."
                    )
                } else {
                    format!(
                        "source object was modified during the transfer: key={}. \
                         nothing was copied; retry it.",
                        self.source_key
                    )
                }
            })?;
            // No SyncBytes here: the unconditional send after this if/else
            // covers both branches. Emitting it in the copy branch as well
            // double-counted every single-part server-side copy, so the
            // progress indicator and the summary reported twice the object
            // size as transferred.
            convert_copy_to_put_object_output(copy_object_output, source_total_size as i64)
        } else {
            let builder = self
                .client
                .put_object()
                .set_request_payer(upload_metadata.request_payer)
                .set_storage_class(upload_metadata.storage_class)
                .bucket(bucket)
                .key(key)
                .content_length(source_total_size as i64)
                .body(buffer_stream)
                .set_metadata(upload_metadata.metadata)
                .set_tagging(upload_metadata.tagging)
                .set_website_redirect_location(upload_metadata.website_redirect_location)
                .set_content_md5(md5_digest_base64)
                .set_content_type(upload_metadata.content_type)
                .set_content_encoding(upload_metadata.content_encoding)
                .set_cache_control(upload_metadata.cache_control)
                .set_content_disposition(upload_metadata.content_disposition)
                .set_content_language(upload_metadata.content_language)
                .set_expires(upload_metadata.expires)
                .set_server_side_encryption(self.config.sse.clone())
                .set_ssekms_key_id(self.config.sse_kms_key_id.clone().id.clone())
                .set_sse_customer_algorithm(self.config.target_sse_c.clone())
                .set_sse_customer_key(self.config.target_sse_c_key.clone().key.clone())
                .set_sse_customer_key_md5(self.config.target_sse_c_key_md5.clone())
                .set_acl(upload_metadata.acl)
                .set_checksum_algorithm(self.config.additional_checksum_algorithm.as_ref().cloned())
                .set_if_none_match(self.if_none_match.clone());
            let builder = set_put_object_additional_checksum(builder, additional_checksum_values);

            if self.config.disable_payload_signing {
                builder
                    .customize()
                    .disable_payload_signing()
                    .send()
                    .await
                    .context("aws_sdk_s3::client::Client put_object() failed.")?
            } else {
                builder
                    .send()
                    .await
                    .context("aws_sdk_s3::client::Client put_object() failed.")?
            }
        };

        debug!(
            key = &key,
            if_none_match = &self.if_none_match.clone(),
            "put_object() complete",
        );

        let _ = self
            .stats_sender
            .send(SyncStatistics::SyncBytes(source_total_size))
            .await;

        let source_e_tag = if source_local_storage {
            Some(self.generate_e_tag_hash(0))
        } else {
            source_e_tag
        };

        if !self.config.disable_etag_verify
            && !self.express_onezone_storage
            && !self.config.disable_content_md5_header
            && source_storage_class != Some(StorageClass::ExpressOnezone)
        {
            let target_sse = put_object_output.server_side_encryption().cloned();
            let target_e_tag = put_object_output.e_tag().map(|e| e.to_string());

            self.verify_e_tag(
                key,
                &source_sse,
                source_remote_storage,
                &source_e_tag,
                &target_sse,
                &target_e_tag,
            )
            .await?;
        }

        if !self.config.disable_additional_checksum_verify {
            let target_checksum = get_additional_checksum_from_put_object_result(
                &put_object_output,
                self.config.additional_checksum_algorithm.as_ref().cloned(),
            );

            self.validate_checksum(
                key,
                source_checksum,
                target_checksum,
                &source_e_tag,
                source_remote_storage,
                local_source_state,
            )
            .await?;
        }

        Ok(put_object_output)
    }

    /// The last modified time and the size of the source, if it is a local file: the state to
    /// compare with after the upload, to tell a modified file from a corrupted upload.
    ///
    /// `None` for an S3 source, and for stdin, which cannot be read again.
    fn local_source_state(
        &self,
        source_last_modified: Option<DateTime>,
    ) -> Option<(Option<DateTime>, u64)> {
        if !self.source.is_local_storage() || self.config.is_stdio_source {
            return None;
        }

        Some((source_last_modified, self.source_total_size?))
    }

    /// Returns whether the local source file is no longer the file that was read for the upload:
    /// its last modified time or its size has changed, or it cannot be found anymore.
    ///
    /// A modification that keeps both the last modified time and the size is not detected.
    async fn is_local_source_modified(
        &self,
        source_last_modified: Option<DateTime>,
        source_content_length: u64,
    ) -> bool {
        let head_object_result = self
            .source
            .head_object(
                &self.source_key,
                None,
                None,
                None,
                None,
                SseCustomerKey { key: None },
                None,
            )
            .await;

        match head_object_result {
            Ok(head_object_output) => {
                head_object_output.last_modified().copied() != source_last_modified
                    || head_object_output.content_length() != Some(source_content_length as i64)
            }
            Err(e) => {
                debug!(
                    key = &self.source_key,
                    error = e.to_string(),
                    "failed to get the state of the local source file. it is handled as modified."
                );
                true
            }
        }
    }

    async fn validate_checksum(
        &mut self,
        key: &str,
        source_checksum: Option<String>,
        target_checksum: Option<String>,
        source_e_tag: &Option<String>,
        source_remote_storage: bool,
        local_source_state: Option<(Option<DateTime>, u64)>,
    ) -> Result<()> {
        // Also check algorithm.is_some(): S3 sources without ChecksumMode::Enabled never
        // surface their stored checksum, so mode-only gating silently skipped verification.
        if (self.config.additional_checksum_mode.is_some()
            || self.config.additional_checksum_algorithm.is_some())
            && source_checksum.is_none()
        {
            // The default checksum was not asked for: a source object without a CRC64NVME
            // checksum (an object uploaded before 2025, or with another algorithm) is
            // transferred without additional checksum verification, and without a warning.
            //
            // The same applies to a target without an algorithm (an Express One Zone target
            // with its default disabled) when the checksum mode was only enabled by default:
            // the target calculates no additional checksum, and none was asked for.
            if self.config.enable_default_checksum
                || (self.config.additional_checksum_mode_by_default
                    && self.config.additional_checksum_algorithm.is_none())
            {
                return Ok(());
            }

            self.send_stats(SyncWarning {
                key: key.to_string(),
            })
            .await;
            self.has_warning.store(true, Ordering::SeqCst);

            let message = "additional checksum algorithm is different from the target storage. skip additional checksum verification.";
            warn!(key = &key, message);
        }

        #[allow(clippy::unnecessary_unwrap)]
        if target_checksum.is_some() && source_checksum.is_some() {
            let target_checksum = target_checksum.unwrap();
            let source_checksum = source_checksum.unwrap();

            let additional_checksum_algorithm = self
                .config
                .additional_checksum_algorithm
                .as_ref()
                .unwrap()
                .as_str();

            if target_checksum != source_checksum {
                if source_remote_storage
                    && is_multipart_upload_e_tag(source_e_tag)
                    && self.config.disable_multipart_verify
                {
                    debug!(
                        key = &key,
                        additional_checksum_algorithm = additional_checksum_algorithm,
                        target_checksum = target_checksum,
                        source_checksum = source_checksum,
                        "skip additional checksum verification."
                    );
                } else {
                    // A single-part source stores a plain checksum while a
                    // target re-uploaded as multipart gets a composite one
                    // ("<base64>-<parts>"), and the other way round. Such a
                    // pair can never be equal, whatever the content.
                    let checksum_shape_differs =
                        is_full_object_checksum(&Some(source_checksum.clone()))
                            != is_full_object_checksum(&Some(target_checksum.clone()));
                    let chunksize_related = source_remote_storage
                        && (checksum_shape_differs
                            || (is_multipart_upload_e_tag(source_e_tag)
                                && !self.is_auto_chunksize_enabled()));
                    let message = if chunksize_related {
                        format!("{} {}", "additional checksum", MISMATCH_WARNING_WITH_HELP)
                    } else {
                        "additional checksum mismatch. file in the target storage may be corrupted."
                            .to_string()
                    };

                    // A mismatch is an error when either:
                    //   - the source precalculates its checksum (local file or stdin), or
                    //   - both sides are plain (non-composite) checksums — chunksize
                    //     differences cannot cause those to mismatch, so a mismatch is
                    //     real corruption.
                    // The checksum of a local file is calculated before its body is read for
                    // the upload, so the file may have been modified in between. Then the
                    // mismatch is not a corruption. But the upload is already committed: the
                    // object in the target storage does not match the source.
                    if let Some((source_last_modified, source_content_length)) = local_source_state
                    {
                        if self
                            .is_local_source_modified(source_last_modified, source_content_length)
                            .await
                        {
                            warn!(
                                key = &key,
                                additional_checksum_algorithm = additional_checksum_algorithm,
                                target_checksum = target_checksum,
                                source_checksum = source_checksum,
                                "additional checksum mismatch. \
                                 the source file was modified during the transfer. \
                                 the object in the target storage does not match the source."
                            );
                            return Err(anyhow!(S3syncError::SourceObjectModifiedDuringUpload));
                        }
                    }

                    if !source_remote_storage
                        || (is_full_object_checksum(&Some(source_checksum.clone()))
                            && !checksum_shape_differs)
                    {
                        return Err(anyhow!(
                            "{} key={}, algorithm={}, source_checksum={}, target_checksum={}",
                            message,
                            key,
                            additional_checksum_algorithm,
                            source_checksum,
                            target_checksum
                        ));
                    }

                    self.send_stats(ChecksumMismatch {
                        key: key.to_string(),
                    })
                    .await;
                    self.has_warning.store(true, Ordering::SeqCst);

                    warn!(
                        key = &key,
                        additional_checksum_algorithm = additional_checksum_algorithm,
                        target_checksum = target_checksum,
                        source_checksum = source_checksum,
                        message
                    );
                }
            } else {
                self.send_stats(ChecksumVerified {
                    key: key.to_string(),
                })
                .await;

                debug!(
                    key = &key,
                    additional_checksum_algorithm = additional_checksum_algorithm,
                    target_checksum = target_checksum,
                    source_checksum = source_checksum,
                    "additional checksum verified.",
                );
            }
        }

        Ok(())
    }

    fn generate_e_tag_hash(&self, parts_count: i64) -> String {
        generate_e_tag_hash(&self.concatnated_md5_hash, parts_count)
    }

    fn calculate_parts_count(&self, content_length: i64) -> i64 {
        calculate_parts_count(
            self.config.transfer_config.multipart_threshold as i64,
            self.config.transfer_config.multipart_chunksize as i64,
            content_length,
        )
    }

    async fn send_stats(&self, stats: SyncStatistics) {
        let _ = self.stats_sender.send(stats).await;
    }

    /// The storage class to request for the target object.
    ///
    /// `--storage-class` always wins. Otherwise the source's class is kept, but
    /// only between buckets of the same type: a general purpose bucket rejects
    /// EXPRESS_ONEZONE and a directory bucket rejects the general purpose
    /// classes, so across bucket types the target's default class is used.
    fn target_storage_class(
        &self,
        source_storage_class: Option<&StorageClass>,
    ) -> Option<StorageClass> {
        if self.config.storage_class.is_some() {
            return self.config.storage_class.clone();
        }

        let source_is_directory_bucket = self.source.is_express_onezone_storage()
            || source_storage_class == Some(&StorageClass::ExpressOnezone);
        if source_is_directory_bucket != self.express_onezone_storage {
            return None;
        }

        source_storage_class.cloned()
    }

    /// The request payer of a request that copies from the source (CopyObject,
    /// UploadPartCopy).
    ///
    /// Such a request is sent to the target, but S3 reads the source on its
    /// behalf, so it must acknowledge the charge when either bucket is
    /// Requester Pays: a Requester Pays source answers 403 otherwise.
    fn copy_request_payer(&self) -> Option<RequestPayer> {
        if self.config.source_request_payer {
            Some(RequestPayer::Requester)
        } else {
            self.request_payer.clone()
        }
    }

    fn is_auto_chunksize_enabled(&self) -> bool {
        self.config.transfer_config.auto_chunksize && self.object_parts.is_some()
    }
}

fn calculate_parts_count(
    multipart_threshold: i64,
    multipart_chunksize: i64,
    content_length: i64,
) -> i64 {
    if content_length < multipart_threshold {
        return 0;
    }

    if content_length % multipart_chunksize == 0 {
        return content_length / multipart_chunksize;
    }

    (content_length / multipart_chunksize) + 1
}

pub fn get_additional_checksum_from_put_object_result(
    put_object_output: &PutObjectOutput,
    checksum_algorithm: Option<ChecksumAlgorithm>,
) -> Option<String> {
    checksum_algorithm.as_ref()?;

    match checksum_algorithm.unwrap() {
        ChecksumAlgorithm::Sha256 => put_object_output
            .checksum_sha256()
            .map(|checksum| checksum.to_string()),
        ChecksumAlgorithm::Sha1 => put_object_output
            .checksum_sha1()
            .map(|checksum| checksum.to_string()),
        ChecksumAlgorithm::Crc32 => put_object_output
            .checksum_crc32()
            .map(|checksum| checksum.to_string()),
        ChecksumAlgorithm::Crc32C => put_object_output
            .checksum_crc32_c()
            .map(|checksum| checksum.to_string()),
        ChecksumAlgorithm::Crc64Nvme => put_object_output
            .checksum_crc64_nvme()
            .map(|checksum| checksum.to_string()),
        ChecksumAlgorithm::Sha512 => put_object_output
            .checksum_sha512()
            .map(|checksum| checksum.to_string()),
        ChecksumAlgorithm::Md5 => put_object_output
            .checksum_md5()
            .map(|checksum| checksum.to_string()),
        ChecksumAlgorithm::Xxhash128 => put_object_output
            .checksum_xxhash128()
            .map(|checksum| checksum.to_string()),
        ChecksumAlgorithm::Xxhash3 => put_object_output
            .checksum_xxhash3()
            .map(|checksum| checksum.to_string()),
        ChecksumAlgorithm::Xxhash64 => put_object_output
            .checksum_xxhash64()
            .map(|checksum| checksum.to_string()),
        _ => {
            panic!("unknown algorithm")
        }
    }
}

pub fn get_additional_checksum_from_multipart_upload_result(
    complete_multipart_upload_result: &CompleteMultipartUploadOutput,
    checksum_algorithm: Option<ChecksumAlgorithm>,
) -> Option<String> {
    checksum_algorithm.as_ref()?;

    match checksum_algorithm.unwrap() {
        ChecksumAlgorithm::Sha256 => complete_multipart_upload_result
            .checksum_sha256()
            .map(|checksum| checksum.to_string()),
        ChecksumAlgorithm::Sha1 => complete_multipart_upload_result
            .checksum_sha1()
            .map(|checksum| checksum.to_string()),
        ChecksumAlgorithm::Crc32 => complete_multipart_upload_result
            .checksum_crc32()
            .map(|checksum| checksum.to_string()),
        ChecksumAlgorithm::Crc32C => complete_multipart_upload_result
            .checksum_crc32_c()
            .map(|checksum| checksum.to_string()),
        ChecksumAlgorithm::Crc64Nvme => complete_multipart_upload_result
            .checksum_crc64_nvme()
            .map(|checksum| checksum.to_string()),
        ChecksumAlgorithm::Sha512 => complete_multipart_upload_result
            .checksum_sha512()
            .map(|checksum| checksum.to_string()),
        ChecksumAlgorithm::Md5 => complete_multipart_upload_result
            .checksum_md5()
            .map(|checksum| checksum.to_string()),
        ChecksumAlgorithm::Xxhash128 => complete_multipart_upload_result
            .checksum_xxhash128()
            .map(|checksum| checksum.to_string()),
        ChecksumAlgorithm::Xxhash3 => complete_multipart_upload_result
            .checksum_xxhash3()
            .map(|checksum| checksum.to_string()),
        ChecksumAlgorithm::Xxhash64 => complete_multipart_upload_result
            .checksum_xxhash64()
            .map(|checksum| checksum.to_string()),
        _ => {
            panic!("unknown algorithm")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_sdk_s3::primitives::DateTime;
    use tracing_subscriber::EnvFilter;

    // Reports when the task that owns it has stopped, whether it finished or was aborted.
    struct StoppedFlag(Arc<AtomicBool>);

    impl Drop for StoppedFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    fn spawn_never_ending_part_task(tasks: &mut UploadPartTasks) -> Arc<AtomicBool> {
        let stopped = Arc::new(AtomicBool::new(false));
        let stopped_flag = StoppedFlag(stopped.clone());
        tasks.push(task::spawn(async move {
            let _stopped_flag = stopped_flag;
            std::future::pending::<()>().await;
            Ok(())
        }));
        stopped
    }

    #[tokio::test]
    async fn upload_part_tasks_join_all_succeeds() {
        let mut tasks = UploadPartTasks::new();
        tasks.push(task::spawn(async { Ok(()) }));
        tasks.push(task::spawn(async { Ok(()) }));

        let cancellation_token = crate::types::token::create_pipeline_cancellation_token();
        assert!(tasks.join_all(Some(&cancellation_token)).await.is_ok());
    }

    #[tokio::test]
    async fn upload_part_tasks_failed_part_stops_other_parts() {
        let mut tasks = UploadPartTasks::new();
        let stopped = spawn_never_ending_part_task(&mut tasks);
        tasks.push(task::spawn(async { Err(anyhow!("upload_part() failed.")) }));

        let cancellation_token = crate::types::token::create_pipeline_cancellation_token();
        let result = tasks.join_all(Some(&cancellation_token)).await;

        assert_eq!(result.unwrap_err().to_string(), "upload_part() failed.");
        // No waiting here: join_all() returns only after the other part has stopped.
        assert!(stopped.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn upload_part_tasks_panicked_part_is_a_join_error() {
        let mut tasks = UploadPartTasks::new();
        let stopped = spawn_never_ending_part_task(&mut tasks);
        tasks.push(task::spawn(async { panic!("part task panicked") }));

        let error = tasks.join_all(None).await.unwrap_err();

        assert!(error.is::<task::JoinError>());
        assert!(stopped.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn upload_part_tasks_cancellation_stops_other_parts() {
        let mut tasks = UploadPartTasks::new();
        let stopped = spawn_never_ending_part_task(&mut tasks);
        tasks.push(task::spawn(async { Ok(()) }));

        let cancellation_token = crate::types::token::create_pipeline_cancellation_token();
        cancellation_token.cancel();
        let result = tasks.join_all(Some(&cancellation_token)).await;

        let error = result.unwrap_err();
        assert!(matches!(
            error.downcast_ref::<S3syncError>(),
            Some(S3syncError::Cancelled)
        ));
        assert!(stopped.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn upload_part_tasks_without_token_ignores_cancellation() {
        let mut tasks = UploadPartTasks::new();
        tasks.push(task::spawn(async { Ok(()) }));

        // The stdin path checks the token itself after the parts are joined.
        assert!(tasks.join_all(None).await.is_ok());
    }

    #[tokio::test]
    async fn upload_part_tasks_drop_aborts_parts() {
        let mut tasks = UploadPartTasks::new();
        let stopped = spawn_never_ending_part_task(&mut tasks);

        drop(tasks);

        let part_stopped = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while !stopped.load(Ordering::SeqCst) {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await;
        assert!(part_stopped.is_ok());
    }

    // A part task that is already aborted: joining it yields a JoinError.
    fn spawn_aborted_part_task() -> JoinHandle<Result<()>> {
        let join_handle = task::spawn(async {
            std::future::pending::<()>().await;
            Ok(())
        });
        join_handle.abort();
        join_handle
    }

    async fn take_failure_within_timeout(tasks: &mut UploadPartTasks) -> anyhow::Error {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                if let Some(error) = tasks.take_failure() {
                    return error;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("take_failure() must report the failed part")
    }

    #[tokio::test]
    async fn upload_part_tasks_take_failure_returns_none_while_parts_are_running() {
        let mut tasks = UploadPartTasks::new();
        assert!(tasks.take_failure().is_none());

        let _stopped = spawn_never_ending_part_task(&mut tasks);
        assert!(tasks.take_failure().is_none());
    }

    #[tokio::test]
    async fn upload_part_tasks_take_failure_returns_task_error() {
        let mut tasks = UploadPartTasks::new();
        let _stopped = spawn_never_ending_part_task(&mut tasks);
        tasks.push(task::spawn(async { Ok(()) }));
        tasks.push(task::spawn(async { Err(anyhow!("upload_part() failed.")) }));

        let error = take_failure_within_timeout(&mut tasks).await;

        assert_eq!(error.to_string(), "upload_part() failed.");
    }

    #[tokio::test]
    async fn upload_part_tasks_take_failure_returns_join_error() {
        let mut tasks = UploadPartTasks::new();
        let _stopped = spawn_never_ending_part_task(&mut tasks);
        tasks.push(spawn_aborted_part_task());

        let error = take_failure_within_timeout(&mut tasks).await;

        assert!(error.is::<task::JoinError>());
    }

    #[tokio::test]
    async fn upload_part_tasks_wait_for_failure_skips_finished_parts() {
        let mut tasks = UploadPartTasks::new();
        let _stopped = spawn_never_ending_part_task(&mut tasks);
        tasks.push(task::spawn(async { Ok(()) }));
        tasks.push(task::spawn(async {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            Err(anyhow!("upload_part() failed."))
        }));

        let error =
            tokio::time::timeout(std::time::Duration::from_secs(10), tasks.wait_for_failure())
                .await
                .expect("wait_for_failure() must report the failed part");

        assert_eq!(error.to_string(), "upload_part() failed.");
    }

    #[tokio::test]
    async fn upload_part_tasks_wait_for_failure_returns_join_error() {
        let mut tasks = UploadPartTasks::new();
        let _stopped = spawn_never_ending_part_task(&mut tasks);
        tasks.push(spawn_aborted_part_task());

        let error =
            tokio::time::timeout(std::time::Duration::from_secs(10), tasks.wait_for_failure())
                .await
                .expect("wait_for_failure() must report the aborted part");

        assert!(error.is::<task::JoinError>());
    }

    #[tokio::test]
    async fn upload_part_tasks_wait_for_failure_never_returns_without_a_failure() {
        let mut tasks = UploadPartTasks::new();
        tasks.push(task::spawn(async { Ok(()) }));

        let result = tokio::time::timeout(
            std::time::Duration::from_millis(200),
            tasks.wait_for_failure(),
        )
        .await;

        assert!(
            result.is_err(),
            "no part failed, so nothing must be reported"
        );
    }

    #[tokio::test]
    async fn stream_part_task_error_names_a_join_error() {
        let join_error = spawn_aborted_part_task().await.unwrap_err();

        let error = stream_part_task_error(anyhow!(join_error));

        assert_eq!(error.to_string(), "upload_parts_stream join failed");
        assert!(error.is::<task::JoinError>());
    }

    #[tokio::test]
    async fn stream_part_task_error_names_a_task_error() {
        let error = stream_part_task_error(anyhow!("upload_part() failed."));

        assert_eq!(error.to_string(), "upload_parts_stream task failed");
        assert_eq!(error.root_cause().to_string(), "upload_part() failed.");
    }

    fn build_cp_config(extra_args: &[&str]) -> Config {
        let mut args = vec!["s3util", "cp"];
        args.extend_from_slice(extra_args);
        args.extend_from_slice(&["s3://source-bucket/key", "s3://target-bucket/key"]);
        let cli = crate::config::args::parse_from_args(args).unwrap();
        let crate::config::args::Commands::Cp(cp_args) = cli.command else {
            panic!("expected Cp variant");
        };
        Config::try_from(cp_args).unwrap()
    }

    #[test]
    fn modify_metadata_with_metadata_option_and_put_last_modified_metadata() {
        init_dummy_tracing_subscriber();

        let config =
            build_cp_config(&["--metadata", "key1=value1", "--put-last-modified-metadata"]);
        let get_object_output = GetObjectOutput::builder()
            .last_modified(DateTime::from_secs(0))
            .metadata("source_key", "source_value")
            .build();

        let get_object_output = UploadManager::modify_metadata(&config, get_object_output);
        let metadata = get_object_output.metadata().unwrap();

        assert_eq!(metadata.len(), 2);
        assert_eq!(metadata.get("key1").unwrap(), "value1");
        assert_eq!(
            metadata
                .get(S3SYNC_ORIGIN_LAST_MODIFIED_METADATA_KEY)
                .unwrap(),
            "1970-01-01T00:00:00+00:00"
        );
    }

    #[test]
    fn modify_metadata_with_metadata_option_only() {
        init_dummy_tracing_subscriber();

        let config = build_cp_config(&["--metadata", "key1=value1"]);
        let get_object_output = GetObjectOutput::builder()
            .last_modified(DateTime::from_secs(0))
            .metadata("source_key", "source_value")
            .build();

        let get_object_output = UploadManager::modify_metadata(&config, get_object_output);
        let metadata = get_object_output.metadata().unwrap();

        assert_eq!(metadata.len(), 1);
        assert_eq!(metadata.get("key1").unwrap(), "value1");
    }

    #[test]
    fn modify_last_modified_metadata_with_new() {
        init_dummy_tracing_subscriber();

        let mut get_object_output = GetObjectOutput::builder()
            .last_modified(DateTime::from_secs(0))
            .build();
        get_object_output = UploadManager::modify_last_modified_metadata(get_object_output);

        assert_eq!(
            get_object_output
                .metadata()
                .unwrap()
                .get(S3SYNC_ORIGIN_LAST_MODIFIED_METADATA_KEY)
                .unwrap(),
            "1970-01-01T00:00:00+00:00"
        );
    }

    /// A local file's mtime can be past year 9999, beyond `OffsetDateTime`'s
    /// range. That used to panic the upload; it must be formatted instead.
    #[test]
    fn modify_last_modified_metadata_beyond_year_9999_does_not_panic() {
        init_dummy_tracing_subscriber();

        let mut get_object_output = GetObjectOutput::builder()
            .last_modified(DateTime::from_secs_and_nanos(253_402_300_800, 500_000_000))
            .build();
        get_object_output = UploadManager::modify_last_modified_metadata(get_object_output);

        assert_eq!(
            get_object_output
                .metadata()
                .unwrap()
                .get(S3SYNC_ORIGIN_LAST_MODIFIED_METADATA_KEY)
                .unwrap(),
            "+10000-01-01T00:00:00+00:00"
        );
    }

    #[test]
    fn modify_last_modified_metadata_with_update() {
        init_dummy_tracing_subscriber();

        let mut get_object_output = GetObjectOutput::builder()
            .last_modified(DateTime::from_secs(0))
            .metadata("key1", "value1")
            .build();
        get_object_output = UploadManager::modify_last_modified_metadata(get_object_output);

        assert_eq!(
            get_object_output
                .metadata()
                .unwrap()
                .get(S3SYNC_ORIGIN_LAST_MODIFIED_METADATA_KEY)
                .unwrap(),
            "1970-01-01T00:00:00+00:00"
        );
        assert_eq!(
            get_object_output.metadata().unwrap().get("key1").unwrap(),
            "value1"
        );
    }

    #[test]
    fn calculate_parts_count_test() {
        init_dummy_tracing_subscriber();

        assert_eq!(
            calculate_parts_count(8 * 1024 * 1024, 8 * 1024 * 1024, 8 * 1024 * 1024),
            1
        );

        assert_eq!(
            calculate_parts_count(8 * 1024 * 1024, 8 * 1024 * 1024, (8 * 1024 * 1024) - 1),
            0
        );

        assert_eq!(
            calculate_parts_count(8 * 1024 * 1024, 8 * 1024 * 1024, 16 * 1024 * 1024),
            2
        );

        assert_eq!(
            calculate_parts_count(8 * 1024 * 1024, 8 * 1024 * 1024, (16 * 1024 * 1024) + 1),
            3
        );
    }

    #[test]
    fn calculate_parts_count_threshold_smaller_than_chunksize() {
        // threshold gates whether we go multipart at all; chunksize controls part size.
        // If a 6 MiB upload qualifies (threshold=5 MiB) but its size < chunksize=8 MiB,
        // we get a single part — not zero.
        let result = calculate_parts_count(5 * 1024 * 1024, 8 * 1024 * 1024, 6 * 1024 * 1024);
        assert_eq!(result, 1);
    }

    #[test]
    fn calculate_parts_count_zero_content_length() {
        // 0-byte object is below any positive threshold → no multipart parts.
        assert_eq!(
            calculate_parts_count(8 * 1024 * 1024, 8 * 1024 * 1024, 0),
            0
        );
    }

    #[test]
    fn calculate_parts_count_exactly_at_threshold() {
        // content_length == threshold qualifies (the < is strict): one part.
        assert_eq!(
            calculate_parts_count(5 * 1024 * 1024, 5 * 1024 * 1024, 5 * 1024 * 1024),
            1
        );
    }

    #[test]
    fn get_additional_checksum_from_put_result_returns_none_when_algorithm_none() {
        let put = PutObjectOutput::builder().build();
        assert!(get_additional_checksum_from_put_object_result(&put, None).is_none());
    }

    #[test]
    fn get_additional_checksum_from_put_result_extracts_each_algorithm() {
        let put = PutObjectOutput::builder()
            .checksum_sha256("sha256-value")
            .checksum_sha1("sha1-value")
            .checksum_crc32("crc32-value")
            .checksum_crc32_c("crc32c-value")
            .checksum_crc64_nvme("crc64-value")
            .build();
        assert_eq!(
            get_additional_checksum_from_put_object_result(&put, Some(ChecksumAlgorithm::Sha256))
                .unwrap(),
            "sha256-value"
        );
        assert_eq!(
            get_additional_checksum_from_put_object_result(&put, Some(ChecksumAlgorithm::Sha1))
                .unwrap(),
            "sha1-value"
        );
        assert_eq!(
            get_additional_checksum_from_put_object_result(&put, Some(ChecksumAlgorithm::Crc32))
                .unwrap(),
            "crc32-value"
        );
        assert_eq!(
            get_additional_checksum_from_put_object_result(&put, Some(ChecksumAlgorithm::Crc32C))
                .unwrap(),
            "crc32c-value"
        );
        assert_eq!(
            get_additional_checksum_from_put_object_result(
                &put,
                Some(ChecksumAlgorithm::Crc64Nvme)
            )
            .unwrap(),
            "crc64-value"
        );
    }

    #[test]
    fn get_additional_checksum_from_put_result_returns_none_when_field_missing() {
        // When the requested algorithm's field is empty, return None even though the
        // algorithm was specified — callers rely on this to skip verification.
        let put = PutObjectOutput::builder().build();
        assert!(
            get_additional_checksum_from_put_object_result(&put, Some(ChecksumAlgorithm::Sha256))
                .is_none()
        );
    }

    #[test]
    fn get_additional_checksum_from_multipart_result_returns_none_when_algorithm_none() {
        let mp = CompleteMultipartUploadOutput::builder().build();
        assert!(get_additional_checksum_from_multipart_upload_result(&mp, None).is_none());
    }

    #[test]
    fn get_additional_checksum_from_multipart_result_extracts_each_algorithm() {
        let mp = CompleteMultipartUploadOutput::builder()
            .checksum_sha256("mp-sha256")
            .checksum_sha1("mp-sha1")
            .checksum_crc32("mp-crc32")
            .checksum_crc32_c("mp-crc32c")
            .checksum_crc64_nvme("mp-crc64")
            .build();
        assert_eq!(
            get_additional_checksum_from_multipart_upload_result(
                &mp,
                Some(ChecksumAlgorithm::Sha256)
            )
            .unwrap(),
            "mp-sha256"
        );
        assert_eq!(
            get_additional_checksum_from_multipart_upload_result(
                &mp,
                Some(ChecksumAlgorithm::Crc64Nvme)
            )
            .unwrap(),
            "mp-crc64"
        );
    }

    #[test]
    #[should_panic(expected = "unknown algorithm")]
    fn get_additional_checksum_from_put_result_panics_on_unsupported_algorithm() {
        // Defensive: any future ChecksumAlgorithm we don't recognize must
        // surface as a panic, not silently return None — callers depend on
        // each known algorithm being faithfully extracted.
        let put = PutObjectOutput::builder().build();
        let _ = get_additional_checksum_from_put_object_result(
            &put,
            Some(ChecksumAlgorithm::from("UNKNOWN")),
        );
    }

    #[test]
    #[should_panic(expected = "unknown algorithm")]
    fn get_additional_checksum_from_multipart_result_panics_on_unsupported_algorithm() {
        let mp = CompleteMultipartUploadOutput::builder().build();
        let _ = get_additional_checksum_from_multipart_upload_result(
            &mp,
            Some(ChecksumAlgorithm::from("UNKNOWN")),
        );
    }

    // Every checksum field has a distinct value, so reading a wrong field is detected.
    const ALL_ADDITIONAL_CHECKSUMS: [(ChecksumAlgorithm, &str); 10] = [
        (ChecksumAlgorithm::Crc32, "crc32"),
        (ChecksumAlgorithm::Crc32C, "crc32c"),
        (ChecksumAlgorithm::Crc64Nvme, "crc64nvme"),
        (ChecksumAlgorithm::Sha1, "sha1"),
        (ChecksumAlgorithm::Sha256, "sha256"),
        (ChecksumAlgorithm::Sha512, "sha512"),
        (ChecksumAlgorithm::Md5, "md5"),
        (ChecksumAlgorithm::Xxhash128, "xxhash128"),
        (ChecksumAlgorithm::Xxhash3, "xxhash3"),
        (ChecksumAlgorithm::Xxhash64, "xxhash64"),
    ];

    /// The value of the field of `algorithm` in `values`, and whether every
    /// other field is `None`.
    fn only_value_of(
        values: &AdditionalChecksumValues,
        algorithm: &ChecksumAlgorithm,
    ) -> (Option<String>, bool) {
        let fields = [
            (ChecksumAlgorithm::Crc32, &values.crc32),
            (ChecksumAlgorithm::Crc32C, &values.crc32_c),
            (ChecksumAlgorithm::Crc64Nvme, &values.crc64_nvme),
            (ChecksumAlgorithm::Sha1, &values.sha1),
            (ChecksumAlgorithm::Sha256, &values.sha256),
            (ChecksumAlgorithm::Sha512, &values.sha512),
            (ChecksumAlgorithm::Md5, &values.md5),
            (ChecksumAlgorithm::Xxhash128, &values.xxhash128),
            (ChecksumAlgorithm::Xxhash3, &values.xxhash3),
            (ChecksumAlgorithm::Xxhash64, &values.xxhash64),
        ];
        let value = fields
            .iter()
            .find(|(field_algorithm, _)| field_algorithm == algorithm)
            .and_then(|(_, value)| (*value).clone());
        let others_are_none = fields
            .iter()
            .filter(|(field_algorithm, _)| field_algorithm != algorithm)
            .all(|(_, value)| value.is_none());
        (value, others_are_none)
    }

    #[test]
    fn get_additional_checksum_from_put_object_result_all_algorithms_test() {
        let put = PutObjectOutput::builder()
            .checksum_crc32("crc32")
            .checksum_crc32_c("crc32c")
            .checksum_crc64_nvme("crc64nvme")
            .checksum_sha1("sha1")
            .checksum_sha256("sha256")
            .checksum_sha512("sha512")
            .checksum_md5("md5")
            .checksum_xxhash128("xxhash128")
            .checksum_xxhash3("xxhash3")
            .checksum_xxhash64("xxhash64")
            .build();

        for (algorithm, expected) in ALL_ADDITIONAL_CHECKSUMS {
            assert_eq!(
                get_additional_checksum_from_put_object_result(&put, Some(algorithm.clone())),
                Some(expected.to_string()),
                "{algorithm}"
            );
        }

        let empty = PutObjectOutput::builder().build();
        for (algorithm, _) in ALL_ADDITIONAL_CHECKSUMS {
            assert!(
                get_additional_checksum_from_put_object_result(&empty, Some(algorithm.clone()))
                    .is_none(),
                "{algorithm}"
            );
        }
    }

    #[test]
    fn get_additional_checksum_from_multipart_upload_result_all_algorithms_test() {
        let mp = CompleteMultipartUploadOutput::builder()
            .checksum_crc32("crc32")
            .checksum_crc32_c("crc32c")
            .checksum_crc64_nvme("crc64nvme")
            .checksum_sha1("sha1")
            .checksum_sha256("sha256")
            .checksum_sha512("sha512")
            .checksum_md5("md5")
            .checksum_xxhash128("xxhash128")
            .checksum_xxhash3("xxhash3")
            .checksum_xxhash64("xxhash64")
            .build();

        for (algorithm, expected) in ALL_ADDITIONAL_CHECKSUMS {
            assert_eq!(
                get_additional_checksum_from_multipart_upload_result(&mp, Some(algorithm.clone())),
                Some(expected.to_string()),
                "{algorithm}"
            );
        }

        let empty = CompleteMultipartUploadOutput::builder().build();
        for (algorithm, _) in ALL_ADDITIONAL_CHECKSUMS {
            assert!(
                get_additional_checksum_from_multipart_upload_result(
                    &empty,
                    Some(algorithm.clone())
                )
                .is_none(),
                "{algorithm}"
            );
        }
    }

    #[test]
    fn calculate_additional_checksum_values_none_without_algorithm() {
        assert_eq!(
            calculate_additional_checksum_values(None, b"abc", None),
            AdditionalChecksumValues::default()
        );
        // The MD5 digest for Content-MD5 alone must not produce an MD5 checksum.
        assert_eq!(
            calculate_additional_checksum_values(None, b"abc", Some("kAFQmDzST7DWlj99KOF/cg==")),
            AdditionalChecksumValues::default()
        );
    }

    // The SDK cannot calculate MD5/SHA512/XXHASH request checksums (and maps
    // MD5 to CRC32), so the value must be set for every algorithm, in the
    // field of that algorithm only, and be the single-part checksum of the data.
    #[test]
    fn calculate_additional_checksum_values_sets_only_the_field_of_the_algorithm() {
        let data: Vec<u8> = (0..70_000u32).map(|i| (i % 253) as u8).collect();

        for (algorithm, _) in ALL_ADDITIONAL_CHECKSUMS {
            let values = calculate_additional_checksum_values(Some(&algorithm), &data, None);

            let mut expected = AdditionalChecksum::new(algorithm.clone(), false);
            expected.update(&data);
            let expected = expected.finalize();

            let (value, others_are_none) = only_value_of(&values, &algorithm);
            assert_eq!(value, Some(expected), "{algorithm}");
            assert!(others_are_none, "{algorithm}: {values:?}");
        }
    }

    // Values computed independently with Python's hashlib (base64 of the digest of "abc").
    #[test]
    fn calculate_additional_checksum_values_known_answers() {
        for (algorithm, expected) in [
            (ChecksumAlgorithm::Md5, "kAFQmDzST7DWlj99KOF/cg=="),
            (ChecksumAlgorithm::Sha1, "qZk+NkcGgWq6PiVxeFDCbJzQ2J0="),
            (
                ChecksumAlgorithm::Sha256,
                "ungWv48Bz+pBQUDeXa4iI7ADYaOWF3qctBD/YfIAFa0=",
            ),
            (
                ChecksumAlgorithm::Sha512,
                "3a81oZNherrMQXNJriBBMRLm+k6JqX6iCp7u5ktV05ohkpkqJ0/BqDa6PCOj/uu9RU1EI2Q86A4qmslPpUyknw==",
            ),
        ] {
            let values = calculate_additional_checksum_values(Some(&algorithm), b"abc", None);
            let (value, others_are_none) = only_value_of(&values, &algorithm);
            assert_eq!(value.as_deref(), Some(expected), "{algorithm}");
            assert!(others_are_none, "{algorithm}");
        }
    }

    #[test]
    fn calculate_additional_checksum_values_reuses_content_md5_digest() {
        // The Content-MD5 digest is reused for the MD5 checksum, so both always match.
        let values = calculate_additional_checksum_values(
            Some(&ChecksumAlgorithm::Md5),
            b"abc",
            Some("precomputed"),
        );
        assert_eq!(values.md5.as_deref(), Some("precomputed"));

        // Other algorithms ignore the MD5 digest.
        let values = calculate_additional_checksum_values(
            Some(&ChecksumAlgorithm::Sha256),
            b"abc",
            Some("precomputed"),
        );
        assert!(values.md5.is_none());
        assert_eq!(
            values.sha256.as_deref(),
            Some("ungWv48Bz+pBQUDeXa4iI7ADYaOWF3qctBD/YfIAFa0=")
        );
    }

    #[test]
    fn calculate_additional_checksum_values_empty_body() {
        // A zero-byte object still has a well-defined checksum.
        let values = calculate_additional_checksum_values(Some(&ChecksumAlgorithm::Md5), b"", None);
        assert_eq!(values.md5.as_deref(), Some("1B2M2Y8AsgTpgAmY7PhCfg=="));

        let values =
            calculate_additional_checksum_values(Some(&ChecksumAlgorithm::Xxhash64), b"", None);
        assert_eq!(values.xxhash64.as_deref(), Some("70bbN1HY6Zk="));
    }

    #[test]
    fn calculate_additional_checksum_values_unknown_algorithm_sets_nothing() {
        // Must not panic: the request is left to the SDK, which rejects it.
        assert_eq!(
            calculate_additional_checksum_values(
                Some(&ChecksumAlgorithm::from("UNKNOWN")),
                b"abc",
                None
            ),
            AdditionalChecksumValues::default()
        );
    }

    // The CRC value of a part does not depend on the full object checksum
    // type; S3 combines the per-part CRCs itself.
    #[test]
    fn calculate_additional_checksum_values_crc_matches_full_object_variant() {
        let data: Vec<u8> = (0..10_000u32).map(|i| (i % 13) as u8).collect();
        for algorithm in [
            ChecksumAlgorithm::Crc32,
            ChecksumAlgorithm::Crc32C,
            ChecksumAlgorithm::Crc64Nvme,
        ] {
            let values = calculate_additional_checksum_values(Some(&algorithm), &data, None);
            let mut full_object = AdditionalChecksum::new(algorithm.clone(), true);
            full_object.update(&data);
            let (value, _) = only_value_of(&values, &algorithm);
            assert_eq!(value, Some(full_object.finalize()), "{algorithm}");
        }
    }

    #[test]
    fn set_upload_part_additional_checksum_sets_every_field() {
        let client = Client::from_conf(
            aws_sdk_s3::Config::builder()
                .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
                .region(aws_sdk_s3::config::Region::new("us-east-1"))
                .build(),
        );
        let values = all_distinct_values();

        let builder = set_upload_part_additional_checksum(client.upload_part(), values);

        assert_eq!(builder.get_checksum_crc32().as_deref(), Some("crc32"));
        assert_eq!(builder.get_checksum_crc32_c().as_deref(), Some("crc32c"));
        assert_eq!(
            builder.get_checksum_crc64_nvme().as_deref(),
            Some("crc64nvme")
        );
        assert_eq!(builder.get_checksum_sha1().as_deref(), Some("sha1"));
        assert_eq!(builder.get_checksum_sha256().as_deref(), Some("sha256"));
        assert_eq!(builder.get_checksum_sha512().as_deref(), Some("sha512"));
        assert_eq!(builder.get_checksum_md5().as_deref(), Some("md5"));
        assert_eq!(
            builder.get_checksum_xxhash128().as_deref(),
            Some("xxhash128")
        );
        assert_eq!(builder.get_checksum_xxhash3().as_deref(), Some("xxhash3"));
        assert_eq!(builder.get_checksum_xxhash64().as_deref(), Some("xxhash64"));

        // An empty value leaves every checksum unset, so the SDK decides as before.
        let builder = set_upload_part_additional_checksum(
            client.upload_part(),
            AdditionalChecksumValues::default(),
        );
        assert!(builder.get_checksum_crc32().is_none());
        assert!(builder.get_checksum_md5().is_none());
        assert!(builder.get_checksum_xxhash64().is_none());
    }

    #[test]
    fn set_put_object_additional_checksum_sets_every_field() {
        let client = Client::from_conf(
            aws_sdk_s3::Config::builder()
                .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
                .region(aws_sdk_s3::config::Region::new("us-east-1"))
                .build(),
        );
        let values = all_distinct_values();

        let builder = set_put_object_additional_checksum(client.put_object(), values);

        assert_eq!(builder.get_checksum_crc32().as_deref(), Some("crc32"));
        assert_eq!(builder.get_checksum_crc32_c().as_deref(), Some("crc32c"));
        assert_eq!(
            builder.get_checksum_crc64_nvme().as_deref(),
            Some("crc64nvme")
        );
        assert_eq!(builder.get_checksum_sha1().as_deref(), Some("sha1"));
        assert_eq!(builder.get_checksum_sha256().as_deref(), Some("sha256"));
        assert_eq!(builder.get_checksum_sha512().as_deref(), Some("sha512"));
        assert_eq!(builder.get_checksum_md5().as_deref(), Some("md5"));
        assert_eq!(
            builder.get_checksum_xxhash128().as_deref(),
            Some("xxhash128")
        );
        assert_eq!(builder.get_checksum_xxhash3().as_deref(), Some("xxhash3"));
        assert_eq!(builder.get_checksum_xxhash64().as_deref(), Some("xxhash64"));
    }

    fn all_distinct_values() -> AdditionalChecksumValues {
        AdditionalChecksumValues {
            crc32: Some("crc32".to_string()),
            crc32_c: Some("crc32c".to_string()),
            crc64_nvme: Some("crc64nvme".to_string()),
            sha1: Some("sha1".to_string()),
            sha256: Some("sha256".to_string()),
            sha512: Some("sha512".to_string()),
            md5: Some("md5".to_string()),
            xxhash128: Some("xxhash128".to_string()),
            xxhash3: Some("xxhash3".to_string()),
            xxhash64: Some("xxhash64".to_string()),
        }
    }

    // CompleteMultipartUpload needs each part's checksum of the upload's
    // algorithm; dropping one (e.g. MD5) makes S3 reject the completion.
    #[test]
    fn build_completed_part_copies_every_checksum() {
        let upload_part_output = UploadPartOutput::builder()
            .e_tag("\"etag\"")
            .checksum_crc32("crc32")
            .checksum_crc32_c("crc32c")
            .checksum_crc64_nvme("crc64nvme")
            .checksum_sha1("sha1")
            .checksum_sha256("sha256")
            .checksum_sha512("sha512")
            .checksum_md5("md5")
            .checksum_xxhash128("xxhash128")
            .checksum_xxhash3("xxhash3")
            .checksum_xxhash64("xxhash64")
            .build();

        let part = build_completed_part(&upload_part_output, 7);

        assert_eq!(part.e_tag(), Some("\"etag\""));
        assert_eq!(part.part_number(), Some(7));
        assert_eq!(part.checksum_crc32(), Some("crc32"));
        assert_eq!(part.checksum_crc32_c(), Some("crc32c"));
        assert_eq!(part.checksum_crc64_nvme(), Some("crc64nvme"));
        assert_eq!(part.checksum_sha1(), Some("sha1"));
        assert_eq!(part.checksum_sha256(), Some("sha256"));
        assert_eq!(part.checksum_sha512(), Some("sha512"));
        assert_eq!(part.checksum_md5(), Some("md5"));
        assert_eq!(part.checksum_xxhash128(), Some("xxhash128"));
        assert_eq!(part.checksum_xxhash3(), Some("xxhash3"));
        assert_eq!(part.checksum_xxhash64(), Some("xxhash64"));

        // A part without checksums (no additional checksum algorithm).
        let part = build_completed_part(&UploadPartOutput::builder().e_tag("e").build(), 1);
        assert_eq!(part.e_tag(), Some("e"));
        assert!(part.checksum_crc32().is_none());
        assert!(part.checksum_md5().is_none());
        assert!(part.checksum_xxhash128().is_none());
    }

    // Server-side copy parts come from UploadPartCopy; their checksums must
    // reach the CompletedPart too.
    #[test]
    fn build_completed_part_from_upload_part_copy_keeps_new_checksums() {
        let upload_part_copy_output =
            aws_sdk_s3::operation::upload_part_copy::UploadPartCopyOutput::builder()
                .copy_part_result(
                    aws_sdk_s3::types::CopyPartResult::builder()
                        .e_tag("etag")
                        .checksum_xxhash3("xxhash3")
                        .checksum_md5("md5")
                        .build(),
                )
                .build();

        let part = build_completed_part(
            &convert_copy_to_upload_part_output(upload_part_copy_output),
            2,
        );

        assert_eq!(part.checksum_xxhash3(), Some("xxhash3"));
        assert_eq!(part.checksum_md5(), Some("md5"));
        assert_eq!(part.part_number(), Some(2));
    }

    #[test]
    fn get_additional_checksum_from_multipart_result_returns_none_when_field_missing() {
        let mp = CompleteMultipartUploadOutput::builder().build();
        assert!(
            get_additional_checksum_from_multipart_upload_result(
                &mp,
                Some(ChecksumAlgorithm::Sha256)
            )
            .is_none()
        );
    }

    #[test]
    fn get_additional_checksum_from_multipart_result_extracts_sha1_crc32_crc32c() {
        let mp = CompleteMultipartUploadOutput::builder()
            .checksum_sha1("v-sha1")
            .checksum_crc32("v-crc32")
            .checksum_crc32_c("v-crc32c")
            .build();
        assert_eq!(
            get_additional_checksum_from_multipart_upload_result(
                &mp,
                Some(ChecksumAlgorithm::Sha1)
            )
            .unwrap(),
            "v-sha1"
        );
        assert_eq!(
            get_additional_checksum_from_multipart_upload_result(
                &mp,
                Some(ChecksumAlgorithm::Crc32)
            )
            .unwrap(),
            "v-crc32"
        );
        assert_eq!(
            get_additional_checksum_from_multipart_upload_result(
                &mp,
                Some(ChecksumAlgorithm::Crc32C)
            )
            .unwrap(),
            "v-crc32c"
        );
    }

    #[test]
    fn calculate_parts_count_below_threshold_is_zero() {
        // Any size below the threshold means single-part path; multipart parts = 0.
        assert_eq!(calculate_parts_count(100, 50, 99), 0);
    }

    #[test]
    fn calculate_parts_count_exact_multiple_of_chunksize() {
        // 200 / 50 = 4 with no remainder; should not bump to 5.
        assert_eq!(calculate_parts_count(100, 50, 200), 4);
    }

    #[test]
    fn calculate_parts_count_remainder_adds_one() {
        // 201 / 50 = 4 + 1 = 5 (last part is a runt).
        assert_eq!(calculate_parts_count(100, 50, 201), 5);
    }

    #[test]
    fn modify_last_modified_metadata_overwrites_existing_origin_key() {
        // If the source already had the origin-last-modified key, modify_last_modified_metadata
        // should overwrite it with the current source last_modified value rather than skipping.
        let mut get_object_output = GetObjectOutput::builder()
            .last_modified(DateTime::from_secs(0))
            .metadata(S3SYNC_ORIGIN_LAST_MODIFIED_METADATA_KEY, "stale")
            .build();
        get_object_output = UploadManager::modify_last_modified_metadata(get_object_output);
        assert_eq!(
            get_object_output
                .metadata()
                .unwrap()
                .get(S3SYNC_ORIGIN_LAST_MODIFIED_METADATA_KEY)
                .unwrap(),
            "1970-01-01T00:00:00+00:00"
        );
    }

    #[test]
    fn clear_system_meta_data_drops_each_field() {
        // Every system metadata field that's set on the input must be cleared.
        let get_object_output = GetObjectOutput::builder()
            .content_disposition("attachment; filename=foo")
            .content_encoding("gzip")
            .content_language("en-US")
            .content_type("application/json")
            .cache_control("max-age=3600")
            .expires_string("Wed, 21 Oct 2026 07:28:00 GMT")
            .website_redirect_location("/redirect")
            .build();
        let cleared = UploadManager::clear_system_meta_data(get_object_output);
        assert!(cleared.content_disposition().is_none());
        assert!(cleared.content_encoding().is_none());
        assert!(cleared.content_language().is_none());
        assert!(cleared.content_type().is_none());
        assert!(cleared.cache_control().is_none());
        assert!(cleared.expires_string().is_none());
        assert!(cleared.website_redirect_location().is_none());
    }

    #[test]
    fn clear_system_meta_data_idempotent_on_empty_input() {
        // Already-empty fields stay empty; no panic.
        let cleared = UploadManager::clear_system_meta_data(GetObjectOutput::builder().build());
        assert!(cleared.content_type().is_none());
    }

    #[test]
    fn get_additional_checksum_from_put_result_each_algorithm_returns_none_when_missing() {
        // For each algorithm, a builder without the matching field must return None
        // — extends the SHA-256-only existing test to cover every arm.
        let put = PutObjectOutput::builder().build();
        assert!(
            get_additional_checksum_from_put_object_result(&put, Some(ChecksumAlgorithm::Sha1))
                .is_none()
        );
        assert!(
            get_additional_checksum_from_put_object_result(&put, Some(ChecksumAlgorithm::Crc32))
                .is_none()
        );
        assert!(
            get_additional_checksum_from_put_object_result(&put, Some(ChecksumAlgorithm::Crc32C))
                .is_none()
        );
        assert!(
            get_additional_checksum_from_put_object_result(
                &put,
                Some(ChecksumAlgorithm::Crc64Nvme)
            )
            .is_none()
        );
    }

    fn init_dummy_tracing_subscriber() {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(
                EnvFilter::try_from_default_env()
                    .or_else(|_| EnvFilter::try_new("dummy=trace"))
                    .unwrap(),
            )
            .try_init();
    }
}

#[cfg(test)]
mod read_exact_or_eof_tests {
    use super::{THROTTLED_READ_SLICE, read_exact_or_eof, read_exact_throttled};
    use leaky_bucket::RateLimiter;
    use std::io::Cursor;

    fn token() -> crate::types::token::PipelineCancellationToken {
        crate::types::token::create_pipeline_cancellation_token()
    }

    /// A throttled part read must give up as soon as the transfer is
    /// cancelled instead of waiting out the limiter for the whole part. The
    /// bucket here never refills within the test, so only cancellation can
    /// end the read.
    #[tokio::test]
    async fn throttled_read_stops_when_cancelled() {
        let limiter = RateLimiter::builder()
            .max(THROTTLED_READ_SLICE)
            .initial(0)
            .refill(1)
            .interval(std::time::Duration::from_secs(3600))
            .build();
        let size = THROTTLED_READ_SLICE * 3;
        let mut reader = Cursor::new(vec![9u8; size]);
        let mut buf = vec![0u8; size];
        let cancellation_token = token();

        let canceller = cancellation_token.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            canceller.cancel();
        });

        let started = std::time::Instant::now();
        let err = read_exact_throttled(&mut reader, &mut buf, Some(&limiter), &cancellation_token)
            .await
            .unwrap_err();

        assert_eq!(err.kind(), std::io::ErrorKind::Interrupted);
        assert!(
            started.elapsed() < std::time::Duration::from_secs(5),
            "read took {:?}; cancellation was not observed",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn read_fails_when_already_cancelled() {
        let mut reader = Cursor::new(vec![1u8; 100]);
        let mut buf = vec![0u8; 50];
        let cancellation_token = token();
        cancellation_token.cancel();

        let err = read_exact_or_eof(&mut reader, &mut buf, None, &cancellation_token)
            .await
            .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::Interrupted);
    }

    #[tokio::test]
    async fn reads_full_buffer_when_reader_has_more() {
        let mut reader = Cursor::new(vec![1u8; 100]);
        let mut buf = vec![0u8; 50];
        let n = read_exact_or_eof(&mut reader, &mut buf, None, &token())
            .await
            .unwrap();
        assert_eq!(n, 50);
        assert_eq!(buf, vec![1u8; 50]);
    }

    #[tokio::test]
    async fn read_exact_throttled_fills_buffer_and_rejects_early_eof() {
        let mut reader = Cursor::new(vec![3u8; 100]);
        let mut buf = vec![0u8; 100];
        read_exact_throttled(&mut reader, &mut buf, None, &token())
            .await
            .unwrap();
        assert_eq!(buf, vec![3u8; 100]);

        let mut reader = Cursor::new(vec![3u8; 30]);
        let mut buf = vec![0u8; 100];
        let err = read_exact_throttled(&mut reader, &mut buf, None, &token())
            .await
            .unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::UnexpectedEof);
    }

    /// Every part read must wait on the limiter, not only the first chunk.
    /// The bucket starts empty and refills one slice per 50 ms, so reading
    /// three slices cannot finish in under two refill intervals.
    #[tokio::test]
    async fn read_exact_throttled_waits_on_the_rate_limiter() {
        let limiter = RateLimiter::builder()
            .max(THROTTLED_READ_SLICE)
            .initial(0)
            .refill(THROTTLED_READ_SLICE)
            .interval(std::time::Duration::from_millis(50))
            .build();
        let size = THROTTLED_READ_SLICE * 3;
        let mut reader = Cursor::new(vec![9u8; size]);
        let mut buf = vec![0u8; size];

        let started = std::time::Instant::now();
        read_exact_throttled(&mut reader, &mut buf, Some(&limiter), &token())
            .await
            .unwrap();

        assert_eq!(buf, vec![9u8; size]);
        assert!(
            started.elapsed() >= std::time::Duration::from_millis(100),
            "read finished in {:?}; the limiter was not applied",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn reads_partial_when_reader_has_less() {
        let mut reader = Cursor::new(vec![7u8; 30]);
        let mut buf = vec![0u8; 50];
        let n = read_exact_or_eof(&mut reader, &mut buf, None, &token())
            .await
            .unwrap();
        assert_eq!(n, 30);
        assert_eq!(&buf[..30], &vec![7u8; 30][..]);
        assert_eq!(&buf[30..], &vec![0u8; 20][..]);
    }

    #[tokio::test]
    async fn reads_zero_when_reader_is_empty() {
        let mut reader = Cursor::new(Vec::<u8>::new());
        let mut buf = vec![0u8; 10];
        let n = read_exact_or_eof(&mut reader, &mut buf, None, &token())
            .await
            .unwrap();
        assert_eq!(n, 0);
    }

    #[tokio::test]
    async fn reads_exact_amount_when_reader_matches_buffer() {
        let mut reader = Cursor::new(vec![9u8; 64]);
        let mut buf = vec![0u8; 64];
        let n = read_exact_or_eof(&mut reader, &mut buf, None, &token())
            .await
            .unwrap();
        assert_eq!(n, 64);
        assert_eq!(buf, vec![9u8; 64]);
    }
}

/// Unit tests for the metadata that a stdin-sourced STREAMING upload sends.
///
/// The streaming path used to send none of this: it built its
/// CreateMultipartUpload from storage class, metadata, tagging, content-type,
/// SSE, ACL and checksum only, so `--expires` and
/// `--put-last-modified-metadata` were silently dropped once the input crossed
/// `--multipart-threshold`. The remaining header pass-throughs need a live S3
/// client to observe and are covered by e2e; these two are computed values and
/// are checkable here.
#[cfg(test)]
mod stream_upload_metadata_tests {
    use super::{expires_to_sdk, stream_upload_metadata};
    use std::collections::HashMap;
    use time::OffsetDateTime;
    use time::macros::datetime;

    fn fixed_now() -> OffsetDateTime {
        datetime!(2026-07-19 12:34:56 UTC)
    }

    #[test]
    fn expires_is_none_when_flag_absent() {
        assert!(expires_to_sdk(None).unwrap().is_none());
    }

    #[test]
    fn expires_round_trips_through_the_sdk_datetime() {
        let expires = datetime!(2030-01-02 03:04:05.5 UTC);
        let converted = expires_to_sdk(Some(expires))
            .unwrap()
            .expect("expires must be converted, not dropped");
        assert_eq!(converted.secs(), expires.unix_timestamp());
        assert_eq!(converted.subsec_nanos(), 500_000_000);
    }

    #[test]
    fn expires_with_offset_is_converted_to_utc_first() {
        // 9999-12-31T23:00:00Z: the last hour of the range, reached via an offset.
        let expires = datetime!(9999-12-31 22:00 -01:00);
        assert_eq!(
            expires_to_sdk(Some(expires)).unwrap().unwrap().secs(),
            expires.unix_timestamp()
        );
    }

    #[test]
    fn expires_out_of_http_date_range_is_an_error() {
        // `Config::expires` is public, so a library caller can bypass
        // `parse_expires`; the conversion must still fail early and clearly.
        for expires in [
            datetime!(0000-12-31 23:59:59 UTC),
            datetime!(-0001-01-01 0:00 UTC),
            datetime!(0001-01-01 0:00 +01:00), // 0000-12-31T23:00:00Z
            datetime!(9999-12-31 23:59:59 -01:00), // year 10000 in UTC
        ] {
            let err = expires_to_sdk(Some(expires)).unwrap_err();
            assert!(err.to_string().contains("expires must be between"), "{err}");
        }
    }

    #[test]
    fn metadata_passes_through_untouched_without_the_last_modified_flag() {
        let configured = HashMap::from([("k".to_string(), "v".to_string())]);
        let built = stream_upload_metadata(Some(&configured), false, fixed_now())
            .expect("configured metadata must survive");
        assert_eq!(built, configured);
        assert!(
            !built.contains_key("s3sync_origin_last_modified"),
            "the last-modified key must not appear unless the flag is set"
        );
    }

    #[test]
    fn metadata_is_none_when_nothing_is_configured() {
        assert!(stream_upload_metadata(None, false, fixed_now()).is_none());
    }

    #[test]
    fn last_modified_flag_adds_the_key_alongside_user_metadata() {
        let configured = HashMap::from([("k".to_string(), "v".to_string())]);
        let built = stream_upload_metadata(Some(&configured), true, fixed_now())
            .expect("metadata must be present");

        assert_eq!(
            built.get("k").map(String::as_str),
            Some("v"),
            "user metadata must not be lost when the flag is set"
        );
        assert_eq!(
            built.get("s3sync_origin_last_modified").map(String::as_str),
            Some("2026-07-19T12:34:56+00:00"),
            "the recorded time must be the upload time, matching the buffered path"
        );
    }

    #[test]
    fn last_modified_flag_works_without_any_user_metadata() {
        let built = stream_upload_metadata(None, true, fixed_now())
            .expect("the flag alone must produce a metadata map");
        assert_eq!(built.len(), 1);
        assert!(built.contains_key("s3sync_origin_last_modified"));
    }
}

#[cfg(test)]
mod e_tag_mismatch_classification_tests {
    use super::is_chunksize_related_e_tag_mismatch;

    fn single(v: &str) -> Option<String> {
        Some(format!("\"{v}\""))
    }
    fn multipart(v: &str, parts: u32) -> Option<String> {
        Some(format!("\"{v}-{parts}\""))
    }

    /// The case this fix is about: a source uploaded with a single PutObject
    /// but larger than --multipart-threshold is re-uploaded as multipart, so
    /// the ETags cannot match however healthy the copy is. Reporting it as
    /// "may be corrupted" was wrong; it is a chunking artifact.
    #[test]
    fn single_part_source_copied_as_multipart_is_chunksize_related() {
        assert!(is_chunksize_related_e_tag_mismatch(
            true,
            &single("5d41402abc4b2a76b9719d911017c592"),
            &multipart("098f6bcd4621d373cade4e832627b4f6", 2),
            false,
        ));
    }

    /// The reverse shape difference is equally structural.
    #[test]
    fn multipart_source_copied_as_single_part_is_chunksize_related() {
        assert!(is_chunksize_related_e_tag_mismatch(
            true,
            &multipart("098f6bcd4621d373cade4e832627b4f6", 3),
            &single("5d41402abc4b2a76b9719d911017c592"),
            false,
        ));
    }

    /// The originally-handled case: both multipart, different part layouts.
    #[test]
    fn multipart_source_with_different_layout_is_chunksize_related() {
        assert!(is_chunksize_related_e_tag_mismatch(
            true,
            &multipart("aaa", 2),
            &multipart("bbb", 3),
            false,
        ));
    }

    /// Two plain MD5s that differ really are a content mismatch — the fix must
    /// not turn genuine corruption into a chunk-size hint.
    #[test]
    fn two_differing_single_part_e_tags_are_real_corruption() {
        assert!(!is_chunksize_related_e_tag_mismatch(
            true,
            &single("5d41402abc4b2a76b9719d911017c592"),
            &single("098f6bcd4621d373cade4e832627b4f6"),
            false,
        ));
    }

    /// --auto-chunksize reproduces the source's own part layout, so a mismatch
    /// under it is not explainable by chunk size.
    #[test]
    fn auto_chunksize_rules_out_the_chunksize_explanation() {
        assert!(!is_chunksize_related_e_tag_mismatch(
            true,
            &single("5d41402abc4b2a76b9719d911017c592"),
            &multipart("098f6bcd4621d373cade4e832627b4f6", 2),
            true,
        ));
    }

    /// A local source precalculates its ETag, so the chunk-size explanation
    /// never applies (the caller errors out before reaching the warning).
    #[test]
    fn local_source_is_never_chunksize_related() {
        assert!(!is_chunksize_related_e_tag_mismatch(
            false,
            &single("5d41402abc4b2a76b9719d911017c592"),
            &multipart("098f6bcd4621d373cade4e832627b4f6", 2),
            false,
        ));
    }
}

/// Pre-flight error paths of `upload` / `upload_with_auto_chunksize` /
/// `singlepart_upload` / `multipart_upload` that fire before (or instead of)
/// any successful S3 round trip. The client points at an unreachable endpoint
/// with one attempt, so paths that do reach S3 fail fast with a dispatch
/// error — letting the tests pin everything that happens before it.
#[cfg(test)]
mod upload_error_path_tests {
    use super::*;
    use crate::config::args::{Commands, parse_from_args};
    use crate::storage::StorageTrait;
    use crate::types::StoragePath;
    use crate::types::error::is_source_object_modified_during_upload_error;
    use crate::types::token::create_pipeline_cancellation_token;
    use async_trait::async_trait;
    use aws_sdk_s3::operation::delete_object::DeleteObjectOutput;
    use aws_sdk_s3::operation::get_object_tagging::GetObjectTaggingOutput;
    use aws_sdk_s3::operation::head_object::HeadObjectOutput;
    use aws_sdk_s3::operation::put_object_tagging::PutObjectTaggingOutput;
    use aws_sdk_s3::types::{ChecksumMode, Tagging};
    use aws_smithy_types::body::SdkBody;
    use leaky_bucket::RateLimiter;
    use std::path::PathBuf;

    #[derive(Clone)]
    struct NullSource;

    #[async_trait]
    impl StorageTrait for NullSource {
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
            _object_checksum: Option<crate::types::ObjectChecksum>,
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
            _key: &str,
            _version_id: Option<String>,
        ) -> Result<DeleteObjectOutput> {
            unimplemented!()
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
        fn generate_copy_source_key(&self, key: &str, _version_id: Option<String>) -> String {
            format!("source-bucket/{key}")
        }
        fn set_warning(&self) {}
    }

    fn dead_endpoint_config() -> Config {
        let cli = parse_from_args(vec![
            "s3util",
            "cp",
            "test_data/5byte.dat",
            "s3://target-bucket/key",
            "--target-endpoint-url",
            "http://127.0.0.1:1",
            "--target-access-key",
            "AKIAIOSFODNN7EXAMPLE",
            "--target-secret-access-key",
            "wJalrXUtnFEMIK7MDENG",
            "--target-region",
            "us-east-1",
            "--aws-max-attempts",
            "1",
        ])
        .unwrap();
        let Commands::Cp(cp_args) = cli.command else {
            panic!("expected Cp variant");
        };
        Config::try_from(cp_args).unwrap()
    }

    struct TestManager {
        manager: UploadManager,
        stats_receiver: async_channel::Receiver<SyncStatistics>,
        has_warning: Arc<AtomicBool>,
    }

    async fn manager_with(
        config: Config,
        object_parts: Option<Vec<ObjectPart>>,
        source_total_size: Option<u64>,
    ) -> TestManager {
        let client = Arc::new(
            config
                .target_client_config
                .clone()
                .unwrap()
                .create_client()
                .await,
        );
        let (stats_sender, stats_receiver) = async_channel::unbounded();
        let has_warning = Arc::new(AtomicBool::new(false));
        TestManager {
            manager: UploadManager::new(
                client,
                config,
                None,
                create_pipeline_cancellation_token(),
                stats_sender,
                None,
                object_parts,
                false,
                Box::new(NullSource),
                "source-key".to_string(),
                source_total_size,
                None,
                None,
                has_warning.clone(),
            ),
            stats_receiver,
            has_warning,
        }
    }

    fn small_body_chunk() -> GetObjectOutput {
        GetObjectOutput::builder()
            .content_length(4)
            .body(ByteStream::from(b"data".to_vec()))
            .build()
    }

    #[tokio::test]
    async fn upload_auto_chunksize_rejects_first_part_size_mismatch() {
        let mut config = dead_endpoint_config();
        config.transfer_config.auto_chunksize = true;
        let parts = vec![ObjectPart::builder().size(5).build()];
        let mut t = manager_with(config, Some(parts), Some(7)).await;

        // Single-part source (plain ETag) whose size disagrees with the
        // reported first part — must fail before any S3 call.
        let err = t
            .manager
            .upload(
                "target-bucket",
                "key",
                GetObjectOutput::builder()
                    .content_length(7)
                    .e_tag("\"0123456789abcdef0123456789abcdef\"")
                    .body(ByteStream::from(vec![b'x'; 7]))
                    .build(),
            )
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("does not match the first object part size"),
            "unexpected error: {err:#}"
        );
    }

    #[tokio::test]
    #[should_panic(expected = "Illegal object_parts state")]
    async fn upload_with_auto_chunksize_panics_on_empty_parts() {
        let mut config = dead_endpoint_config();
        config.transfer_config.auto_chunksize = true;
        let mut t = manager_with(config, Some(Vec::new()), Some(4)).await;

        let _ = t
            .manager
            .upload_with_auto_chunksize("target-bucket", "key", small_body_chunk())
            .await;
    }

    #[tokio::test]
    async fn singlepart_body_read_failure_is_retryable_error() {
        let mut t = manager_with(dead_endpoint_config(), None, Some(4)).await;

        let err = t
            .manager
            .upload(
                "target-bucket",
                "key",
                GetObjectOutput::builder()
                    .content_length(4)
                    .body(ByteStream::new(SdkBody::taken()))
                    .build(),
            )
            .await
            .unwrap_err();
        assert_eq!(
            err.downcast_ref::<S3syncError>(),
            Some(&S3syncError::DownloadForceRetryableError)
        );
    }

    #[tokio::test]
    async fn singlepart_invalid_source_expires_warns_and_falls_back() {
        let mut t = manager_with(dead_endpoint_config(), None, Some(4)).await;

        // Unparseable Expires header: the fallback-to-None warning must fire,
        // then the upload proceeds and dies on the unreachable endpoint.
        let err = t
            .manager
            .upload(
                "target-bucket",
                "key",
                GetObjectOutput::builder()
                    .content_length(4)
                    .body(ByteStream::from(b"data".to_vec()))
                    .expires_string("not-an-http-date")
                    .build(),
            )
            .await
            .unwrap_err();
        assert!(
            format!("{err:#}").contains("dispatch failure"),
            "expected the upload itself to fail on the endpoint: {err:#}"
        );
        assert!(
            t.has_warning.load(Ordering::SeqCst),
            "invalid Expires must set the warning flag"
        );
        let mut saw_warning_stat = false;
        while let Ok(stat) = t.stats_receiver.try_recv() {
            if matches!(stat, SyncStatistics::SyncWarning { .. }) {
                saw_warning_stat = true;
            }
        }
        assert!(saw_warning_stat, "expected a SyncWarning stat");
    }

    #[tokio::test]
    async fn singlepart_converts_configured_expires() {
        let mut config = dead_endpoint_config();
        config.expires = Some(OffsetDateTime::now_utc());
        let mut t = manager_with(config, None, Some(4)).await;

        let err = t
            .manager
            .upload("target-bucket", "key", small_body_chunk())
            .await
            .unwrap_err();
        // The configured --expires converts cleanly; the only failure left is
        // the endpoint itself.
        assert!(
            format!("{err:#}").contains("dispatch failure"),
            "unexpected error: {err:#}"
        );
        assert!(!t.has_warning.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn multipart_invalid_source_expires_warns_and_falls_back() {
        let mut config = dead_endpoint_config();
        // Force the multipart path for a small object.
        config.transfer_config.multipart_threshold = 4;
        let mut t = manager_with(config, None, Some(4)).await;

        let err = t
            .manager
            .upload(
                "target-bucket",
                "key",
                GetObjectOutput::builder()
                    .content_length(4)
                    .body(ByteStream::from(b"data".to_vec()))
                    .expires_string("not-an-http-date")
                    .build(),
            )
            .await
            .unwrap_err();
        assert!(
            format!("{err:#}").contains("create_multipart_upload"),
            "expected create_multipart_upload to be what fails: {err:#}"
        );
        assert!(
            t.has_warning.load(Ordering::SeqCst),
            "invalid Expires must set the warning flag"
        );
    }

    #[tokio::test]
    async fn multipart_converts_configured_expires_and_storage_class() {
        let mut config = dead_endpoint_config();
        config.transfer_config.multipart_threshold = 4;
        config.expires = Some(OffsetDateTime::now_utc());
        config.storage_class = Some(StorageClass::Glacier);
        let mut t = manager_with(config, None, Some(4)).await;

        let err = t
            .manager
            .upload("target-bucket", "key", small_body_chunk())
            .await
            .unwrap_err();
        assert!(
            format!("{err:#}").contains("create_multipart_upload"),
            "expected create_multipart_upload to be what fails: {err:#}"
        );
        assert!(!t.has_warning.load(Ordering::SeqCst));
    }

    // ------------------------------------------------------------------
    // Direct mock-trait coverage. `NullSource` exists only to satisfy the
    // `Storage` parameter of the upload entry points — nothing in the upload
    // path may call back into it. The assertions below pin its real-return
    // methods and verify every `unimplemented!()` stub still panics (so the
    // regression guard remains intact).
    // ------------------------------------------------------------------

    async fn assert_future_panics<F, T>(future: F)
    where
        F: std::future::Future<Output = T>,
    {
        use futures::FutureExt;
        use std::panic::AssertUnwindSafe;
        let result = AssertUnwindSafe(future).catch_unwind().await;
        assert!(result.is_err(), "expected the future to panic");
    }

    fn dummy_tagging() -> Tagging {
        Tagging::builder()
            .set_tag_set(Some(vec![]))
            .build()
            .unwrap()
    }

    fn no_sse_c_key() -> SseCustomerKey {
        SseCustomerKey { key: None }
    }

    #[tokio::test]
    async fn null_source_real_return_methods_behave_as_expected() {
        let source = NullSource;

        assert!(!source.is_local_storage());
        assert!(!source.is_express_onezone_storage());
        assert!(source.get_client().is_none());
        assert!(source.get_rate_limit_bandwidth().is_none());
        assert_eq!(source.get_local_path(), PathBuf::new());
        let _tx = source.get_stats_sender();
        source
            .send_stats(SyncStatistics::SyncComplete { key: "k".into() })
            .await;
        source.set_warning();
        // Server-side copy only needs a copy source string, never the source data.
        assert_eq!(
            source.generate_copy_source_key("k", None),
            "source-bucket/k"
        );
    }

    #[tokio::test]
    async fn null_source_unimplemented_methods_panic() {
        let source = NullSource;

        assert_future_panics(source.get_object("k", None, None, None, None, no_sse_c_key(), None))
            .await;
        assert_future_panics(source.get_object_tagging("k", None)).await;
        assert_future_panics(source.head_object("k", None, None, None, None, no_sse_c_key(), None))
            .await;
        assert_future_panics(source.head_object_first_part(
            "k",
            None,
            None,
            None,
            no_sse_c_key(),
            None,
        ))
        .await;
        assert_future_panics(source.get_object_parts("k", None, None, no_sse_c_key(), None)).await;
        assert_future_panics(source.get_object_parts_attributes(
            "k",
            None,
            0,
            None,
            no_sse_c_key(),
            None,
        ))
        .await;
        assert_future_panics(source.put_object(
            "k",
            Box::new(NullSource),
            "src",
            0,
            None,
            GetObjectOutput::builder().build(),
            None,
            None,
            None,
        ))
        .await;
        assert_future_panics(source.put_object_tagging("k", None, dummy_tagging())).await;
        assert_future_panics(source.delete_object("k", None)).await;
    }

    // ------------------------------------------------------------------
    // Stub-S3-backed multipart tests. A minimal local HTTP endpoint lets
    // CreateMultipartUpload succeed so the paths *behind* it become
    // reachable: per-part failures, verification mismatches after a
    // crafted CompleteMultipartUpload answer, abort failures, and
    // cancellation observed while joining part uploads — none of which a
    // dead endpoint or real S3 can produce deterministically.
    // ------------------------------------------------------------------

    use std::io::{BufRead as _, BufReader, Read as _, Write as _};
    use std::net::TcpListener;
    use std::thread;

    use crate::types::token::PipelineCancellationToken;

    /// Canned multipart behavior for the stub endpoint.
    #[derive(Clone)]
    struct MultipartStub {
        /// Status for UploadPart (200 = success with an ETag header).
        part_status: u16,
        /// ETag element in the CompleteMultipartUploadResult body.
        complete_e_tag: String,
        /// Optional ChecksumCRC32 element in the complete body.
        complete_checksum_crc32: Option<String>,
        /// Status for AbortMultipartUpload (204 = success).
        abort_status: u16,
        /// Status for a whole-object PUT (PutObject/CopyObject); always an error.
        object_put_status: u16,
        /// Every request received, as "METHOD target".
        requests: Arc<Mutex<Vec<String>>>,
        /// Every request received, with its header lines (lowercased names).
        request_headers: RecordedRequests,
    }

    /// ("METHOD target", ["name: value", ...]) of each request, in arrival order.
    type RecordedRequests = Arc<Mutex<Vec<(String, Vec<String>)>>>;

    impl Default for MultipartStub {
        fn default() -> Self {
            MultipartStub {
                part_status: 200,
                complete_e_tag: "\"cov-complete-etag\"".to_string(),
                complete_checksum_crc32: None,
                abort_status: 204,
                object_put_status: 400,
                requests: Arc::new(Mutex::new(Vec::new())),
                request_headers: Arc::new(Mutex::new(Vec::new())),
            }
        }
    }

    fn xml_error_body(code: &str) -> Vec<u8> {
        format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
             <Error><Code>{code}</Code><Message>stub {code}</Message>\
             <RequestId>stub-request-id</RequestId></Error>"
        )
        .into_bytes()
    }

    /// Answer the HTTP requests on `stream` according to the stub's routing.
    ///
    /// The connection is kept open for further requests. A test that sends 10,000
    /// parts would otherwise use as many connections, and the ports of closed
    /// connections stay reserved for a while: several such tests at once exhaust
    /// the ephemeral ports on Windows.
    fn serve_multipart_requests(stream: std::net::TcpStream, stub: &MultipartStub) {
        let mut reader = BufReader::new(stream);
        loop {
            let mut request_line = String::new();
            if reader.read_line(&mut request_line).is_err() || request_line.is_empty() {
                return;
            }
            let method = request_line
                .split_whitespace()
                .next()
                .unwrap_or("")
                .to_string();
            let target = request_line
                .split_whitespace()
                .nth(1)
                .unwrap_or("")
                .to_string();
            stub.requests
                .lock()
                .unwrap()
                .push(format!("{method} {target}"));

            let mut content_length: usize = 0;
            let mut headers = Vec::new();
            loop {
                let mut header = String::new();
                match reader.read_line(&mut header) {
                    Ok(0) => return,
                    Ok(_) => {
                        let header = header.trim_end();
                        if header.is_empty() {
                            break;
                        }
                        if let Some((name, value)) = header.split_once(':') {
                            let name = name.to_ascii_lowercase();
                            let value = value.trim();
                            if name == "content-length"
                                && let Ok(len) = value.parse()
                            {
                                content_length = len;
                            }
                            headers.push(format!("{name}: {value}"));
                        }
                    }
                    Err(_) => return,
                }
            }
            stub.request_headers
                .lock()
                .unwrap()
                .push((format!("{method} {target}"), headers));
            if content_length > 0 {
                let mut body = vec![0u8; content_length];
                if reader.read_exact(&mut body).is_err() {
                    return;
                }
            }

            let (status, extra_headers, body): (u16, Vec<(&str, String)>, Vec<u8>) =
                if method == "POST" && target.contains("uploads") {
                    let body = b"<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
                    <InitiateMultipartUploadResult>\
                    <Bucket>target-bucket</Bucket><Key>key</Key>\
                    <UploadId>cov-upload-id</UploadId>\
                    </InitiateMultipartUploadResult>"
                        .to_vec();
                    (200, vec![], body)
                } else if method == "PUT" && target.contains("partNumber=") {
                    if stub.part_status == 200 {
                        (
                            200,
                            vec![("etag", "\"cov-part-etag\"".to_string())],
                            Vec::new(),
                        )
                    } else {
                        (stub.part_status, vec![], xml_error_body("InternalError"))
                    }
                } else if method == "PUT" {
                    (
                        stub.object_put_status,
                        vec![],
                        xml_error_body("StubObjectPutError"),
                    )
                } else if method == "DELETE" {
                    if stub.abort_status == 204 {
                        (204, vec![], Vec::new())
                    } else {
                        (stub.abort_status, vec![], xml_error_body("NoSuchUpload"))
                    }
                } else if method == "POST" && target.contains("uploadId=") {
                    let checksum = stub
                        .complete_checksum_crc32
                        .as_ref()
                        .map(|value| format!("<ChecksumCRC32>{value}</ChecksumCRC32>"))
                        .unwrap_or_default();
                    let body = format!(
                        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
                     <CompleteMultipartUploadResult>\
                     <Bucket>target-bucket</Bucket><Key>key</Key>\
                     <ETag>{}</ETag>{checksum}\
                     </CompleteMultipartUploadResult>",
                        stub.complete_e_tag
                    )
                    .into_bytes();
                    (200, vec![], body)
                } else {
                    (400, vec![], xml_error_body("BadRequest"))
                };

            let mut head = format!(
                "HTTP/1.1 {status} stub\r\ncontent-length: {}\r\n",
                body.len()
            );
            for (name, value) in extra_headers {
                head.push_str(&format!("{name}: {value}\r\n"));
            }
            head.push_str("\r\n");
            let stream = reader.get_mut();
            if stream.write_all(head.as_bytes()).is_err()
                || stream.write_all(&body).is_err()
                || stream.flush().is_err()
            {
                return;
            }
        }
    }

    /// Start the stub endpoint; the accept loop runs detached for the rest of
    /// the test process (each test binds its own ephemeral port).
    fn spawn_multipart_stub(stub: MultipartStub) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind stub listener");
        let addr = listener.local_addr().expect("stub local addr").to_string();
        thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { continue };
                let stub = stub.clone();
                thread::spawn(move || serve_multipart_requests(stream, &stub));
            }
        });
        addr
    }

    /// Start an endpoint that records the request line (as `request-line: METHOD target`)
    /// and the header lines (lowercased names) of every request and answers 400, so a
    /// test can inspect what was sent.
    fn spawn_header_recording_stub() -> (String, Arc<Mutex<Vec<String>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind stub listener");
        let addr = listener.local_addr().expect("stub local addr").to_string();
        let recorded = Arc::new(Mutex::new(Vec::new()));
        let recorded_by_stub = recorded.clone();
        thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { continue };
                let recorded = recorded_by_stub.clone();
                thread::spawn(move || {
                    let mut reader = BufReader::new(stream);
                    let mut request_line = String::new();
                    if reader.read_line(&mut request_line).is_err() || request_line.is_empty() {
                        return;
                    }
                    let mut request_parts = request_line.split_whitespace();
                    let method = request_parts.next().unwrap_or("");
                    let target = request_parts.next().unwrap_or("");
                    recorded
                        .lock()
                        .unwrap()
                        .push(format!("request-line: {method} {target}"));
                    let mut content_length: usize = 0;
                    loop {
                        let mut line = String::new();
                        match reader.read_line(&mut line) {
                            Ok(0) | Err(_) => return,
                            Ok(_) => {}
                        }
                        let line = line.trim_end();
                        if line.is_empty() {
                            break;
                        }
                        if let Some((name, value)) = line.split_once(':') {
                            let name = name.to_ascii_lowercase();
                            let value = value.trim();
                            if name == "content-length" {
                                content_length = value.parse().unwrap_or(0);
                            }
                            recorded.lock().unwrap().push(format!("{name}: {value}"));
                        }
                    }
                    if content_length > 0 {
                        let mut body = vec![0u8; content_length];
                        let _ = reader.read_exact(&mut body);
                    }
                    let body = xml_error_body("BadRequest");
                    let mut stream = reader.into_inner();
                    let _ = stream.write_all(
                        format!(
                            "HTTP/1.1 400 stub\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                            body.len()
                        )
                        .as_bytes(),
                    );
                    let _ = stream.write_all(&body);
                    let _ = stream.flush();
                });
            }
        });
        (addr, recorded)
    }

    fn metadata_and_last_modified_config(addr: &str) -> Config {
        let mut config = stub_endpoint_config(addr);
        config.metadata = Some(HashMap::from([("key1".to_string(), "value1".to_string())]));
        config.put_last_modified_metadata = true;
        config
    }

    /// The 4-byte test object must stay below the threshold to be sent as a PutObject.
    fn singlepart_metadata_config(addr: &str) -> Config {
        let mut config = metadata_and_last_modified_config(addr);
        config.transfer_config.multipart_threshold = 8 * 1024 * 1024;
        config
    }

    /// The only request sent must be a whole-object PUT, not a multipart call.
    fn assert_whole_object_put(recorded: &Arc<Mutex<Vec<String>>>) {
        let headers = recorded.lock().unwrap().clone();
        let request_lines: Vec<&String> = headers
            .iter()
            .filter(|header| header.starts_with("request-line: "))
            .collect();
        assert_eq!(request_lines.len(), 1, "{request_lines:?}");
        let request_line = request_lines[0];
        assert!(
            request_line.starts_with("request-line: PUT ")
                && !request_line.contains("uploads")
                && !request_line.contains("partNumber=")
                && !request_line.contains("uploadId="),
            "expected a whole-object PUT: {request_line}"
        );
    }

    fn chunk_with_source_metadata() -> GetObjectOutput {
        GetObjectOutput::builder()
            .content_length(4)
            .last_modified(DateTime::from_secs(0))
            .metadata("source_key", "source_value")
            .body(ByteStream::from(b"data".to_vec()))
            .build()
    }

    fn assert_metadata_headers(recorded: &Arc<Mutex<Vec<String>>>) {
        let headers = recorded.lock().unwrap().clone();
        assert!(
            headers.contains(&"x-amz-meta-key1: value1".to_string()),
            "--metadata was not sent: {headers:?}"
        );
        assert!(
            headers.contains(
                &"x-amz-meta-s3sync_origin_last_modified: 1970-01-01T00:00:00+00:00".to_string()
            ),
            "--put-last-modified-metadata was discarded by --metadata: {headers:?}"
        );
        assert!(
            !headers
                .iter()
                .any(|header| header.starts_with("x-amz-meta-source_key")),
            "--metadata must replace the source metadata: {headers:?}"
        );
    }

    // --metadata must not discard the origin metadata added by --put-last-modified-metadata.
    #[tokio::test]
    async fn singlepart_sends_metadata_option_with_last_modified_metadata() {
        let (addr, recorded) = spawn_header_recording_stub();
        let config = singlepart_metadata_config(&addr);
        let mut t = manager_with(config, None, Some(4)).await;

        let _ = t
            .manager
            .upload("target-bucket", "key", chunk_with_source_metadata())
            .await
            .unwrap_err();

        assert_whole_object_put(&recorded);
        assert_metadata_headers(&recorded);
    }

    #[tokio::test]
    async fn multipart_sends_metadata_option_with_last_modified_metadata() {
        let (addr, recorded) = spawn_header_recording_stub();
        let mut config = metadata_and_last_modified_config(&addr);
        // Force the multipart path for a small object.
        config.transfer_config.multipart_threshold = 4;
        let mut t = manager_with(config, None, Some(4)).await;

        let err = t
            .manager
            .upload("target-bucket", "key", chunk_with_source_metadata())
            .await
            .unwrap_err();
        assert!(
            format!("{err:#}").contains("create_multipart_upload"),
            "expected create_multipart_upload to be what fails: {err:#}"
        );

        assert_metadata_headers(&recorded);
    }

    // Server-side copy replaces the metadata (MetadataDirective::Replace), so CopyObject must
    // carry both --metadata and the origin metadata.
    #[tokio::test]
    async fn server_side_copy_sends_metadata_option_with_last_modified_metadata() {
        let (addr, recorded) = spawn_header_recording_stub();
        let mut config = metadata_and_last_modified_config(&addr);
        config.server_side_copy = true;
        // Keep the 4-byte object on the single-part (CopyObject) path.
        config.transfer_config.multipart_threshold = 8 * 1024 * 1024;
        let mut t = manager_with(config, None, Some(4)).await;

        let _ = t
            .manager
            .upload("target-bucket", "key", chunk_with_source_metadata())
            .await
            .unwrap_err();

        let headers = recorded.lock().unwrap().clone();
        assert!(
            headers.contains(&"x-amz-copy-source: source-bucket/source-key".to_string()),
            "expected a CopyObject request: {headers:?}"
        );
        assert!(
            headers.contains(&"x-amz-metadata-directive: REPLACE".to_string()),
            "{headers:?}"
        );
        assert_metadata_headers(&recorded);
    }

    // Without --metadata, the source metadata is kept next to the origin metadata.
    #[tokio::test]
    async fn singlepart_keeps_source_metadata_with_last_modified_metadata() {
        let (addr, recorded) = spawn_header_recording_stub();
        let mut config = singlepart_metadata_config(&addr);
        config.metadata = None;
        let mut t = manager_with(config, None, Some(4)).await;

        let _ = t
            .manager
            .upload("target-bucket", "key", chunk_with_source_metadata())
            .await
            .unwrap_err();

        assert_whole_object_put(&recorded);
        let headers = recorded.lock().unwrap().clone();
        assert!(
            headers.contains(&"x-amz-meta-source_key: source_value".to_string()),
            "the source metadata was dropped: {headers:?}"
        );
        assert!(
            headers.contains(
                &"x-amz-meta-s3sync_origin_last_modified: 1970-01-01T00:00:00+00:00".to_string()
            ),
            "{headers:?}"
        );
    }

    // --metadata alone replaces the source metadata and adds no origin metadata.
    #[tokio::test]
    async fn singlepart_sends_metadata_option_only() {
        let (addr, recorded) = spawn_header_recording_stub();
        let mut config = singlepart_metadata_config(&addr);
        config.put_last_modified_metadata = false;
        let mut t = manager_with(config, None, Some(4)).await;

        let _ = t
            .manager
            .upload("target-bucket", "key", chunk_with_source_metadata())
            .await
            .unwrap_err();

        assert_whole_object_put(&recorded);
        let headers = recorded.lock().unwrap().clone();
        let metadata_headers: Vec<&String> = headers
            .iter()
            .filter(|header| header.starts_with("x-amz-meta-"))
            .collect();
        assert_eq!(
            metadata_headers,
            vec!["x-amz-meta-key1: value1"],
            "{headers:?}"
        );
    }

    // The stdin path has no source object: its origin metadata is the upload time.
    #[tokio::test]
    async fn upload_stream_sends_metadata_option_with_last_modified_metadata() {
        let (addr, recorded) = spawn_header_recording_stub();
        let config = metadata_and_last_modified_config(&addr);
        let mut t = manager_with(config, None, None).await;

        let reader = Box::new(std::io::Cursor::new(b"aaaabbbb".to_vec()));
        let _ = t
            .manager
            .upload_stream("target-bucket", "key", reader)
            .await
            .unwrap_err();

        let headers = recorded.lock().unwrap().clone();
        assert!(
            headers.contains(&"x-amz-meta-key1: value1".to_string()),
            "--metadata was not sent: {headers:?}"
        );
        assert!(
            headers
                .iter()
                .any(|header| header.starts_with("x-amz-meta-s3sync_origin_last_modified: ")),
            "--put-last-modified-metadata was discarded by --metadata: {headers:?}"
        );
    }

    /// Like `dead_endpoint_config`, but pointing at a live stub endpoint.
    fn stub_endpoint_config(addr: &str) -> Config {
        let endpoint = format!("http://{addr}");
        let cli = parse_from_args(vec![
            "s3util",
            "cp",
            "test_data/5byte.dat",
            "s3://target-bucket/key",
            "--target-endpoint-url",
            &endpoint,
            "--target-access-key",
            "AKIAIOSFODNN7EXAMPLE",
            "--target-secret-access-key",
            "wJalrXUtnFEMIK7MDENG",
            "--target-region",
            "us-east-1",
            "--aws-max-attempts",
            "1",
        ])
        .unwrap();
        let Commands::Cp(cp_args) = cli.command else {
            panic!("expected Cp variant");
        };
        let mut config = Config::try_from(cp_args).unwrap();
        // Two 4-byte parts for an 8-byte object: small enough to be fast,
        // large enough to exercise the parts-2+ source-fetch path.
        config.transfer_config.multipart_threshold = 4;
        config.transfer_config.multipart_chunksize = 4;
        config
    }

    /// How `RangedSource` answers the part-2+ `get_object` range request.
    #[derive(Clone)]
    enum RangedMode {
        /// Well-formed ranged answer.
        Normal,
        /// Drop the Content-Range header entirely.
        NoContentRange,
        /// Answer with a Content-Range that does not match the request.
        WrongContentRange,
        /// Correct headers but a body shorter than content-length.
        ShortBody,
        /// Correct range but a lying content-length (drives the
        /// total-upload-size accounting mismatch).
        WrongContentLength,
        /// Cancel the pipeline token, then answer normally — the part
        /// upload succeeds and the join loop observes the cancellation.
        CancelThenNormal(PipelineCancellationToken),
    }

    /// Source storage serving ranged reads out of an in-memory buffer.
    #[derive(Clone)]
    struct RangedSource {
        data: Vec<u8>,
        mode: RangedMode,
        /// Version id of every ranged `get_object` request, in arrival order.
        requested_version_ids: Arc<Mutex<Vec<Option<String>>>>,
    }

    #[async_trait]
    impl StorageTrait for RangedSource {
        fn is_local_storage(&self) -> bool {
            false
        }
        fn is_express_onezone_storage(&self) -> bool {
            false
        }
        async fn get_object(
            &self,
            _key: &str,
            version_id: Option<String>,
            _checksum_mode: Option<ChecksumMode>,
            range: Option<String>,
            _sse_c: Option<String>,
            _sse_c_key: SseCustomerKey,
            _sse_c_key_md5: Option<String>,
        ) -> Result<GetObjectOutput> {
            self.requested_version_ids.lock().unwrap().push(version_id);
            let range = range.expect("part uploads always request a range");
            let spec = range
                .strip_prefix("bytes=")
                .expect("range must be of the form bytes=a-b");
            let (start, end) = spec.split_once('-').expect("range must be a-b");
            let start: usize = start.parse().unwrap();
            let end: usize = end.parse().unwrap();
            let slice = self.data[start..=end].to_vec();
            let total = self.data.len();

            let mut builder = GetObjectOutput::builder().content_length(slice.len() as i64);
            match &self.mode {
                RangedMode::Normal => {
                    builder = builder
                        .content_range(format!("bytes {start}-{end}/{total}"))
                        .body(ByteStream::from(slice));
                }
                RangedMode::NoContentRange => {
                    builder = builder.body(ByteStream::from(slice));
                }
                RangedMode::WrongContentRange => {
                    builder = builder
                        .content_range(format!("bytes 0-{}/{total}", slice.len() - 1))
                        .body(ByteStream::from(slice));
                }
                RangedMode::ShortBody => {
                    let short = slice[..slice.len() / 2].to_vec();
                    builder = builder
                        .content_range(format!("bytes {start}-{end}/{total}"))
                        .body(ByteStream::from(short));
                }
                RangedMode::WrongContentLength => {
                    builder = GetObjectOutput::builder()
                        .content_length((slice.len() / 2) as i64)
                        .content_range(format!("bytes {start}-{end}/{total}"))
                        .body(ByteStream::from(slice));
                }
                RangedMode::CancelThenNormal(token) => {
                    token.cancel();
                    builder = builder
                        .content_range(format!("bytes {start}-{end}/{total}"))
                        .body(ByteStream::from(slice));
                }
            }
            Ok(builder.build())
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
            _object_checksum: Option<crate::types::ObjectChecksum>,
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
            _key: &str,
            _version_id: Option<String>,
        ) -> Result<DeleteObjectOutput> {
            unimplemented!()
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

    /// Full-control manager constructor: external cancellation token, custom
    /// source, and a source-side additional checksum.
    async fn manager_with_full(
        config: Config,
        object_parts: Option<Vec<ObjectPart>>,
        source_total_size: Option<u64>,
        source_additional_checksum: Option<String>,
        cancellation_token: PipelineCancellationToken,
        source: Storage,
    ) -> TestManager {
        let client = Arc::new(
            config
                .target_client_config
                .clone()
                .unwrap()
                .create_client()
                .await,
        );
        let (stats_sender, stats_receiver) = async_channel::unbounded();
        let has_warning = Arc::new(AtomicBool::new(false));
        TestManager {
            manager: UploadManager::new(
                client,
                config,
                None,
                cancellation_token,
                stats_sender,
                None,
                object_parts,
                false,
                source,
                "source-key".to_string(),
                source_total_size,
                source_additional_checksum,
                None,
                has_warning.clone(),
            ),
            stats_receiver,
            has_warning,
        }
    }

    /// 8-byte payload split into two 4-byte parts by `stub_endpoint_config`.
    const PART_DATA: &[u8; 8] = b"aaaabbbb";

    fn ranged_source(mode: RangedMode) -> Storage {
        Box::new(RangedSource {
            data: PART_DATA.to_vec(),
            mode,
            requested_version_ids: Arc::new(Mutex::new(Vec::new())),
        })
    }

    /// First chunk of a remote (S3) source: carries an ETag.
    fn remote_first_chunk(e_tag: &str) -> GetObjectOutput {
        GetObjectOutput::builder()
            .content_length(4)
            .e_tag(e_tag)
            .body(ByteStream::from(PART_DATA[..4].to_vec()))
            .build()
    }

    /// First chunk of a local/stdin source: no ETag, so the manager
    /// computes a synthetic one from the uploaded parts.
    fn local_first_chunk() -> GetObjectOutput {
        GetObjectOutput::builder()
            .content_length(4)
            .body(ByteStream::from(PART_DATA[..4].to_vec()))
            .build()
    }

    #[tokio::test]
    async fn multipart_success_skips_disabled_verifications() {
        let addr = spawn_multipart_stub(MultipartStub::default());
        let mut config = stub_endpoint_config(&addr);
        config.disable_etag_verify = true;
        config.disable_additional_checksum_verify = true;
        let mut t = manager_with_full(
            config,
            None,
            Some(8),
            None,
            create_pipeline_cancellation_token(),
            ranged_source(RangedMode::Normal),
        )
        .await;

        let output = t
            .manager
            .upload("target-bucket", "key", remote_first_chunk("\"cafe-2\""))
            .await
            .unwrap();
        assert_eq!(output.e_tag().unwrap(), "\"cov-complete-etag\"");
        assert!(!t.has_warning.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn multipart_part_failure_aborts_and_a_failing_abort_does_not_mask_it() {
        let addr = spawn_multipart_stub(MultipartStub {
            part_status: 500,
            abort_status: 404,
            ..MultipartStub::default()
        });
        let mut t = manager_with_full(
            stub_endpoint_config(&addr),
            None,
            Some(8),
            None,
            create_pipeline_cancellation_token(),
            ranged_source(RangedMode::Normal),
        )
        .await;

        let err = t
            .manager
            .upload("target-bucket", "key", remote_first_chunk("\"cafe-2\""))
            .await
            .unwrap_err();
        // The part failure must be what surfaces, not the abort failure.
        assert!(
            format!("{err:#}").contains("upload_part() failed"),
            "unexpected error: {err:#}"
        );
    }

    #[tokio::test]
    async fn multipart_part2_without_content_range_fails() {
        let addr = spawn_multipart_stub(MultipartStub::default());
        let mut t = manager_with_full(
            stub_endpoint_config(&addr),
            None,
            Some(8),
            None,
            create_pipeline_cancellation_token(),
            ranged_source(RangedMode::NoContentRange),
        )
        .await;

        let err = t
            .manager
            .upload("target-bucket", "key", remote_first_chunk("\"cafe-2\""))
            .await
            .unwrap_err();
        assert!(
            format!("{err:#}").contains("returned no content range"),
            "unexpected error: {err:#}"
        );
    }

    #[tokio::test]
    async fn multipart_part2_with_mismatched_content_range_fails() {
        let addr = spawn_multipart_stub(MultipartStub::default());
        let mut t = manager_with_full(
            stub_endpoint_config(&addr),
            None,
            Some(8),
            None,
            create_pipeline_cancellation_token(),
            ranged_source(RangedMode::WrongContentRange),
        )
        .await;

        let err = t
            .manager
            .upload("target-bucket", "key", remote_first_chunk("\"cafe-2\""))
            .await
            .unwrap_err();
        assert!(
            format!("{err:#}").contains("unexpected content range"),
            "unexpected error: {err:#}"
        );
    }

    #[tokio::test]
    async fn multipart_part2_short_body_is_retryable_error() {
        let addr = spawn_multipart_stub(MultipartStub::default());
        let mut t = manager_with_full(
            stub_endpoint_config(&addr),
            None,
            Some(8),
            None,
            create_pipeline_cancellation_token(),
            ranged_source(RangedMode::ShortBody),
        )
        .await;

        let err = t
            .manager
            .upload("target-bucket", "key", remote_first_chunk("\"cafe-2\""))
            .await
            .unwrap_err();
        assert_eq!(
            err.downcast_ref::<S3syncError>(),
            Some(&S3syncError::DownloadForceRetryableError)
        );
    }

    #[tokio::test]
    async fn multipart_part1_short_first_chunk_body_is_retryable_error() {
        let addr = spawn_multipart_stub(MultipartStub::default());
        let mut t = manager_with_full(
            stub_endpoint_config(&addr),
            None,
            Some(8),
            None,
            create_pipeline_cancellation_token(),
            ranged_source(RangedMode::Normal),
        )
        .await;

        // First chunk claims 4 bytes but carries only 2: part 1's read_exact
        // must fail and be classified retryable.
        let first_chunk = GetObjectOutput::builder()
            .content_length(4)
            .e_tag("\"cafe-2\"")
            .body(ByteStream::from(PART_DATA[..2].to_vec()))
            .build();
        let err = t
            .manager
            .upload("target-bucket", "key", first_chunk)
            .await
            .unwrap_err();
        assert_eq!(
            err.downcast_ref::<S3syncError>(),
            Some(&S3syncError::DownloadForceRetryableError)
        );
    }

    #[tokio::test]
    async fn multipart_total_size_mismatch_fails() {
        let addr = spawn_multipart_stub(MultipartStub::default());
        let mut t = manager_with_full(
            stub_endpoint_config(&addr),
            None,
            Some(8),
            None,
            create_pipeline_cancellation_token(),
            ranged_source(RangedMode::WrongContentLength),
        )
        .await;

        let err = t
            .manager
            .upload("target-bucket", "key", remote_first_chunk("\"cafe-2\""))
            .await
            .unwrap_err();
        assert!(
            format!("{err:#}").contains("multipart upload size mismatch"),
            "unexpected error: {err:#}"
        );
    }

    #[tokio::test]
    async fn multipart_cancellation_is_observed_while_joining_parts() {
        let addr = spawn_multipart_stub(MultipartStub::default());
        let token = create_pipeline_cancellation_token();
        let mut t = manager_with_full(
            stub_endpoint_config(&addr),
            None,
            Some(8),
            None,
            token.clone(),
            ranged_source(RangedMode::CancelThenNormal(token)),
        )
        .await;

        let err = t
            .manager
            .upload("target-bucket", "key", remote_first_chunk("\"cafe-2\""))
            .await
            .unwrap_err();
        assert_eq!(
            err.downcast_ref::<S3syncError>(),
            Some(&S3syncError::Cancelled)
        );
    }

    #[tokio::test]
    async fn multipart_local_source_e_tag_mismatch_is_an_error() {
        let addr = spawn_multipart_stub(MultipartStub::default());
        let mut config = stub_endpoint_config(&addr);
        config.disable_additional_checksum_verify = true;
        let mut t = manager_with_full(
            config,
            None,
            Some(8),
            None,
            create_pipeline_cancellation_token(),
            ranged_source(RangedMode::Normal),
        )
        .await;

        // No source ETag → the manager computes one from the uploaded parts;
        // the stub answers with an unrelated ETag → corruption error.
        let err = t
            .manager
            .upload("target-bucket", "key", local_first_chunk())
            .await
            .unwrap_err();
        let message = format!("{err:#}");
        assert!(
            message.contains("e_tag mismatch. file in the target storage may be corrupted."),
            "unexpected error: {message}"
        );
    }

    #[tokio::test]
    async fn multipart_checksum_mismatch_is_skipped_when_multipart_verify_disabled() {
        let addr = spawn_multipart_stub(MultipartStub {
            complete_checksum_crc32: Some("BBBB-2".to_string()),
            ..MultipartStub::default()
        });
        let mut config = stub_endpoint_config(&addr);
        config.disable_etag_verify = true;
        config.disable_multipart_verify = true;
        config.additional_checksum_algorithm = Some(ChecksumAlgorithm::Crc32);
        let mut t = manager_with_full(
            config,
            None,
            Some(8),
            Some("AAAA-2".to_string()),
            create_pipeline_cancellation_token(),
            ranged_source(RangedMode::Normal),
        )
        .await;

        // Remote source with a multipart-style ETag + --disable-multipart-verify:
        // the checksum mismatch must be skipped, not fatal.
        let output = t
            .manager
            .upload("target-bucket", "key", remote_first_chunk("\"cafe-2\""))
            .await
            .unwrap();
        assert_eq!(output.e_tag().unwrap(), "\"cov-complete-etag\"");
        assert!(!t.has_warning.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn multipart_remote_checksum_mismatch_with_single_part_e_tag_warns() {
        let addr = spawn_multipart_stub(MultipartStub {
            // Same ETag the source reports, so ETag verification passes and
            // only the additional checksum disagrees.
            complete_e_tag: "\"cafebabe\"".to_string(),
            complete_checksum_crc32: Some("BBBB-2".to_string()),
            ..MultipartStub::default()
        });
        let mut config = stub_endpoint_config(&addr);
        config.additional_checksum_algorithm = Some(ChecksumAlgorithm::Crc32);
        let mut t = manager_with_full(
            config,
            None,
            Some(8),
            Some("AAAA-2".to_string()),
            create_pipeline_cancellation_token(),
            ranged_source(RangedMode::Normal),
        )
        .await;

        // Non-multipart source ETag → the mismatch cannot be chunk-size
        // related → "may be corrupted" warning, but a remote non-full-object
        // checksum stays a warning, not an error.
        t.manager
            .upload("target-bucket", "key", remote_first_chunk("\"cafebabe\""))
            .await
            .unwrap();
        assert!(t.has_warning.load(Ordering::SeqCst));
        let mut saw_checksum_mismatch = false;
        while let Ok(stat) = t.stats_receiver.try_recv() {
            if matches!(stat, SyncStatistics::ChecksumMismatch { .. }) {
                saw_checksum_mismatch = true;
            }
        }
        assert!(saw_checksum_mismatch, "expected a ChecksumMismatch stat");
    }

    #[tokio::test]
    async fn multipart_local_source_checksum_mismatch_is_an_error() {
        let addr = spawn_multipart_stub(MultipartStub {
            complete_checksum_crc32: Some("BBBB".to_string()),
            ..MultipartStub::default()
        });
        let mut config = stub_endpoint_config(&addr);
        config.disable_etag_verify = true;
        config.additional_checksum_algorithm = Some(ChecksumAlgorithm::Crc32);
        let mut t = manager_with_full(
            config,
            None,
            Some(8),
            Some("AAAA".to_string()),
            create_pipeline_cancellation_token(),
            ranged_source(RangedMode::Normal),
        )
        .await;

        let err = t
            .manager
            .upload("target-bucket", "key", local_first_chunk())
            .await
            .unwrap_err();
        let message = format!("{err:#}");
        assert!(
            message.contains("additional checksum mismatch"),
            "unexpected error: {message}"
        );
    }

    /// A single-part source carries a plain checksum; re-uploaded as
    /// multipart the target gets a composite one. The two can never be equal,
    /// so the mismatch says nothing about the content and must not fail the
    /// (already committed) copy.
    #[tokio::test]
    async fn multipart_remote_plain_source_vs_composite_target_checksum_warns() {
        let addr = spawn_multipart_stub(MultipartStub {
            complete_e_tag: "\"cafebabe\"".to_string(),
            complete_checksum_crc32: Some("BBBB-2".to_string()),
            ..MultipartStub::default()
        });
        let mut config = stub_endpoint_config(&addr);
        config.additional_checksum_algorithm = Some(ChecksumAlgorithm::Crc32);
        let mut t = manager_with_full(
            config,
            None,
            Some(8),
            Some("AAAA".to_string()),
            create_pipeline_cancellation_token(),
            ranged_source(RangedMode::Normal),
        )
        .await;

        t.manager
            .upload("target-bucket", "key", remote_first_chunk("\"cafebabe\""))
            .await
            .unwrap();
        assert!(t.has_warning.load(Ordering::SeqCst));
        let mut saw_checksum_mismatch = false;
        while let Ok(stat) = t.stats_receiver.try_recv() {
            if matches!(stat, SyncStatistics::ChecksumMismatch { .. }) {
                saw_checksum_mismatch = true;
            }
        }
        assert!(saw_checksum_mismatch, "expected a ChecksumMismatch stat");
    }

    // A manager whose source is the local file at `source_path`.
    async fn manager_with_local_file_source(source_path: &std::path::Path) -> TestManager {
        use crate::storage::StorageFactory;
        use crate::storage::local::LocalStorageFactory;

        let addr = spawn_multipart_stub(MultipartStub::default());
        let mut config = stub_endpoint_config(&addr);
        config.additional_checksum_algorithm = Some(ChecksumAlgorithm::Crc64Nvme);
        config.full_object_checksum = true;

        let client = Arc::new(
            config
                .target_client_config
                .clone()
                .unwrap()
                .create_client()
                .await,
        );
        let (stats_sender, stats_receiver) = async_channel::unbounded();
        let has_warning = Arc::new(AtomicBool::new(false));
        let source = LocalStorageFactory::create(
            config.clone(),
            StoragePath::Local(".".into()),
            create_pipeline_cancellation_token(),
            stats_sender.clone(),
            None,
            None,
            None,
            has_warning.clone(),
            None,
        )
        .await;

        TestManager {
            manager: UploadManager::new(
                client,
                config,
                None,
                create_pipeline_cancellation_token(),
                stats_sender,
                None,
                None,
                false,
                source,
                source_path.to_string_lossy().to_string(),
                Some(5),
                Some("AAAA".to_string()),
                None,
                has_warning.clone(),
            ),
            stats_receiver,
            has_warning,
        }
    }

    // The state of the local source file, as it is read for the upload.
    async fn local_source_state(t: &TestManager) -> (Option<DateTime>, u64) {
        let head = t
            .manager
            .source
            .head_object(
                &t.manager.source_key,
                None,
                None,
                None,
                None,
                SseCustomerKey { key: None },
                None,
            )
            .await
            .unwrap();
        (
            head.last_modified().copied(),
            head.content_length().unwrap() as u64,
        )
    }

    #[tokio::test]
    async fn checksum_mismatch_of_an_unchanged_local_file_is_a_mismatch_error() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("data");
        std::fs::write(&path, b"12345").unwrap();
        let mut t = manager_with_local_file_source(&path).await;
        let state = local_source_state(&t).await;

        let err = t
            .manager
            .validate_checksum(
                "key",
                Some("AAAA".to_string()),
                Some("BBBB".to_string()),
                &None,
                false,
                Some(state),
            )
            .await
            .unwrap_err();

        assert!(!is_source_object_modified_during_upload_error(&err));
        assert!(
            format!("{err:#}").contains("additional checksum mismatch"),
            "unexpected error: {err:#}"
        );
    }

    // The checksum of a local file is calculated before its body is read for the upload, so a
    // file modified in between ends in a mismatch that is not a corruption.
    #[tokio::test]
    async fn checksum_mismatch_of_a_modified_local_file_reports_the_modification() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("data");
        std::fs::write(&path, b"12345").unwrap();
        let mut t = manager_with_local_file_source(&path).await;
        let state = local_source_state(&t).await;

        // The size changes, whatever the resolution of the last modified time is.
        std::fs::write(&path, b"1234567890").unwrap();

        let err = t
            .manager
            .validate_checksum(
                "key",
                Some("AAAA".to_string()),
                Some("BBBB".to_string()),
                &None,
                false,
                Some(state),
            )
            .await
            .unwrap_err();
        assert!(
            is_source_object_modified_during_upload_error(&err),
            "unexpected error: {err:#}"
        );

        // A file that cannot be found anymore is handled as modified.
        std::fs::remove_file(&path).unwrap();
        let err = t
            .manager
            .validate_checksum(
                "key",
                Some("AAAA".to_string()),
                Some("BBBB".to_string()),
                &None,
                false,
                Some(state),
            )
            .await
            .unwrap_err();
        assert!(
            is_source_object_modified_during_upload_error(&err),
            "unexpected error: {err:#}"
        );
    }

    // Without the state of a local file (stdin, or an S3 source), a mismatch stays a mismatch.
    #[tokio::test]
    async fn checksum_mismatch_without_local_source_state_is_a_mismatch_error() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("missing");
        let mut t = manager_with_local_file_source(&path).await;

        let err = t
            .manager
            .validate_checksum(
                "key",
                Some("AAAA".to_string()),
                Some("BBBB".to_string()),
                &None,
                false,
                None,
            )
            .await
            .unwrap_err();

        assert!(!is_source_object_modified_during_upload_error(&err));
    }

    // Validates an object whose source has no checksum of the target algorithm, and returns
    // whether a warning was reported.
    async fn validate_checksum_without_source_checksum_warns(
        modify_config: impl FnOnce(&mut Config),
    ) -> bool {
        let addr = spawn_multipart_stub(MultipartStub::default());
        let mut config = stub_endpoint_config(&addr);
        modify_config(&mut config);
        let mut t = manager_with_full(
            config,
            None,
            Some(8),
            None,
            create_pipeline_cancellation_token(),
            ranged_source(RangedMode::Normal),
        )
        .await;

        t.manager
            .validate_checksum(
                "key",
                None,
                Some("ZfX5vT9m/o8=".to_string()),
                &Some("\"cafebabe\"".to_string()),
                true,
                None,
            )
            .await
            .unwrap();

        t.has_warning.load(Ordering::SeqCst)
    }

    // The default checksum was not asked for, so a source object without CRC64NVME (an old
    // object, or one with another algorithm) is not worth a warning.
    #[tokio::test]
    async fn validate_checksum_without_source_checksum_is_silent_with_default_checksum() {
        assert!(
            !validate_checksum_without_source_checksum_warns(|config| {
                config.additional_checksum_algorithm = Some(ChecksumAlgorithm::Crc64Nvme);
                config.additional_checksum_mode = Some(aws_sdk_s3::types::ChecksumMode::Enabled);
                config.enable_default_checksum = true;
            })
            .await
        );
    }

    // A target without an algorithm (an Express One Zone target with its default disabled)
    // calculates no additional checksum: with the checksum mode only enabled by default,
    // nothing was asked for, so there is nothing to warn about.
    #[tokio::test]
    async fn validate_checksum_without_algorithm_is_silent_with_mode_enabled_by_default() {
        assert!(
            !validate_checksum_without_source_checksum_warns(|config| {
                config.additional_checksum_algorithm = None;
                config.additional_checksum_mode = Some(aws_sdk_s3::types::ChecksumMode::Enabled);
                config.additional_checksum_mode_by_default = true;
            })
            .await
        );
    }

    #[tokio::test]
    async fn validate_checksum_without_source_checksum_warns_with_explicit_algorithm() {
        assert!(
            validate_checksum_without_source_checksum_warns(|config| {
                config.additional_checksum_algorithm = Some(ChecksumAlgorithm::Sha256);
                config.additional_checksum_mode = Some(aws_sdk_s3::types::ChecksumMode::Enabled);
                config.additional_checksum_mode_by_default = true;
            })
            .await
        );
    }

    /// Two plain checksums that differ cannot be explained by chunking: that
    /// stays a hard error for a remote source.
    #[tokio::test]
    async fn multipart_remote_plain_checksums_that_differ_are_an_error() {
        let addr = spawn_multipart_stub(MultipartStub {
            complete_e_tag: "\"cafebabe\"".to_string(),
            complete_checksum_crc32: Some("BBBB".to_string()),
            ..MultipartStub::default()
        });
        let mut config = stub_endpoint_config(&addr);
        config.additional_checksum_algorithm = Some(ChecksumAlgorithm::Crc32);
        let mut t = manager_with_full(
            config,
            None,
            Some(8),
            Some("AAAA".to_string()),
            create_pipeline_cancellation_token(),
            ranged_source(RangedMode::Normal),
        )
        .await;

        let err = t
            .manager
            .upload("target-bucket", "key", remote_first_chunk("\"cafebabe\""))
            .await
            .unwrap_err();
        let message = format!("{err:#}");
        assert!(
            message.contains("additional checksum mismatch"),
            "unexpected error: {message}"
        );
    }

    #[test]
    fn precondition_failed_gets_context_and_other_errors_do_not() {
        use aws_sdk_s3::error::SdkError;
        use aws_smithy_runtime_api::http::{Response, StatusCode};
        use aws_smithy_types::body::SdkBody;

        let response =
            |status: u16| Response::new(StatusCode::try_from(status).unwrap(), SdkBody::empty());
        let service_error =
            |status: u16| SdkError::service_error(std::io::Error::other("boom"), response(status));

        let err = with_precondition_failed_context(Err::<(), _>(service_error(412)), || {
            "explained".to_string()
        })
        .unwrap_err();
        assert_eq!(err.to_string(), "explained");

        let err = with_precondition_failed_context(Err::<(), _>(service_error(500)), || {
            "explained".to_string()
        })
        .unwrap_err();
        assert!(!format!("{err:#}").contains("explained"));
    }

    // ---- upload_with_auto_chunksize variants of the part-task guards ----

    fn auto_chunksize_config(addr: &str) -> (Config, Vec<ObjectPart>) {
        let mut config = stub_endpoint_config(addr);
        config.transfer_config.auto_chunksize = true;
        let parts = vec![
            ObjectPart::builder().size(4).build(),
            ObjectPart::builder().size(4).build(),
        ];
        (config, parts)
    }

    #[tokio::test]
    async fn auto_chunksize_cancelled_before_parts_fails_with_cancelled() {
        let addr = spawn_multipart_stub(MultipartStub::default());
        let (config, parts) = auto_chunksize_config(&addr);
        let token = create_pipeline_cancellation_token();
        token.cancel();
        let mut t = manager_with_full(
            config,
            Some(parts),
            Some(8),
            None,
            token,
            ranged_source(RangedMode::Normal),
        )
        .await;

        let err = t
            .manager
            .upload("target-bucket", "key", remote_first_chunk("\"cafe-2\""))
            .await
            .unwrap_err();
        assert_eq!(
            err.downcast_ref::<S3syncError>(),
            Some(&S3syncError::Cancelled)
        );
    }

    #[tokio::test]
    async fn auto_chunksize_part1_short_first_chunk_body_is_retryable_error() {
        let addr = spawn_multipart_stub(MultipartStub::default());
        let (config, parts) = auto_chunksize_config(&addr);
        let mut t = manager_with_full(
            config,
            Some(parts),
            Some(8),
            None,
            create_pipeline_cancellation_token(),
            ranged_source(RangedMode::Normal),
        )
        .await;

        let first_chunk = GetObjectOutput::builder()
            .content_length(4)
            .e_tag("\"cafe-2\"")
            .body(ByteStream::from(PART_DATA[..2].to_vec()))
            .build();
        let err = t
            .manager
            .upload("target-bucket", "key", first_chunk)
            .await
            .unwrap_err();
        assert_eq!(
            err.downcast_ref::<S3syncError>(),
            Some(&S3syncError::DownloadForceRetryableError)
        );
    }

    #[tokio::test]
    async fn auto_chunksize_part2_without_content_range_fails() {
        let addr = spawn_multipart_stub(MultipartStub::default());
        let (config, parts) = auto_chunksize_config(&addr);
        let mut t = manager_with_full(
            config,
            Some(parts),
            Some(8),
            None,
            create_pipeline_cancellation_token(),
            ranged_source(RangedMode::NoContentRange),
        )
        .await;

        let err = t
            .manager
            .upload("target-bucket", "key", remote_first_chunk("\"cafe-2\""))
            .await
            .unwrap_err();
        assert!(
            format!("{err:#}").contains("returned no content range"),
            "unexpected error: {err:#}"
        );
    }

    #[tokio::test]
    async fn auto_chunksize_part2_with_mismatched_content_range_fails() {
        let addr = spawn_multipart_stub(MultipartStub::default());
        let (config, parts) = auto_chunksize_config(&addr);
        let mut t = manager_with_full(
            config,
            Some(parts),
            Some(8),
            None,
            create_pipeline_cancellation_token(),
            ranged_source(RangedMode::WrongContentRange),
        )
        .await;

        let err = t
            .manager
            .upload("target-bucket", "key", remote_first_chunk("\"cafe-2\""))
            .await
            .unwrap_err();
        assert!(
            format!("{err:#}").contains("unexpected content range"),
            "unexpected error: {err:#}"
        );
    }

    #[tokio::test]
    async fn auto_chunksize_part2_short_body_is_retryable_error() {
        let addr = spawn_multipart_stub(MultipartStub::default());
        let (config, parts) = auto_chunksize_config(&addr);
        let mut t = manager_with_full(
            config,
            Some(parts),
            Some(8),
            None,
            create_pipeline_cancellation_token(),
            ranged_source(RangedMode::ShortBody),
        )
        .await;

        let err = t
            .manager
            .upload("target-bucket", "key", remote_first_chunk("\"cafe-2\""))
            .await
            .unwrap_err();
        assert_eq!(
            err.downcast_ref::<S3syncError>(),
            Some(&S3syncError::DownloadForceRetryableError)
        );
    }

    #[tokio::test]
    async fn auto_chunksize_total_size_mismatch_fails() {
        let addr = spawn_multipart_stub(MultipartStub::default());
        let (config, parts) = auto_chunksize_config(&addr);
        let mut t = manager_with_full(
            config,
            Some(parts),
            Some(8),
            None,
            create_pipeline_cancellation_token(),
            ranged_source(RangedMode::WrongContentLength),
        )
        .await;

        let err = t
            .manager
            .upload("target-bucket", "key", remote_first_chunk("\"cafe-2\""))
            .await
            .unwrap_err();
        assert!(
            format!("{err:#}").contains("multipart upload(auto-chunksize) size mismatch"),
            "unexpected error: {err:#}"
        );
    }

    #[tokio::test]
    async fn auto_chunksize_cancellation_is_observed_while_joining_parts() {
        let addr = spawn_multipart_stub(MultipartStub::default());
        let (config, parts) = auto_chunksize_config(&addr);
        let token = create_pipeline_cancellation_token();
        let mut t = manager_with_full(
            config,
            Some(parts),
            Some(8),
            None,
            token.clone(),
            ranged_source(RangedMode::CancelThenNormal(token)),
        )
        .await;

        let err = t
            .manager
            .upload("target-bucket", "key", remote_first_chunk("\"cafe-2\""))
            .await
            .unwrap_err();
        assert_eq!(
            err.downcast_ref::<S3syncError>(),
            Some(&S3syncError::Cancelled)
        );
    }

    /// Year 0 is representable by `OffsetDateTime` but not as an HTTP date,
    /// so it reaches `expires_to_sdk` and must be rejected there.
    fn out_of_range_expires() -> Option<time::OffsetDateTime> {
        Some(time::macros::datetime!(0000-12-31 23:59:59 UTC))
    }

    fn assert_expires_rejected_before_any_request(err: anyhow::Error) {
        let msg = format!("{err:#}");
        assert!(msg.contains("expires must be between"), "{msg}");
        assert!(
            !msg.contains("dispatch failure"),
            "the conversion must fail before any request is sent: {msg}"
        );
    }

    #[tokio::test]
    async fn auto_chunksize_expires_conversion_error_propagates() {
        // The conversion runs while building the CreateMultipartUpload
        // attributes, before any request — a dead endpoint proves it.
        let mut config = dead_endpoint_config();
        config.transfer_config.auto_chunksize = true;
        config.expires = out_of_range_expires();
        let parts = vec![
            ObjectPart::builder().size(4).build(),
            ObjectPart::builder().size(4).build(),
        ];
        let mut t = manager_with_full(
            config,
            Some(parts),
            Some(8),
            None,
            create_pipeline_cancellation_token(),
            Box::new(NullSource),
        )
        .await;

        let err = t
            .manager
            .upload("target-bucket", "key", remote_first_chunk("\"cafe-2\""))
            .await
            .unwrap_err();
        assert_expires_rejected_before_any_request(err);
    }

    #[tokio::test]
    async fn singlepart_expires_conversion_error_propagates() {
        let mut config = dead_endpoint_config();
        config.expires = out_of_range_expires();
        let mut t = manager_with(config, None, Some(4)).await;

        let err = t
            .manager
            .upload("target-bucket", "key", small_body_chunk())
            .await
            .unwrap_err();
        assert_expires_rejected_before_any_request(err);
    }

    // ---- upload_stream (stdin-sourced streaming multipart) ----

    /// MD5-of-part-MD5s for `PART_DATA` split into two 4-byte parts — the
    /// ETag the streaming path computes and expects S3 to answer with.
    const PART_DATA_STREAM_E_TAG: &str = "\"c76df0106dd092005bd076cca185d7cd-2\"";

    #[tokio::test]
    async fn upload_stream_success_skips_disabled_checksum_verification() {
        let addr = spawn_multipart_stub(MultipartStub {
            complete_e_tag: PART_DATA_STREAM_E_TAG.to_string(),
            ..MultipartStub::default()
        });
        let mut config = stub_endpoint_config(&addr);
        config.disable_additional_checksum_verify = true;
        let mut t = manager_with_full(
            config,
            None,
            None,
            None,
            create_pipeline_cancellation_token(),
            Box::new(NullSource),
        )
        .await;

        let reader = Box::new(std::io::Cursor::new(PART_DATA.to_vec()));
        let output = t
            .manager
            .upload_stream("target-bucket", "key", reader)
            .await
            .unwrap();
        assert_eq!(output.e_tag().unwrap(), PART_DATA_STREAM_E_TAG);
        assert!(!t.has_warning.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn upload_stream_part_failure_aborts_and_returns_the_error() {
        let addr = spawn_multipart_stub(MultipartStub {
            part_status: 500,
            ..MultipartStub::default()
        });
        let mut t = manager_with_full(
            stub_endpoint_config(&addr),
            None,
            None,
            None,
            create_pipeline_cancellation_token(),
            Box::new(NullSource),
        )
        .await;

        let reader = Box::new(std::io::Cursor::new(PART_DATA.to_vec()));
        let err = t
            .manager
            .upload_stream("target-bucket", "key", reader)
            .await
            .unwrap_err();
        assert!(
            format!("{err:#}").contains("upload_part() failed"),
            "unexpected error: {err:#}"
        );
    }

    #[tokio::test]
    async fn upload_stream_empty_reader_aborts_with_no_parts_error() {
        let addr = spawn_multipart_stub(MultipartStub::default());
        let mut t = manager_with_full(
            stub_endpoint_config(&addr),
            None,
            None,
            None,
            create_pipeline_cancellation_token(),
            Box::new(NullSource),
        )
        .await;

        let reader = Box::new(tokio::io::empty());
        let err = t
            .manager
            .upload_stream("target-bucket", "key", reader)
            .await
            .unwrap_err();
        assert!(
            format!("{err:#}").contains("no parts uploaded"),
            "unexpected error: {err:#}"
        );
    }

    #[tokio::test]
    async fn upload_stream_cancelled_before_parts_fails_with_cancelled() {
        let addr = spawn_multipart_stub(MultipartStub::default());
        let token = create_pipeline_cancellation_token();
        token.cancel();
        let mut t = manager_with_full(
            stub_endpoint_config(&addr),
            None,
            None,
            None,
            token,
            Box::new(NullSource),
        )
        .await;

        let reader = Box::new(std::io::Cursor::new(PART_DATA.to_vec()));
        let err = t
            .manager
            .upload_stream("target-bucket", "key", reader)
            .await
            .unwrap_err();
        assert_eq!(
            err.downcast_ref::<S3syncError>(),
            Some(&S3syncError::Cancelled)
        );
    }

    /// Reader that cancels the pipeline token while reporting EOF, like a
    /// Ctrl+C that kills the process feeding stdin.
    struct CancelAtEof {
        inner: std::io::Cursor<Vec<u8>>,
        token: PipelineCancellationToken,
    }

    impl tokio::io::AsyncRead for CancelAtEof {
        fn poll_read(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            let filled_before = buf.filled().len();
            let result = std::pin::Pin::new(&mut self.inner).poll_read(cx, buf);
            if buf.filled().len() == filled_before {
                self.token.cancel();
            }
            result
        }
    }

    // Every part uploaded, but the EOF came from a cancellation: the truncated
    // stream must not be committed, and a failing abort must not mask that.
    #[tokio::test]
    async fn upload_stream_cancelled_at_eof_aborts_instead_of_completing() {
        // Enable the abort-failure warning for this test's thread, discarding the output.
        let _tracing = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_max_level(tracing::Level::WARN)
                .with_writer(std::io::sink)
                .finish(),
        );
        let requests = Arc::new(Mutex::new(Vec::new()));
        let addr = spawn_multipart_stub(MultipartStub {
            complete_e_tag: PART_DATA_STREAM_E_TAG.to_string(),
            abort_status: 404,
            requests: requests.clone(),
            ..MultipartStub::default()
        });
        let token = create_pipeline_cancellation_token();
        let mut t = manager_with_full(
            stub_endpoint_config(&addr),
            None,
            None,
            None,
            token.clone(),
            Box::new(NullSource),
        )
        .await;

        let reader = Box::new(CancelAtEof {
            inner: std::io::Cursor::new(PART_DATA.to_vec()),
            token,
        });
        let err = t
            .manager
            .upload_stream("target-bucket", "key", reader)
            .await
            .unwrap_err();
        assert_eq!(
            err.downcast_ref::<S3syncError>(),
            Some(&S3syncError::Cancelled)
        );

        let requests = requests.lock().unwrap().clone();
        assert!(
            requests.iter().any(|request| request.starts_with("DELETE ")
                && request.contains("uploadId=cov-upload-id")),
            "AbortMultipartUpload was not sent: {requests:?}"
        );
        assert!(
            !requests
                .iter()
                .any(|request| request.starts_with("POST ") && request.contains("uploadId=")),
            "CompleteMultipartUpload must not be sent: {requests:?}"
        );
    }

    // Remote source with a multipart-style ETag + --disable-multipart-verify:
    // the ETag mismatch must be skipped, neither fatal nor a warning.
    #[tokio::test]
    async fn multipart_e_tag_mismatch_is_skipped_when_multipart_verify_disabled() {
        let addr = spawn_multipart_stub(MultipartStub::default());
        let mut config = stub_endpoint_config(&addr);
        config.disable_multipart_verify = true;
        config.disable_additional_checksum_verify = true;
        let mut t = manager_with_full(
            config,
            None,
            Some(8),
            None,
            create_pipeline_cancellation_token(),
            ranged_source(RangedMode::Normal),
        )
        .await;

        let output = t
            .manager
            .upload("target-bucket", "key", remote_first_chunk("\"cafe-2\""))
            .await
            .unwrap();
        assert_eq!(output.e_tag().unwrap(), "\"cov-complete-etag\"");
        assert!(!t.has_warning.load(Ordering::SeqCst));
    }

    // A versioned source: parts 2+ are fetched with ranged reads after the
    // first chunk, and each of them must name the version the first chunk came
    // from. Otherwise an overwrite of the source during the transfer would mix
    // two versions into one target object.
    #[tokio::test]
    async fn multipart_ranged_reads_request_the_first_chunk_version() {
        let addr = spawn_multipart_stub(MultipartStub::default());
        let mut config = stub_endpoint_config(&addr);
        config.disable_etag_verify = true;
        config.disable_additional_checksum_verify = true;
        let requested_version_ids = Arc::new(Mutex::new(Vec::new()));
        let source: Storage = Box::new(RangedSource {
            data: PART_DATA.to_vec(),
            mode: RangedMode::Normal,
            requested_version_ids: requested_version_ids.clone(),
        });
        let mut t = manager_with_full(
            config,
            None,
            Some(8),
            None,
            create_pipeline_cancellation_token(),
            source,
        )
        .await;

        let first_chunk = GetObjectOutput::builder()
            .content_length(4)
            .e_tag("\"cafe\"")
            .version_id("source-version-1")
            .body(ByteStream::from(PART_DATA[..4].to_vec()))
            .build();
        t.manager
            .upload("target-bucket", "key", first_chunk)
            .await
            .unwrap();

        assert_eq!(
            *requested_version_ids.lock().unwrap(),
            vec![Some("source-version-1".to_string())],
            "the single ranged read (part 2) must carry the source version id"
        );
    }

    // ---- HTTP 412 from a server-side copy gets an explanation ----

    fn server_side_copy_config(addr: &str) -> Config {
        let mut config = stub_endpoint_config(addr);
        config.server_side_copy = true;
        config
    }

    #[tokio::test]
    async fn copy_object_precondition_failed_reports_modified_source() {
        let addr = spawn_multipart_stub(MultipartStub {
            object_put_status: 412,
            ..MultipartStub::default()
        });
        let mut config = server_side_copy_config(&addr);
        // Keep the 4-byte object on the single-part (CopyObject) path.
        config.transfer_config.multipart_threshold = 8 * 1024 * 1024;
        let mut t = manager_with(config, None, Some(4)).await;

        let err = t
            .manager
            .upload("target-bucket", "key", remote_first_chunk("\"cafe\""))
            .await
            .unwrap_err();
        let message = format!("{err:#}");
        assert!(
            message.contains(
                "source object was modified during the transfer: key=source-key. \
                 nothing was copied; retry it."
            ),
            "unexpected error: {message}"
        );
    }

    // With --if-none-match the 412 has two possible causes, and S3 does not
    // say which; the message must not blame the source alone.
    #[tokio::test]
    async fn copy_object_precondition_failed_with_if_none_match_names_both_causes() {
        let addr = spawn_multipart_stub(MultipartStub {
            object_put_status: 412,
            ..MultipartStub::default()
        });
        let mut config = server_side_copy_config(&addr);
        config.transfer_config.multipart_threshold = 8 * 1024 * 1024;
        let mut t = manager_with(config, None, Some(4)).await;
        t.manager.if_none_match = Some("*".to_string());

        let err = t
            .manager
            .upload("target-bucket", "key", remote_first_chunk("\"cafe\""))
            .await
            .unwrap_err();
        let message = format!("{err:#}");
        assert!(
            message.contains("server-side copy precondition failed: key=key.")
                && message.contains("the target object already exists (--if-none-match)")
                && message.contains("the source object was modified during the transfer"),
            "unexpected error: {message}"
        );
    }

    // A non-412 CopyObject failure must not get the "source was modified" story.
    #[tokio::test]
    async fn copy_object_other_failure_gets_no_precondition_context() {
        let addr = spawn_multipart_stub(MultipartStub::default());
        let mut config = server_side_copy_config(&addr);
        config.transfer_config.multipart_threshold = 8 * 1024 * 1024;
        let mut t = manager_with(config, None, Some(4)).await;

        let err = t
            .manager
            .upload("target-bucket", "key", remote_first_chunk("\"cafe\""))
            .await
            .unwrap_err();
        // The failure must be the stub's HTTP 400 answer, not a dispatch failure.
        let debug_message = format!("{err:?}");
        assert!(
            debug_message.contains("StubObjectPutError"),
            "expected the stub's HTTP 400 response: {debug_message}"
        );
        let message = format!("{err:#}");
        assert!(
            !message.contains("was modified during the transfer"),
            "unexpected error: {message}"
        );
    }

    #[tokio::test]
    async fn upload_part_copy_precondition_failed_reports_modified_source() {
        let addr = spawn_multipart_stub(MultipartStub {
            part_status: 412,
            ..MultipartStub::default()
        });
        let mut t = manager_with(server_side_copy_config(&addr), None, Some(8)).await;

        let err = t
            .manager
            .upload("target-bucket", "key", remote_first_chunk("\"cafe-2\""))
            .await
            .unwrap_err();
        let message = format!("{err:#}");
        assert!(
            message.contains(
                "source object was modified during the transfer: key=source-key, part_number="
            ) && message.contains("the server-side copy was stopped"),
            "unexpected error: {message}"
        );
    }

    #[tokio::test]
    async fn auto_chunksize_upload_part_copy_precondition_failed_reports_modified_source() {
        let addr = spawn_multipart_stub(MultipartStub {
            part_status: 412,
            ..MultipartStub::default()
        });
        let (mut config, parts) = auto_chunksize_config(&addr);
        config.server_side_copy = true;
        let mut t = manager_with(config, Some(parts), Some(8)).await;

        let err = t
            .manager
            .upload("target-bucket", "key", remote_first_chunk("\"cafe-2\""))
            .await
            .unwrap_err();
        let message = format!("{err:#}");
        assert!(
            message.contains(
                "source object was modified during the transfer: key=source-key, part_number="
            ) && message.contains("the server-side copy was stopped"),
            "unexpected error: {message}"
        );
    }

    // ---- A Requester Pays source and the server-side copy requests ----
    //
    // CopyObject and UploadPartCopy are sent to the target, but S3 reads the
    // source on their behalf: without `x-amz-request-payer` a Requester Pays
    // source bucket answers 403, although the source HEAD succeeded.

    /// `x-amz-request-payer` of every recorded request that names a copy source.
    fn copy_request_payers(recorded: &RecordedRequests) -> Vec<Option<String>> {
        recorded
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, headers)| {
                headers
                    .iter()
                    .any(|header| header.starts_with("x-amz-copy-source: "))
            })
            .map(|(_, headers)| request_payer_header(headers))
            .collect()
    }

    fn request_payer_header(headers: &[String]) -> Option<String> {
        headers.iter().find_map(|header| {
            header
                .strip_prefix("x-amz-request-payer: ")
                .map(str::to_string)
        })
    }

    /// Every UploadPartCopy sent must acknowledge the charge, and at least one
    /// must have been sent. (How many are sent before the first failure stops
    /// the rest is a race.)
    fn assert_part_copies_carry_requester(recorded: &RecordedRequests) {
        let payers = copy_request_payers(recorded);
        assert!(!payers.is_empty(), "no UploadPartCopy was sent");
        assert!(
            payers
                .iter()
                .all(|payer| payer.as_deref() == Some("requester")),
            "UploadPartCopy without x-amz-request-payer: {payers:?}"
        );
    }

    /// `--source-request-payer` says nothing about the target bucket, so the
    /// request that only touches the target must not carry it.
    fn assert_create_multipart_upload_has_no_payer(recorded: &RecordedRequests) {
        let recorded = recorded.lock().unwrap();
        let creates: Vec<_> = recorded
            .iter()
            .filter(|(line, _)| line.starts_with("POST ") && line.contains("uploads"))
            .collect();
        assert_eq!(creates.len(), 1, "{recorded:?}");
        assert_eq!(request_payer_header(&creates[0].1), None, "{creates:?}");
    }

    /// One CopyObject of the 4-byte object, answered with the stub's HTTP 400.
    async fn copy_object_request_payers(
        source_request_payer: bool,
        target_request_payer: Option<RequestPayer>,
    ) -> Vec<Option<String>> {
        let stub = MultipartStub::default();
        let recorded = stub.request_headers.clone();
        let addr = spawn_multipart_stub(stub);
        let mut config = server_side_copy_config(&addr);
        // Keep the 4-byte object on the single-part (CopyObject) path.
        config.transfer_config.multipart_threshold = 8 * 1024 * 1024;
        config.source_request_payer = source_request_payer;
        let mut t = manager_with(config, None, Some(4)).await;
        t.manager.request_payer = target_request_payer;

        let _ = t
            .manager
            .upload("target-bucket", "key", remote_first_chunk("\"cafe\""))
            .await
            .unwrap_err();

        copy_request_payers(&recorded)
    }

    #[tokio::test]
    async fn copy_object_sends_request_payer_for_a_requester_pays_source() {
        assert_eq!(
            copy_object_request_payers(true, None).await,
            vec![Some("requester".to_string())]
        );
    }

    #[tokio::test]
    async fn copy_object_keeps_the_target_request_payer() {
        assert_eq!(
            copy_object_request_payers(false, Some(RequestPayer::Requester)).await,
            vec![Some("requester".to_string())]
        );
    }

    #[tokio::test]
    async fn copy_object_sends_no_request_payer_unless_asked() {
        assert_eq!(copy_object_request_payers(false, None).await, vec![None]);
    }

    #[tokio::test]
    async fn upload_part_copy_sends_request_payer_for_a_requester_pays_source() {
        let stub = MultipartStub {
            part_status: 412,
            ..MultipartStub::default()
        };
        let recorded = stub.request_headers.clone();
        let addr = spawn_multipart_stub(stub);
        let mut config = server_side_copy_config(&addr);
        config.source_request_payer = true;
        let mut t = manager_with(config, None, Some(8)).await;

        let _ = t
            .manager
            .upload("target-bucket", "key", remote_first_chunk("\"cafe-2\""))
            .await
            .unwrap_err();

        assert_part_copies_carry_requester(&recorded);
        assert_create_multipart_upload_has_no_payer(&recorded);
    }

    #[tokio::test]
    async fn auto_chunksize_upload_part_copy_sends_request_payer_for_a_requester_pays_source() {
        let stub = MultipartStub {
            part_status: 412,
            ..MultipartStub::default()
        };
        let recorded = stub.request_headers.clone();
        let addr = spawn_multipart_stub(stub);
        let (mut config, parts) = auto_chunksize_config(&addr);
        config.server_side_copy = true;
        config.source_request_payer = true;
        let mut t = manager_with(config, Some(parts), Some(8)).await;

        let _ = t
            .manager
            .upload("target-bucket", "key", remote_first_chunk("\"cafe-2\""))
            .await
            .unwrap_err();

        assert_part_copies_carry_requester(&recorded);
        assert_create_multipart_upload_has_no_payer(&recorded);
    }

    // ------------------------------------------------------------------
    // S3 allows at most 10,000 parts per multipart upload.
    // ------------------------------------------------------------------

    fn part_upload_requests(requests: &Arc<Mutex<Vec<String>>>) -> Vec<String> {
        requests
            .lock()
            .unwrap()
            .iter()
            .filter(|request| request.contains("partNumber="))
            .cloned()
            .collect()
    }

    #[tokio::test]
    async fn upload_needing_more_than_10000_parts_is_rejected_before_any_request() {
        let stub = MultipartStub::default();
        let requests = stub.requests.clone();
        let addr = spawn_multipart_stub(stub);
        // 4-byte parts: 40,004 bytes are 10,001 parts.
        let mut t = manager_with_full(
            stub_endpoint_config(&addr),
            None,
            Some(40_004),
            None,
            create_pipeline_cancellation_token(),
            ranged_source(RangedMode::Normal),
        )
        .await;

        let err = t
            .manager
            .upload("target-bucket", "key", remote_first_chunk("\"cafe-2\""))
            .await
            .unwrap_err();

        assert!(
            format!("{err:#}").contains("--multipart-chunksize"),
            "the error must say how to make the upload fit: {err:#}"
        );
        assert_eq!(
            *requests.lock().unwrap(),
            Vec::<String>::new(),
            "nothing may be sent for an upload that cannot complete"
        );
    }

    #[tokio::test]
    async fn upload_of_exactly_10000_parts_is_not_rejected_by_the_part_limit() {
        let mut config = dead_endpoint_config();
        config.transfer_config.multipart_threshold = 4;
        config.transfer_config.multipart_chunksize = 4;
        let mut t = manager_with(config, None, Some(40_000)).await;

        let err = t
            .manager
            .upload("target-bucket", "key", small_body_chunk())
            .await
            .unwrap_err();

        assert!(
            format!("{err:#}").contains("create_multipart_upload"),
            "expected the upload to get as far as the endpoint: {err:#}"
        );
    }

    #[tokio::test]
    async fn upload_stream_stops_with_an_error_instead_of_sending_part_10001() {
        let stub = MultipartStub::default();
        let requests = stub.requests.clone();
        let addr = spawn_multipart_stub(stub);
        let mut t = manager_with_full(
            stub_endpoint_config(&addr),
            None,
            None,
            None,
            create_pipeline_cancellation_token(),
            Box::new(NullSource),
        )
        .await;

        // 4-byte parts: 10,000 full parts and one more.
        let reader = Box::new(std::io::Cursor::new(vec![7u8; 40_004]));
        let err = t
            .manager
            .upload_stream("target-bucket", "key", reader)
            .await
            .unwrap_err();

        assert!(
            format!("{err:#}").contains("--multipart-chunksize"),
            "the error must say how to make the upload fit: {err:#}"
        );
        let requests = requests.lock().unwrap().clone();
        assert!(
            !requests
                .iter()
                .any(|request| request.contains("partNumber=10001")),
            "part 10001 must never be sent"
        );
        assert!(
            requests
                .iter()
                .any(|request| request.starts_with("DELETE ")),
            "the multipart upload must be aborted"
        );
    }

    // ------------------------------------------------------------------
    // A failed part ends the transfer; the remaining parts are not attempted.
    // ------------------------------------------------------------------

    /// 1,000 4-byte parts. Without an early stop every one of them is sent.
    const MANY_PARTS_SIZE: usize = 4_000;
    /// Parts already in flight when the first failure is seen may still be
    /// sent, so the bound is loose; it only has to be far below 1,000.
    const MAX_PARTS_AFTER_FAILURE: usize = 200;

    #[tokio::test]
    async fn upload_stream_stops_reading_after_a_part_fails() {
        let stub = MultipartStub {
            part_status: 500,
            ..MultipartStub::default()
        };
        let requests = stub.requests.clone();
        let addr = spawn_multipart_stub(stub);
        let mut t = manager_with_full(
            stub_endpoint_config(&addr),
            None,
            None,
            None,
            create_pipeline_cancellation_token(),
            Box::new(NullSource),
        )
        .await;

        let reader = Box::new(std::io::Cursor::new(vec![7u8; MANY_PARTS_SIZE]));
        let err = t
            .manager
            .upload_stream("target-bucket", "key", reader)
            .await
            .unwrap_err();

        assert!(
            format!("{err:#}").contains("upload_part() failed"),
            "unexpected error: {err:#}"
        );
        let sent = part_upload_requests(&requests).len();
        assert!(
            sent < MAX_PARTS_AFTER_FAILURE,
            "{sent} parts were sent although the first one failed"
        );
    }

    /// Reader that supplies its data and then stays pending, like stdin whose
    /// producer has stalled with the pipe still open.
    struct PendingAfterData {
        inner: std::io::Cursor<Vec<u8>>,
    }

    impl tokio::io::AsyncRead for PendingAfterData {
        fn poll_read(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            if self.inner.position() as usize >= self.inner.get_ref().len() {
                return std::task::Poll::Pending;
            }
            std::pin::Pin::new(&mut self.inner).poll_read(cx, buf)
        }
    }

    // The failure of a part must end the upload even when the next read of
    // the stream never returns.
    #[tokio::test]
    async fn upload_stream_fails_when_a_part_fails_while_the_next_read_is_pending() {
        let stub = MultipartStub {
            part_status: 500,
            ..MultipartStub::default()
        };
        let requests = stub.requests.clone();
        let addr = spawn_multipart_stub(stub);
        let mut t = manager_with_full(
            stub_endpoint_config(&addr),
            None,
            None,
            None,
            create_pipeline_cancellation_token(),
            Box::new(NullSource),
        )
        .await;

        // One full 4-byte part, then nothing more and no EOF.
        let reader = Box::new(PendingAfterData {
            inner: std::io::Cursor::new(b"aaaa".to_vec()),
        });
        let err = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            t.manager.upload_stream("target-bucket", "key", reader),
        )
        .await
        .expect("the upload must not wait for the stream after a part has failed")
        .unwrap_err();

        assert!(
            format!("{err:#}").contains("upload_part() failed"),
            "unexpected error: {err:#}"
        );
        let requests = requests.lock().unwrap().clone();
        assert!(
            requests
                .iter()
                .any(|request| request.starts_with("DELETE ")),
            "the multipart upload must be aborted: {requests:?}"
        );
    }

    // One byte after part 10,000 already proves that the stream is too large, so
    // the error must not wait for a producer that sends less than a part and stalls.
    #[tokio::test]
    async fn upload_stream_reports_the_part_limit_without_waiting_for_a_whole_part() {
        let stub = MultipartStub::default();
        let requests = stub.requests.clone();
        let addr = spawn_multipart_stub(stub);
        let mut t = manager_with_full(
            stub_endpoint_config(&addr),
            None,
            None,
            None,
            create_pipeline_cancellation_token(),
            Box::new(NullSource),
        )
        .await;

        // 4-byte parts: 10,000 full parts, one more byte, then nothing more and no EOF.
        let reader = Box::new(PendingAfterData {
            inner: std::io::Cursor::new(vec![7u8; 40_001]),
        });
        let err = tokio::time::timeout(
            std::time::Duration::from_secs(60),
            t.manager.upload_stream("target-bucket", "key", reader),
        )
        .await
        .expect("the part limit must be reported as soon as one more byte arrives")
        .unwrap_err();

        assert!(
            format!("{err:#}").contains("--multipart-chunksize"),
            "unexpected error: {err:#}"
        );
        let requests = requests.lock().unwrap().clone();
        assert!(
            !requests
                .iter()
                .any(|request| request.contains("partNumber=10001")),
            "part 10001 must never be sent"
        );
        assert!(
            requests
                .iter()
                .any(|request| request.starts_with("DELETE ")),
            "the multipart upload must be aborted"
        );
    }

    // A stream of exactly 10,000 parts is within the limit: the probe for one
    // more byte sees EOF and the upload is completed.
    #[tokio::test]
    async fn upload_stream_of_exactly_10000_parts_is_not_rejected() {
        let stub = MultipartStub::default();
        let requests = stub.requests.clone();
        let addr = spawn_multipart_stub(stub);
        let mut config = stub_endpoint_config(&addr);
        config.disable_etag_verify = true;
        let mut t = manager_with_full(
            config,
            None,
            None,
            None,
            create_pipeline_cancellation_token(),
            Box::new(NullSource),
        )
        .await;

        let reader = Box::new(std::io::Cursor::new(vec![7u8; 40_000]));
        t.manager
            .upload_stream("target-bucket", "key", reader)
            .await
            .unwrap();

        let requests = requests.lock().unwrap().clone();
        assert!(
            requests
                .iter()
                .any(|request| request.contains("partNumber=10000&")),
            "part 10000 must be sent"
        );
        assert!(
            !requests
                .iter()
                .any(|request| request.starts_with("DELETE ")),
            "the multipart upload must not be aborted"
        );
    }

    // ------------------------------------------------------------------
    // A cancellation that arrives while the part loop waits for an upload
    // permit must not start another part.
    // ------------------------------------------------------------------

    /// Holds every upload permit until the multipart upload has been created
    /// (so the part loop is waiting for a permit), then cancels the pipeline
    /// and frees the permits.
    async fn cancel_while_the_part_loop_waits_for_a_permit(
        config: &Config,
        token: PipelineCancellationToken,
        requests: Arc<Mutex<Vec<String>>>,
    ) {
        let semaphore = config
            .target_client_config
            .as_ref()
            .unwrap()
            .parallel_upload_semaphore
            .clone();
        let all_permits = semaphore.available_permits() as u32;
        let permits = semaphore.acquire_many_owned(all_permits).await.unwrap();

        let multipart_upload_created = |requests: &Arc<Mutex<Vec<String>>>| {
            requests
                .lock()
                .unwrap()
                .iter()
                .any(|request| request.starts_with("POST ") && request.contains("uploads"))
        };
        while !multipart_upload_created(&requests) {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        // Give the part loop time to reach the permit.
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;

        token.cancel();
        drop(permits);
    }

    fn assert_cancelled_before_any_part(
        result: Result<PutObjectOutput>,
        requests: &Arc<Mutex<Vec<String>>>,
    ) {
        let err = result.unwrap_err();
        assert_eq!(
            err.downcast_ref::<S3syncError>(),
            Some(&S3syncError::Cancelled)
        );
        let sent = part_upload_requests(requests);
        assert!(
            sent.is_empty(),
            "a part was started after the cancellation: {sent:?}"
        );
    }

    #[tokio::test]
    async fn upload_stream_cancelled_while_waiting_for_a_permit_starts_no_part() {
        let stub = MultipartStub::default();
        let requests = stub.requests.clone();
        let addr = spawn_multipart_stub(stub);
        let config = stub_endpoint_config(&addr);
        let token = create_pipeline_cancellation_token();
        let mut t = manager_with_full(
            config.clone(),
            None,
            None,
            None,
            token.clone(),
            Box::new(NullSource),
        )
        .await;

        // A single short part: it is the last one, so no later iteration of the
        // part loop gets to see the cancellation.
        let reader = Box::new(std::io::Cursor::new(b"aaa".to_vec()));
        let (_, result) = tokio::time::timeout(std::time::Duration::from_secs(30), async {
            tokio::join!(
                cancel_while_the_part_loop_waits_for_a_permit(&config, token, requests.clone()),
                t.manager.upload_stream("target-bucket", "key", reader),
            )
        })
        .await
        .expect("the upload did not finish");

        assert_cancelled_before_any_part(result, &requests);
    }

    #[tokio::test]
    async fn multipart_upload_cancelled_while_waiting_for_a_permit_starts_no_part() {
        let stub = MultipartStub::default();
        let requests = stub.requests.clone();
        let addr = spawn_multipart_stub(stub);
        let config = stub_endpoint_config(&addr);
        let token = create_pipeline_cancellation_token();
        // A 4-byte object is a single part: the last one.
        let mut t = manager_with_full(
            config.clone(),
            None,
            Some(4),
            None,
            token.clone(),
            ranged_source(RangedMode::Normal),
        )
        .await;

        let (_, result) = tokio::time::timeout(std::time::Duration::from_secs(30), async {
            tokio::join!(
                cancel_while_the_part_loop_waits_for_a_permit(&config, token, requests.clone()),
                t.manager
                    .upload("target-bucket", "key", remote_first_chunk("\"cafe-1\"")),
            )
        })
        .await
        .expect("the upload did not finish");

        assert_cancelled_before_any_part(result, &requests);
    }

    #[tokio::test]
    async fn auto_chunksize_upload_cancelled_while_waiting_for_a_permit_starts_no_part() {
        let stub = MultipartStub::default();
        let requests = stub.requests.clone();
        let addr = spawn_multipart_stub(stub);
        let mut config = stub_endpoint_config(&addr);
        config.transfer_config.auto_chunksize = true;
        let token = create_pipeline_cancellation_token();
        // A 4-byte object with one source part is a single part: the last one.
        let mut t = manager_with_full(
            config.clone(),
            Some(vec![ObjectPart::builder().size(4).build()]),
            Some(4),
            None,
            token.clone(),
            ranged_source(RangedMode::Normal),
        )
        .await;

        let (_, result) = tokio::time::timeout(std::time::Duration::from_secs(30), async {
            tokio::join!(
                cancel_while_the_part_loop_waits_for_a_permit(&config, token, requests.clone()),
                t.manager
                    .upload("target-bucket", "key", remote_first_chunk("\"cafe-1\"")),
            )
        })
        .await
        .expect("the upload did not finish");

        assert_cancelled_before_any_part(result, &requests);
    }

    #[tokio::test]
    async fn multipart_upload_stops_spawning_parts_after_a_part_fails() {
        let stub = MultipartStub {
            part_status: 500,
            ..MultipartStub::default()
        };
        let requests = stub.requests.clone();
        let addr = spawn_multipart_stub(stub);
        let mut t = manager_with_full(
            stub_endpoint_config(&addr),
            None,
            Some(MANY_PARTS_SIZE as u64),
            None,
            create_pipeline_cancellation_token(),
            Box::new(RangedSource {
                data: vec![7u8; MANY_PARTS_SIZE],
                mode: RangedMode::Normal,
                requested_version_ids: Arc::new(Mutex::new(Vec::new())),
            }),
        )
        .await;

        let err = t
            .manager
            .upload("target-bucket", "key", remote_first_chunk("\"cafe-1000\""))
            .await
            .unwrap_err();

        assert!(
            format!("{err:#}").contains("upload_part() failed"),
            "unexpected error: {err:#}"
        );
        let sent = part_upload_requests(&requests).len();
        assert!(
            sent < MAX_PARTS_AFTER_FAILURE,
            "{sent} parts were sent although the first one failed"
        );
    }

    #[tokio::test]
    async fn auto_chunksize_upload_stops_spawning_parts_after_a_part_fails() {
        let stub = MultipartStub {
            part_status: 500,
            ..MultipartStub::default()
        };
        let requests = stub.requests.clone();
        let addr = spawn_multipart_stub(stub);
        let mut config = stub_endpoint_config(&addr);
        config.transfer_config.auto_chunksize = true;
        let parts = (0..MANY_PARTS_SIZE / 4)
            .map(|_| ObjectPart::builder().size(4).build())
            .collect();
        let mut t = manager_with_full(
            config,
            Some(parts),
            Some(MANY_PARTS_SIZE as u64),
            None,
            create_pipeline_cancellation_token(),
            Box::new(RangedSource {
                data: vec![7u8; MANY_PARTS_SIZE],
                mode: RangedMode::Normal,
                requested_version_ids: Arc::new(Mutex::new(Vec::new())),
            }),
        )
        .await;

        let err = t
            .manager
            .upload("target-bucket", "key", remote_first_chunk("\"cafe-1000\""))
            .await
            .unwrap_err();

        assert!(
            format!("{err:#}").contains("upload_part() failed"),
            "unexpected error: {err:#}"
        );
        let sent = part_upload_requests(&requests).len();
        assert!(
            sent < MAX_PARTS_AFTER_FAILURE,
            "{sent} parts were sent although the first one failed"
        );
    }

    // ------------------------------------------------------------------
    // The source's storage class is only carried over between buckets of
    // the same type: a general purpose bucket rejects EXPRESS_ONEZONE, and
    // a directory bucket rejects the general purpose classes.
    // ------------------------------------------------------------------

    async fn manager_for_express_onezone_target(config: Config) -> TestManager {
        let client = Arc::new(
            config
                .target_client_config
                .clone()
                .unwrap()
                .create_client()
                .await,
        );
        let (stats_sender, stats_receiver) = async_channel::unbounded();
        let has_warning = Arc::new(AtomicBool::new(false));
        TestManager {
            manager: UploadManager::new(
                client,
                config,
                None,
                create_pipeline_cancellation_token(),
                stats_sender,
                None,
                None,
                true,
                Box::new(NullSource),
                "source-key".to_string(),
                Some(4),
                None,
                None,
                has_warning.clone(),
            ),
            stats_receiver,
            has_warning,
        }
    }

    fn chunk_with_storage_class(storage_class: StorageClass) -> GetObjectOutput {
        GetObjectOutput::builder()
            .content_length(4)
            .storage_class(storage_class)
            .body(ByteStream::from(b"data".to_vec()))
            .build()
    }

    fn storage_class_headers(recorded: &Arc<Mutex<Vec<String>>>) -> Vec<String> {
        let headers = recorded.lock().unwrap().clone();
        assert!(
            headers
                .iter()
                .any(|header| header.starts_with("request-line: ")),
            "no request reached the endpoint"
        );
        headers
            .into_iter()
            .filter(|header| header.starts_with("x-amz-storage-class:"))
            .collect()
    }

    /// Below the threshold for a PutObject, at it for a CreateMultipartUpload.
    fn storage_class_config(addr: &str, multipart: bool) -> Config {
        let mut config = stub_endpoint_config(addr);
        config.transfer_config.multipart_threshold = if multipart { 4 } else { 8 * 1024 * 1024 };
        config
    }

    #[tokio::test]
    async fn express_onezone_source_class_is_not_sent_to_a_general_purpose_bucket() {
        for multipart in [false, true] {
            let (addr, recorded) = spawn_header_recording_stub();
            let mut t = manager_with(storage_class_config(&addr, multipart), None, Some(4)).await;

            let _ = t
                .manager
                .upload(
                    "target-bucket",
                    "key",
                    chunk_with_storage_class(StorageClass::ExpressOnezone),
                )
                .await
                .unwrap_err();

            assert_eq!(
                storage_class_headers(&recorded),
                Vec::<String>::new(),
                "multipart = {multipart}"
            );
        }
    }

    #[tokio::test]
    async fn general_purpose_source_class_is_not_sent_to_a_directory_bucket() {
        for multipart in [false, true] {
            let (addr, recorded) = spawn_header_recording_stub();
            let mut t =
                manager_for_express_onezone_target(storage_class_config(&addr, multipart)).await;

            let _ = t
                .manager
                .upload(
                    "target-bucket",
                    "key",
                    chunk_with_storage_class(StorageClass::StandardIa),
                )
                .await
                .unwrap_err();

            assert_eq!(
                storage_class_headers(&recorded),
                Vec::<String>::new(),
                "multipart = {multipart}"
            );
        }
    }

    #[tokio::test]
    async fn source_class_is_kept_between_buckets_of_the_same_type() {
        for multipart in [false, true] {
            let (addr, recorded) = spawn_header_recording_stub();
            let mut t = manager_with(storage_class_config(&addr, multipart), None, Some(4)).await;
            let _ = t
                .manager
                .upload(
                    "target-bucket",
                    "key",
                    chunk_with_storage_class(StorageClass::StandardIa),
                )
                .await
                .unwrap_err();
            assert_eq!(
                storage_class_headers(&recorded),
                vec!["x-amz-storage-class: STANDARD_IA"],
                "general purpose to general purpose, multipart = {multipart}"
            );

            let (addr, recorded) = spawn_header_recording_stub();
            let mut t =
                manager_for_express_onezone_target(storage_class_config(&addr, multipart)).await;
            let _ = t
                .manager
                .upload(
                    "target-bucket",
                    "key",
                    chunk_with_storage_class(StorageClass::ExpressOnezone),
                )
                .await
                .unwrap_err();
            assert_eq!(
                storage_class_headers(&recorded),
                vec!["x-amz-storage-class: EXPRESS_ONEZONE"],
                "directory to directory, multipart = {multipart}"
            );
        }
    }

    #[tokio::test]
    async fn configured_storage_class_is_always_sent() {
        for multipart in [false, true] {
            let (addr, recorded) = spawn_header_recording_stub();
            let mut config = storage_class_config(&addr, multipart);
            config.storage_class = Some(StorageClass::Standard);
            let mut t = manager_with(config, None, Some(4)).await;

            let _ = t
                .manager
                .upload(
                    "target-bucket",
                    "key",
                    chunk_with_storage_class(StorageClass::ExpressOnezone),
                )
                .await
                .unwrap_err();

            assert_eq!(
                storage_class_headers(&recorded),
                vec!["x-amz-storage-class: STANDARD"],
                "multipart = {multipart}"
            );
        }
    }
}
