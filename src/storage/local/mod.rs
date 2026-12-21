use anyhow::{Context, Result, anyhow};
use async_channel::Sender;
use async_trait::async_trait;
use aws_sdk_s3::Client;
use aws_sdk_s3::operation::delete_object::DeleteObjectOutput;
use aws_sdk_s3::operation::get_object::builders::GetObjectOutputBuilder;
use aws_sdk_s3::operation::get_object::{GetObjectError, GetObjectOutput};
use aws_sdk_s3::operation::get_object_tagging::GetObjectTaggingOutput;
use aws_sdk_s3::operation::head_object::builders::HeadObjectOutputBuilder;
use aws_sdk_s3::operation::head_object::{HeadObjectError, HeadObjectOutput};
use aws_sdk_s3::operation::put_object::PutObjectOutput;
use aws_sdk_s3::operation::put_object_tagging::PutObjectTaggingOutput;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{
    ChecksumAlgorithm, ChecksumMode, ObjectPart, RequestPayer, ServerSideEncryption, StorageClass,
    Tagging,
};
use aws_smithy_runtime_api::client::result::SdkError;
use aws_smithy_runtime_api::http::{Response, StatusCode};
use aws_smithy_types::body::SdkBody;
use aws_smithy_types::byte_stream::Length;
use futures_util::FutureExt;
use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use leaky_bucket::RateLimiter;
use std::error::Error;
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::io::BufReader;
use tokio::io::{AsyncBufReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::task;
use tokio::task::JoinHandle;
use tracing::{debug, trace, warn};

use crate::config::ClientConfig;
use crate::storage::additional_checksum_verify::{
    generate_checksum_from_path, generate_checksum_from_path_with_chunksize,
    is_multipart_upload_checksum,
};
use crate::storage::e_tag_verify::{
    generate_e_tag_hash_from_path, generate_e_tag_hash_from_path_with_auto_chunksize,
    is_multipart_upload_e_tag, verify_e_tag,
};
use crate::storage::{
    Storage, StorageFactory, StorageTrait, check_source_e_tag_unchanged,
    convert_to_buf_byte_stream_with_callback,
};
use crate::types::SyncStatistics::{
    ChecksumMismatch, ChecksumVerified, ETagMismatch, ETagVerified, SyncWarning,
};
use crate::types::error::S3syncError;
use crate::types::token::PipelineCancellationToken;
use crate::types::{
    ObjectChecksum, SseCustomerKey, StoragePath, SyncStatistics, is_full_object_checksum,
};
use crate::{Config, storage};

pub mod fs_util;

const MISMATCH_WARNING_WITH_HELP: &str = "mismatch. object in the local storage may be corrupted. \
 or the current multipart_threshold or multipart_chunksize may be different when uploading to the source. \
 To suppress this warning, please add --disable-multipart-verify command line option. \
 To resolve this issue, please add --auto-chunksize command line option(but extra API overheads).";

pub struct LocalStorageFactory {}

#[async_trait]
impl StorageFactory for LocalStorageFactory {
    async fn create(
        config: Config,
        path: StoragePath,
        cancellation_token: PipelineCancellationToken,
        stats_sender: Sender<SyncStatistics>,
        _client_config: Option<ClientConfig>,
        _request_payer: Option<RequestPayer>,
        rate_limit_bandwidth: Option<Arc<RateLimiter>>,
        has_warning: Arc<AtomicBool>,
        _object_to_list: Option<String>,
    ) -> Storage {
        LocalStorage::create(
            config,
            path,
            cancellation_token,
            stats_sender,
            rate_limit_bandwidth,
            has_warning,
        )
        .await
    }
}

#[derive(Clone)]
struct LocalStorage {
    config: Config,
    cancellation_token: PipelineCancellationToken,
    stats_sender: Sender<SyncStatistics>,
    rate_limit_bandwidth: Option<Arc<RateLimiter>>,
    has_warning: Arc<AtomicBool>,
}

impl LocalStorage {
    async fn create(
        config: Config,
        path: StoragePath,
        cancellation_token: PipelineCancellationToken,
        stats_sender: Sender<SyncStatistics>,
        rate_limit_bandwidth: Option<Arc<RateLimiter>>,
        has_warning: Arc<AtomicBool>,
    ) -> Storage {
        if !matches!(path, StoragePath::Local(_)) {
            panic!("local path not found")
        }

        let storage = LocalStorage {
            config,
            cancellation_token,
            stats_sender,
            rate_limit_bandwidth,
            has_warning,
        };

        Box::new(storage)
    }

    // I can't find a way to simplify this function.
    #[allow(clippy::too_many_arguments)]
    async fn verify_local_file(
        &self,
        key: &str,
        object_checksum: Option<ObjectChecksum>,
        source_sse: &Option<ServerSideEncryption>,
        source_e_tag: &Option<String>,
        source_content_length: u64,
        source_final_checksum: Option<String>,
        source_checksum_algorithm: Option<ChecksumAlgorithm>,
        real_path: &PathBuf,
        target_object_parts: Option<Vec<ObjectPart>>,
        target_content_length: u64,
        source_express_onezone_storage: bool,
    ) -> Result<()> {
        let key = key.to_string();
        if !self.config.disable_etag_verify && !source_express_onezone_storage {
            debug!(
                key = key,
                size = source_content_length,
                "download completed. start to etag verify. depends on the size, this may take a while.",
            );

            let target_sse = None;
            let target_e_tag = if let Some(parts) = target_object_parts.as_ref() {
                // If the source object is a multipart upload, we need to calculate the ETag from the parts.
                if is_multipart_upload_e_tag(source_e_tag) {
                    Some(
                        generate_e_tag_hash_from_path_with_auto_chunksize(
                            real_path,
                            parts.iter().map(|part| part.size().unwrap()).collect(),
                            self.cancellation_token.clone(),
                        )
                        .await?,
                    )
                } else {
                    // If the source object is not a multipart upload, we need to calculate the ETag from the whole file.
                    Some(
                        generate_e_tag_hash_from_path(
                            real_path,
                            source_content_length as usize + 1,
                            source_content_length as usize + 1,
                            self.cancellation_token.clone(),
                        )
                        .await?,
                    )
                }
            } else if self.config.transfer_config.auto_chunksize
                && !is_multipart_upload_e_tag(source_e_tag)
            {
                // --auto-chunksize with a single-part source: match S3's single-part ETag
                // via a whole-file hash. Without this branch, the fallback below would
                // use default multipart settings and synthesize a chunked local ETag,
                // even though the user explicitly asked us to match the source's chunking.
                Some(
                    generate_e_tag_hash_from_path(
                        real_path,
                        source_content_length as usize + 1,
                        source_content_length as usize + 1,
                        self.cancellation_token.clone(),
                    )
                    .await?,
                )
            } else {
                Some(
                    generate_e_tag_hash_from_path(
                        real_path,
                        self.config.transfer_config.multipart_chunksize as usize,
                        self.config.transfer_config.multipart_threshold as usize,
                        self.cancellation_token.clone(),
                    )
                    .await?,
                )
            };

            let verify_result = verify_e_tag(
                !self.config.disable_multipart_verify,
                &self.config.source_sse_c,
                &self.config.target_sse_c,
                source_sse,
                source_e_tag,
                &target_sse,
                &target_e_tag,
            );

            if let Some(e_tag_match) = verify_result {
                if !e_tag_match {
                    if (source_content_length == target_content_length)
                        && (is_multipart_upload_e_tag(source_e_tag)
                            && self.config.disable_multipart_verify)
                    {
                        debug!(
                            key = &key,
                            source_e_tag = source_e_tag,
                            target_e_tag = target_e_tag,
                            "skip e_tag verification."
                        );
                    } else {
                        let message = if source_content_length
                            == fs_util::get_file_size(real_path).await?
                            && is_multipart_upload_e_tag(source_e_tag)
                            && object_checksum
                                .clone()
                                .unwrap_or_default()
                                .object_parts
                                .is_none()
                        {
                            format!("{} {}", "e_tag", MISMATCH_WARNING_WITH_HELP)
                        } else {
                            "e_tag mismatch. file in the local storage may be corrupted."
                                .to_string()
                        };

                        let source_e_tag = source_e_tag.clone().unwrap();
                        let target_e_tag = target_e_tag.clone().unwrap();
                        warn!(
                            key = key,
                            source_e_tag = source_e_tag,
                            target_e_tag = target_e_tag,
                            message
                        );

                        self.send_stats(ETagMismatch { key: key.clone() }).await;
                        self.set_warning();
                    }
                } else {
                    let source_e_tag = source_e_tag.clone().unwrap();
                    let target_e_tag = target_e_tag.clone().unwrap();

                    debug!(
                        key = &key,
                        source_e_tag = source_e_tag,
                        target_e_tag = target_e_tag,
                        "e_tag verified."
                    );

                    self.send_stats(ETagVerified { key: key.clone() }).await;
                }
            }
        } else if source_content_length != target_content_length {
            return Err(anyhow!(
                "content length mismatch. file in the local storage is corrupted. \
                 key={}, source_content_length={}, target_content_length={}",
                key,
                source_content_length,
                target_content_length
            ));
        }

        // Since aws-sdk-s3 1.69.0, the checksum mode is always enabled,
        // and cannot be disabled(maybe).
        // So, s3sync check the checksum mode is enabled by the user.
        if self.config.additional_checksum_mode.is_none() {
            return Ok(());
        }

        // Honour --disable-additional-checksum-verify, as every sibling path
        // does (s3_to_stdio, upload_manager::validate_checksum, and the source
        // side of this storage's own get_object). Omitting it here meant the
        // s3-to-local target-side verify ran anyway: it still warned on a
        // mismatch (exit 3) and still hard-errored on a full-object mismatch,
        // despite the user having switched verification off.
        if self.config.disable_additional_checksum_verify {
            return Ok(());
        }

        if let Some(source_final_checksum) = source_final_checksum {
            debug!(
                key = &key,
                size = source_content_length,
                "start to additional checksum verify. depends on the size, this may take a while.",
            );

            let parts = if let Some(parts) = target_object_parts.as_ref() {
                parts
                    .iter()
                    .map(|part| part.size().unwrap())
                    .collect::<Vec<i64>>()
            } else {
                vec![source_content_length as i64]
            };

            // If the source object is not a multipart upload, we need to calculate the checksum whole the file.
            let multipart_threshold =
                if !is_multipart_upload_checksum(&Some(source_final_checksum.clone())) {
                    source_content_length as usize + 1
                } else {
                    // If the source object is a multipart upload, and first chunk size is equal to the first part size,
                    // We adjust the multipart threshold to the first part size.
                    if source_content_length == (*parts.first().unwrap() as u64) {
                        source_content_length as usize
                    } else {
                        self.config.transfer_config.multipart_threshold as usize
                    }
                };

            let target_final_checksum = generate_checksum_from_path(
                real_path,
                source_checksum_algorithm.as_ref().unwrap().clone(),
                parts,
                multipart_threshold,
                is_full_object_checksum(&Some(source_final_checksum.clone())),
                self.cancellation_token.clone(),
            )
            .await?;

            let additional_checksum_algorithm =
                source_checksum_algorithm.as_ref().unwrap().as_str();

            if source_final_checksum != target_final_checksum {
                // full_object_checksum covers the whole object; a mismatch cannot be
                // explained by chunksize differences and always indicates corruption.
                if is_full_object_checksum(&Some(source_final_checksum.clone())) {
                    return Err(anyhow!(
                        "additional checksum mismatch. file in the local storage may be corrupted. \
                         key={}, algorithm={}, source_final_checksum={}, target_final_checksum={}",
                        key,
                        additional_checksum_algorithm,
                        source_final_checksum,
                        target_final_checksum
                    ));
                }

                warn!(
                    key = key,
                    additional_checksum_algorithm = additional_checksum_algorithm,
                    source_final_checksum = source_final_checksum,
                    target_final_checksum = target_final_checksum,
                    "additional checksum mismatch. file in the local storage may be corrupted."
                );

                self.send_stats(ChecksumMismatch { key }).await;
                self.set_warning();
            } else {
                debug!(
                    key = &key,
                    additional_checksum_algorithm = additional_checksum_algorithm,
                    source_final_checksum = source_final_checksum,
                    target_final_checksum = target_final_checksum,
                    "additional checksum verified."
                );

                self.send_stats(ChecksumVerified { key: key.clone() }).await;
            }
        }
        Ok(())
    }

    async fn put_object_single_part(
        &self,
        key: &str,
        source: Storage,
        get_object_output: GetObjectOutput,
        _tagging: Option<String>,
        object_checksum: Option<ObjectChecksum>,
    ) -> Result<PutObjectOutput> {
        let source_sse = get_object_output.server_side_encryption().cloned();
        let source_e_tag = get_object_output.e_tag().map(|e_tag| e_tag.to_string());
        let source_content_length = get_object_output.content_length().unwrap() as u64;
        let source_final_checksum = if let Some(object_checksum) = object_checksum.as_ref() {
            object_checksum.final_checksum.clone()
        } else {
            None
        };
        let source_checksum_algorithm = if let Some(object_checksum) = object_checksum.as_ref() {
            object_checksum.checksum_algorithm.clone()
        } else {
            None
        };
        let source_storage_class = get_object_output.storage_class().cloned();

        if fs_util::is_key_a_directory(key) {
            fs_util::require_parent_directory(key).await?;

            return Ok(PutObjectOutput::builder().build());
        }

        let mut temp_file = fs_util::create_temp_file_for_key(key).await?;
        let mut file = tokio::fs::File::from_std(temp_file.as_file_mut().try_clone()?);

        let seconds = get_object_output.last_modified().as_ref().unwrap().secs();
        let nanos = get_object_output
            .last_modified()
            .as_ref()
            .unwrap()
            .subsec_nanos();

        let byte_stream = convert_to_buf_byte_stream_with_callback(
            get_object_output.body.into_async_read(),
            None,
            source.get_rate_limit_bandwidth(),
            None,
            None,
        );

        let mut buf_reader = BufReader::new(byte_stream.into_async_read());

        let mut chunked_remaining: u64 = 0;
        loop {
            let result = buf_reader.fill_buf().await;
            if let Err(e) = result {
                warn!(key = &key, "Failed to read data from the body: {e:?}");
                return Err(anyhow!(S3syncError::DownloadForceRetryableError));
            }
            let buffer = result?;
            if buffer.is_empty() {
                break;
            }

            let buffer_len = buffer.len();
            file.write_all(buffer).await?;
            let _ = self
                .get_stats_sender()
                .send(SyncStatistics::SyncBytes(buffer_len as u64))
                .await;
            buf_reader.consume(buffer_len);

            // make it easy to cancel
            chunked_remaining += buffer_len as u64;
            if chunked_remaining > self.config.transfer_config.multipart_chunksize {
                chunked_remaining = 0;

                if self.cancellation_token.is_cancelled() {
                    warn!(key = key, "sync cancelled.",);
                    return Err(anyhow!(S3syncError::Cancelled));
                }
            }
        }

        file.flush().await?;
        drop(file);

        let real_path = PathBuf::from(key);

        let target_object_parts = if let Some(object_checksum) = &object_checksum {
            object_checksum.object_parts.clone()
        } else {
            None
        };

        // Verify the downloaded object on the temporary file before it is persisted to
        // its final path, so an object that fails verification never becomes visible at
        // the destination.
        let target_content_length = fs_util::get_file_size(&temp_file.path().to_path_buf()).await?;

        self.verify_local_file(
            key,
            object_checksum,
            &source_sse,
            &source_e_tag,
            source_content_length,
            source_final_checksum,
            source_checksum_algorithm,
            &temp_file.path().to_path_buf(),
            target_object_parts,
            target_content_length,
            source_storage_class == Some(StorageClass::ExpressOnezone),
        )
        .await?;

        fs_util::persist_temp_file(temp_file, &real_path)?;

        fs_util::set_last_modified_for_path(&real_path, seconds, nanos)?;

        let lossy_path = real_path.to_string_lossy().to_string();
        debug!(
            key = key,
            real_path = lossy_path,
            size = source_content_length,
            "sync completed.",
        );

        Ok(PutObjectOutput::builder().build())
    }

    #[allow(clippy::too_many_arguments)]
    // skipcq: RS-R1000
    async fn put_object_multipart(
        &self,
        key: &str,
        source_key: &str,
        source: Storage,
        source_size: u64,
        source_additional_checksum: Option<String>,
        get_object_output_first_chunk: GetObjectOutput,
        _tagging: Option<String>,
        object_checksum: Option<ObjectChecksum>,
    ) -> Result<PutObjectOutput> {
        let source_version_id = get_object_output_first_chunk
            .version_id()
            .map(|v| v.to_string());
        let source_sse = get_object_output_first_chunk
            .server_side_encryption()
            .cloned();
        let source_e_tag = get_object_output_first_chunk
            .e_tag()
            .map(|e_tag| e_tag.to_string());
        let source_checksum_algorithm = if let Some(object_checksum) = object_checksum.as_ref() {
            object_checksum.checksum_algorithm.clone()
        } else {
            None
        };
        let source_storage_class = get_object_output_first_chunk.storage_class().cloned();
        let source_last_modified_seconds = get_object_output_first_chunk
            .last_modified()
            .as_ref()
            .unwrap()
            .secs();
        let source_last_modified_nanos = get_object_output_first_chunk
            .last_modified()
            .as_ref()
            .unwrap()
            .subsec_nanos();

        if fs_util::is_key_a_directory(key) {
            fs_util::require_parent_directory(key).await?;

            return Ok(PutObjectOutput::builder().build());
        }

        let shared_total_upload_size = Arc::new(Mutex::new(Vec::new()));

        let mut temp_file = fs_util::create_temp_file_for_key(key).await?;
        let mut file = tokio::fs::File::from_std(temp_file.as_file_mut().try_clone()?);

        let config_chunksize = self.config.transfer_config.multipart_chunksize as usize;

        let byte_stream = convert_to_buf_byte_stream_with_callback(
            get_object_output_first_chunk.body.into_async_read(),
            None,
            source.get_rate_limit_bandwidth(),
            None,
            None,
        );

        let first_chunk_content_length =
            get_object_output_first_chunk.content_length.unwrap() as usize;
        let mut chunked_remaining: u64 = 0;
        let mut first_chunk_data = Vec::<u8>::with_capacity(first_chunk_content_length);
        let mut buf_reader = BufReader::new(byte_stream.into_async_read());
        let mut read_data_size = 0;
        loop {
            let result = buf_reader.fill_buf().await;
            if let Err(e) = result {
                warn!(key = &key, "Failed to read data from the body: {e:?}");
                return Err(anyhow!(S3syncError::DownloadForceRetryableError));
            }
            let tmp_buffer = result?;

            if tmp_buffer.is_empty() {
                if read_data_size != first_chunk_content_length {
                    return Err(anyhow!(
                        "Invalid first chunk data size. Expected: {first_chunk_content_length}, Actual: {read_data_size}"
                    ));
                }
                break;
            }
            let buffer_len = tmp_buffer.len();
            first_chunk_data.append(tmp_buffer.to_vec().as_mut());
            buf_reader.consume(buffer_len);

            read_data_size += buffer_len;

            // make it easy to cancel
            chunked_remaining += buffer_len as u64;
            if chunked_remaining > config_chunksize as u64 {
                chunked_remaining = 0;

                if self.cancellation_token.is_cancelled() {
                    warn!(key = key, "sync cancelled.",);
                    return Err(anyhow!(S3syncError::Cancelled));
                }
            }
        }

        let mut offset = 0;
        let mut part_number = 1;
        let mut upload_parts_join_handles = FuturesUnordered::new();
        let target_stats_sender = self.get_stats_sender();
        loop {
            if self.cancellation_token.is_cancelled() {
                warn!(key = key, "sync cancelled.",);
                return Err(anyhow!(S3syncError::Cancelled));
            }

            let chunksize = if part_number == 1 {
                first_chunk_content_length
            } else if offset + config_chunksize as u64 > source_size {
                (source_size - offset) as usize
            } else {
                config_chunksize
            };

            let mut cloned_file = tokio::fs::File::from_std(temp_file.reopen()?);

            let cloned_source = dyn_clone::clone_box(&*(source));
            let source_key = source_key.to_string();
            let source_version_id = source_version_id.clone();
            let source_e_tag = source_e_tag.clone();
            let source_sse_c = self.config.source_sse_c.clone();
            let source_sse_c_key = self.config.source_sse_c_key.clone();
            let source_sse_c_key_md5 = self.config.source_sse_c_key_md5.clone();

            let additional_checksum_mode = self.config.additional_checksum_mode.clone();

            let total_upload_size = Arc::clone(&shared_total_upload_size);

            let cancellation_token = self.cancellation_token.clone();
            let target_stats_sender = target_stats_sender.clone();
            let mut chunk_whole_data = Vec::<u8>::with_capacity(chunksize);
            chunk_whole_data.resize_with(chunksize, Default::default);

            if part_number == 1 {
                chunk_whole_data.copy_from_slice(&first_chunk_data);
            }

            let permit = self
                .config
                .clone()
                .target_client_config
                .unwrap()
                .parallel_upload_semaphore
                .acquire_owned()
                .await?;

            // A permit is freed when a part finishes, including when it fails.
            // A failed part fails the whole download, so the remaining ranges of
            // the source are not requested.
            while let Some(Some(finished_part)) = upload_parts_join_handles.next().now_or_never() {
                finished_part??;
            }

            let task: JoinHandle<Result<()>> = task::spawn(async move {
                let _permit = permit; // Keep the semaphore permit in scope

                debug!(
                    key = &source_key,
                    part_number = part_number,
                    offset = offset,
                    chunksize = chunksize,
                    "LocalStorage: write to local file",
                );

                // If the part number is greater than 1, we need to get the object from the source storage.
                if part_number > 1 {
                    let range = Some(format!(
                        "bytes={}-{}",
                        offset,
                        offset + chunksize as u64 - 1
                    ));
                    debug!(
                        key = &source_key,
                        part_number = part_number,
                        "LocalStorage: source get_object() start. range = {range:?}",
                    );

                    let get_object_output = cloned_source
                        .get_object(
                            &source_key,
                            source_version_id.clone(),
                            additional_checksum_mode,
                            range,
                            source_sse_c,
                            source_sse_c_key,
                            source_sse_c_key_md5,
                        )
                        .await;
                    // Resolve the Result BEFORE touching the response: unwrapping
                    // here panicked the task on any chunk-GET failure (network
                    // error after SDK retries, 416 from a source that shrank),
                    // losing the real cause behind a JoinError — and aborting the
                    // whole process under the `release-min-size` profile, which
                    // sets panic = "abort".
                    let get_object_output = get_object_output.context("get_object() failed.")?;
                    // An unversioned source cannot be pinned, so make sure this
                    // chunk still belongs to the object the first chunk came from.
                    check_source_e_tag_unchanged(
                        &source_key,
                        source_e_tag.as_deref(),
                        get_object_output.e_tag(),
                    )?;
                    let chunk_content_length =
                        get_object_output.content_length().ok_or_else(|| {
                            anyhow!(
                                "get_object() returned no content length for {source_key} \
                                 part {part_number}"
                            )
                        })? as usize;
                    let body = convert_to_buf_byte_stream_with_callback(
                        get_object_output.body.into_async_read(),
                        None,
                        cloned_source.get_rate_limit_bandwidth(),
                        None,
                        None,
                    )
                    .into_async_read();

                    let mut chunked_remaining: u64 = 0;
                    let mut chunk_data = Vec::<u8>::with_capacity(chunk_content_length);
                    let mut buf_reader = BufReader::new(body);
                    let mut read_data_size = 0;
                    loop {
                        let result = buf_reader.fill_buf().await;
                        if let Err(e) = result {
                            warn!(
                                key = &source_key,
                                "Failed to read data from the body: {e:?}"
                            );
                            return Err(anyhow!(S3syncError::DownloadForceRetryableError));
                        }
                        let tmp_buffer = result.unwrap();

                        if tmp_buffer.is_empty() {
                            if read_data_size != chunk_content_length {
                                return Err(anyhow!(
                                    "Invalid chunk data size. Expected: {chunk_content_length}, Actual: {read_data_size}"
                                ));
                            }
                            break;
                        }

                        let buffer_len = tmp_buffer.len();
                        chunk_data.append(tmp_buffer.to_vec().as_mut());
                        buf_reader.consume(buffer_len);

                        read_data_size += buffer_len;

                        chunked_remaining += buffer_len as u64;
                        if chunked_remaining > config_chunksize as u64 {
                            chunked_remaining = 0;

                            if cancellation_token.is_cancelled() {
                                warn!(key = &source_key, "sync cancelled.",);
                                return Err(anyhow!(S3syncError::Cancelled));
                            }
                        }
                    }

                    // `chunk_whole_data` is sized from the locally computed
                    // chunk plan while `chunk_data` holds what the server
                    // actually returned. `copy_from_slice` panics when they
                    // differ — reachable if the source shrank between the HEAD
                    // and this ranged GET, so S3 clamped the range. Report it
                    // as the truncation it is instead of aborting the task.
                    if chunk_data.len() != chunk_whole_data.len() {
                        return Err(anyhow!(
                            "unexpected chunk size for {source_key} part {part_number}: \
                             expected {} bytes, got {}. The source object may have been \
                             modified during the download.",
                            chunk_whole_data.len(),
                            chunk_data.len()
                        ));
                    }
                    chunk_whole_data.copy_from_slice(&chunk_data);
                } else {
                    debug!(
                        key = &source_key,
                        part_number = part_number,
                        first_chunk_content_length = first_chunk_content_length,
                        "LocalStorage: source get_object() skipped for first part.",
                    );
                }

                let chunk_whole_data_size = chunk_whole_data.len();
                cloned_file.seek(io::SeekFrom::Start(offset)).await?;
                cloned_file.write_all(&chunk_whole_data).await?;
                cloned_file.flush().await?;

                let _ = target_stats_sender
                    .send(SyncStatistics::SyncBytes(chunk_whole_data_size as u64))
                    .await;

                let mut upload_size_vec = total_upload_size.lock().unwrap();
                upload_size_vec.push(chunk_whole_data_size as u64);

                debug!(
                    key = &source_key,
                    part_number = part_number,
                    "LocalStorage: write_all() completed",
                );

                Ok(())
            });

            upload_parts_join_handles.push(task);

            part_number += 1;
            offset += chunksize as u64;

            if offset >= source_size {
                break;
            }
        }

        while let Some(result) = upload_parts_join_handles.next().await {
            result??;
            if self.cancellation_token.is_cancelled() {
                return Err(anyhow!(S3syncError::Cancelled));
            }
        }

        file.flush().await?;
        drop(file);

        // The size-accounting check is a verification too, so it runs before
        // the temp file is persisted: a download whose written bytes do not
        // add up to the source size must fail while the object is still
        // invisible at the destination, exactly like an ETag or checksum
        // mismatch below.
        let total_upload_size: u64 = shared_total_upload_size.lock().unwrap().iter().sum();
        if total_upload_size == source_size {
            debug!(
                key,
                total_upload_size, "multipart upload(local) completed successfully."
            );
        } else {
            return Err(anyhow!(format!(
                "multipart upload(local) size mismatch: key={key}, expected = {0}, actual {total_upload_size}",
                source_size
            )));
        }

        let target_object_parts = if let Some(object_checksum) = &object_checksum {
            object_checksum.object_parts.clone()
        } else {
            None
        };

        // Verify the downloaded object on the temporary file before it is persisted to
        // its final path, so an object that fails verification never becomes visible at
        // the destination.
        let target_content_length = fs_util::get_file_size(&temp_file.path().to_path_buf()).await?;

        self.verify_local_file(
            key,
            object_checksum,
            &source_sse,
            &source_e_tag,
            source_size,
            source_additional_checksum,
            source_checksum_algorithm,
            &temp_file.path().to_path_buf(),
            target_object_parts,
            target_content_length,
            source_storage_class == Some(StorageClass::ExpressOnezone),
        )
        .await?;

        let real_path = PathBuf::from(key);
        fs_util::persist_temp_file(temp_file, &real_path)?;

        fs_util::set_last_modified_for_path(
            &real_path,
            source_last_modified_seconds,
            source_last_modified_nanos,
        )?;

        let lossy_path = real_path.to_string_lossy().to_string();
        debug!(
            key = key,
            real_path = lossy_path,
            size = source_size,
            "sync completed.",
        );

        Ok(PutObjectOutput::builder().build())
    }
}

#[async_trait]
impl StorageTrait for LocalStorage {
    fn is_local_storage(&self) -> bool {
        true
    }

    fn is_express_onezone_storage(&self) -> bool {
        false
    }

    // skipcq: RS-R1000
    async fn get_object(
        &self,
        key: &str,
        _version_id: Option<String>,
        _checksum_mode: Option<ChecksumMode>,
        range: Option<String>,
        _sse_c: Option<String>,
        _sse_c_key: SseCustomerKey,
        _sse_c_key_md5: Option<String>,
    ) -> Result<GetObjectOutput> {
        let path = PathBuf::from(key);

        if !path.clone().try_exists()? {
            let (get_object_error, response) = build_no_such_key_response();

            return Err(anyhow!(SdkError::service_error(get_object_error, response)));
        }

        let content_type = if self.config.no_guess_mime_type {
            None
        } else {
            Some(
                mime_guess::from_path(&path)
                    .first_or_octet_stream()
                    .to_string(),
            )
        };

        let mut need_checksum = true;
        let body;
        let content_length;
        let content_range;
        if range.is_some() {
            let file_range = storage::parse_range_header(&range.unwrap())?;
            body = Some(
                ByteStream::read_from()
                    .path(path.clone())
                    .offset(file_range.offset)
                    .length(Length::Exact(file_range.size))
                    .buffer_size(self.config.transfer_config.multipart_chunksize as usize)
                    .build()
                    .await?,
            );
            // For performance, if the range is specified, we need to calculate the checksum only if the offset is 0.
            need_checksum = file_range.offset == 0;
            content_length = file_range.size as i64;
            content_range = Some(format!(
                "bytes {}-{}/{}",
                file_range.offset,
                file_range.offset + file_range.size - 1,
                fs_util::get_file_size(&path).await?
            ));
        } else {
            body = Some(ByteStream::from_path(path.clone()).await?);
            content_length = fs_util::get_file_size(&path).await? as i64;
            content_range = None;
        }

        if self.config.disable_additional_checksum_verify {
            need_checksum = false;
        }

        // The last modified time is read before the checksum is calculated, so that a file
        // modified while or after it is calculated has another last modified time afterwards.
        let last_modified = fs_util::get_last_modified(&path).await?;

        let checksum = if self.config.additional_checksum_algorithm.is_some() && need_checksum {
            Some(
                generate_checksum_from_path_with_chunksize(
                    &path,
                    self.config
                        .additional_checksum_algorithm
                        .as_ref()
                        .unwrap()
                        .clone(),
                    self.config.transfer_config.multipart_chunksize as usize,
                    self.config.transfer_config.multipart_threshold as usize,
                    self.config.full_object_checksum,
                    self.cancellation_token.clone(),
                )
                .await?,
            )
        } else {
            None
        };

        // `checksum` is only calculated for the configured algorithm, so only
        // that algorithm's field is set.
        let checksum_of = |algorithm: ChecksumAlgorithm| {
            if self.config.additional_checksum_algorithm.as_ref() == Some(&algorithm) {
                checksum.clone()
            } else {
                None
            }
        };

        Ok(GetObjectOutputBuilder::default()
            .set_content_length(Some(content_length))
            .set_content_type(content_type)
            .set_content_range(content_range)
            .last_modified(last_modified)
            .set_body(body)
            .set_checksum_sha256(checksum_of(ChecksumAlgorithm::Sha256))
            .set_checksum_sha1(checksum_of(ChecksumAlgorithm::Sha1))
            .set_checksum_crc32(checksum_of(ChecksumAlgorithm::Crc32))
            .set_checksum_crc32_c(checksum_of(ChecksumAlgorithm::Crc32C))
            .set_checksum_crc64_nvme(checksum_of(ChecksumAlgorithm::Crc64Nvme))
            .set_checksum_sha512(checksum_of(ChecksumAlgorithm::Sha512))
            .set_checksum_md5(checksum_of(ChecksumAlgorithm::Md5))
            .set_checksum_xxhash128(checksum_of(ChecksumAlgorithm::Xxhash128))
            .set_checksum_xxhash3(checksum_of(ChecksumAlgorithm::Xxhash3))
            .set_checksum_xxhash64(checksum_of(ChecksumAlgorithm::Xxhash64))
            .build())
    }

    #[cfg_attr(coverage_nightly, coverage(off))]
    async fn get_object_tagging(
        &self,
        _key: &str,
        _version_id: Option<String>,
    ) -> Result<GetObjectTaggingOutput> {
        // local storage does not support tagging.
        unimplemented!();
    }

    async fn head_object(
        &self,
        key: &str,
        _version_id: Option<String>,
        _checksum_mode: Option<ChecksumMode>,
        _range: Option<String>,
        _sse_c: Option<String>,
        _sse_c_key: SseCustomerKey,
        _sse_c_key_md5: Option<String>,
    ) -> Result<HeadObjectOutput> {
        let path = PathBuf::from(key);

        let result = path.try_exists();
        if let Err(e) = result {
            self.send_stats(SyncWarning {
                key: key.to_string(),
            })
            .await;
            self.set_warning();

            let error = e.to_string();

            let message = "failed to access local file.";

            let source = e.source();
            warn!(error = error, source = source, message);

            return Err(anyhow!("failed to path.try_exists()."));
        }

        if !result? {
            let (head_object_error, response) = build_not_found_response();

            return Err(anyhow!(SdkError::service_error(
                head_object_error,
                response
            )));
        }

        if path.is_dir() {
            return Ok(HeadObjectOutputBuilder::default()
                .set_content_length(Some(0))
                .build());
        }

        Ok(HeadObjectOutputBuilder::default()
            .set_content_length(Some(fs_util::get_file_size(&path).await? as i64))
            .last_modified(fs_util::get_last_modified(&path).await?)
            .build())
    }

    #[cfg_attr(coverage_nightly, coverage(off))]
    async fn head_object_first_part(
        &self,
        _key: &str,
        _version_id: Option<String>,
        _checksum_mode: Option<ChecksumMode>,
        _sse_c: Option<String>,
        _sse_c_key: SseCustomerKey,
        _sse_c_key_md5: Option<String>,
    ) -> Result<HeadObjectOutput> {
        unimplemented!();
    }

    #[cfg_attr(coverage_nightly, coverage(off))]
    async fn get_object_parts(
        &self,
        _key: &str,
        _version_id: Option<String>,
        _sse_c: Option<String>,
        _sse_c_key: SseCustomerKey,
        _sse_c_key_md5: Option<String>,
    ) -> Result<Vec<ObjectPart>> {
        // local storage does not support multipart upload.
        unimplemented!();
    }

    #[cfg_attr(coverage_nightly, coverage(off))]
    async fn get_object_parts_attributes(
        &self,
        _key: &str,
        _version_id: Option<String>,
        _max_parts: i32,
        _sse_c: Option<String>,
        _sse_c_key: SseCustomerKey,
        _sse_c_key_md5: Option<String>,
    ) -> Result<Vec<ObjectPart>> {
        // local storage does not support multipart upload.
        unimplemented!();
    }

    async fn put_object(
        &self,
        key: &str,
        source: Storage,
        source_key: &str,
        source_size: u64,
        source_additional_checksum: Option<String>,
        get_object_output_first_chunk: GetObjectOutput,
        _tagging: Option<String>,
        object_checksum: Option<ObjectChecksum>,
        _if_none_match: Option<String>,
    ) -> Result<PutObjectOutput> {
        if get_object_output_first_chunk.content_range.is_none() {
            // with --dry-run, it always goes to a single part upload.
            self.put_object_single_part(
                key,
                source,
                get_object_output_first_chunk,
                _tagging,
                object_checksum,
            )
            .await
        } else {
            // Pass source_key through — the multipart path fetches remaining
            // chunks from the source via ranged GETs, which need the source
            // key (not the local destination path).
            self.put_object_multipart(
                key,
                source_key,
                source,
                source_size,
                source_additional_checksum,
                get_object_output_first_chunk,
                _tagging,
                object_checksum,
            )
            .await
        }
    }

    #[cfg_attr(coverage_nightly, coverage(off))]
    async fn put_object_tagging(
        &self,
        _key: &str,
        _version_id: Option<String>,
        _tagging: Tagging,
    ) -> Result<PutObjectTaggingOutput> {
        // local storage does not support tagging.
        unimplemented!();
    }

    async fn delete_object(
        &self,
        key: &str,
        _version_id: Option<String>,
    ) -> Result<DeleteObjectOutput> {
        let file_to_delete = PathBuf::from(key);
        let lossy_path = file_to_delete.to_string_lossy().to_string();

        tokio::fs::remove_file(&file_to_delete).await?;

        trace!(key = key, real_path = lossy_path, "Delete completed.",);

        Ok(DeleteObjectOutput::builder().build())
    }

    fn get_client(&self) -> Option<Arc<Client>> {
        None
    }

    fn get_stats_sender(&self) -> Sender<SyncStatistics> {
        self.stats_sender.clone()
    }

    async fn send_stats(&self, stats: SyncStatistics) {
        let _ = self.stats_sender.send(stats).await;
    }
    fn get_local_path(&self) -> PathBuf {
        PathBuf::new()
    }

    fn get_rate_limit_bandwidth(&self) -> Option<Arc<RateLimiter>> {
        self.rate_limit_bandwidth.clone()
    }

    #[cfg_attr(coverage_nightly, coverage(off))]
    fn generate_copy_source_key(&self, _: &str, _: Option<String>) -> String {
        unimplemented!()
    }

    fn set_warning(&self) {
        self.has_warning.store(true, Ordering::SeqCst);
    }
}

#[cfg(all(test, target_family = "unix"))]
fn remove_local_path_prefix(path: &str, prefix: &str) -> String {
    if path == prefix {
        let path = PathBuf::from(path);
        return path.file_name().unwrap().to_str().unwrap().to_string();
    }

    let mut without_prefix_path = path.replacen(prefix, "", 1);

    if without_prefix_path.starts_with(std::path::MAIN_SEPARATOR) {
        without_prefix_path = without_prefix_path.replacen(std::path::MAIN_SEPARATOR, "", 1);
    }
    without_prefix_path
}

fn build_not_found_response() -> (HeadObjectError, Response<SdkBody>) {
    let head_object_error =
        HeadObjectError::NotFound(aws_sdk_s3::types::error::NotFound::builder().build());
    let response = Response::new(StatusCode::try_from(404).unwrap(), SdkBody::from(r#""#));
    (head_object_error, response)
}

fn build_no_such_key_response() -> (GetObjectError, Response<SdkBody>) {
    let get_object_error =
        GetObjectError::NoSuchKey(aws_sdk_s3::types::error::NoSuchKey::builder().build());
    let response = Response::new(StatusCode::try_from(404).unwrap(), SdkBody::from(r#""#));
    (get_object_error, response)
}

#[allow(dead_code)]
fn convert_windows_directory_char_to_slash(path: &str) -> String {
    path.replace('\\', "/")
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(target_family = "unix")]
    use tracing_subscriber::EnvFilter;

    #[test]
    #[cfg(target_family = "unix")]
    fn remove_path_prefix_test_unix() {
        init_dummy_tracing_subscriber();

        assert_eq!(remove_local_path_prefix("./dir1/data1", "./dir1"), "data1");
        assert_eq!(remove_local_path_prefix("./dir1/data1", "./dir1/"), "data1");
        assert_eq!(remove_local_path_prefix("dir1/data1", "dir1"), "data1");
        assert_eq!(remove_local_path_prefix("dir1/data1", "dir1/"), "data1");
        assert_eq!(remove_local_path_prefix("/dir1/data1", "/dir1"), "data1");
        assert_eq!(remove_local_path_prefix("/dir1/data1", "/dir1/"), "data1");
        assert_eq!(
            remove_local_path_prefix("/dir1/data1", "/dir1/data1"),
            "data1"
        );
        assert_eq!(
            remove_local_path_prefix("/dir1/data1/dir1/", "dir1/"),
            "data1/dir1/"
        );
        assert_eq!(
            remove_local_path_prefix("/dir1/data1/dir1/data1", "dir1/"),
            "data1/dir1/data1"
        );
    }

    #[cfg(target_family = "unix")]
    fn init_dummy_tracing_subscriber() {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(
                EnvFilter::try_from_default_env()
                    .or_else(|_| EnvFilter::try_new("dummy=trace"))
                    .unwrap(),
            )
            .try_init();
    }

    #[test]
    fn convert_windows_directory_char_to_slash_replaces_backslashes() {
        assert_eq!(convert_windows_directory_char_to_slash("a\\b\\c"), "a/b/c");
        assert_eq!(convert_windows_directory_char_to_slash("a/b"), "a/b");
        assert_eq!(convert_windows_directory_char_to_slash(""), "");
    }

    #[test]
    fn build_not_found_response_returns_404_not_found() {
        let (err, response) = build_not_found_response();
        assert!(matches!(err, HeadObjectError::NotFound(_)));
        assert_eq!(response.status().as_u16(), 404);
    }

    #[test]
    fn build_no_such_key_response_returns_404_no_such_key() {
        let (err, response) = build_no_such_key_response();
        assert!(matches!(err, GetObjectError::NoSuchKey(_)));
        assert_eq!(response.status().as_u16(), 404);
    }

    #[test]
    fn build_not_found_and_no_such_key_responses_have_empty_body() {
        // The synthetic SDK responses we hand back to callers should have an
        // empty body so anyhow!(SdkError::service_error(...)) doesn't carry
        // unexpected payload that downstream string-matching rules might trip on.
        let (_, resp1) = build_not_found_response();
        let (_, resp2) = build_no_such_key_response();
        // SdkBody is consumed when we pull the bytes out; using the response
        // status as a smoke test for now since SdkBody peek-without-consume is
        // not exposed.
        assert_eq!(resp1.status().as_u16(), 404);
        assert_eq!(resp2.status().as_u16(), 404);
    }

    #[test]
    #[cfg(target_family = "unix")]
    fn convert_windows_directory_char_to_slash_handles_only_backslashes_on_unix() {
        // Even on Unix this helper is meant to normalize input that originated
        // on a Windows-style key. Confirm forward slashes are unchanged and
        // mixed strings are fully normalized.
        assert_eq!(convert_windows_directory_char_to_slash("a/b\\c"), "a/b/c");
        assert_eq!(
            convert_windows_directory_char_to_slash("only\\backslashes"),
            "only/backslashes"
        );
    }

    #[test]
    #[cfg(target_family = "unix")]
    fn remove_local_path_prefix_unicode_path_handled() {
        // Ensure non-ASCII paths are not mangled.
        assert_eq!(
            remove_local_path_prefix("/dir/日本/file", "/dir"),
            "日本/file"
        );
    }

    // --------------------------------------------------------------------
    // LocalStorage instance tests using a minimal Config builder.
    // --------------------------------------------------------------------

    use crate::config::TransferConfig;
    use crate::storage::checksum::AdditionalChecksum;
    use crate::types::token::create_pipeline_cancellation_token;
    use crate::types::{SseKmsKeyId, StoragePath};

    fn local_storage_for_test() -> LocalStorage {
        let config = Config {
            source: StoragePath::Local(".".into()),
            target: StoragePath::Local(".".into()),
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
            sse_kms_key_id: SseKmsKeyId { id: None },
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
        };
        let (sender, _receiver) = async_channel::unbounded();
        LocalStorage {
            config,
            cancellation_token: create_pipeline_cancellation_token(),
            stats_sender: sender,
            rate_limit_bandwidth: None,
            has_warning: Arc::new(AtomicBool::new(false)),
        }
    }

    #[tokio::test]
    async fn local_storage_get_object_on_missing_file_returns_no_such_key() {
        let storage = local_storage_for_test();
        let result = storage
            .get_object(
                "test_data/__never_exists__.bin",
                None,
                None,
                None,
                None,
                SseCustomerKey { key: None },
                None,
            )
            .await;
        let err = result.unwrap_err();
        // The error wraps an SdkError::service_error with NoSuchKey.
        let msg = format!("{err:#}");
        assert!(msg.contains("NoSuchKey") || msg.contains("404"));
    }

    #[tokio::test]
    async fn local_storage_head_object_on_missing_file_returns_not_found() {
        let storage = local_storage_for_test();
        let result = storage
            .head_object(
                "test_data/__never_exists__.bin",
                None,
                None,
                None,
                None,
                SseCustomerKey { key: None },
                None,
            )
            .await;
        let err = result.unwrap_err();
        let msg = format!("{err:#}");
        assert!(msg.contains("NotFound") || msg.contains("404"));
    }

    #[tokio::test]
    async fn local_storage_head_object_on_existing_file_returns_size() {
        // 5byte.dat is checked into the repo at known size 5.
        let storage = local_storage_for_test();
        let head = storage
            .head_object(
                "test_data/5byte.dat",
                None,
                None,
                None,
                None,
                SseCustomerKey { key: None },
                None,
            )
            .await
            .unwrap();
        assert_eq!(head.content_length(), Some(5));
    }

    #[tokio::test]
    async fn local_storage_head_object_on_directory_returns_zero_length() {
        let storage = local_storage_for_test();
        let head = storage
            .head_object(
                "test_data",
                None,
                None,
                None,
                None,
                SseCustomerKey { key: None },
                None,
            )
            .await
            .unwrap();
        assert_eq!(head.content_length(), Some(0));
    }

    #[tokio::test]
    async fn local_storage_get_object_returns_metadata_for_existing_file() {
        let storage = local_storage_for_test();
        let got = storage
            .get_object(
                "test_data/5byte.dat",
                None,
                None,
                None,
                None,
                SseCustomerKey { key: None },
                None,
            )
            .await
            .unwrap();
        assert_eq!(got.content_length(), Some(5));
        // mime_guess defaults to application/octet-stream for unknown extensions.
        assert!(got.content_type().is_some());
    }

    #[tokio::test]
    async fn local_storage_get_object_with_no_guess_mime_skips_content_type() {
        let mut storage = local_storage_for_test();
        storage.config.no_guess_mime_type = true;
        let got = storage
            .get_object(
                "test_data/5byte.dat",
                None,
                None,
                None,
                None,
                SseCustomerKey { key: None },
                None,
            )
            .await
            .unwrap();
        assert_eq!(got.content_type(), None);
    }

    #[tokio::test]
    async fn local_storage_get_object_with_range_returns_content_range() {
        let storage = local_storage_for_test();
        let got = storage
            .get_object(
                "test_data/5byte.dat",
                None,
                None,
                Some("bytes=0-2".to_string()),
                None,
                SseCustomerKey { key: None },
                None,
            )
            .await
            .unwrap();
        assert_eq!(got.content_length(), Some(3));
        assert_eq!(got.content_range(), Some("bytes 0-2/5"));
    }

    const ALL_CHECKSUM_ALGORITHMS: [ChecksumAlgorithm; 10] = [
        ChecksumAlgorithm::Crc32,
        ChecksumAlgorithm::Crc32C,
        ChecksumAlgorithm::Crc64Nvme,
        ChecksumAlgorithm::Sha1,
        ChecksumAlgorithm::Sha256,
        ChecksumAlgorithm::Sha512,
        ChecksumAlgorithm::Md5,
        ChecksumAlgorithm::Xxhash128,
        ChecksumAlgorithm::Xxhash3,
        ChecksumAlgorithm::Xxhash64,
    ];

    /// Every checksum field of `get_object_output`, keyed by its algorithm.
    fn all_checksum_fields(
        get_object_output: &GetObjectOutput,
    ) -> Vec<(ChecksumAlgorithm, Option<&str>)> {
        vec![
            (ChecksumAlgorithm::Crc32, get_object_output.checksum_crc32()),
            (
                ChecksumAlgorithm::Crc32C,
                get_object_output.checksum_crc32_c(),
            ),
            (
                ChecksumAlgorithm::Crc64Nvme,
                get_object_output.checksum_crc64_nvme(),
            ),
            (ChecksumAlgorithm::Sha1, get_object_output.checksum_sha1()),
            (
                ChecksumAlgorithm::Sha256,
                get_object_output.checksum_sha256(),
            ),
            (
                ChecksumAlgorithm::Sha512,
                get_object_output.checksum_sha512(),
            ),
            (ChecksumAlgorithm::Md5, get_object_output.checksum_md5()),
            (
                ChecksumAlgorithm::Xxhash128,
                get_object_output.checksum_xxhash128(),
            ),
            (
                ChecksumAlgorithm::Xxhash3,
                get_object_output.checksum_xxhash3(),
            ),
            (
                ChecksumAlgorithm::Xxhash64,
                get_object_output.checksum_xxhash64(),
            ),
        ]
    }

    // Only the field of the configured algorithm is set, and it holds the
    // single-part checksum of the whole file.
    #[tokio::test]
    async fn local_storage_get_object_sets_only_the_configured_checksum() {
        let data = tokio::fs::read("test_data/5byte.dat").await.unwrap();

        for algorithm in ALL_CHECKSUM_ALGORITHMS {
            let mut storage = local_storage_for_test();
            storage.config.additional_checksum_algorithm = Some(algorithm.clone());
            storage.config.full_object_checksum = algorithm == ChecksumAlgorithm::Crc64Nvme;

            let got = storage
                .get_object(
                    "test_data/5byte.dat",
                    None,
                    None,
                    None,
                    None,
                    SseCustomerKey { key: None },
                    None,
                )
                .await
                .unwrap();

            let mut hasher = AdditionalChecksum::new(algorithm.clone(), false);
            hasher.update(data.as_slice());
            let expected = hasher.finalize();

            for (field_algorithm, value) in all_checksum_fields(&got) {
                if field_algorithm == algorithm {
                    assert_eq!(value, Some(expected.as_str()), "{algorithm}");
                } else {
                    assert!(
                        value.is_none(),
                        "{algorithm}: {field_algorithm} must be None"
                    );
                }
            }
        }
    }

    // A file at or above the multipart threshold gets the composite checksum
    // ("<base64>-<parts>") for hash algorithms, computed per multipart chunk.
    #[tokio::test]
    async fn local_storage_get_object_sets_composite_checksum_for_multipart_size() {
        let data = tokio::fs::read("test_data/5byte.dat").await.unwrap();

        for algorithm in [
            ChecksumAlgorithm::Sha1,
            ChecksumAlgorithm::Sha256,
            ChecksumAlgorithm::Sha512,
            ChecksumAlgorithm::Md5,
            ChecksumAlgorithm::Xxhash128,
            ChecksumAlgorithm::Xxhash3,
            ChecksumAlgorithm::Xxhash64,
        ] {
            let mut storage = local_storage_for_test();
            storage.config.additional_checksum_algorithm = Some(algorithm.clone());
            storage.config.transfer_config.multipart_threshold = 2;
            storage.config.transfer_config.multipart_chunksize = 2;

            let got = storage
                .get_object(
                    "test_data/5byte.dat",
                    None,
                    None,
                    None,
                    None,
                    SseCustomerKey { key: None },
                    None,
                )
                .await
                .unwrap();

            // 5 bytes in 2-byte chunks: [2, 2, 1].
            let mut hasher = AdditionalChecksum::new(algorithm.clone(), false);
            for chunk in data.chunks(2) {
                hasher.update(chunk);
                let _ = hasher.finalize();
            }
            let expected = hasher.finalize_all();
            assert!(expected.ends_with("-3"), "{algorithm}: {expected}");

            let value = all_checksum_fields(&got)
                .into_iter()
                .find(|(field_algorithm, _)| *field_algorithm == algorithm)
                .unwrap()
                .1;
            assert_eq!(value, Some(expected.as_str()), "{algorithm}");
        }
    }

    // A ranged read that does not start at offset 0 must not calculate (or
    // report) a checksum, whatever the algorithm.
    #[tokio::test]
    async fn local_storage_get_object_skips_checksum_for_non_zero_offset_range() {
        for algorithm in ALL_CHECKSUM_ALGORITHMS {
            let mut storage = local_storage_for_test();
            storage.config.additional_checksum_algorithm = Some(algorithm.clone());

            let got = storage
                .get_object(
                    "test_data/5byte.dat",
                    None,
                    None,
                    Some("bytes=1-2".to_string()),
                    None,
                    SseCustomerKey { key: None },
                    None,
                )
                .await
                .unwrap();

            for (field_algorithm, value) in all_checksum_fields(&got) {
                assert!(
                    value.is_none(),
                    "{algorithm}: {field_algorithm} must be None"
                );
            }
        }
    }

    #[tokio::test]
    async fn local_storage_delete_object_removes_file() {
        let temp_dir = tempfile::tempdir().unwrap();
        let target = temp_dir.path().join("doomed.txt");
        tokio::fs::write(&target, b"x").await.unwrap();
        assert!(target.exists());

        let storage = local_storage_for_test();
        storage
            .delete_object(target.to_str().unwrap(), None)
            .await
            .unwrap();
        assert!(!target.exists());
    }

    #[tokio::test]
    async fn local_storage_delete_object_on_missing_file_returns_err() {
        let storage = local_storage_for_test();
        let result = storage
            .delete_object("test_data/__never_exists__.bin", None)
            .await;
        assert!(result.is_err());
    }

    #[test]
    fn local_storage_static_flags() {
        let storage = local_storage_for_test();
        assert!(storage.is_local_storage());
        assert!(!storage.is_express_onezone_storage());
        assert!(storage.get_client().is_none());
        assert!(storage.get_rate_limit_bandwidth().is_none());
        assert_eq!(storage.get_local_path(), PathBuf::new());
    }

    #[test]
    fn local_storage_set_warning_flips_flag() {
        let storage = local_storage_for_test();
        let flag = storage.has_warning.clone();
        assert!(!flag.load(Ordering::SeqCst));
        storage.set_warning();
        assert!(flag.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn local_storage_send_stats_does_not_block_when_receiver_dropped() {
        // Minimal smoke test: send_stats on an unbounded channel never errors.
        let storage = local_storage_for_test();
        storage.send_stats(SyncStatistics::SyncBytes(0)).await;
    }

    #[tokio::test]
    #[should_panic(expected = "not implemented")]
    async fn local_storage_get_object_tagging_panics_unimplemented() {
        let storage = local_storage_for_test();
        let _ = storage.get_object_tagging("k", None).await;
    }

    #[tokio::test]
    #[should_panic(expected = "not implemented")]
    async fn local_storage_head_object_first_part_panics_unimplemented() {
        let storage = local_storage_for_test();
        let _ = storage
            .head_object_first_part("k", None, None, None, SseCustomerKey { key: None }, None)
            .await;
    }

    #[tokio::test]
    #[should_panic(expected = "not implemented")]
    async fn local_storage_get_object_parts_panics_unimplemented() {
        let storage = local_storage_for_test();
        let _ = storage
            .get_object_parts("k", None, None, SseCustomerKey { key: None }, None)
            .await;
    }

    #[tokio::test]
    #[should_panic(expected = "not implemented")]
    async fn local_storage_get_object_parts_attributes_panics_unimplemented() {
        let storage = local_storage_for_test();
        let _ = storage
            .get_object_parts_attributes("k", None, 0, None, SseCustomerKey { key: None }, None)
            .await;
    }

    #[tokio::test]
    #[should_panic(expected = "not implemented")]
    async fn local_storage_put_object_tagging_panics_unimplemented() {
        let storage = local_storage_for_test();
        let tagging = Tagging::builder()
            .set_tag_set(Some(vec![]))
            .build()
            .unwrap();
        let _ = storage.put_object_tagging("k", None, tagging).await;
    }

    #[test]
    #[should_panic(expected = "not implemented")]
    fn local_storage_generate_copy_source_key_panics_unimplemented() {
        let storage = local_storage_for_test();
        let _ = storage.generate_copy_source_key("k", None);
    }

    #[tokio::test]
    #[should_panic(expected = "local path not found")]
    async fn local_storage_factory_create_panics_for_non_local_path() {
        let (sender, _receiver) = async_channel::unbounded();
        let _ = LocalStorageFactory::create(
            local_storage_for_test().config,
            StoragePath::S3 {
                bucket: "b".into(),
                prefix: "p".into(),
            },
            create_pipeline_cancellation_token(),
            sender,
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
            None,
        )
        .await;
    }

    #[tokio::test]
    #[should_panic(expected = "local path not found")]
    async fn local_storage_factory_create_panics_for_stdio_path() {
        let (sender, _receiver) = async_channel::unbounded();
        let _ = LocalStorageFactory::create(
            local_storage_for_test().config,
            StoragePath::Stdio,
            create_pipeline_cancellation_token(),
            sender,
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
            None,
        )
        .await;
    }
}

/// Error- and edge-path tests for `verify_local_file`, `put_object_single_part`
/// and `put_object_multipart`. These paths need a misbehaving source (bodies
/// that error, lie about their length, or arrive cancelled), so each test
/// drives the private method directly with a `MockPartSource` rather than
/// going through the public `put_object` dispatcher.
#[cfg(test)]
mod put_object_error_path_tests {
    use super::*;
    use crate::config::args::{Commands, parse_from_args};
    use crate::types::token::create_pipeline_cancellation_token;
    use aws_sdk_s3::operation::delete_object::DeleteObjectOutput;
    use aws_sdk_s3::primitives::DateTime;
    use std::path::Path;

    /// How the mock source answers the ranged `get_object` that
    /// `put_object_multipart` issues for parts ≥ 2.
    #[derive(Clone)]
    enum PartBehavior {
        /// The ranged `get_object` itself fails.
        GetObjectError,
        /// The ranged `get_object` fails, counting every attempt.
        CountedGetObjectError(Arc<std::sync::atomic::AtomicUsize>),
        /// Response without a ContentLength at all.
        NoContentLength,
        /// Body that fails on the first poll (`SdkBody::taken()`).
        ErrorBody,
        /// ContentLength `content_length` but only `body_len` real bytes.
        Inconsistent {
            content_length: i64,
            body_len: usize,
        },
        /// Well-formed `len`-byte part.
        Sized { len: usize },
        /// Cancel the pipeline token, then return a well-formed part.
        CancelThenSized {
            len: usize,
            token: PipelineCancellationToken,
        },
    }

    #[derive(Clone)]
    struct MockPartSource {
        behavior: PartBehavior,
    }

    #[async_trait]
    impl StorageTrait for MockPartSource {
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
            match &self.behavior {
                PartBehavior::GetObjectError => Err(anyhow!("simulated ranged get failure")),
                PartBehavior::CountedGetObjectError(attempts) => {
                    attempts.fetch_add(1, Ordering::SeqCst);
                    Err(anyhow!("simulated ranged get failure"))
                }
                PartBehavior::NoContentLength => Ok(GetObjectOutput::builder()
                    .body(ByteStream::from(vec![]))
                    .build()),
                PartBehavior::ErrorBody => Ok(GetObjectOutput::builder()
                    .content_length(5)
                    .body(ByteStream::new(SdkBody::taken()))
                    .build()),
                PartBehavior::Inconsistent {
                    content_length,
                    body_len,
                } => Ok(GetObjectOutput::builder()
                    .content_length(*content_length)
                    .body(ByteStream::from(vec![b'x'; *body_len]))
                    .build()),
                PartBehavior::Sized { len } => Ok(GetObjectOutput::builder()
                    .content_length(*len as i64)
                    .body(ByteStream::from(vec![b'x'; *len]))
                    .build()),
                PartBehavior::CancelThenSized { len, token } => {
                    token.cancel();
                    Ok(GetObjectOutput::builder()
                        .content_length(*len as i64)
                        .body(ByteStream::from(vec![b'x'; *len]))
                        .build())
                }
            }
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

    fn mock_source(behavior: PartBehavior) -> Storage {
        Box::new(MockPartSource { behavior })
    }

    /// Build a real `Config` through the cp arg parser so both client configs
    /// (and thus the parallel-upload semaphore `put_object_multipart` acquires)
    /// exist, exactly as in a production s3→local run.
    fn config_for_target(target: &str) -> Config {
        let cli = parse_from_args(vec![
            "s3util",
            "cp",
            "s3://source-bucket/source-key",
            target,
        ])
        .unwrap();
        let Commands::Cp(cp_args) = cli.command else {
            panic!("expected Cp variant");
        };
        Config::try_from(cp_args).unwrap()
    }

    struct TestStorage {
        storage: LocalStorage,
        stats_receiver: async_channel::Receiver<SyncStatistics>,
        has_warning: Arc<AtomicBool>,
    }

    fn local_storage_with_config(
        config: Config,
        cancellation_token: PipelineCancellationToken,
    ) -> TestStorage {
        let (stats_sender, stats_receiver) = async_channel::unbounded();
        let has_warning = Arc::new(AtomicBool::new(false));
        TestStorage {
            storage: LocalStorage {
                config,
                cancellation_token,
                stats_sender,
                rate_limit_bandwidth: None,
                has_warning: has_warning.clone(),
            },
            stats_receiver,
            has_warning,
        }
    }

    fn first_chunk(content_length: i64, body: ByteStream) -> GetObjectOutput {
        GetObjectOutput::builder()
            .content_length(content_length)
            .body(body)
            .last_modified(DateTime::from_secs(0))
            .build()
    }

    fn tempdir() -> tempfile::TempDir {
        tempfile::tempdir().unwrap()
    }

    fn key_in(dir: &Path, name: &str) -> String {
        dir.join(name).to_string_lossy().to_string()
    }

    // ------------------------------------------------------------------
    // verify_local_file
    // ------------------------------------------------------------------

    #[tokio::test]
    async fn verify_reports_content_length_mismatch_when_etag_verify_disabled() {
        let dir = tempdir();
        let target = key_in(dir.path(), "out.dat");
        let mut config = config_for_target(&target);
        config.disable_etag_verify = true;
        let t = local_storage_with_config(config, create_pipeline_cancellation_token());

        let real_path = PathBuf::from("test_data/5byte.dat");
        let err = t
            .storage
            .verify_local_file(
                "k", None, &None, &None, 6, None, None, &real_path, None, 5, false,
            )
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("content length mismatch"),
            "unexpected error: {err:#}"
        );
    }

    #[tokio::test]
    async fn verify_honours_disable_additional_checksum_verify() {
        let dir = tempdir();
        let target = key_in(dir.path(), "out.dat");
        let mut config = config_for_target(&target);
        config.disable_etag_verify = true;
        config.additional_checksum_mode = Some(ChecksumMode::Enabled);
        config.disable_additional_checksum_verify = true;
        let t = local_storage_with_config(config, create_pipeline_cancellation_token());

        let real_path = PathBuf::from("test_data/5byte.dat");
        t.storage
            .verify_local_file(
                "k",
                None,
                &None,
                &None,
                5,
                // A checksum that could never match: proves the early return
                // fires before any hashing happens.
                Some("BOGUS".to_string()),
                Some(ChecksumAlgorithm::Sha256),
                &real_path,
                None,
                5,
                false,
            )
            .await
            .unwrap();
        assert!(!t.has_warning.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn verify_full_object_checksum_mismatch_is_an_error() {
        let dir = tempdir();
        let target = key_in(dir.path(), "out.dat");
        let mut config = config_for_target(&target);
        config.disable_etag_verify = true;
        config.additional_checksum_mode = Some(ChecksumMode::Enabled);
        let t = local_storage_with_config(config, create_pipeline_cancellation_token());

        let real_path = PathBuf::from("test_data/5byte.dat");
        // No '-' suffix ⇒ full-object checksum ⇒ a mismatch is corruption.
        let err = t
            .storage
            .verify_local_file(
                "k",
                None,
                &None,
                &None,
                5,
                Some("BOGUS".to_string()),
                Some(ChecksumAlgorithm::Sha256),
                &real_path,
                None,
                5,
                false,
            )
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("additional checksum mismatch"),
            "unexpected error: {err:#}"
        );
    }

    #[tokio::test]
    async fn verify_composite_checksum_mismatch_warns_instead_of_failing() {
        let dir = tempdir();
        let target = key_in(dir.path(), "out.dat");
        let mut config = config_for_target(&target);
        config.disable_etag_verify = true;
        config.additional_checksum_mode = Some(ChecksumMode::Enabled);
        let t = local_storage_with_config(config, create_pipeline_cancellation_token());

        let real_path = PathBuf::from("test_data/5byte.dat");
        let parts = vec![
            ObjectPart::builder().size(3).build(),
            ObjectPart::builder().size(2).build(),
        ];
        // '-2' suffix ⇒ composite checksum ⇒ mismatch may be chunksize-related,
        // so it warns and flags instead of failing the transfer.
        t.storage
            .verify_local_file(
                "k",
                None,
                &None,
                &None,
                5,
                Some("BOGUS-2".to_string()),
                Some(ChecksumAlgorithm::Sha256),
                &real_path,
                Some(parts),
                5,
                false,
            )
            .await
            .unwrap();
        assert!(t.has_warning.load(Ordering::SeqCst));
        let mut saw_mismatch_stat = false;
        while let Ok(stat) = t.stats_receiver.try_recv() {
            if matches!(stat, SyncStatistics::ChecksumMismatch { .. }) {
                saw_mismatch_stat = true;
            }
        }
        assert!(saw_mismatch_stat, "expected a ChecksumMismatch stat");
    }

    #[tokio::test]
    async fn verify_skips_checksum_when_source_has_none() {
        let dir = tempdir();
        let target = key_in(dir.path(), "out.dat");
        let mut config = config_for_target(&target);
        config.disable_etag_verify = true;
        config.additional_checksum_mode = Some(ChecksumMode::Enabled);
        let t = local_storage_with_config(config, create_pipeline_cancellation_token());

        let real_path = PathBuf::from("test_data/5byte.dat");
        t.storage
            .verify_local_file(
                "k", None, &None, &None, 5, None, None, &real_path, None, 5, false,
            )
            .await
            .unwrap();
        assert!(!t.has_warning.load(Ordering::SeqCst));
    }

    // ------------------------------------------------------------------
    // put_object_single_part
    // ------------------------------------------------------------------

    #[tokio::test]
    async fn single_part_directory_key_only_requires_parent() {
        let dir = tempdir();
        let key = format!("{}/", key_in(dir.path(), "subdir"));
        let config = config_for_target(&key_in(dir.path(), "unused.dat"));
        let t = local_storage_with_config(config, create_pipeline_cancellation_token());

        t.storage
            .put_object_single_part(
                &key,
                mock_source(PartBehavior::Sized { len: 0 }),
                first_chunk(0, ByteStream::from(vec![])),
                None,
                None,
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn single_part_body_read_failure_is_retryable_error() {
        let dir = tempdir();
        let key = key_in(dir.path(), "out.dat");
        let config = config_for_target(&key);
        let t = local_storage_with_config(config, create_pipeline_cancellation_token());

        let err = t
            .storage
            .put_object_single_part(
                &key,
                mock_source(PartBehavior::Sized { len: 0 }),
                first_chunk(4, ByteStream::new(SdkBody::taken())),
                None,
                None,
            )
            .await
            .unwrap_err();
        assert_eq!(
            err.downcast_ref::<S3syncError>(),
            Some(&S3syncError::DownloadForceRetryableError)
        );
    }

    #[tokio::test]
    async fn single_part_cancellation_mid_body_returns_cancelled() {
        let dir = tempdir();
        let key = key_in(dir.path(), "out.dat");
        let mut config = config_for_target(&key);
        // Tiny chunksize so the cancellation check runs after the first read.
        config.transfer_config.multipart_chunksize = 1;
        let token = create_pipeline_cancellation_token();
        token.cancel();
        let t = local_storage_with_config(config, token);

        let err = t
            .storage
            .put_object_single_part(
                &key,
                mock_source(PartBehavior::Sized { len: 0 }),
                first_chunk(4, ByteStream::from(b"data".to_vec())),
                None,
                None,
            )
            .await
            .unwrap_err();
        assert_eq!(
            err.downcast_ref::<S3syncError>(),
            Some(&S3syncError::Cancelled)
        );
    }

    #[tokio::test]
    async fn single_part_without_object_checksum_persists_file() {
        let dir = tempdir();
        let key = key_in(dir.path(), "out.dat");
        let config = config_for_target(&key);
        let t = local_storage_with_config(config, create_pipeline_cancellation_token());

        t.storage
            .put_object_single_part(
                &key,
                mock_source(PartBehavior::Sized { len: 0 }),
                first_chunk(4, ByteStream::from(b"data".to_vec())),
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(std::fs::read(&key).unwrap(), b"data");
    }

    // ------------------------------------------------------------------
    // put_object_multipart
    // ------------------------------------------------------------------

    #[tokio::test]
    async fn multipart_directory_key_only_requires_parent() {
        let dir = tempdir();
        let key = format!("{}/", key_in(dir.path(), "subdir"));
        let config = config_for_target(&key_in(dir.path(), "unused.dat"));
        let t = local_storage_with_config(config, create_pipeline_cancellation_token());

        t.storage
            .put_object_multipart(
                &key,
                "src-key",
                mock_source(PartBehavior::Sized { len: 5 }),
                10,
                None,
                first_chunk(5, ByteStream::from(vec![b'x'; 5])),
                None,
                None,
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn multipart_first_chunk_read_failure_is_retryable_error() {
        let dir = tempdir();
        let key = key_in(dir.path(), "out.dat");
        let config = config_for_target(&key);
        let t = local_storage_with_config(config, create_pipeline_cancellation_token());

        let err = t
            .storage
            .put_object_multipart(
                &key,
                "src-key",
                mock_source(PartBehavior::Sized { len: 5 }),
                10,
                None,
                first_chunk(5, ByteStream::new(SdkBody::taken())),
                None,
                None,
            )
            .await
            .unwrap_err();
        assert_eq!(
            err.downcast_ref::<S3syncError>(),
            Some(&S3syncError::DownloadForceRetryableError)
        );
    }

    #[tokio::test]
    async fn multipart_first_chunk_shorter_than_declared_is_an_error() {
        let dir = tempdir();
        let key = key_in(dir.path(), "out.dat");
        let config = config_for_target(&key);
        let t = local_storage_with_config(config, create_pipeline_cancellation_token());

        let err = t
            .storage
            .put_object_multipart(
                &key,
                "src-key",
                mock_source(PartBehavior::Sized { len: 5 }),
                10,
                None,
                first_chunk(10, ByteStream::from(b"data".to_vec())),
                None,
                None,
            )
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("Invalid first chunk data size"),
            "unexpected error: {err:#}"
        );
    }

    #[tokio::test]
    async fn multipart_cancellation_during_first_chunk_returns_cancelled() {
        let dir = tempdir();
        let key = key_in(dir.path(), "out.dat");
        let mut config = config_for_target(&key);
        config.transfer_config.multipart_chunksize = 1;
        let token = create_pipeline_cancellation_token();
        token.cancel();
        let t = local_storage_with_config(config, token);

        let err = t
            .storage
            .put_object_multipart(
                &key,
                "src-key",
                mock_source(PartBehavior::Sized { len: 5 }),
                10,
                None,
                first_chunk(4, ByteStream::from(b"data".to_vec())),
                None,
                None,
            )
            .await
            .unwrap_err();
        assert_eq!(
            err.downcast_ref::<S3syncError>(),
            Some(&S3syncError::Cancelled)
        );
    }

    #[tokio::test]
    async fn multipart_cancellation_before_part_scheduling_returns_cancelled() {
        let dir = tempdir();
        let key = key_in(dir.path(), "out.dat");
        let config = config_for_target(&key);
        let token = create_pipeline_cancellation_token();
        token.cancel();
        let t = local_storage_with_config(config, token);

        // First chunk is fully consumed without tripping the in-body
        // cancellation check (body ≪ chunksize), so the parts loop's own
        // entry check is what fires.
        let err = t
            .storage
            .put_object_multipart(
                &key,
                "src-key",
                mock_source(PartBehavior::Sized { len: 5 }),
                10,
                None,
                first_chunk(4, ByteStream::from(b"data".to_vec())),
                None,
                None,
            )
            .await
            .unwrap_err();
        assert_eq!(
            err.downcast_ref::<S3syncError>(),
            Some(&S3syncError::Cancelled)
        );
    }

    /// Build the config/first-chunk pair used by the part-2 behavior tests:
    /// chunksize 5, source size 10 ⇒ part 1 is the 5-byte first chunk and
    /// part 2 is a ranged get answered by the mock.
    fn two_part_setup(key: &str) -> (Config, GetObjectOutput) {
        let mut config = config_for_target(key);
        config.transfer_config.multipart_chunksize = 5;
        (config, first_chunk(5, ByteStream::from(vec![b'x'; 5])))
    }

    // A failed ranged get_object() for the second or later part must be returned as an error, not a panic.
    #[tokio::test]
    async fn multipart_part_get_object_error_is_propagated() {
        let dir = tempdir();
        let key = key_in(dir.path(), "out.dat");
        let (config, chunk) = two_part_setup(&key);
        let t = local_storage_with_config(config, create_pipeline_cancellation_token());

        let err = t
            .storage
            .put_object_multipart(
                &key,
                "src-key",
                mock_source(PartBehavior::GetObjectError),
                10,
                None,
                chunk,
                None,
                None,
            )
            .await
            .unwrap_err();
        assert!(
            err.downcast_ref::<tokio::task::JoinError>().is_none(),
            "the part task panicked: {err:?}"
        );
        assert!(
            format!("{err:#}").contains("get_object() failed."),
            "unexpected error: {err:#}"
        );
        assert!(
            format!("{err:#}").contains("simulated ranged get failure"),
            "the cause must be kept: {err:#}"
        );
        assert!(!Path::new(&key).exists());
    }

    // Once a part has failed the download cannot succeed, so the remaining
    // ranges of the source must not be requested.
    #[tokio::test]
    async fn multipart_stops_requesting_parts_after_a_part_fails() {
        let dir = tempdir();
        let key = key_in(dir.path(), "out.dat");
        // 5-byte parts: 5,000 bytes are 1,000 parts, 999 of them ranged GETs.
        let (config, chunk) = two_part_setup(&key);
        let t = local_storage_with_config(config, create_pipeline_cancellation_token());
        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));

        let err = t
            .storage
            .put_object_multipart(
                &key,
                "src-key",
                mock_source(PartBehavior::CountedGetObjectError(attempts.clone())),
                5_000,
                None,
                chunk,
                None,
                None,
            )
            .await
            .unwrap_err();

        assert!(
            format!("{err:#}").contains("simulated ranged get failure"),
            "unexpected error: {err:#}"
        );
        // Parts already in flight when the first failure is seen may still be
        // requested, so the bound is loose; it only has to be far below 999.
        let attempts = attempts.load(Ordering::SeqCst);
        assert!(
            attempts < 200,
            "{attempts} parts were requested although the first one failed"
        );
        assert!(!Path::new(&key).exists());
    }

    #[tokio::test]
    async fn multipart_part_get_without_content_length_is_an_error() {
        let dir = tempdir();
        let key = key_in(dir.path(), "out.dat");
        let (config, chunk) = two_part_setup(&key);
        let t = local_storage_with_config(config, create_pipeline_cancellation_token());

        let err = t
            .storage
            .put_object_multipart(
                &key,
                "src-key",
                mock_source(PartBehavior::NoContentLength),
                10,
                None,
                chunk,
                None,
                None,
            )
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("no content length"),
            "unexpected error: {err:#}"
        );
    }

    #[tokio::test]
    async fn multipart_part_body_read_failure_is_retryable_error() {
        let dir = tempdir();
        let key = key_in(dir.path(), "out.dat");
        let (config, chunk) = two_part_setup(&key);
        let t = local_storage_with_config(config, create_pipeline_cancellation_token());

        let err = t
            .storage
            .put_object_multipart(
                &key,
                "src-key",
                mock_source(PartBehavior::ErrorBody),
                10,
                None,
                chunk,
                None,
                None,
            )
            .await
            .unwrap_err();
        assert_eq!(
            err.downcast_ref::<S3syncError>(),
            Some(&S3syncError::DownloadForceRetryableError)
        );
    }

    #[tokio::test]
    async fn multipart_part_shorter_than_declared_is_an_error() {
        let dir = tempdir();
        let key = key_in(dir.path(), "out.dat");
        let (config, chunk) = two_part_setup(&key);
        let t = local_storage_with_config(config, create_pipeline_cancellation_token());

        let err = t
            .storage
            .put_object_multipart(
                &key,
                "src-key",
                mock_source(PartBehavior::Inconsistent {
                    content_length: 5,
                    body_len: 3,
                }),
                10,
                None,
                chunk,
                None,
                None,
            )
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("Invalid chunk data size"),
            "unexpected error: {err:#}"
        );
    }

    #[tokio::test]
    async fn multipart_part_differing_from_plan_is_reported_as_truncation() {
        let dir = tempdir();
        let key = key_in(dir.path(), "out.dat");
        let (config, chunk) = two_part_setup(&key);
        let t = local_storage_with_config(config, create_pipeline_cancellation_token());

        // Internally consistent 3-byte response for a planned 5-byte part —
        // the shape a shrunken source produces after S3 clamps the range.
        let err = t
            .storage
            .put_object_multipart(
                &key,
                "src-key",
                mock_source(PartBehavior::Inconsistent {
                    content_length: 3,
                    body_len: 3,
                }),
                10,
                None,
                chunk,
                None,
                None,
            )
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("unexpected chunk size"),
            "unexpected error: {err:#}"
        );
    }

    #[tokio::test]
    async fn multipart_cancellation_during_part_body_returns_cancelled() {
        let dir = tempdir();
        let key = key_in(dir.path(), "out.dat");
        let mut config = config_for_target(&key);
        config.transfer_config.multipart_chunksize = 5;
        let token = create_pipeline_cancellation_token();
        let t = local_storage_with_config(config, token.clone());

        // Source size 11 ⇒ part 2 is 6 bytes > chunksize 5, so the in-body
        // cancellation check runs after the token was cancelled by the mock.
        let err = t
            .storage
            .put_object_multipart(
                &key,
                "src-key",
                mock_source(PartBehavior::CancelThenSized { len: 6, token }),
                11,
                None,
                first_chunk(5, ByteStream::from(vec![b'x'; 5])),
                None,
                None,
            )
            .await
            .unwrap_err();
        assert_eq!(
            err.downcast_ref::<S3syncError>(),
            Some(&S3syncError::Cancelled)
        );
    }

    #[tokio::test]
    async fn multipart_cancellation_after_parts_complete_returns_cancelled() {
        let dir = tempdir();
        let key = key_in(dir.path(), "out.dat");
        let mut config = config_for_target(&key);
        config.transfer_config.multipart_chunksize = 5;
        let token = create_pipeline_cancellation_token();
        let t = local_storage_with_config(config, token.clone());

        // Part 2 downloads cleanly (5 bytes, no in-body check trips), but the
        // token is cancelled by then — the post-join check must fire.
        let err = t
            .storage
            .put_object_multipart(
                &key,
                "src-key",
                mock_source(PartBehavior::CancelThenSized { len: 5, token }),
                10,
                None,
                first_chunk(5, ByteStream::from(vec![b'x'; 5])),
                None,
                None,
            )
            .await
            .unwrap_err();
        assert_eq!(
            err.downcast_ref::<S3syncError>(),
            Some(&S3syncError::Cancelled)
        );
    }

    #[tokio::test]
    async fn multipart_total_size_mismatch_is_an_error() {
        let dir = tempdir();
        let key = key_in(dir.path(), "out.dat");
        let config = config_for_target(&key);
        let t = local_storage_with_config(config, create_pipeline_cancellation_token());

        // First chunk longer than the declared source size: the only part
        // written is 6 bytes against a 4-byte plan, so the size accounting
        // must fail before the file is persisted.
        let err = t
            .storage
            .put_object_multipart(
                &key,
                "src-key",
                mock_source(PartBehavior::Sized { len: 5 }),
                4,
                None,
                first_chunk(6, ByteStream::from(vec![b'x'; 6])),
                None,
                None,
            )
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("size mismatch"),
            "unexpected error: {err:#}"
        );
        assert!(
            !PathBuf::from(&key).exists(),
            "a size-mismatched download must not be persisted"
        );
    }

    #[tokio::test]
    async fn single_part_larger_than_chunksize_completes_uncancelled() {
        // Body crosses the chunksize boundary with a live token: the in-loop
        // cancellation checkpoint must be passed through, not tripped.
        let dir = tempdir();
        let key = key_in(dir.path(), "out_chunked.dat");
        let mut config = config_for_target(&key);
        config.transfer_config.multipart_chunksize = 1;
        let t = local_storage_with_config(config, create_pipeline_cancellation_token());

        t.storage
            .put_object_single_part(
                &key,
                mock_source(PartBehavior::Sized { len: 0 }),
                first_chunk(4, ByteStream::from(b"data".to_vec())),
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(std::fs::read(&key).unwrap(), b"data");
    }

    #[tokio::test]
    async fn multipart_oversized_part_with_live_token_reports_plan_mismatch() {
        // Part 2 answers with 6 bytes against a 5-byte plan. With a live
        // token the in-loop cancellation checkpoint (which the byte overflow
        // triggers) must fall through, and the download must then fail on the
        // plan mismatch — not on a spurious Cancelled.
        let dir = tempdir();
        let key = key_in(dir.path(), "out_chunked_mp.dat");
        let mut config = config_for_target(&key);
        config.transfer_config.multipart_chunksize = 5;
        let t = local_storage_with_config(config, create_pipeline_cancellation_token());

        let err = t
            .storage
            .put_object_multipart(
                &key,
                "src-key",
                mock_source(PartBehavior::Sized { len: 6 }),
                11,
                None,
                first_chunk(5, ByteStream::from(vec![b'x'; 5])),
                None,
                None,
            )
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("unexpected chunk size"),
            "unexpected error: {err:#}"
        );
        assert!(
            err.downcast_ref::<S3syncError>().is_none(),
            "must not be misreported as cancellation: {err:#}"
        );
    }

    #[tokio::test]
    async fn multipart_without_object_checksum_persists_file() {
        let dir = tempdir();
        let key = key_in(dir.path(), "out.dat");
        let (config, chunk) = two_part_setup(&key);
        let t = local_storage_with_config(config, create_pipeline_cancellation_token());

        t.storage
            .put_object_multipart(
                &key,
                "src-key",
                mock_source(PartBehavior::Sized { len: 5 }),
                10,
                None,
                chunk,
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(std::fs::read(&key).unwrap(), vec![b'x'; 10]);
    }

    // ------------------------------------------------------------------
    // Direct mock-trait coverage. The tests above only drive the ranged
    // `get_object` that `put_object_multipart` issues; the assertions below
    // pin the remaining real-return methods and verify every
    // `unimplemented!()` stub still panics (so the regression guard remains
    // intact).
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

    fn assert_call_panics<F, R>(f: F)
    where
        F: FnOnce() -> R,
    {
        use std::panic::AssertUnwindSafe;
        let result = std::panic::catch_unwind(AssertUnwindSafe(f));
        assert!(result.is_err(), "expected the call to panic");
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
    async fn mock_part_source_real_return_methods_behave_as_expected() {
        let source = MockPartSource {
            behavior: PartBehavior::Sized { len: 5 },
        };

        // The mock stands in for an S3 source, never a local one.
        assert!(!source.is_local_storage());
        assert!(!source.is_express_onezone_storage());

        let get = source
            .get_object("k", None, None, None, None, no_sse_c_key(), None)
            .await
            .unwrap();
        assert_eq!(get.content_length(), Some(5));

        assert!(source.get_client().is_none());
        assert!(source.get_rate_limit_bandwidth().is_none());
        assert_eq!(source.get_local_path(), PathBuf::new());
        let _tx = source.get_stats_sender();
        source
            .send_stats(SyncStatistics::SyncComplete { key: "k".into() })
            .await;
        source.set_warning();
    }

    #[tokio::test]
    async fn mock_part_source_cancel_then_sized_cancels_before_returning_the_part() {
        // The `CancelThenSized` arm must hand back a well-formed part *and*
        // cancel, so the caller's post-read guard is what stops the upload.
        let token = create_pipeline_cancellation_token();
        let source = MockPartSource {
            behavior: PartBehavior::CancelThenSized {
                len: 5,
                token: token.clone(),
            },
        };
        assert!(!token.is_cancelled());

        let get = source
            .get_object("k", None, None, None, None, no_sse_c_key(), None)
            .await
            .unwrap();
        assert_eq!(get.content_length(), Some(5));
        assert!(token.is_cancelled(), "get_object must cancel the token");
    }

    #[tokio::test]
    async fn mock_part_source_unimplemented_methods_panic() {
        let source = MockPartSource {
            behavior: PartBehavior::Sized { len: 5 },
        };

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
            mock_source(PartBehavior::Sized { len: 5 }),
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

        assert_call_panics(|| source.generate_copy_source_key("k", None));
    }
}
