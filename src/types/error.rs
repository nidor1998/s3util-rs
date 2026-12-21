use anyhow::Error;
use thiserror::Error;

#[derive(Error, Debug, PartialEq)]
pub enum S3syncError {
    #[error("cancelled")]
    Cancelled,
    #[error("an error occurred while downloading an object")]
    DownloadForceRetryableError,
    #[error(
        "the source object was modified during the transfer. the object in the target storage does not match the source and needs a re-sync."
    )]
    SourceObjectModifiedDuringUpload,
}

/// Returns true when the source object was modified while it was uploaded, and that was only
/// detected after the upload was committed.
///
/// The object in the target storage does not match the source: it needs a re-sync.
pub fn is_source_object_modified_during_upload_error(e: &Error) -> bool {
    matches!(
        e.downcast_ref::<S3syncError>(),
        Some(S3syncError::SourceObjectModifiedDuringUpload)
    )
}

pub fn is_cancelled_error(e: &Error) -> bool {
    if let Some(err) = e.downcast_ref::<S3syncError>() {
        return *err == S3syncError::Cancelled;
    }

    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::anyhow;
    #[test]
    fn is_cancelled_error_test() {
        assert!(is_cancelled_error(&anyhow!(S3syncError::Cancelled)));
        assert!(!is_cancelled_error(&anyhow!(
            S3syncError::DownloadForceRetryableError
        )));
    }

    #[test]
    fn is_source_object_modified_during_upload_error_test() {
        assert!(is_source_object_modified_during_upload_error(&anyhow!(
            S3syncError::SourceObjectModifiedDuringUpload
        )));
        assert!(!is_source_object_modified_during_upload_error(&anyhow!(
            S3syncError::Cancelled
        )));
        assert!(!is_source_object_modified_during_upload_error(&anyhow!(
            "other error"
        )));
        assert!(!is_cancelled_error(&anyhow!(
            S3syncError::SourceObjectModifiedDuringUpload
        )));
    }

    #[test]
    fn is_cancelled_error_false_for_non_s3sync_error() {
        assert!(!is_cancelled_error(&anyhow!("unrelated error")));
    }

    #[test]
    fn is_cancelled_error_through_context_wrap() {
        use anyhow::Context;
        let err = Err::<(), _>(anyhow!(S3syncError::Cancelled))
            .context("failed to upload to target: foo")
            .unwrap_err();
        assert!(is_cancelled_error(&err));
    }
}
