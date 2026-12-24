use crate::config::args::common_client::CommonClientArgs;
use crate::config::args::value_parser::storage_path;
use crate::types::StoragePath;
use clap::Parser;
use clap::builder::NonEmptyStringValueParser;

const TARGET_NOT_S3: &str = "head-object target must be s3://<BUCKET>/<KEY>\n";
const TARGET_KEY_EMPTY: &str = "head-object target must include a key (s3://<BUCKET>/<KEY>)\n";

#[derive(Parser, Clone, Debug)]
pub struct HeadObjectArgs {
    #[arg(
        help = "s3://<BUCKET_NAME>/<KEY>",
        value_parser = storage_path::check_storage_path,
        required_unless_present = "auto_complete_shell"
    )]
    pub target: Option<String>,

    /// Version ID of the source object
    #[arg(long, value_parser = NonEmptyStringValueParser::new(), help_heading = "Object Options")]
    pub source_version_id: Option<String>,

    /// Request the additional checksum from S3 (sets ChecksumMode=ENABLED)
    #[arg(long, default_value_t = false, help_heading = "Object Options")]
    pub enable_additional_checksum: bool,

    /// SSE-C algorithm used when the object was written with SSE-C (e.g. AES256)
    #[arg(long, env, help_heading = "Encryption")]
    pub source_sse_c: Option<String>,

    /// Base64-encoded SSE-C key matching the one used to write the object
    #[arg(long, env, hide_env_values = true, help_heading = "Encryption")]
    pub source_sse_c_key: Option<String>,

    /// Base64-encoded MD5 of the SSE-C key
    #[arg(long, env, hide_env_values = true, help_heading = "Encryption")]
    pub source_sse_c_key_md5: Option<String>,

    #[command(flatten)]
    pub common: CommonClientArgs,
}

impl HeadObjectArgs {
    pub fn auto_complete_shell(&self) -> Option<clap_complete::shells::Shell> {
        self.common.auto_complete_shell
    }

    /// Returns the validated `(bucket, key)` pair.
    ///
    /// Errors if the target is not an S3 path or if the key is empty.
    pub fn bucket_key(&self) -> Result<(String, String), String> {
        let raw = self
            .target
            .as_deref()
            .ok_or_else(|| TARGET_NOT_S3.to_string())?;
        match storage_path::parse_storage_path(raw) {
            StoragePath::S3 { bucket, prefix } => {
                if prefix.is_empty() {
                    return Err(TARGET_KEY_EMPTY.to_string());
                }
                Ok((bucket, prefix))
            }
            _ => Err(TARGET_NOT_S3.to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[derive(Parser, Debug)]
    #[command(name = "test")]
    struct TestCli {
        #[command(subcommand)]
        cmd: TestSub,
    }

    #[derive(clap::Subcommand, Debug)]
    enum TestSub {
        HeadObject(HeadObjectArgs),
    }

    fn parse(args: &[&str]) -> HeadObjectArgs {
        let cli = TestCli::try_parse_from(args).unwrap();
        let TestSub::HeadObject(a) = cli.cmd;
        a
    }

    #[test]
    fn accepts_bucket_and_key() {
        let a = parse(&["test", "head-object", "s3://my-bucket/my-key"]);
        let (bucket, key) = a.bucket_key().unwrap();
        assert_eq!(bucket, "my-bucket");
        assert_eq!(key, "my-key");
    }

    #[test]
    fn accepts_nested_key() {
        let a = parse(&["test", "head-object", "s3://my-bucket/dir/subdir/file.txt"]);
        let (bucket, key) = a.bucket_key().unwrap();
        assert_eq!(bucket, "my-bucket");
        assert_eq!(key, "dir/subdir/file.txt");
    }

    #[test]
    fn rejects_bucket_only_path() {
        let a = parse(&["test", "head-object", "s3://my-bucket"]);
        assert!(a.bucket_key().is_err());
    }

    #[test]
    fn rejects_bucket_with_trailing_slash() {
        let a = parse(&["test", "head-object", "s3://my-bucket/"]);
        assert!(a.bucket_key().is_err());
    }

    #[test]
    fn missing_positional_with_auto_complete_shell_is_ok() {
        let a = parse(&["test", "head-object", "--auto-complete-shell", "bash"]);
        assert!(a.target.is_none());
        assert!(a.auto_complete_shell().is_some());
    }

    #[test]
    fn accepts_source_version_id() {
        let a = parse(&[
            "test",
            "head-object",
            "s3://my-bucket/my-key",
            "--source-version-id",
            "abc123",
        ]);
        assert_eq!(a.source_version_id.as_deref(), Some("abc123"));
    }

    #[test]
    fn enable_additional_checksum_defaults_to_false() {
        let a = parse(&["test", "head-object", "s3://my-bucket/my-key"]);
        assert!(!a.enable_additional_checksum);
    }

    #[test]
    fn enable_additional_checksum_can_be_set() {
        let a = parse(&[
            "test",
            "head-object",
            "s3://my-bucket/my-key",
            "--enable-additional-checksum",
        ]);
        assert!(a.enable_additional_checksum);
    }

    #[test]
    fn bucket_key_rejects_non_s3_target() {
        let a = parse(&["test", "head-object", "/tmp/local"]);
        let err = a.bucket_key().unwrap_err();
        assert!(err.contains("must be s3://"), "unexpected err: {err}");
    }
}
