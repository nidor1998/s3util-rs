use std::ffi::OsString;

/// Environment variables that were read into the options (or the positional argument) of the same
/// name in v1.13.0 or earlier.
///
/// Ignoring them could silently change what s3util does (e.g. `rm` without `SOURCE_VERSION_ID`
/// deletes the current version instead of the specified one), so they are rejected instead.
///
/// `AWS_CONFIG_FILE` and `AWS_SHARED_CREDENTIALS_FILE` are not included, because the AWS SDK still
/// reads them.
const REMOVED_ENV_VARS: &[&str] = &[
    // Not read since v1.13.0.
    "DRY_RUN",
    "IF_NONE_MATCH",
    "CONTENT_TYPE",
    "CONTENT_ENCODING",
    "CONTENT_LANGUAGE",
    "CONTENT_DISPOSITION",
    "CACHE_CONTROL",
    "EXPIRES",
    "METADATA",
    "TAGGING",
    "ACL",
    "SSE",
    "EXPIRES_IN",
    "DAYS",
    "TIER",
    "POLICY",
    // Read up to v1.13.0.
    "SHOW_PROGRESS",
    "SERVER_SIDE_COPY",
    "ADDITIONAL_CHECKSUM_ALGORITHM",
    "FULL_OBJECT_CHECKSUM",
    "ENABLE_ADDITIONAL_CHECKSUM",
    "DISABLE_DEFAULT_CHECKSUM",
    "DISABLE_MULTIPART_VERIFY",
    "DISABLE_ETAG_VERIFY",
    "DISABLE_ADDITIONAL_CHECKSUM_VERIFY",
    "MULTIPART_THRESHOLD",
    "MULTIPART_CHUNKSIZE",
    "AUTO_CHUNKSIZE",
    "WEBSITE_REDIRECT",
    "NO_SYNC_SYSTEM_METADATA",
    "NO_SYNC_USER_DEFINED_METADATA",
    "DISABLE_TAGGING",
    "SOURCE_VERSION_ID",
    "ENABLE_SYNC_OBJECT_ANNOTATIONS",
    "DISABLE_CHECK_ANNOTATION_ETAG",
    "NO_GUESS_MIME_TYPE",
    "PUT_LAST_MODIFIED_METADATA",
    "AUTO_COMPLETE_SHELL",
    "DISABLE_STALLED_STREAM_PROTECTION",
    "DISABLE_PAYLOAD_SIGNING",
    "DISABLE_CONTENT_MD5_HEADER",
    "DISABLE_EXPRESS_ONE_ZONE_ADDITIONAL_CHECKSUM",
    "SKIP_EXISTING",
    "BUCKET_NAMESPACE",
    "CREATE_BUCKET_CONFIGURATION",
    "IF_NOT_EXISTS",
    "ANNOTATION_NAME",
    "TARGET_VERSION_ID",
    "POLICY_ONLY",
    "ANNOTATION_PREFIX",
    "NO_FAIL_ON_VERIFY_ERROR",
    "CORS_CONFIGURATION",
    "SERVER_SIDE_ENCRYPTION_CONFIGURATION",
    "LIFECYCLE_CONFIGURATION",
    "TRANSITION_DEFAULT_MINIMUM_OBJECT_SIZE",
    "BUCKET_LOGGING_STATUS",
    "NOTIFICATION_CONFIGURATION",
    "REPLICATION_CONFIGURATION",
    "WEBSITE_CONFIGURATION",
    "ANNOTATION_PAYLOAD",
    "PUBLIC_ACCESS_BLOCK_CONFIGURATION",
    "SOURCE_IF_MATCH",
    "SOURCE_IF_NONE_MATCH",
    "TARGET_IF_MATCH",
    "TARGET_IF_NONE_MATCH",
];

/// Return an error if a removed environment variable of an option of `subcommand` is set, whatever
/// its value is.
///
/// The variables of the options `subcommand` does not have are accepted, because it never read
/// them. Values are not included in the error, because they may be sensitive.
///
/// `Config::try_from` runs this check for `cp` and `mv`. A program that runs the other subcommands
/// through this library has to call it by itself. Skip it when a completion script is generated.
pub fn check_removed_env_vars(subcommand: &clap::Command) -> Result<(), String> {
    check(subcommand, |name| std::env::var_os(name))
}

fn check(
    subcommand: &clap::Command,
    get_env: impl Fn(&str) -> Option<OsString>,
) -> Result<(), String> {
    let specified: Vec<String> = removed_env_vars(subcommand)
        .filter(|(name, _)| get_env(name).is_some())
        .map(|(name, arg)| match arg.get_long() {
            Some(long) => format!("  {name} (--{long})"),
            None => format!("  {name} (<{name}>)"),
        })
        .collect();

    if specified.is_empty() {
        return Ok(());
    }

    Err(format!(
        "the following environment variables are no longer supported:\n{}\n\n\
         Unset them, and specify the options on the command line instead if needed.\n",
        specified.join("\n")
    ))
}

fn removed_env_vars(
    subcommand: &clap::Command,
) -> impl Iterator<Item = (&'static str, &clap::Arg)> {
    REMOVED_ENV_VARS.iter().filter_map(|name| {
        subcommand
            .get_arguments()
            .find(|arg| arg.get_id().as_str() == name.to_lowercase())
            .map(|arg| (*name, arg))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::args::Cli;
    use clap::CommandFactory;

    #[test]
    fn no_removed_env_var_is_accepted() {
        for subcommand in Cli::command().get_subcommands() {
            assert!(check(subcommand, |_| None).is_ok());
        }
    }

    // Every listed name must belong to an option, so a renamed option cannot slip out of the check.
    #[test]
    fn each_removed_env_var_is_rejected() {
        let command = Cli::command();
        for name in REMOVED_ENV_VARS {
            let errors: Vec<String> = command
                .get_subcommands()
                .filter_map(|subcommand| {
                    check(subcommand, |env| {
                        (env == *name).then(|| OsString::from("false"))
                    })
                    .err()
                })
                .collect();
            assert!(!errors.is_empty(), "no subcommand rejects {name}");
            for error in errors {
                assert!(error.contains(&format!("  {name} (")), "{error}");
            }
        }
    }

    #[test]
    fn removed_env_vars_match_options_not_read_from_env() {
        for subcommand in Cli::command().get_subcommands() {
            for (name, arg) in removed_env_vars(subcommand) {
                assert!(
                    arg.get_env().is_none(),
                    "{} reads {name}",
                    subcommand.get_name()
                );
            }
        }
    }

    // An option that loses its environment variable must be added to REMOVED_ENV_VARS, and a name
    // must not be deleted from it.
    #[test]
    fn options_not_read_from_env_are_removed_or_never_supported() {
        const NEVER_REJECTED: &[&str] = &[
            // Read by the AWS SDK.
            "aws_config_file",
            "aws_shared_credentials_file",
            // Not read since v1.9.0, before the variables were rejected.
            "source",
            "target",
            // Never read.
            "bucket_owner",
            "enabled",
            "outfile",
            "quiet",
            "requester",
            "suspended",
            "verbose",
        ];

        let mut unexpected = std::collections::BTreeSet::new();
        for subcommand in Cli::command().get_subcommands() {
            for arg in subcommand.get_arguments() {
                let id = arg.get_id().as_str();
                if arg.get_env().is_none()
                    && !REMOVED_ENV_VARS.contains(&id.to_uppercase().as_str())
                    && !NEVER_REJECTED.contains(&id)
                {
                    unexpected.insert(id.to_string());
                }
            }
        }
        assert!(unexpected.is_empty(), "{unexpected:?}");
    }

    // `main` runs the check before `Config::try_from`, so only this covers the programs that use
    // the library. The variable is set for a child process, not to affect the other tests.
    #[test]
    fn config_try_from_rejects_removed_env_var() {
        use crate::config::Config;
        use crate::config::args::{Commands, parse_from_args};

        const CHILD: &str = "S3UTIL_TEST_REMOVED_ENV_CHILD";

        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "config::args::removed_env::tests::config_try_from_rejects_removed_env_var",
                ])
                .env(CHILD, "1")
                .env("DISABLE_ETAG_VERIFY", "false")
                .output()
                .unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert!(output.status.success(), "{stdout}");
            assert!(stdout.contains("1 passed"), "{stdout}");
            return;
        }

        for subcommand in ["cp", "mv"] {
            let config = |args: &[&str]| {
                let args = [&["s3util", subcommand], args].concat();
                match parse_from_args(args).unwrap().command {
                    Commands::Cp(args) => Config::try_from(args),
                    Commands::Mv(args) => Config::try_from(args),
                    _ => unreachable!(),
                }
            };
            let error = config(&["s3://src/k", "s3://dst/k"]).unwrap_err();
            assert!(
                error.contains("DISABLE_ETAG_VERIFY (--disable-etag-verify)"),
                "{subcommand}: {error}"
            );

            // Generating a completion script skips the check.
            let result = config(&["--auto-complete-shell", "bash", "s3://src/k", "s3://dst/k"]);
            assert!(result.is_ok(), "{subcommand}: {:?}", result.err());
        }
    }
}
