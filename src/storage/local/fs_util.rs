use std::fs::FileTimes;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use anyhow::{Context, Result};
use aws_sdk_s3::primitives::DateTime;
use regex::Regex;
use tempfile::NamedTempFile;
use tokio::fs::File;
#[cfg(unix)]
use tracing::{debug, warn};

pub async fn get_file_size(path: &PathBuf) -> Result<u64> {
    Ok(File::open(path).await?.metadata().await?.len())
}

pub async fn get_last_modified(path: &PathBuf) -> Result<DateTime> {
    Ok(DateTime::from(
        File::open(path).await?.metadata().await?.modified()?,
    ))
}

pub fn set_last_modified(
    path: PathBuf,
    key: &str,
    seconds: i64,
    nanos: u32,
) -> std::io::Result<()> {
    set_last_modified_for_path(&key_to_file_path(path, key), seconds, nanos)
}

pub fn set_last_modified_for_path(path: &PathBuf, seconds: i64, nanos: u32) -> std::io::Result<()> {
    let mtime = unix_time_to_system_time(seconds, nanos)?;
    std::fs::set_times(path, FileTimes::new().set_modified(mtime))
}

/// Converts a Unix timestamp (`seconds` may be negative, `nanos` is always added forward) to `SystemTime`.
///
/// `nanos` must be less than 1,000,000,000; otherwise `InvalidInput` is returned (as `utimensat` does).
fn unix_time_to_system_time(seconds: i64, nanos: u32) -> std::io::Result<SystemTime> {
    if nanos >= 1_000_000_000 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("last modified time nanoseconds are out of range: nanos={nanos}"),
        ));
    }

    let whole_seconds = if seconds >= 0 {
        SystemTime::UNIX_EPOCH.checked_add(Duration::from_secs(seconds.unsigned_abs()))
    } else {
        SystemTime::UNIX_EPOCH.checked_sub(Duration::from_secs(seconds.unsigned_abs()))
    };

    whole_seconds
        .and_then(|time| time.checked_add(Duration::from_nanos(u64::from(nanos))))
        .ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("last modified time is out of range: seconds={seconds}, nanos={nanos}"),
            )
        })
}

/// True when `path` ends with a component separator, i.e. the user spelled a
/// directory-style target such as `out/` (or, on Windows, `out\`).
///
/// Windows accepts `/` as a separator just like `\`, so a bare
/// `ends_with(MAIN_SEPARATOR)` test misses `out/` there. Every place that
/// decides "is this target a directory?" must agree, because the storage layer
/// (see [`is_key_a_directory`]) treats a trailing `/` as a directory on all
/// platforms: when target validation and key resolution disagreed with it,
/// `cp`/`mv` to a non-existent `out/` on Windows passed validation, kept the
/// literal key `out/`, and then silently wrote nothing — which for `mv` also
/// deleted the source.
pub fn has_trailing_separator(path: &str) -> bool {
    if cfg!(windows) && path.ends_with('\\') {
        return true;
    }

    path.ends_with('/')
}

pub fn is_key_a_directory(key: &str) -> bool {
    has_trailing_separator(key)
}

/// Returns the parent directory of `path`, falling back to the current
/// directory (`.`) when there is no parent.
///
/// `Path::parent` returns `Some("")` (an empty path), not `None`, for a bare
/// filename such as `xyz`. An empty path does not exist on disk, so callers
/// must treat it the same as "no parent" and use the current directory.
fn parent_or_current_dir(path: &Path) -> &Path {
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    }
}

pub async fn create_temp_file_from_key(path: &Path, key: &str) -> Result<NamedTempFile> {
    require_directory_for_key(path.to_path_buf(), key).await?;

    let temp_directory_path = key_to_directory_without_filename(path.to_path_buf(), key);
    let file = new_temp_file_in(&temp_directory_path).context("NamedTempFile::new_in failed.")?;
    Ok(file)
}

pub async fn create_temp_file_for_key(key: &str) -> Result<NamedTempFile> {
    require_parent_directory(key).await?;

    let path = PathBuf::from(key);
    let parent = parent_or_current_dir(&path);
    let file = new_temp_file_in(parent).context("NamedTempFile::new_in failed.")?;
    Ok(file)
}

/// Creates the temp file a download is written to before it is renamed into place.
///
/// `NamedTempFile` is created with 0o600, so the content being downloaded is never readable by
/// others. The final mode is applied by [`persist_temp_file`] just before the rename.
pub fn new_temp_file_in(directory: &Path) -> std::io::Result<NamedTempFile> {
    NamedTempFile::new_in(directory)
}

/// Moves the temporary file to `real_path`.
///
/// The temporary file is 0o600 while it is written and verified. On Unix, just before the rename,
/// it gets its final mode:
/// - when an existing regular file is overwritten, its permission bits (except
///   setuid/setgid/sticky), so that overwriting never loosens access that was set on it. The new
///   file is owned by the user running the command, so it is first given the old file's group
///   (which succeeds when that user is a member of it). When it still has another group, its
///   group bits are restricted to the old file's "other" bits, because the members of the new
///   group may only have had "other" access to the old file. ACLs are not copied, so the users
///   and groups named in an ACL of the old file lose the access it gave them. On Linux, the
///   group bits of a file with an extended POSIX ACL are the ACL mask and not the permissions
///   of the owning group, so they are reduced to what the ACL gave the owning group (see
///   [`mode_without_acl_mask`]);
/// - otherwise, the mode that any new file created in that directory gets (0o666 restricted by
///   the umask, or by a default ACL).
///
/// The data is already written and verified at this point, so a failure to work out or apply the
/// final mode does not fail the transfer: a warning is logged and the file is persisted with
/// 0o600. This happens, for example, on filesystems that reject chmod (some FUSE, SMB/CIFS or
/// vfat mounts) or when the probe file cannot be created because the disk or quota is full.
pub fn persist_temp_file(temp_file: NamedTempFile, real_path: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let directory = temp_file.path().parent().unwrap_or(Path::new("."));
        if let Some(mode) = final_mode(temp_file.as_file(), real_path, directory) {
            if let Err(e) = temp_file
                .as_file()
                .set_permissions(std::fs::Permissions::from_mode(mode))
            {
                let path = real_path.to_string_lossy();
                warn!(
                    path = path.as_ref(),
                    mode = format!("{mode:o}"),
                    error = e.to_string(),
                    "failed to set the file mode. the file is kept with mode 600."
                );
            }
        }
    }

    temp_file.persist(real_path)?;
    Ok(())
}

/// Returns the final mode for `temp_file`, which is persisted to `real_path` from `directory`,
/// or `None` (after logging a warning) when it cannot be worked out.
///
/// When `real_path` is an existing regular file, `temp_file` may also be given its group.
#[cfg(unix)]
fn final_mode(temp_file: &std::fs::File, real_path: &Path, directory: &Path) -> Option<u32> {
    match std::fs::symlink_metadata(real_path) {
        Ok(metadata) if metadata.is_file() => {
            Some(existing_file_mode(temp_file, real_path, &metadata))
        }
        _ => match new_file_mode_in(directory) {
            Ok(mode) => Some(mode),
            Err(e) => {
                let path = real_path.to_string_lossy();
                warn!(
                    path = path.as_ref(),
                    error = format!("{e:#}"),
                    "failed to determine the mode for a new file. the file is kept with mode 600."
                );
                None
            }
        },
    }
}

/// Returns the mode for `temp_file` that replaces the existing file at `real_path`, which is
/// described by `existing`.
///
/// `temp_file` is first given the existing file's group when it has another one. If that fails,
/// the group bits are restricted to the existing file's "other" bits, so that the members of the
/// new group get no access that they did not have to the existing file.
#[cfg(unix)]
fn existing_file_mode(
    temp_file: &std::fs::File,
    real_path: &Path,
    existing: &std::fs::Metadata,
) -> u32 {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let mode = mode_without_acl_mask(real_path, existing.permissions().mode() & 0o777);

    let same_group = match temp_file.metadata() {
        Ok(metadata) if metadata.gid() == existing.gid() => true,
        Ok(_) => match std::os::unix::fs::fchown(temp_file, None, Some(existing.gid())) {
            Ok(()) => true,
            Err(e) => {
                debug!(
                    gid = existing.gid(),
                    error = e.to_string(),
                    "failed to give the new file the group of the file it replaces."
                );
                false
            }
        },
        Err(e) => {
            debug!(
                error = e.to_string(),
                "failed to read the group of the new file."
            );
            false
        }
    };

    if same_group {
        mode
    } else {
        restrict_group_bits_to_other_bits(mode)
    }
}

#[cfg(unix)]
fn restrict_group_bits_to_other_bits(mode: u32) -> u32 {
    let other_bits_as_group_bits = (mode & 0o007) << 3;
    (mode & 0o707) | (mode & other_bits_as_group_bits)
}

/// Returns `mode`, the permission bits of the existing file at `path`, with the group bits
/// reduced to the permissions of the owning group.
///
/// On Linux, the group bits of a file with an extended POSIX ACL are the ACL mask: the upper
/// bound for the named users, the named groups and the owning group. The owning group itself
/// may have less (`group::---` with `mask::r--` shows as `r--` in the mode). The file that
/// replaces it has no such ACL, so there the same bits would be the permissions of the owning
/// group, which would then get access that the ACL denied it.
///
/// When the ACL cannot be read or understood, the group bits are restricted to the "other"
/// bits, which every user had anyway.
#[cfg(target_os = "linux")]
fn mode_without_acl_mask(path: &Path, mode: u32) -> u32 {
    // XATTR_SIZE_MAX: no attribute value is larger.
    let mut acl = vec![0u8; 64 * 1024];
    match rustix::fs::getxattr(path, "system.posix_acl_access", acl.as_mut_slice()) {
        Ok(size) => match owning_group_bits_in_acl(&acl[..size]) {
            Some(owning_group_bits) => mode & (0o707 | (owning_group_bits << 3)),
            None => {
                debug!(
                    path = path.to_string_lossy().as_ref(),
                    "failed to parse the ACL of the existing file."
                );
                restrict_group_bits_to_other_bits(mode)
            }
        },
        // No extended ACL (or a filesystem without ACLs): the group bits are the permissions
        // of the owning group.
        Err(rustix::io::Errno::NODATA | rustix::io::Errno::NOTSUP | rustix::io::Errno::NOSYS) => {
            mode
        }
        Err(e) => {
            debug!(
                path = path.to_string_lossy().as_ref(),
                error = e.to_string(),
                "failed to read the ACL of the existing file."
            );
            restrict_group_bits_to_other_bits(mode)
        }
    }
}

/// Elsewhere, an ACL does not change the meaning of the group bits (macOS), or it is not
/// looked at.
#[cfg(all(unix, not(target_os = "linux")))]
fn mode_without_acl_mask(_path: &Path, mode: u32) -> u32 {
    mode
}

/// Returns the permissions (`rwx` as 0-7) that `acl` gives the owning group: its `group::`
/// entry, limited by the mask entry when there is one. `None` when `acl` is not a POSIX ACL in
/// the format of the `system.posix_acl_access` extended attribute.
///
/// The format (`linux/posix_acl_xattr.h`) is a little-endian u32 version (2) followed by
/// entries of a u16 tag, a u16 permission set and a u32 id.
#[cfg(unix)]
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn owning_group_bits_in_acl(acl: &[u8]) -> Option<u32> {
    const POSIX_ACL_XATTR_VERSION: u32 = 2;
    const ACL_GROUP_OBJ: u16 = 0x04;
    const ACL_MASK: u16 = 0x10;

    let (version, entries) = acl.split_first_chunk::<4>()?;
    if u32::from_le_bytes(*version) != POSIX_ACL_XATTR_VERSION {
        return None;
    }
    let (entries, remainder) = entries.as_chunks::<8>();
    if !remainder.is_empty() {
        return None;
    }

    let mut owning_group = None;
    let mut mask = 0o7;
    for entry in entries {
        let tag = u16::from_le_bytes([entry[0], entry[1]]);
        let permissions = u32::from(u16::from_le_bytes([entry[2], entry[3]])) & 0o7;
        match tag {
            ACL_GROUP_OBJ => owning_group = Some(permissions),
            ACL_MASK => mask = permissions,
            _ => {}
        }
    }

    Some(owning_group? & mask)
}

/// Returns the mode that a new file created with 0o666 in `directory` gets.
///
/// The umask cannot be read without setting it (umask(2)), which is process-wide and would
/// affect files that other threads create meanwhile. So an empty probe file is created instead,
/// and the kernel applies the umask (or the directory's default ACL) to it like to any new file.
/// The probe never holds any data.
#[cfg(unix)]
fn new_file_mode_in(directory: &Path) -> Result<u32> {
    use std::os::unix::fs::PermissionsExt;
    let probe = tempfile::Builder::new()
        .permissions(std::fs::Permissions::from_mode(0o666))
        .tempfile_in(directory)
        .context("tempfile::Builder::tempfile_in failed.")?;
    let mode = probe
        .as_file()
        .metadata()
        .context("std::fs::File::metadata() failed.")?
        .permissions()
        .mode()
        & 0o777;
    Ok(mode)
}

pub async fn require_parent_directory(key: &str) -> Result<()> {
    let path = PathBuf::from(key);
    let parent = parent_or_current_dir(&path);

    if parent.try_exists().unwrap_or(false) {
        return Ok(());
    }

    Err(anyhow::anyhow!(
        "parent directory does not exist: '{}'. \
         Please create it before running this command.",
        parent.to_string_lossy()
    ))
}

pub async fn require_directory_for_key(path: PathBuf, key: &str) -> Result<()> {
    let directory_path = key_to_directory_without_filename(path, key);

    if directory_path.try_exists().unwrap_or(false) {
        return Ok(());
    }

    Err(anyhow::anyhow!(
        "destination directory does not exist: '{}'. \
         Please create it before running this command.",
        directory_path.to_string_lossy()
    ))
}

pub fn remove_root_slash(key: &str) -> String {
    let re = Regex::new(r"^/+").unwrap();
    re.replace(key, "").to_string()
}

pub fn key_to_file_path(path: PathBuf, key: &str) -> PathBuf {
    let file = convert_os_specific_directory_char(&remove_root_slash(key));
    let lossy_path = path.to_string_lossy();

    format!("{lossy_path}{file}").into()
}

fn key_to_directory_without_filename(path: PathBuf, key: &str) -> PathBuf {
    let lossy_path = path.to_string_lossy();
    let directory_from_key = remove_file_name_if_exist(
        convert_os_specific_directory_char(&remove_root_slash(key)).into(),
    )
    .to_string_lossy()
    .to_string();
    format!("{lossy_path}{directory_from_key}").into()
}

pub fn remove_file_name_if_exist(path: PathBuf) -> PathBuf {
    let mut path_str = path.to_str().unwrap().to_string();
    if path_str.ends_with(std::path::MAIN_SEPARATOR) {
        path_str.pop();
        return PathBuf::from(path_str);
    }

    path.parent().unwrap().to_path_buf()
}

fn convert_os_specific_directory_char(key: &str) -> String {
    key.replace('/', std::path::MAIN_SEPARATOR_STR)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tracing_subscriber::EnvFilter;

    const TEST_DATA_SIZE: u64 = 5;

    #[tokio::test]
    async fn get_file_size_test() {
        init_dummy_tracing_subscriber();

        assert_eq!(
            get_file_size(&PathBuf::from("test_data/5byte.dat"))
                .await
                .unwrap(),
            TEST_DATA_SIZE
        );
    }

    #[tokio::test]
    async fn get_file_last_modified_test() {
        init_dummy_tracing_subscriber();

        get_last_modified(&PathBuf::from("test_data/5byte.dat"))
            .await
            .unwrap();
    }

    #[test]
    fn is_key_directory_test() {
        init_dummy_tracing_subscriber();

        assert!(is_key_a_directory("/dir/"));
        assert!(is_key_a_directory("dir/"));
        assert!(is_key_a_directory("/dir1/dir2/"));

        assert!(!is_key_a_directory("/dir"));
        assert!(!is_key_a_directory("dir"));
        assert!(!is_key_a_directory("/dir1/dir2"));
    }

    #[test]
    #[cfg(target_family = "windows")]
    fn is_key_directory_windows_test() {
        init_dummy_tracing_subscriber();

        assert!(is_key_a_directory("\\dir\\"));
        assert!(is_key_a_directory("dir\\"));
        assert!(is_key_a_directory("\\dir1\\dir\\"));

        assert!(!is_key_a_directory("\\dir"));
        assert!(!is_key_a_directory("dir"));
        assert!(!is_key_a_directory("\\dir1\\dir2"));
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn create_temp_file_from_key_errors_when_dir_missing() {
        init_dummy_tracing_subscriber();

        let temp = tempfile::tempdir().unwrap();
        let base = format!("{}/", temp.path().display());
        assert!(
            create_temp_file_from_key(Path::new(&base), "missing_subdir/filename")
                .await
                .is_err()
        );
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn create_temp_file_from_key_succeeds_when_dir_exists() {
        // Exercises the success path of create_temp_file_from_key (the error path
        // is covered above, but the Ok(file) branch was previously unexercised).
        init_dummy_tracing_subscriber();

        let temp = tempfile::tempdir().unwrap();
        let base = format!("{}/", temp.path().display());

        // Pre-create the destination subdirectory so require_directory_for_key passes.
        tokio::fs::create_dir_all(format!("{base}sub_dir"))
            .await
            .unwrap();

        let file = create_temp_file_from_key(Path::new(&base), "sub_dir/filename")
            .await
            .unwrap();
        assert!(file.path().exists());
        // Temp file lives in the resolved subdirectory, not at the base path.
        assert!(file.path().to_string_lossy().contains("sub_dir"));
    }

    #[test]
    #[cfg(target_family = "unix")]
    fn is_key_a_directory_unix_only_treats_forward_slash() {
        // On Unix, a trailing backslash must NOT be treated as a directory marker
        // (cfg!(windows) is false). This locks in the platform contract.
        assert!(!is_key_a_directory("dir\\"));
        assert!(!is_key_a_directory("\\dir1\\dir2\\"));
    }

    /// Target validation (config layer) and key resolution (cli layer) both call
    /// `has_trailing_separator`, while the storage layer calls
    /// `is_key_a_directory`. If those two ever disagree, a directory-style target
    /// is validated and resolved as a file but then written as a directory —
    /// i.e. nothing is written at all, and `mv` deletes the source anyway.
    /// A forward slash is what made them diverge on Windows.
    #[test]
    fn directory_predicates_never_diverge() {
        for path in [
            "out/",
            "out",
            "dir/sub/",
            "dir/sub",
            "/",
            "",
            "out\\",
            "dir\\sub\\",
            "a/b\\",
        ] {
            assert_eq!(
                has_trailing_separator(path),
                is_key_a_directory(path),
                "directory predicates disagree for {path:?}"
            );
        }
    }

    #[test]
    fn has_trailing_separator_treats_forward_slash_as_directory_on_every_platform() {
        assert!(has_trailing_separator("out/"));
        assert!(has_trailing_separator("dir/sub/"));
        assert!(!has_trailing_separator("out"));
        assert!(!has_trailing_separator("dir/sub"));
        assert!(!has_trailing_separator(""));
    }

    #[test]
    #[cfg(target_family = "windows")]
    fn has_trailing_separator_accepts_both_windows_separators() {
        // The bug this guards: `out/` on Windows was treated as a file by
        // validation and key resolution, but as a directory by the storage
        // layer, so `cp` wrote nothing and `mv` deleted the source.
        assert!(has_trailing_separator("out/"));
        assert!(has_trailing_separator("out\\"));
        assert!(!has_trailing_separator("out"));
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn require_directory_for_key_unix() {
        init_dummy_tracing_subscriber();

        let temp = tempfile::tempdir().unwrap();
        let base: PathBuf = format!("{}/", temp.path().display()).into();

        // Missing directory → error.
        assert!(
            require_directory_for_key(base.clone(), "missing_dir/filename")
                .await
                .is_err()
        );

        // Pre-create the directory; subsequent call succeeds.
        tokio::fs::create_dir_all(base.join("existing_dir"))
            .await
            .unwrap();
        require_directory_for_key(base.clone(), "existing_dir/filename")
            .await
            .unwrap();
        require_directory_for_key(base, "existing_dir/")
            .await
            .unwrap();
    }

    #[tokio::test]
    #[cfg(target_family = "windows")]
    async fn require_directory_for_key_windows() {
        init_dummy_tracing_subscriber();

        let temp = tempfile::tempdir().unwrap();
        let base: PathBuf = format!("{}\\", temp.path().display()).into();

        assert!(
            require_directory_for_key(base.clone(), "missing_dir/filename")
                .await
                .is_err()
        );

        tokio::fs::create_dir_all(base.join("existing_dir"))
            .await
            .unwrap();
        require_directory_for_key(base.clone(), "existing_dir/filename")
            .await
            .unwrap();
        require_directory_for_key(base, "existing_dir/")
            .await
            .unwrap();
    }

    #[test]
    #[cfg(target_family = "unix")]
    fn key_to_local_directory_path_unix() {
        init_dummy_tracing_subscriber();

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from("dir1"), "key/")
                .to_str()
                .unwrap(),
            "dir1key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from("dir1/"), "key/")
                .to_str()
                .unwrap(),
            "dir1/key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from("dir1/"), "/key/")
                .to_str()
                .unwrap(),
            "dir1/key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from("dir1/"), "key/file1")
                .to_str()
                .unwrap(),
            "dir1/key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from("dir1/"), "/key/file1")
                .to_str()
                .unwrap(),
            "dir1/key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from("./dir1/"), "key/")
                .to_str()
                .unwrap(),
            "./dir1/key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from("./dir1/"), "/key/")
                .to_str()
                .unwrap(),
            "./dir1/key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from("./dir1/"), "key/file1")
                .to_str()
                .unwrap(),
            "./dir1/key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from("./dir1/"), "/key/file1")
                .to_str()
                .unwrap(),
            "./dir1/key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from("/dir1/"), "key/")
                .to_str()
                .unwrap(),
            "/dir1/key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from("/dir1/"), "/key/")
                .to_str()
                .unwrap(),
            "/dir1/key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from("/dir1/"), "/key/file1")
                .to_str()
                .unwrap(),
            "/dir1/key".to_string()
        );
    }

    #[test]
    #[cfg(target_family = "unix")]
    fn key_to_local_path_unix() {
        init_dummy_tracing_subscriber();

        assert_eq!(
            key_to_file_path(PathBuf::from("dir1"), "data")
                .to_str()
                .unwrap()
                .to_string(),
            "dir1data".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from("dir1/"), "data")
                .to_str()
                .unwrap()
                .to_string(),
            "dir1/data".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from("dir1/"), "/data")
                .to_str()
                .unwrap()
                .to_string(),
            "dir1/data".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from("dir1/"), "/data/")
                .to_str()
                .unwrap()
                .to_string(),
            "dir1/data/".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from("dir1/"), "data")
                .to_str()
                .unwrap()
                .to_string(),
            "dir1/data".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from("dir1/"), "/data")
                .to_str()
                .unwrap()
                .to_string(),
            "dir1/data".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from("dir1/"), "/data/")
                .to_str()
                .unwrap()
                .to_string(),
            "dir1/data/".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from("/xyz/dir1/"), "data")
                .to_str()
                .unwrap()
                .to_string(),
            "/xyz/dir1/data".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from("/xyz/dir1/"), "/data")
                .to_str()
                .unwrap()
                .to_string(),
            "/xyz/dir1/data".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from("/xyz/dir1/"), "/data/")
                .to_str()
                .unwrap()
                .to_string(),
            "/xyz/dir1/data/".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from("./dir1/"), "data")
                .to_str()
                .unwrap()
                .to_string(),
            "./dir1/data".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from("./dir1/"), "/data")
                .to_str()
                .unwrap()
                .to_string(),
            "./dir1/data".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from("./dir1/"), "/data/")
                .to_str()
                .unwrap()
                .to_string(),
            "./dir1/data/".to_string()
        );
    }

    #[test]
    #[cfg(target_family = "windows")]
    fn key_to_local_path_windows() {
        init_dummy_tracing_subscriber();

        assert_eq!(
            key_to_file_path(PathBuf::from("dir1\\"), "data")
                .to_str()
                .unwrap()
                .to_string(),
            "dir1\\data".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from("dir1\\"), "/data")
                .to_str()
                .unwrap()
                .to_string(),
            "dir1\\data".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from("dir1\\"), "/data/")
                .to_str()
                .unwrap()
                .to_string(),
            "dir1\\data\\".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from("dir1\\"), "data")
                .to_str()
                .unwrap()
                .to_string(),
            "dir1\\data".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from("dir1\\"), "/data")
                .to_str()
                .unwrap()
                .to_string(),
            "dir1\\data".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from("dir1\\"), "/data/")
                .to_str()
                .unwrap()
                .to_string(),
            "dir1\\data\\".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from("c:\\xyz\\dir1\\"), "data")
                .to_str()
                .unwrap()
                .to_string(),
            "c:\\xyz\\dir1\\data".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from("c:\\xyz\\dir1\\"), "/data")
                .to_str()
                .unwrap()
                .to_string(),
            "c:\\xyz\\dir1\\data".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from("c:\\xyz\\dir1\\"), "/data/")
                .to_str()
                .unwrap()
                .to_string(),
            "c:\\xyz\\dir1\\data\\".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from(".\\dir1\\"), "data")
                .to_str()
                .unwrap()
                .to_string(),
            ".\\dir1\\data".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from(".\\dir1\\"), "/data")
                .to_str()
                .unwrap()
                .to_string(),
            ".\\dir1\\data".to_string()
        );

        assert_eq!(
            key_to_file_path(PathBuf::from(".\\dir1\\"), "/data/")
                .to_str()
                .unwrap()
                .to_string(),
            ".\\dir1\\data\\".to_string()
        );
    }

    #[test]
    #[cfg(target_family = "unix")]
    fn remove_file_name_if_exist_unix() {
        init_dummy_tracing_subscriber();

        assert_eq!(
            remove_file_name_if_exist(PathBuf::from("dir1/file1"))
                .to_str()
                .unwrap(),
            "dir1"
        );

        assert_eq!(
            remove_file_name_if_exist(PathBuf::from("dir1/dir2/"))
                .to_str()
                .unwrap(),
            "dir1/dir2"
        );

        assert_eq!(
            remove_file_name_if_exist(PathBuf::from("/dir1/file1"))
                .to_str()
                .unwrap(),
            "/dir1"
        );

        assert_eq!(
            remove_file_name_if_exist(PathBuf::from("/dir1/dir2/"))
                .to_str()
                .unwrap(),
            "/dir1/dir2"
        );

        assert_eq!(
            remove_file_name_if_exist(PathBuf::from("./dir1/file1"))
                .to_str()
                .unwrap(),
            "./dir1"
        );

        assert_eq!(
            remove_file_name_if_exist(PathBuf::from("./dir1/dir2/"))
                .to_str()
                .unwrap(),
            "./dir1/dir2"
        );
    }

    #[test]
    #[cfg(target_family = "windows")]
    fn remove_file_name_if_exist_windows() {
        init_dummy_tracing_subscriber();

        assert_eq!(
            remove_file_name_if_exist(PathBuf::from("dir1\\file1"))
                .to_str()
                .unwrap(),
            "dir1"
        );

        assert_eq!(
            remove_file_name_if_exist(PathBuf::from("dir1\\dir2\\"))
                .to_str()
                .unwrap(),
            "dir1\\dir2"
        );

        assert_eq!(
            remove_file_name_if_exist(PathBuf::from("c:\\dir1\\file1"))
                .to_str()
                .unwrap(),
            "c:\\dir1"
        );

        assert_eq!(
            remove_file_name_if_exist(PathBuf::from("c:\\dir1\\dir2\\"))
                .to_str()
                .unwrap(),
            "c:\\dir1\\dir2"
        );

        assert_eq!(
            remove_file_name_if_exist(PathBuf::from(".\\dir1\\file1"))
                .to_str()
                .unwrap(),
            ".\\dir1"
        );

        assert_eq!(
            remove_file_name_if_exist(PathBuf::from(".\\dir1\\dir2\\"))
                .to_str()
                .unwrap(),
            ".\\dir1\\dir2"
        );
    }

    #[test]
    #[cfg(target_family = "windows")]
    fn key_to_local_directory_path_windows() {
        init_dummy_tracing_subscriber();

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from("dir1\\"), "key/")
                .to_str()
                .unwrap(),
            "dir1\\key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from("dir1\\"), "/key/")
                .to_str()
                .unwrap(),
            "dir1\\key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from("dir1\\"), "key/file1")
                .to_str()
                .unwrap(),
            "dir1\\key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from("dir1\\"), "/key/file1")
                .to_str()
                .unwrap(),
            "dir1\\key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from(".\\dir1\\"), "key/")
                .to_str()
                .unwrap(),
            ".\\dir1\\key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from(".\\dir1\\"), "/key/")
                .to_str()
                .unwrap(),
            ".\\dir1\\key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from(".\\dir1\\"), "key/file1")
                .to_str()
                .unwrap(),
            ".\\dir1\\key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from(".\\dir1\\"), "/key/file1")
                .to_str()
                .unwrap(),
            ".\\dir1\\key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from("c:\\dir1\\"), "key/")
                .to_str()
                .unwrap(),
            "c:\\dir1\\key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from("c:\\dir1\\"), "/key/")
                .to_str()
                .unwrap(),
            "c:\\dir1\\key".to_string()
        );

        assert_eq!(
            key_to_directory_without_filename(PathBuf::from("c:\\dir1\\"), "/key/file1")
                .to_str()
                .unwrap(),
            "c:\\dir1\\key".to_string()
        );
    }

    /// Probe whether the filesystem holding `dir` preserves an mtime of
    /// exactly `nanos` sub-second nanoseconds. Some Docker bind-mount layers
    /// (e.g. `fakeowner` on macOS hosts) silently round to whole seconds, and
    /// some filesystems only support microsecond precision. Returning `false`
    /// for those cases lets the caller skip nanosecond-equality assertions.
    #[cfg(target_family = "unix")]
    fn fs_preserves_mtime_nanos(dir: &Path, nanos: u32) -> bool {
        let probe = match NamedTempFile::new_in(dir) {
            Ok(p) => p,
            Err(_) => return false,
        };
        if set_last_modified_for_path(&probe.path().to_path_buf(), 0, nanos).is_err() {
            return false;
        }
        let modified = match std::fs::metadata(probe.path()).and_then(|m| m.modified()) {
            Ok(m) => m,
            Err(_) => return false,
        };
        modified
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.subsec_nanos() == nanos)
            .unwrap_or(false)
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn set_last_modification_time_unix() {
        init_dummy_tracing_subscriber();

        // Probe the filesystem upfront — `./test_data/` may live on a Docker
        // bind-mount layer that drops sub-second mtime precision (notably
        // `fakeowner` when the dev container is on macOS). When precision is
        // unsupported, skip the nanosecond-equality assertion below; the
        // seconds field still validates the round-trip.
        let preserves_subsec = fs_preserves_mtime_nanos(Path::new("./test_data/"), 999);

        set_last_modified("./test_data/".into(), "5byte.dat", 0, 0).unwrap();
        let mtime = get_last_modified(&"./test_data/5byte.dat".into())
            .await
            .unwrap();
        assert_eq!(mtime.secs(), 0);
        assert_eq!(mtime.subsec_nanos(), 0);

        set_last_modified("./test_data/".into(), "5byte.dat", 777, 999).unwrap();
        let mtime = get_last_modified(&"./test_data/5byte.dat".into())
            .await
            .unwrap();
        assert_eq!(mtime.secs(), 777);
        if preserves_subsec {
            assert_eq!(mtime.subsec_nanos(), 999);
        }
    }

    #[tokio::test]
    #[cfg(target_family = "windows")]
    async fn set_last_modification_time_windows() {
        init_dummy_tracing_subscriber();

        set_last_modified(".\\test_data\\".into(), "5byte.dat", 0, 0).unwrap();
        let mtime = get_last_modified(&"./test_data/5byte.dat".into())
            .await
            .unwrap();
        assert_eq!(mtime.secs(), 0);
        assert_eq!(mtime.subsec_nanos(), 0);

        set_last_modified(".\\test_data\\".into(), "5byte.dat", 777, 999).unwrap();
        let mtime = get_last_modified(&"./test_data/5byte.dat".into())
            .await
            .unwrap();
        assert_eq!(mtime.secs(), 777);
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn require_parent_directory_errors_on_missing_and_succeeds_on_existing() {
        init_dummy_tracing_subscriber();

        let temp = tempfile::tempdir().unwrap();

        // Parent doesn't exist → error.
        let missing_key = format!("{}/nested/deeper/file", temp.path().display());
        assert!(require_parent_directory(&missing_key).await.is_err());

        // Parent exists (the tempdir itself) → ok.
        let existing_key = format!("{}/file", temp.path().display());
        require_parent_directory(&existing_key).await.unwrap();
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn create_temp_file_for_key_errors_when_parent_missing() {
        init_dummy_tracing_subscriber();

        let temp = tempfile::tempdir().unwrap();
        let key = format!("{}/new/subdir/tempfile", temp.path().display());
        assert!(create_temp_file_for_key(&key).await.is_err());
    }

    #[tokio::test]
    #[cfg(target_family = "unix")]
    async fn create_temp_file_for_key_succeeds_when_parent_exists() {
        init_dummy_tracing_subscriber();

        let temp = tempfile::tempdir().unwrap();
        let key = format!("{}/tempfile", temp.path().display());

        let file = create_temp_file_for_key(&key).await.unwrap();
        assert!(file.path().exists());
        assert_eq!(
            file.path().parent().unwrap(),
            PathBuf::from(&key).parent().unwrap()
        );
    }

    #[test]
    fn parent_or_current_dir_falls_back_for_bare_filename() {
        // `Path::parent` returns `Some("")` (empty), not `None`, for a bare
        // filename. That empty path must map to the current directory.
        assert_eq!(parent_or_current_dir(Path::new("xyz")), Path::new("."));
        // A path with a real parent is returned unchanged.
        assert_eq!(parent_or_current_dir(Path::new("a/b")), Path::new("a"));
    }

    #[tokio::test]
    async fn require_parent_directory_succeeds_for_bare_filename() {
        init_dummy_tracing_subscriber();

        // A bare filename (e.g. `cp s3://bucket/key xyz`) targets the current
        // directory, which always exists, so this must succeed rather than
        // report a missing parent directory of ''.
        require_parent_directory("xyz").await.unwrap();
    }

    #[test]
    fn remove_root_slash_test() {
        init_dummy_tracing_subscriber();

        assert_eq!(remove_root_slash("/"), "");
        assert_eq!(remove_root_slash("//"), "");
        assert_eq!(remove_root_slash("/dir1"), "dir1");
        assert_eq!(remove_root_slash("//dir1"), "dir1");
        assert_eq!(remove_root_slash("///dir1"), "dir1");
        assert_eq!(remove_root_slash("//dir1/"), "dir1/");

        assert_eq!(remove_root_slash("/dir1/dir2/dir3"), "dir1/dir2/dir3");
        assert_eq!(remove_root_slash("//dir1/dir2/dir3"), "dir1/dir2/dir3");
        assert_eq!(remove_root_slash("///dir1/dir2/dir3"), "dir1/dir2/dir3");

        assert_eq!(remove_root_slash("dir1/dir2/dir3"), "dir1/dir2/dir3");
        assert_eq!(remove_root_slash("dir1/dir2/dir3/"), "dir1/dir2/dir3/");

        assert_eq!(remove_root_slash("key1"), "key1");
        assert_eq!(remove_root_slash("key1/"), "key1/");
    }

    #[test]
    fn unix_time_to_system_time_converts_positive_and_negative_seconds() {
        init_dummy_tracing_subscriber();

        assert_eq!(
            unix_time_to_system_time(0, 0).unwrap(),
            SystemTime::UNIX_EPOCH
        );
        assert_eq!(
            unix_time_to_system_time(777, 999).unwrap(),
            SystemTime::UNIX_EPOCH + Duration::new(777, 999)
        );
        assert_eq!(
            unix_time_to_system_time(-2, 500_000_000).unwrap(),
            SystemTime::UNIX_EPOCH - Duration::from_millis(1_500)
        );
    }

    // On Unix, `SystemTime` can represent every `i64` second value, so only Windows
    // (100ns intervals since 1601) can overflow from `seconds` alone.
    #[cfg(windows)]
    #[test]
    fn unix_time_to_system_time_rejects_out_of_range_seconds() {
        init_dummy_tracing_subscriber();

        assert_eq!(
            unix_time_to_system_time(i64::MAX, 0).unwrap_err().kind(),
            std::io::ErrorKind::InvalidInput
        );
    }

    #[test]
    fn unix_time_to_system_time_rejects_out_of_range_nanos() {
        init_dummy_tracing_subscriber();

        assert_eq!(
            unix_time_to_system_time(10, 1_000_000_000)
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::InvalidInput
        );
        assert_eq!(
            unix_time_to_system_time(10, 999_999_999).unwrap(),
            SystemTime::UNIX_EPOCH + Duration::new(10, 999_999_999)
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

    /// The mode a newly created ordinary file gets under the current umask.
    #[cfg(unix)]
    fn mode_of_new_plain_file(dir: &Path) -> u32 {
        use std::os::unix::fs::PermissionsExt;
        let probe = dir.join("umask_probe");
        std::fs::File::create(&probe).unwrap();
        std::fs::metadata(&probe).unwrap().permissions().mode() & 0o777
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn persisted_new_file_gets_the_mode_of_an_ordinary_new_file() {
        use std::os::unix::fs::PermissionsExt;
        // A download is an ordinary file: its mode follows the umask, like a
        // file written by `aws s3 cp`, instead of the 0600 of a temp file.
        let dir = tempfile::tempdir().unwrap();
        let expected_mode = mode_of_new_plain_file(dir.path());
        let target = dir.path().join("downloaded.dat");

        let temp_file = create_temp_file_for_key(target.to_str().unwrap())
            .await
            .unwrap();
        persist_temp_file(temp_file, &target).unwrap();

        let mode = std::fs::metadata(&target).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, expected_mode, "{mode:o} != {expected_mode:o}");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn temp_file_is_private_until_persisted() {
        use std::io::Write;
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let mode_of = |path: &Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o7777;

        // The content being downloaded must never be readable by others, whatever the final mode.
        let target = dir.path().join("new.dat");
        let mut temp_file = create_temp_file_for_key(target.to_str().unwrap())
            .await
            .unwrap();
        assert_eq!(mode_of(temp_file.path()), 0o600);
        temp_file.write_all(b"data").unwrap();
        assert_eq!(mode_of(temp_file.path()), 0o600);

        let base = format!("{}/", dir.path().display());
        let temp_file = create_temp_file_from_key(Path::new(&base), "other.dat")
            .await
            .unwrap();
        assert_eq!(mode_of(temp_file.path()), 0o600);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn persisting_over_an_existing_file_keeps_its_mode() {
        use std::io::Write;
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("existing.dat");
        std::fs::write(&target, b"old").unwrap();
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o640)).unwrap();

        let mut temp_file = create_temp_file_for_key(target.to_str().unwrap())
            .await
            .unwrap();
        temp_file.write_all(b"new").unwrap();
        persist_temp_file(temp_file, &target).unwrap();

        assert_eq!(std::fs::read(&target).unwrap(), b"new");
        let mode = std::fs::metadata(&target).unwrap().permissions().mode() & 0o7777;
        assert_eq!(mode, 0o640, "{mode:o}");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn persisting_over_an_existing_file_drops_setuid_setgid_and_sticky() {
        use std::io::Write;
        use std::os::unix::fs::PermissionsExt;
        // Content from S3 must never become a setuid/setgid executable just
        // because the file it replaces was one.
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("tool");
        std::fs::write(&target, b"old").unwrap();
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o4755)).unwrap();
        let existing_mode = std::fs::metadata(&target).unwrap().permissions().mode() & 0o7777;
        assert_eq!(existing_mode, 0o4755, "{existing_mode:o}");

        let mut temp_file = create_temp_file_for_key(target.to_str().unwrap())
            .await
            .unwrap();
        temp_file.write_all(b"new").unwrap();
        persist_temp_file(temp_file, &target).unwrap();

        let mode = std::fs::metadata(&target).unwrap().permissions().mode() & 0o7777;
        assert_eq!(mode, 0o755, "{mode:o}");
    }

    #[cfg(unix)]
    #[test]
    fn final_mode_is_none_when_the_probe_fails() {
        use std::os::unix::fs::PermissionsExt;
        init_dummy_tracing_subscriber();

        let dir = tempfile::tempdir().unwrap();
        let missing_directory = dir.path().join("missing");
        let temp_file = NamedTempFile::new_in(dir.path()).unwrap();

        // A new file whose mode cannot be probed is left as it is instead of failing.
        assert_eq!(
            final_mode(
                temp_file.as_file(),
                &dir.path().join("new.dat"),
                &missing_directory
            ),
            None
        );

        // An existing file does not need the probe.
        let existing_path = dir.path().join("existing.dat");
        std::fs::write(&existing_path, b"old").unwrap();
        std::fs::set_permissions(&existing_path, std::fs::Permissions::from_mode(0o640)).unwrap();
        assert_eq!(
            final_mode(temp_file.as_file(), &existing_path, &missing_directory),
            Some(0o640)
        );
    }

    #[cfg(unix)]
    #[test]
    fn restrict_group_bits_to_other_bits_test() {
        assert_eq!(restrict_group_bits_to_other_bits(0o660), 0o600);
        assert_eq!(restrict_group_bits_to_other_bits(0o664), 0o644);
        assert_eq!(restrict_group_bits_to_other_bits(0o646), 0o646);
        assert_eq!(restrict_group_bits_to_other_bits(0o674), 0o644);
        assert_eq!(restrict_group_bits_to_other_bits(0o777), 0o777);
        assert_eq!(restrict_group_bits_to_other_bits(0o000), 0o000);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn persist_temp_file_keeps_the_group_of_an_existing_file() {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        init_dummy_tracing_subscriber();

        let dir = tempfile::tempdir().unwrap();
        let existing_path = dir.path().join("existing.dat");
        std::fs::write(&existing_path, b"old").unwrap();
        let directory_gid = std::fs::metadata(&existing_path).unwrap().gid();

        // Another group that this user is a member of, so that the existing file can be given it.
        let Ok(output) = std::process::Command::new("id").arg("-G").output() else {
            return;
        };
        let Some(other_gid) = String::from_utf8_lossy(&output.stdout)
            .split_whitespace()
            .filter_map(|gid| gid.parse::<u32>().ok())
            .find(|gid| *gid != directory_gid)
        else {
            return;
        };
        std::os::unix::fs::chown(&existing_path, None, Some(other_gid)).unwrap();
        std::fs::set_permissions(&existing_path, std::fs::Permissions::from_mode(0o660)).unwrap();

        let temp_file = create_temp_file_for_key(existing_path.to_str().unwrap())
            .await
            .unwrap();
        assert_eq!(temp_file.as_file().metadata().unwrap().gid(), directory_gid);
        persist_temp_file(temp_file, &existing_path).unwrap();

        let metadata = std::fs::metadata(&existing_path).unwrap();
        assert_eq!(metadata.gid(), other_gid);
        assert_eq!(metadata.permissions().mode() & 0o777, 0o660);
    }

    #[cfg(unix)]
    const ACL_USER_OBJ: u16 = 0x01;
    #[cfg(unix)]
    const ACL_USER: u16 = 0x02;
    #[cfg(unix)]
    const ACL_GROUP_OBJ: u16 = 0x04;
    #[cfg(unix)]
    const ACL_GROUP: u16 = 0x08;
    #[cfg(unix)]
    const ACL_MASK: u16 = 0x10;
    #[cfg(unix)]
    const ACL_OTHER: u16 = 0x20;
    /// The id of the entries that name no user or group.
    #[cfg(unix)]
    const ACL_UNDEFINED_ID: u32 = u32::MAX;

    /// A POSIX ACL in the format of the `system.posix_acl_access` extended attribute.
    #[cfg(unix)]
    fn posix_acl(entries: &[(u16, u16, u32)]) -> Vec<u8> {
        let mut acl = 2u32.to_le_bytes().to_vec();
        for (tag, permissions, id) in entries {
            acl.extend_from_slice(&tag.to_le_bytes());
            acl.extend_from_slice(&permissions.to_le_bytes());
            acl.extend_from_slice(&id.to_le_bytes());
        }
        acl
    }

    #[cfg(unix)]
    #[test]
    fn owning_group_bits_in_acl_are_the_group_entry_limited_by_the_mask() {
        // group::---, user:1234:r--, mask::r--: the mode shows r-- for the group.
        let acl = posix_acl(&[
            (ACL_USER_OBJ, 0o6, ACL_UNDEFINED_ID),
            (ACL_USER, 0o4, 1234),
            (ACL_GROUP_OBJ, 0o0, ACL_UNDEFINED_ID),
            (ACL_MASK, 0o4, ACL_UNDEFINED_ID),
            (ACL_OTHER, 0o0, ACL_UNDEFINED_ID),
        ]);
        assert_eq!(owning_group_bits_in_acl(&acl), Some(0o0));

        // group::rw-, group:1234:rwx, mask::r-x: the owning group effectively has r--.
        let acl = posix_acl(&[
            (ACL_USER_OBJ, 0o7, ACL_UNDEFINED_ID),
            (ACL_GROUP_OBJ, 0o6, ACL_UNDEFINED_ID),
            (ACL_GROUP, 0o7, 1234),
            (ACL_MASK, 0o5, ACL_UNDEFINED_ID),
            (ACL_OTHER, 0o0, ACL_UNDEFINED_ID),
        ]);
        assert_eq!(owning_group_bits_in_acl(&acl), Some(0o4));

        // Without a mask the group entry is not limited.
        let acl = posix_acl(&[
            (ACL_USER_OBJ, 0o6, ACL_UNDEFINED_ID),
            (ACL_GROUP_OBJ, 0o4, ACL_UNDEFINED_ID),
            (ACL_OTHER, 0o0, ACL_UNDEFINED_ID),
        ]);
        assert_eq!(owning_group_bits_in_acl(&acl), Some(0o4));
    }

    #[cfg(unix)]
    #[test]
    fn owning_group_bits_in_acl_rejects_what_is_not_a_posix_acl() {
        let valid = posix_acl(&[
            (ACL_USER_OBJ, 0o6, ACL_UNDEFINED_ID),
            (ACL_GROUP_OBJ, 0o4, ACL_UNDEFINED_ID),
            (ACL_OTHER, 0o0, ACL_UNDEFINED_ID),
        ]);

        assert_eq!(owning_group_bits_in_acl(&[]), None);
        assert_eq!(owning_group_bits_in_acl(&[2, 0]), None);
        // Truncated in the middle of an entry.
        assert_eq!(owning_group_bits_in_acl(&valid[..valid.len() - 1]), None);
        // Another version.
        let mut other_version = valid.clone();
        other_version[0] = 3;
        assert_eq!(owning_group_bits_in_acl(&other_version), None);
        // No entry for the owning group.
        let acl = posix_acl(&[(ACL_USER_OBJ, 0o6, ACL_UNDEFINED_ID)]);
        assert_eq!(owning_group_bits_in_acl(&acl), None);
    }

    /// Gives `path` the access ACL `acl`. Returns false when the filesystem has no POSIX ACLs.
    #[cfg(target_os = "linux")]
    fn set_access_acl(path: &Path, acl: &[u8]) -> bool {
        match rustix::fs::setxattr(
            path,
            "system.posix_acl_access",
            acl,
            rustix::fs::XattrFlags::empty(),
        ) {
            Ok(()) => true,
            Err(rustix::io::Errno::NOTSUP) => false,
            Err(e) => panic!("setxattr failed: {e}"),
        }
    }

    // The group bits of a file with an extended ACL are the ACL mask. The file that
    // replaces it has no ACL, so the same bits there would give the owning group the
    // access that only a named user had.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn persisting_over_a_file_with_an_acl_does_not_turn_the_mask_into_group_access() {
        use std::io::Write;
        use std::os::unix::fs::PermissionsExt;
        init_dummy_tracing_subscriber();

        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("existing.dat");
        std::fs::write(&target, b"old").unwrap();
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o600)).unwrap();
        // user::rw-, user:1234:r--, group::---, mask::r--, other::---
        let acl = posix_acl(&[
            (ACL_USER_OBJ, 0o6, ACL_UNDEFINED_ID),
            (ACL_USER, 0o4, 1234),
            (ACL_GROUP_OBJ, 0o0, ACL_UNDEFINED_ID),
            (ACL_MASK, 0o4, ACL_UNDEFINED_ID),
            (ACL_OTHER, 0o0, ACL_UNDEFINED_ID),
        ]);
        if !set_access_acl(&target, &acl) {
            return;
        }
        let mode_of = |path: &Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o7777;
        assert_eq!(mode_of(&target), 0o640, "the group bits show the mask");

        let mut temp_file = create_temp_file_for_key(target.to_str().unwrap())
            .await
            .unwrap();
        temp_file.write_all(b"new").unwrap();
        persist_temp_file(temp_file, &target).unwrap();

        assert_eq!(std::fs::read(&target).unwrap(), b"new");
        let mode = mode_of(&target);
        assert_eq!(mode, 0o600, "{mode:o}");
    }

    // The owning group keeps what the ACL gave it, which can be less than the mask.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn persisting_over_a_file_with_an_acl_keeps_the_access_of_the_owning_group() {
        use std::os::unix::fs::PermissionsExt;
        init_dummy_tracing_subscriber();

        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("existing.dat");
        std::fs::write(&target, b"old").unwrap();
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o600)).unwrap();
        // user::rw-, user:1234:rw-, group::r--, mask::rw-, other::r--
        let acl = posix_acl(&[
            (ACL_USER_OBJ, 0o6, ACL_UNDEFINED_ID),
            (ACL_USER, 0o6, 1234),
            (ACL_GROUP_OBJ, 0o4, ACL_UNDEFINED_ID),
            (ACL_MASK, 0o6, ACL_UNDEFINED_ID),
            (ACL_OTHER, 0o4, ACL_UNDEFINED_ID),
        ]);
        if !set_access_acl(&target, &acl) {
            return;
        }
        let mode_of = |path: &Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o7777;
        assert_eq!(mode_of(&target), 0o664, "the group bits show the mask");

        let temp_file = create_temp_file_for_key(target.to_str().unwrap())
            .await
            .unwrap();
        persist_temp_file(temp_file, &target).unwrap();

        let mode = mode_of(&target);
        assert_eq!(mode, 0o644, "{mode:o}");
    }
}
