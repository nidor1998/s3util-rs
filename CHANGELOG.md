# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.14.0] - 2026-12-25

### Fixed

- Fixed `--aws-config-file` / `--aws-shared-credentials-file` being ignored with `--source-access-key` /
  `--target-access-key` and `--source-no-sign-request` / `--target-no-sign-request`. The endpoint URL and the other
  settings (and, without signing, the region) were silently read from the default files (`~/.aws/config`,
  `~/.aws/credentials`) instead. The custom files are now read with any credential, as `AWS_CONFIG_FILE` /
  `AWS_SHARED_CREDENTIALS_FILE` are: without a profile, the profile in `AWS_PROFILE` (otherwise `default`) is used.
  If you pass these options without a profile, check the `default` profile of the custom files before updating.
- Fixed `mv` deleting the only copy of an object moved onto itself when the source and the target reach the same endpoint
  by different means. The check compared only `--source-endpoint-url` / `--target-endpoint-url`, so it missed an
  endpoint URL set in a profile. It now compares the endpoint URLs that the AWS SDK resolves (including `endpoint_url`
  in the profile), ignores differences such as a trailing slash, and treats all endpoints of an AWS partition (e.g.
  `aws`, `aws-cn` or `aws-us-gov`) as the same service. Conversely, `mv` between two profiles with different
  `endpoint_url`, or between two AWS partitions, is no longer rejected when the bucket and key names are the same.

### Changed

- [Breaking change] Only the options in the following sections of `--help` are now read from environment variables:
  AWS Configuration, Source Options, Target Options, Performance, Encryption, Tracing/Logging, Retry Options and
  Timeout Options (except `--sse`, which has not been read since v1.13.0, and `--aws-config-file` /
  `--aws-shared-credentials-file`). A variable set for an unrelated purpose could silently change what s3util
  transfers, verifies or deletes. Set the other options on the command line instead.
    - s3util now exits with an error (exit code `2`) if a variable that is no longer read is set, whatever its value
      is, even if the option is also specified on the command line. Ignoring it could silently change what s3util does
      (e.g. `rm` without `SOURCE_VERSION_ID` deletes the current version instead of the specified one). The error lists
      the variables to unset and the corresponding options.
    - Each subcommand checks only the variables of its own options: `POLICY` is rejected by `put-bucket-policy`, but
      not by `cp`. `--auto-complete-shell` skips the check.
    - This includes the variables that have not been read since v1.13.0, which v1.13.0 ignored: `DRY_RUN`,
      `IF_NONE_MATCH`, `CONTENT_TYPE`, `CONTENT_ENCODING`, `CONTENT_LANGUAGE`, `CONTENT_DISPOSITION`, `CACHE_CONTROL`,
      `EXPIRES`, `METADATA`, `TAGGING`, `ACL`, `SSE`, `EXPIRES_IN`, `DAYS`, `TIER` and `POLICY`. Their names are
      generic, so unset them for s3util (e.g. `env -u CONTENT_TYPE s3util ...`) if another tool needs them.
    - The options in the following sections are no longer read from environment variables: General, Verification,
      Multipart Settings, Metadata/Headers, Tagging, Versioning, Object Annotation, Object Options, Bucket Options,
      Conditional Checks and Advanced. The configuration file arguments (e.g. `CORS_CONFIGURATION` of
      `put-bucket-cors`) are not read either.
    - `--disable-stalled-stream-protection` (`DISABLE_STALLED_STREAM_PROTECTION`) is no longer read by any subcommand.
      `--help` now lists it under Advanced in every subcommand, as `cp` and `mv` did.
    - The SSE-C options of `head-object` (e.g. `SOURCE_SSE_C_KEY`) are still read. `--help` now lists them under
      Encryption, as `cp` and `mv` did.
    - `RUST_LOG` and the environment variables of the AWS SDK (e.g. `AWS_PROFILE`) are not affected.
    - `AWS_CONFIG_FILE` / `AWS_SHARED_CREDENTIALS_FILE` are no longer read into `--aws-config-file` /
      `--aws-shared-credentials-file`. The AWS SDK still reads them, as the AWS CLI does: `~` is expanded, and a
      missing file is ignored. Before, s3util read the path as is, and failed if the file did not exist and the
      credentials were read from a profile (`--source-profile` / `--target-profile`, or the default one).
    - For programs that use s3util-rs as a library: `Config::try_from` runs the check for `cp` and `mv`. Call the new
      `config::args::check_removed_env_vars` for the other subcommands.
- [Breaking change] An empty `--source-version-id` or `--target-version-id` (e.g. from an unset shell variable) is now
  rejected with exit code `2` by every subcommand that has the option. Previously it was not reported, so `rm` or
  `delete-object-annotation` could act on the current version instead of the intended one, and `mv` of an object onto
  itself skipped the self-move check and deleted the only copy. Omit the option to use the current version.
- Updated dependencies

## [1.13.0] - 2026-12-21

### Added

- `cp` and `mv` now use an additional checksum (CRC64NVME, full object checksum) by default with Amazon S3,
  without any option.
    - Local or stdin to S3: uploaded with CRC64NVME and compared with the checksum calculated from the source.
    - S3 to S3: the target is uploaded with CRC64NVME and compared with the source object's CRC64NVME checksum,
      if it has one.
    - S3 to local or stdout: a full object checksum of the source is compared with the one calculated from the
      downloaded data.
    - A source object without a comparable checksum (none, composite, or, for S3 to S3, an algorithm other than
      CRC64NVME) is transferred without additional checksum verification and without a warning, so a default
      transfer does not need `s3:GetObjectAttributes`.
    - Not used with `--additional-checksum-algorithm`, or when a custom endpoint is configured for the source or
      target (`--source-endpoint-url`/`--target-endpoint-url`, `AWS_ENDPOINT_URL`/`AWS_ENDPOINT_URL_S3`, or
      `endpoint_url` in the profile). S3 Express One Zone keeps its own default.
- Added `--disable-default-checksum` (`cp`, `mv`) to turn the default off.
- Support the ARN of an access point for directory buckets (Amazon S3 Express One Zone) as a source or target,
  e.g. `s3://arn:aws:s3express:ap-northeast-1:000000000000:accesspoint/my-access-point--apne1-az4--xa-s3/key`.
  Previously, such an ARN was rejected as an invalid path. It is handled in the same way as the access point name
  (`s3://my-access-point--apne1-az4--xa-s3/key`), in every subcommand.
  Only the access point name of the ARN is used; the region is taken from the usual configuration.
- Path-style addressing is now also enabled by `s3.addressing_style = path` in the AWS config file, as the AWS CLI
  does, so `--source-force-path-style` / `--target-force-path-style` is no longer needed with such a profile. The
  setting is read from the profile specified by `--source-profile` / `--target-profile`, otherwise from the profile
  the AWS SDK uses (`AWS_PROFILE` or `default`). It is ignored with `--source-accelerate` / `--target-accelerate`,
  for a bucket given as an ARN, and for an access point alias, where path-style addressing cannot be used.

### Fixed

- `cp` and `mv` to or from an access point for an Express One Zone directory bucket (a name ending in `--xa-s3`)
  now treat it as Express One Zone storage, as they already did for the directory bucket itself (`--x-s3`).
  Previously such an access point was handled as a general purpose bucket. The ETag of an Express One Zone object
  is not an MD5 digest, so a good upload from a local file or stdin failed with "e_tag mismatch. file in the target
  storage may be corrupted.", and a transfer from an S3 source ended with a warning (exit code 3), which kept `mv`
  from deleting the source. These transfers now skip the MD5 ETag verification and get the Express One Zone
  default `CRC64NVME` checksum. `--enable-sync-object-annotations` is now rejected for such an access point, as it
  already was for a directory bucket. `rename` still requires the directory bucket name (`--x-s3`):
  `RenameObject` is not among the operations an access point for a directory bucket offers.
- S3-to-S3 `cp` and `mv` with `--auto-chunksize`, `--enable-additional-checksum` and
  `--additional-checksum-algorithm` (with or without `--server-side-copy`) no longer fail with "multipart upload
  size mismatch" when the source is a single-part object larger than `--multipart-chunksize` that has no checksum
  of the chosen algorithm. `--auto-chunksize` sizes the first read from the source's first part, which for a
  single-part object is the whole object, but the upload then fell back to parts of `--multipart-chunksize`, so
  part 1 was counted at the full object's size and the size check aborted the upload. Such a source is now
  planned as a single part of its full size, as it already was without `--additional-checksum-algorithm`.
- `cp` and `mv` with `--server-side-copy` and `--source-request-payer` from a Requester Pays bucket no longer fail
  with 403 (Access Denied) when `--target-request-payer` is not given. `CopyObject` and `UploadPartCopy` are sent
  to the target bucket and carried only the target's request-payer setting, but S3 reads the source on their
  behalf and requires `x-amz-request-payer` for it. The header is now sent on `CopyObject` and `UploadPartCopy`
  when either `--source-request-payer` or `--target-request-payer` is given; requests that touch only the target
  keep the target's setting.

### Security

- Updated `serde_json` to `v1.0.157` to address
  [RUSTSEC-2026-0649](https://rustsec.org/advisories/RUSTSEC-2026-0649).

### Changed

- `--disable-additional-checksum-verify` no longer requires `--additional-checksum-algorithm`.
- A checksum mismatch of a local source file that was modified while it was uploaded is now reported as a
  modification of the source ("the source object was modified during the transfer") instead of a corruption.
  The command still fails, and `mv` keeps the source.
- An S3 to S3 copy with `--enable-additional-checksum` and without `--additional-checksum-algorithm` no longer
  ends with a warning (exit code 3) when the source object has no comparable checksum: the target now gets the
  default CRC64NVME checksum, and a source object without it is copied without additional checksum
  verification, as described above.
- With `--disable-express-one-zone-additional-checksum`, a copy from a directory bucket to a general purpose
  bucket now gets the default CRC64NVME checksum of the general purpose bucket; add
  `--disable-default-checksum` to upload without any additional checksum.
- [Breaking change] The following options are no longer read from environment variables. Their variable names are
  too generic: a shell, a CI system or another tool may set them for an unrelated purpose, which could silently
  change what s3util does (e.g. `DRY_RUN=true` turned a command into a no-op, and `POLICY=<file>` supplied the
  policy document of `put-bucket-policy`). Set these options on the command line instead.
    - `--dry-run` (`DRY_RUN`, every subcommand that has it), `--if-none-match` (`IF_NONE_MATCH`)
    - `--content-type` (`CONTENT_TYPE`), `--content-encoding` (`CONTENT_ENCODING`), `--content-language`
      (`CONTENT_LANGUAGE`), `--content-disposition` (`CONTENT_DISPOSITION`), `--cache-control` (`CACHE_CONTROL`),
      `--expires` (`EXPIRES`)
    - `--metadata` (`METADATA`), `--tagging` (`TAGGING`), `--acl` (`ACL`), `--sse` (`SSE`)
    - `presign --expires-in` (`EXPIRES_IN`), `restore-object --days` (`DAYS`) and `--tier` (`TIER`), and the
      policy file argument of `put-bucket-policy` (`POLICY`)

  All other options are still read from their environment variables.

- aws-sdk-s3 `v1.163.0 -> v1.166.0`
- Updated other dependencies

## [1.12.2] - 2026-12-06

Bug-fix release. We identified bugs using Claude (Anthropic), model Fable 5.2 (`claude-fable-5-2`), and fixed all
the major ones.

### Fixed

- `cp` and `mv` now reject `--if-none-match` when the target is a local file or stdout. The option is a
  condition on the S3 write, so it was accepted and ignored there: an existing local file was overwritten, and
  `mv` then deleted the source. `--metadata` with a non-S3 target, which was also ignored, is rejected as well.
- An S3 path whose bucket part contains user info, a port, or a tab or newline is now rejected with an argument
  error. Previously that part was dropped, so `s3://staging@prod-bucket/key` and `s3://prod-bucket:9000/key`
  addressed `prod-bucket`. This applies to every subcommand, including `rm` and `delete-bucket`.
- `--source-profile` / `--target-profile` now take every setting from the named profile, and read it from
  `--aws-config-file` when given. Previously only the credentials and the region came from that profile:
  `endpoint_url`, `use_fips_endpoint`, `use_dualstack_endpoint` and similar settings were read from the default
  profile (or `AWS_PROFILE`) in `~/.aws/config`, so a request signed for one profile could be sent to another
  profile's endpoint. An explicit `--source-endpoint-url` / `--target-endpoint-url` still wins.
- `create-bucket --tagging` no longer replaces the tags of an existing bucket. In `us-east-1`, `CreateBucket`
  succeeds for a bucket the caller already owns, and the following `PutBucketTagging` replaced its whole tag
  set. The command now checks with `HeadBucket` first and exits 1 without creating or tagging anything when the
  bucket exists, or when the check fails for another reason, such as a 403 for a caller without `s3:ListBucket`
  (with `--if-not-exists` an existing bucket is still skipped with exit 0). This costs one extra request when
  `--tagging` is given.
- `--aws-config-file` and `--aws-shared-credentials-file` are now honored when no `--source-profile` /
  `--target-profile` is given. Previously they were read only together with a profile: without one, the default
  credential chain read `~/.aws/config` and `~/.aws/credentials`, so a request could be signed with the
  credentials of the default profile there instead of those in the given file. When the credentials come from
  the default chain, the region is now read from the given config file too. With `--source-access-key` /
  `--target-access-key` or `--source-no-sign-request` / `--target-no-sign-request`, the given config file is
  still not used for the region. Environment variables such as `AWS_ACCESS_KEY_ID` and `AWS_REGION` still take
  precedence over both files.
- Files downloaded by `cp` and `mv`, and the file written by `get-object-annotation`, no longer always end up
  with mode `0600` on Unix. A new file now gets the mode any new file created in that directory gets (`0666`
  reduced by the umask, or by the directory's default ACL). A file that is overwritten keeps its permission
  bits, so a private file stays private and an executable stays executable, except for the setuid, setgid and
  sticky bits, which are cleared. The new file is given the old file's group, and when that is not possible its
  group bits are reduced to the old file's "other" bits. While the download is in progress the file stays
  `0600`. POSIX ACLs are not copied. If the final mode cannot be applied (for example on a filesystem that
  rejects `chmod`), a warning is logged and the file is kept as `0600`.
  - With the common umask `022`, newly downloaded files are now readable by other users (`0644`). If you relied
    on the old `0600`, set a stricter umask (e.g. `umask 077`) before running `s3util`.
- `cp` and `mv` to S3 now reject an object that needs more than 10,000 parts at the configured
  `--multipart-chunksize` before the upload starts (an S3 source is still looked up first), with an error that
  names the smallest chunk size that fits. Previously the upload ran until S3 rejected part 10,001, after 10,000
  parts had been sent. A stdin upload, whose size is not known in advance, now stops with an error at that point
  instead of sending part 10,001, and reports it without waiting for a whole part from a producer that has
  stalled.
- When a part of a multipart upload (including stdin and `--auto-chunksize` uploads) or of a multipart download
  fails, no further parts are started, and a stdin upload stops at once even while it is waiting for more input.
  Previously the remaining parts were still sent or requested, so a failure early in a large transfer surfaced
  only after the rest of the object had been transferred. Likewise, a cancellation (such as Ctrl-C) that arrives
  while a part is waiting for a free upload slot no longer starts that part.
- ETag and additional-checksum verification of a local file now reads the file in 1 MiB pieces. Previously it
  loaded a whole part into memory at once (or the whole file, when it was smaller than `--multipart-threshold`),
  so a large `--multipart-chunksize` or `--multipart-threshold` made verification use that much memory.
- `cp` and `mv` from an Express One Zone directory bucket to a general purpose bucket are now verified with a
  full-object `CRC64NVME` checksum, as copies to a directory bucket already were, so the target object is stored
  with that checksum. Previously such a copy had nothing to verify with, because the ETag of an Express One
  Zone object is not an MD5 digest, and every copy ended with a warning. `--additional-checksum-algorithm` still
  selects another algorithm, and `--disable-express-one-zone-additional-checksum` turns this off. As with any S3
  source, the comparison needs a checksum of the same algorithm on the source object: when it has none, the
  comparison is skipped with a warning.
- S3-to-S3 `cp` and `mv` between a general purpose bucket and an Express One Zone directory bucket no longer
  request the source object's storage class for the target. A general purpose bucket rejects `EXPRESS_ONEZONE`
  and a directory bucket rejects the general purpose classes (such as `STANDARD_IA`), so these copies failed
  unless `--storage-class` was given. The target bucket's default class is now used. Between buckets of the same
  type the source's class is still kept, and `--storage-class` still takes precedence.
- Access point ARNs of every AWS partition (`arn:aws-cn:`, `arn:aws-us-gov:`, ...) and of S3 on Outposts
  (`arn:aws:s3-outposts:<region>:<account>:outpost/<outpost-id>/accesspoint/<name>`) are now accepted as the
  bucket of an S3 path. Previously only `arn:aws:s3:` ARNs were recognized, and the others were rejected as
  invalid paths.
- `--server-side-copy` from an access point given as an ARN now sends the copy source as
  `<access point ARN>/object/<key>`, the form S3 requires. Previously the `/object` part was missing, so S3
  rejected the copy. For S3 on Outposts the object is addressed through the outpost
  (`...:outpost/<outpost-id>/object/<key>`).

### Changed

- aws-sdk-s3 `v1.161.0 -> v1.163.0`
- Updated other dependencies

## [1.12.1] - 2026-11-28

### Fixed

- An S3 path with `?` or `#` directly after the bucket name (e.g. `s3://bucket?x`) is now rejected with an
  argument error. Previously the `?`/`#` part was dropped, so `s3://bucket?x` addressed the bucket itself and
  `s3://bucket?a/b` silently addressed the key `b`. After the first `/`, `?` and `#` are still ordinary key
  characters (`s3://bucket/data#old` is the key `data#old`).
- `--metadata` no longer discards the `s3sync_origin_last_modified` metadata added by
  `--put-last-modified-metadata` when the source is a local file, an S3 object, or stdin input smaller than
  `--multipart-threshold`. (A larger, streamed stdin upload already kept it.)
- When one part of a multipart upload fails, or the transfer is cancelled, the other part uploads are now stopped
  before the multipart upload is aborted. Previously they kept running, so a part could still be uploaded after
  the abort and stay stored (and billed) under the aborted upload ID.
- `cp` and `mv` now reject a local source that is not a regular file — a pipe or FIFO (including `<(cmd)` and
  `/dev/stdin`), a socket or a device — and a file whose metadata reports 0 bytes but which returns data when
  read, such as a `/proc` or `/sys` file or a file on some FUSE filesystems (a file that cannot be opened or read
  is rejected, and a file that grows during the check is accepted). The object size is taken from file metadata, so these uploaded
  an empty object and exited 0, and `mv` then deleted the source. Read such input from stdin instead (`... | s3util cp - s3://...`).
- `put-bucket-replication` now accepts, and `get-bucket-replication` now prints, the `Not` filter (on `Filter` and
  on `Filter.And`, with its nested `Or`) and `Destination.EncryptionConfiguration.UseSourceMultiRegionKey`.
  Passing the output of `get-bucket-replication` to `put-bucket-replication` silently removed these settings,
  including replication exclusions.
- S3-to-S3 `cp` and `mv` no longer silently drop the source object's tags when the caller cannot read them. S3
  omits the tag count from `HeadObject` both for an untagged object and when the caller lacks permission to read
  tags, and `s3util` treated both as "no tags". It now calls `GetObjectTagging` (before downloading anything) when
  the count is missing, except on Express One Zone buckets and their `--xa-s3` access points, which have no tags.
  This costs one extra request per untagged object.
  - On a versioned bucket, a denied versioned call (which needs `s3:GetObjectVersionTagging`) is retried for the
    latest version unless `--source-version-id` was given; those tags are used only if the latest version is still
    the one being copied.
  - `NoSuchTagSet` means no tags. A store without a tagging API (`NotImplemented`, `MethodNotAllowed`,
    `NotSupported` and similar) copies without tags.
  - If the tags cannot be read for any other reason (`AccessDenied`, another client error, or a failure of the
    lookup itself), `cp` copies without tags, logs a warning and exits with code 3 (warning): with no tag count
    from `HeadObject`, the object either has no tags or the caller cannot read them. **`mv` now fails before
    copying anything**, since it would delete the source and lose any tags for good; pass `--disable-tagging` to
    move without the source tags, or `--tagging` to set them explicitly. This includes `mv` from an S3-compatible
    store that rejects the tagging request with an unrecognised error.
  - When `HeadObject` reports that the object has tags, failing to read them always fails the copy.
  - `mv --dry-run` does not read tags, so it does not detect a missing tag permission.
- A non-UTF-8 command-line argument no longer panics; it is reported as a usage error (exit 2).
- A local path containing `:` (for example `report:2024.txt`) is no longer rejected as a URL with an unknown
  scheme. Only a leading `s3:`, `arn:`, `http:`, `https:` or `<scheme>://` marks a URL (and is validated as one);
  any other path is local.

### Changed

- Documented that size suffixes are case-sensitive in the help text of `--rate-limit-bandwidth`,
  `--multipart-threshold` and `--multipart-chunksize`, and in `README.md`. A suffix ending in a lowercase `b`
  means bits, not bytes (e.g. `64Mib` is 8MiB). The behavior is unchanged.
- Updated dependencies

## [1.12.0] - 2026-11-24

Adds the `SHA512`, `MD5`, `XXHASH128`, `XXHASH3` and `XXHASH64` additional checksum algorithms.

### Added

- `--additional-checksum-algorithm` (`cp`, `mv`) now accepts `SHA512`, `MD5`, `XXHASH128`, `XXHASH3` and `XXHASH64`
  in addition to `CRC32`, `CRC32C`, `CRC64NVME`, `SHA1` and `SHA256`. The new algorithms are hash algorithms, so a
  multipart upload gets a composite checksum (`<base64>-<number of parts>`), and, like `SHA1`/`SHA256`, they cannot be
  combined with `--full-object-checksum`. Uploads from a local file and from stdin are verified end to end against
  the checksum S3 returns, as for the existing algorithms. S3-to-S3 copies verify the target against the source's
  checksum of the same algorithm when the source has one.
- With `--enable-additional-checksum`, S3-to-local and S3-to-stdout transfers now detect and verify a `SHA512`, `MD5`,
  `XXHASH128`, `XXHASH3` or `XXHASH64` checksum on the source object. Previously such a checksum was ignored: the
  object was verified with the `CRC64NVME` checksum S3 may have added alongside it, or with no additional checksum at
  all. As with `SHA256`, a mismatch in a multipart object's composite checksum is reported as a warning, because a
  different chunk size can explain it; a mismatch in a single-part object is an error.

### Fixed

- `cp - s3://...` no longer uploads a truncated object when it is interrupted with Ctrl+C. A terminal Ctrl+C also
  stops the process writing to stdin, so `s3util` saw an ordinary end of input and uploaded the bytes read so far,
  then exited 130. The multipart upload is now aborted, and a small (single-part) upload is not sent.
- `cp - s3://...` now stops on Ctrl+C while it is waiting for input. When the process writing to stdin stayed alive
  and kept the pipe open (for example `kill -INT` on `s3util` alone, a producer that ignores `SIGINT`, or input typed
  at a terminal), the signal had no effect until more input arrived or stdin was closed. `s3util` now aborts the
  multipart upload, if one was started, and exits 130 without waiting for stdin.
- `cp` and `mv` now fail when the source S3 object is overwritten during the transfer, instead of copying a mix of
  the old and new objects. On a versioned bucket every read was already pinned to one version; on an unversioned
  bucket it was not, and the ETag comparison that could notice the mix is only a warning and is skipped for
  SSE-KMS, SSE-C and Express One Zone. Every ranged `GetObject` must now return the ETag of the first `HeadObject`
  (S3 to S3, S3 to local, S3 to stdout), and `--server-side-copy` sends `x-amz-copy-source-if-match` on
  `CopyObject` and `UploadPartCopy`. For `mv`, the source is not deleted.
- `--rate-limit-bandwidth` now applies to the whole of a multipart upload. Only the first part was limited, and an
  upload from stdin at or above `--multipart-threshold` was not limited at all.
- An S3-to-S3 copy no longer fails with "additional checksum mismatch. file in the target storage may be corrupted"
  when the source is a single-part object with an additional checksum and the copy is uploaded as multipart (the
  object is at or above `--multipart-threshold`). The source then has a plain checksum and the target a composite
  one (`<base64>-<number of parts>`), which can never be equal. This is now the same chunk-size warning (exit 3) as
  for a multipart source. Two plain checksums that differ are still an error.
- With `--server-side-copy`, a source overwritten during the transfer is now reported as such instead of as a bare
  `PreconditionFailed` service error. With `--if-none-match`, where the same status can also mean that the target
  exists, the message names both causes.
- Checksumming or ETag-hashing a local file smaller than `--multipart-threshold` no longer reserves a buffer the
  size of the threshold. With a large threshold (for example `5GiB`) that allocation could fail for a small file.

### Security

- Updated `url` to `v2.5.9` to address [RUSTSEC-2026-0592](https://rustsec.org/advisories/RUSTSEC-2026-0592).

### Changed

- `get-object-annotation` now verifies a `SHA512`, `MD5`, `XXHASH128`, `XXHASH3` or `XXHASH64` checksum returned
  with the annotation payload. Previously these algorithms could not be recomputed, so the command exited 1 with
  "s3util cannot verify" instead of writing the payload.
- For uploads, `s3util` now calculates the additional checksum of each request (single-part `PutObject` and each
  `UploadPart`) itself and sends it in the `x-amz-checksum-*` header, for every algorithm. The AWS SDK cannot
  calculate `SHA512` or the `XXHASH` family, and silently sends a `CRC32` checksum when `MD5` is requested. For the
  existing algorithms the request is unchanged: the SDK already sent the checksum of an in-memory body as a header.
- MSRV `1.99.0 -> 1.100.0`
- Updated other dependencies

## [1.11.0] - 2026-11-22

Update for the end of life (EOL) of the `chrono` crate.

### Security

- Replaced the unmaintained `chrono` crate with `time`
  ([RUSTSEC-2026-0543](https://rustsec.org/advisories/RUSTSEC-2026-0543)).
- Updated `libz-sys` to `v1.1.33` to address
  [RUSTSEC-2026-0544](https://rustsec.org/advisories/RUSTSEC-2026-0544).
- Shortened the minimum publish age for dependency resolution (`.cargo/min-publish-age.toml`) from 7 days to 3 days
  so that security fixes in dependencies can be adopted sooner.

### Changed

- [Breaking change] `--expires` (and `EXPIRES`) now accepts only strict RFC 3339 timestamps. Inputs that were
  previously accepted, such as an offset without a colon (`2023-02-19T12:00:00+0900`), are now rejected with an
  argument error. A value outside `0001-01-01T00:00:00Z`..`9999-12-31T23:59:59Z` (after conversion to UTC) is now
  also rejected at argument parsing, instead of failing the upload. Standard RFC 3339 timestamps such as
  `2023-02-19T12:00:00Z` and `2023-02-19T12:00:00+09:00` work as before. A leap second (`23:59:60`) is now rejected
  with an argument error; previously it was accepted.
- [Breaking change] A lifecycle `Date` written as an RFC 2822 date with a year before 1900
  (`Mon, 01 Jan 1800 00:00:00 GMT`) is now rejected. S3 lifecycle dates are never that early, and the ISO 8601
  spelling of the same date (`1800-01-01T00:00:00Z`) is still accepted.
- The library type of `Config::expires` changed from `chrono::DateTime<Utc>` to `time::OffsetDateTime`. A value
  outside `0001-01-01T00:00:00Z`..`9999-12-31T23:59:59Z` (after conversion to UTC) fails the upload with a clear error
  before any request is sent.
- aws-sdk-s3 `v1.157.0 -> v1.161.0`
- MSRV `1.94.1 -> 1.99.0`
- Replaced the `filetime` crate with `std::fs::set_times` for setting the modification time of local files.
- Updated other dependencies

## [1.10.7] - 2026-11-15

Dependency and security update, plus fixes to JSON input and output fidelity. No option changes.

### Fixed

- `head-object` omitted the object-lock event-hold fields that the SDK reads from S3's response headers. It now emits
  `ObjectLockEventHold`, `ObjectLockEventHoldDurationDays`, and `ObjectLockEventHoldDurationYears` when S3 returns
  them; previously an object under an event hold was reported as if it had none.
- `list-object-annotations` omitted each entry's `ReplicationStatus`. It is now emitted, as explicit `null` when S3
  does not return it, matching the stable per-entry key set already used for `ETag`.
- `get-bucket-policy --policy-only` showed a normalised copy of the policy rather than the stored one: keys were
  sorted alphabetically, duplicate keys collapsed to the last occurrence, and numbers were re-spelled (`1.50` became
  `1.5`). The policy is now only re-indented; every token, including key order, duplicates, and number spelling, is
  kept verbatim. The default output (`{"Policy": "<string>"}`) was not affected.
- `put-bucket-replication` rejected `DeleteMarkerReplication` without `Status` and `ReplicationTimeValue` (in
  `ReplicationTime.Time` and `Metrics.EventThreshold`) without `Minutes`, and `put-bucket-notification-configuration`
  rejected a `FilterRule` without `Name` or `Value`, although all four members are optional in the S3 model. Because
  `get-bucket-replication` renders such absent values as `{}`, its own output could not be fed back into
  `put-bucket-replication`. These members are now optional, and an omitted value is left unset in the request rather
  than replaced with a default.
- `put-bucket-lifecycle-configuration` crashed with a panic when `Expiration.Date` or `Transitions[].Date` named a
  leap second (for example `"2024-12-31T23:59:60Z"`). Such a value is now rejected with an ordinary error, as the AWS
  CLI does.
- `put-bucket-lifecycle-configuration` rejected several `Date` spellings that the AWS CLI accepts. It now also
  accepts ISO 8601 times without seconds or minutes (`2024-01-01T00:00Z`, `20240101T0000Z`, `2024-01-01T00Z`), a
  comma as the decimal sign (`2024-01-01T00:00:00,000Z`), a space between date and time or before the offset
  (`2024-01-01 00:00:00`, `2024-01-01T09:00:00 +09:00`), RFC 2822 dates (`Mon, 01 Jan 2024 00:00:00 GMT`), and
  seconds since the Unix epoch, written as a JSON number or as a string (`1704067200`, `"1704067200"`). An
  eight-digit string or integer is still read as the ISO 8601 basic date (`"20240101"` and `20240101` are
  2024-01-01), not as an epoch.
- The eight `put-*` commands that read a JSON document rejected a document in which an object key appears more than
  once (`duplicate field`). The last occurrence now wins, as in the AWS CLI. Unknown keys, missing required keys, and
  wrongly typed values are still rejected.

### Security

- Updated `rustls-webpki` from `v0.103.15` to `v0.103.16` to remediate RUSTSEC-2026-0382 (CVE-2026-111943). Earlier
  versions could accept certificate chains that pass through the distrusted emSign intermediates, whose private keys
  are now publicly known, provided the configured trust anchors allowed such a path. s3util verifies the TLS
  connections it makes to Amazon S3 and other AWS endpoints against the operating system's certificate store, so a
  host whose store still trusts the affected emSign root could have accepted a forged certificate from an attacker on
  the network path. The fixed version rejects any chain containing those intermediates' public keys, regardless of the
  trust store. The related RUSTSEC-2026-0381 (`webpki-roots` `v1.0.9 -> v1.0.11`, removing the
  `emSign ECC Root CA - G3` root) was also remediated; `webpki-roots` is used only by the test suite, not by the
  shipped binary.
- Updated `crypto-bigint` from `v0.5.5` to `v0.7.10` (via `aws-sigv4` `v1.6.0 -> v1.6.4`) to remediate
  RUSTSEC-2026-0387, and `ctutils` from `v0.4.3` to `v0.4.8` to remediate RUSTSEC-2026-0385. Operations in both crates
  that are meant to run in constant time (multi-precision subtraction, division and Montgomery multiplication in
  `crypto-bigint`; mask generation and `u128` comparisons in `ctutils`) could compile to branches on secret values,
  potentially leaking them through timing side channels. These crates are reached through SigV4a request signing,
  which s3util uses for Multi-Region Access Points, where the secret involved is the ECDSA signing key derived from
  your AWS credentials. Exploiting this would require an attacker to measure the timing of signing operations on the
  machine running s3util; no practical attack against s3util is known.
- Updated `tokio` from `v1.53.2` to `v1.54.1` to remediate RUSTSEC-2026-0386, an I/O-safety soundness issue in the
  safe `AsyncFd` constructors that could lead to a use-after-free if a file descriptor was closed and reused while
  still registered. s3util does not use `AsyncFd`, so it was not affected in practice.
- Updated `libz-sys` from `v1.1.29` to `v1.1.32` to remediate RUSTSEC-2026-0418 (GHSA-8p3x-q3q3-q3v5). With `cc`
  `v1.6.0` or later on a Unix host, the build script of earlier versions printed the entire build environment,
  including any secrets in it, to its stdout, which Cargo saves under `target/`. This affects only building s3util from
  source (`libz-sys` is a build-time dependency); the s3util binary itself does not contain or expose those values. If
  you built s3util from source with an affected version in an environment holding secrets, and kept or shared the
  `target/` directory (for example in a CI cache), consider those secrets exposed.
- Removed the unmaintained `pin-utils` crate (RUSTSEC-2026-0441) from the dependency tree by updating
  `aws-smithy-runtime` to `v1.16.2`. This was an unmaintained-crate notice, not a vulnerability.

### Changed

- Library API (`s3util_rs::input::json`), as a consequence of the lifecycle `Date` and duplicate-key fixes above:
  `LifecycleExpirationJson::Date` and `TransitionJson::Date` changed from `Option<String>` to the new
  `Option<TimestampJson>` (a string or epoch seconds; `From<String>` and `From<&str>` are provided), and the new
  `from_json_str` function parses a document with last-wins duplicate keys. The mirror structs still implement
  `Deserialize`, so `serde_json::from_str` keeps working but rejects duplicate keys as before. The command-line
  interface is unchanged.
- Removed redundant borrows of the `assert!` message arguments in the shell-completion e2e tests
  (`tests/e2e_exit_codes.rs`), which the `clippy::useless_borrows_in_formatting` lint added in Rust 1.100 reported as
  warnings. Test-only change; the assertions and their failure messages are unchanged.
- aws-sdk-s3 `v1.152.0 -> v1.157.0`
- Updated other dependencies

## [1.10.6] - 2026-10-17

Dependency and security update. No code, behavior, option, or output changes.

### Security

- Updated `rustls` from `v0.23.45` to `v0.23.46` to remediate RUSTSEC-2026-0349 (GHSA-w44r-93j7-qv28). Earlier
  versions recorded the key exchange group chosen in a server's ServerHello before that server had been
  authenticated, and used the record to predict the key share for later connections to the same server name. A
  network attacker able to answer one connection attempt could therefore make later handshakes to that endpoint offer
  only the classical X25519 share, and if the genuine server accepted it rather than requesting its preferred hybrid
  group, the connection completed without the post-quantum X25519MLKEM768 key exchange and without any error. The
  impact is limited to the loss of post-quantum confidentiality on the affected connections ("harvest now, decrypt
  later"): there is no key compromise and no authentication bypass, and servers that send a HelloRetryRequest for
  their preferred group are not affected. `rustls` reaches s3util through the AWS SDK's HTTPS client, so this concerns
  the TLS connections s3util makes to Amazon S3 and other AWS endpoints.

### Changed

- aws-sdk-s3 `v1.146.1 -> v1.152.0`
- Updated other dependencies

## [1.10.5] - 2026-09-26

Bug-fix release. No dependency changes.

### Fixed

- `get-object-annotation s3://<BUCKET>/<KEY> -` could exit 0 while delivering nothing. stdout is a `LineWriter`, so a
  payload whose tail contains no newline stayed buffered: `write_all` returned `Ok` even when the reader of the pipe
  was already gone, and the error from the exit-time flush was discarded after the exit code had already been fixed.
  Only payloads large enough to escape the 1 KiB buffer, or ending in a newline, failed loudly. The payload is now
  flushed explicitly before success is reported, so a lost payload exits 1 with `writing annotation payload to
  stdout`. Unlike the JSON report paths, a vanished reader is not treated as benign here, because it means lost object
  bytes.
- This did not affect normal use: it required stdout to be failing already — a closed descriptor, or a pipe whose
  reader had exited — together with a payload small enough to fit stdout's 1 KiB line buffer with no newline in it, so
  that no write ever reached the operating system. With a reader still present, or with a file as `<OUTFILE>`, the
  payload was delivered correctly. The fix changes only how the failure is reported, never the success path.

## [1.10.4] - 2026-09-22

Documentation-only release. No code, behavior, option, or output changes.

### Changed

- S3-compatible storage moved from "not supported" to best-effort support in the README. Previously the project
  declared Amazon S3 the only supported target and stated that bug reports, feature requests, and compatibility fixes
  filed against non-AWS implementations of the S3 API (MinIO, Wasabi, Cloudflare R2, Backblaze B2, Google Cloud
  Storage's S3 interop, and others) would not be accepted. Amazon S3 remains the primary target and the only one the
  end-to-end tests run against, but such services are now documented as usable on a best-effort basis, and bug reports
  about them are welcome at a lower priority than Amazon S3 issues. The README also spells out why the split exists:
  s3util builds on `aws-sdk-rust`, which is generated from AWS service models and assumes Amazon S3 semantics
  (checksum headers, endpoint resolution, signing variants, response schemas). Features resting on those semantics —
  CRC64NVME checksums and newer S3 API additions, `rename` (which requires an S3 Express One Zone directory bucket),
  `restore-object`, the object-annotation subcommands, and parts of the bucket-configuration family — may be
  unavailable or behave differently against non-AWS endpoints, while the core object operations (`cp`, `mv`, `rm`,
  `head-object`, `presign`) are the most likely to work as documented. The endpoint and path-style flags
  (`--target-endpoint-url`, `--target-force-path-style`, etc.) are unchanged; only the policy around them is.
- Added a Maintenance Model section to the README, documenting the roughly monthly dependency cadence (sooner when a
  security advisory requires it), how new SDK features are evaluated and adopted, and that critical bug fixes are
  applied on a best-effort basis. It supersedes the shorter note previously kept at the end of Contributing.
- Trimmed the README Non-Goals section. The two gatekeeping bullets — compatibility with other S3 clients, and
  diagnosing problems caused by raising concurrency settings above their defaults — and the closing "Issues and pull
  requests requesting any of the above will be closed" line were removed, and the lead-in softened. The technical
  bullets are unchanged, and the `#non-goals` anchor used by the issue templates still resolves.

## [1.10.3] - 2026-09-19

Monthly update.

### Security

- Updated the transitive `rustls` dependency to `v0.23.45`, remediating [RUSTSEC-2026-0285](https://rustsec.org/advisories/RUSTSEC-2026-0285)
  ("TLS 1.3 handshake messages incorrectly accepted across encryption level boundaries"). `rustls` is the TLS
  implementation behind every connection s3util opens to Amazon S3, through the AWS SDK's HTTP client. Affected
  versions accepted TLS 1.3 handshake messages sent at the wrong encryption level when they followed a key-changing
  message in the same record, for example a plaintext `EncryptedExtensions` packed into the same record as the
  `ServerHello`, where RFC 8446 requires the connection to be terminated with an `unexpected_message` alert. The
  handshake transcript is still authenticated, so an attacker on the network path cannot use this to alter or complete
  a handshake; the practical effect is that a peer could send handshake messages in plaintext that should have been
  encrypted without rustls rejecting the connection. The advisory is rated low severity upstream. No s3util behavior,
  option, or output changes.

### Changed

- aws-sdk-s3 `v1.143.0 -> v1.146.1`
- Updated other dependencies

## [1.10.2] - 2026-08-21

Monthly update.

### Security

- Updated the transitive `h2` dependency to `v0.4.18`, remediating [RUSTSEC-2026-0258](https://rustsec.org/advisories/RUSTSEC-2026-0258)
  ("h2 unbounded empty DATA frames"). `h2` reaches s3util through `hyper`, which the AWS SDK's HTTP client uses for the
  HTTP/2 connections it opens to Amazon S3. Affected versions of `h2` accepted and queued empty HTTP/2 DATA frames
  without any limit, so a peer that streamed them at a connection whose streams were not being actively drained could
  drive unbounded memory growth in the client, or a panic if the queued length overflowed. Reaching that state requires
  a hostile or compromised endpoint on the other side of the connection, which makes the practical exposure for s3util
  talking to Amazon S3 low, and the advisory is rated low severity upstream. No s3util behavior, option, or output
  changes.

### Fixed

- The JSON report from `put-object-annotation` and `get-object-annotation` omitted most of the checksums S3 can
  return. `put-object-annotation` emitted only `ChecksumCRC64NVME`, dropping the other nine `x-amz-checksum-*` values,
  and `get-object-annotation` omitted `ChecksumSHA512`, `ChecksumMD5`, `ChecksumXXHASH64`, `ChecksumXXHASH3`, and
  `ChecksumXXHASH128` — the algorithms s3util cannot recompute locally, which it already detects and reports on
  elsewhere. An annotation written by another client under one of those algorithms therefore showed no checksum in the
  report. Both commands now emit every checksum S3 returns, matching what `head-object` has always done. Only the JSON
  report changes; the integrity verification both commands perform is unaffected.
- `list-object-annotations` omitted `MaxAnnotationResults` and `ContinuationToken` from its JSON report. Both are
  returned by S3, and without them a caller that sees `IsTruncated: true` cannot tell what page size was in effect or
  which token produced the page it is holding. Both keys are now emitted, as explicit `null` when absent — matching how
  the report already treats `AnnotationPrefix`, `ObjectVersionId`, `RequestCharged`, and `NextContinuationToken`.
- `put-bucket-lifecycle-configuration` rejected `Date` values that are valid ISO 8601 and accepted by `aws s3api`. S3
  documents the Lifecycle `Expiration`/`Transition` `Date` as ISO 8601, but only the RFC 3339 subset of it was
  accepted, so the basic format (`20300102T030405Z`, `20300102`), offsets written without a colon (`+0900`) or as
  hours only (`+09`), and a date-time carrying no offset at all (`2030-01-02T03:04:05`, read as UTC) all failed with
  `invalid ISO 8601 timestamp`. All are now accepted and normalised to UTC. Validation is otherwise unchanged:
  malformed values such as `2030-1-2`, and well-shaped but impossible ones such as `20301301` or `20300230T000000Z`,
  are still rejected — and the error message now shows examples of the shapes that are accepted.

### Changed

- aws-sdk-s3 `v1.140.0 -> v1.143.0`
- Updated other dependencies

## [1.10.1] - 2026-08-08

### Fixed

- Some `cp`/`mv` argument-validation error messages were printed without a trailing newline, leaving the shell
  prompt on the same line as the error (e.g. `error: source S3 URL ending in '/' is not supported: ...developer@host:~$`).
  Affected were the messages rejecting a source S3 URL that ends in `/` and a source key whose final segment is
  `.` or `..`; most other validation messages already ended correctly. All validation errors re-raised through
  clap (`cp`/`mv` config validation and `rename` validation) are now guaranteed to end with exactly one newline.
  Exit codes and the message texts themselves are unchanged.

## [1.10.0] - 2026-08-06

### Fixed

- `cp`/`mv` interrupted by Ctrl+C (SIGINT) now always exit with code 130 (128 + SIGINT, the conventional shell
  encoding for termination by signal). Most interrupted runs already did, but when the forced shutdown itself
  surfaced a non-cancellation error — for example a body read blocked on a dead connection that stalled-stream
  protection failed only after the signal arrived — the run was misreported as a transfer failure (`copy failed.`,
  exit 1). Ctrl+C now takes precedence over any error produced by the shutdown it triggered, so scripts that
  distinguish "interrupted by the user" from "failed" see the interruption. Uninterrupted runs are unaffected, a
  worker failure that cancels the pipeline without a SIGINT is still reported as a failure (exit 1), and an
  interrupted `mv` still never deletes the source object.

## [1.9.2] - 2026-08-02

### Fixed

- Piping report output to a consumer that exits without reading it no longer panics. The reported case was
  `s3util get-bucket-versioning s3://bucket | head 1`: `head` treats `1` as a file name, fails to open it, and exits
  without reading its input at all, so the pipe is already closed when s3util prints its JSON and the process crashed
  with `failed printing to stdout: Broken pipe (os error 32)`. Any consumer that stops reading before the output ends
  does the same — `head -1` when the output is larger than the pipe buffer, `grep -q`, a pager closed early. Every
  subcommand that prints a JSON report or a URL to stdout was affected (the `get-bucket-*` family,
  `get-public-access-block`, `head-object`, `head-bucket`, `get-object-tagging`, `list-object-annotations`,
  `get-object-annotation`, `put-object-annotation`, and `presign`). A closed pipe is now treated as the normal end of
  a pipeline: the S3 operation has already completed, so the command exits 0 — note that under `set -o pipefail` such
  pipelines now succeed where the panic previously failed them. Any other stdout write failure (e.g. disk full on a
  redirect) now exits 1 with an error message instead of panicking. `cp` streaming an object to stdout is unchanged:
  a download truncated by a vanished reader is still reported as a failure (exit 1), because there the bytes are the
  object itself, not a report about a completed operation.
- Generating shell completions into a closed pipe (`s3util cp --auto-complete-shell bash | head -1`) panicked inside
  clap_complete with `failed to write completion file`. The completion script is now rendered to an in-memory buffer
  and written pipe-safely, so an early-exiting reader yields exit 0 there too.
- The transfer result lines `cp`/`mv` print to stderr on completion panicked when stderr was a closed pipe
  (e.g. `2>&1 | head`). They are now written best-effort, matching the tracing output, which already ignored a
  closed stderr.

## [1.9.1] - 2026-07-26

### Changed

- aws-sdk-s3 `v1.138.1 -> v1.140.0`
- Updated other dependencies

## [1.9.0] - 2026-07-25

### Fixed

- `put-bucket-lifecycle-configuration` now accepts lifecycle `Date` values carrying an ISO 8601 numeric UTC offset
  (e.g. `2030-01-02T03:04:05+00:00`) in addition to `Z`; a non-zero offset is converted to UTC.
  `get-bucket-lifecycle-configuration` emits dates with `+00:00`, so feeding its output back into
  `put-bucket-lifecycle-configuration` failed with `invalid ISO 8601 timestamp` for any date-based rule.

### Changed

- [Breaking change] The positional source/target arguments no longer read their values from the `SOURCE`/`TARGET`
  environment variables. These generic variable names could unintentionally override the command line arguments.

## [1.8.0] - 2026-07-20

### Added

- `put-bucket-lifecycle-configuration` gained `--transition-default-minimum-object-size`
  (`varies_by_storage_class` or `all_storage_classes_128K`). S3 accepts this only as a request parameter, never as a
  member of the lifecycle configuration itself, so there was previously no way to send it: feeding back the output of
  `get-bucket-lifecycle-configuration` (which reports it at the top level) silently reset the bucket to S3's default of
  `all_storage_classes_128K`, changing which small objects transition.

### Fixed

- `--help` no longer prints the values of exported credential environment variables. An option bound to an environment
  variable renders as `[env: VAR=value]` in help, so running any subcommand's `--help` with `SOURCE_SECRET_ACCESS_KEY`,
  `TARGET_SESSION_TOKEN`, an SSE-C key, or another secret-bearing variable exported wrote the secret to the terminal —
  and to anything capturing it, such as CI logs. Help now shows only the variable name (`hide_env_values`) for access
  keys, secret access keys, session tokens, and SSE-C keys and key MD5s, on every subcommand.
- ETag and additional-checksum verification of a downloaded file no longer allocate a buffer sized from an unvalidated,
  server-reported part size. When reproducing a multipart source's composite ETag or checksum, s3util reads the local
  file in the part boundaries reported by the source's `GetObjectAttributes`/`HeadObject` response. A hostile or
  non-compliant endpoint could report a negative part size (which wraps to a huge `usize`) or one far larger than the
  file, sizing the read buffer past the file's actual bytes and aborting the process on the allocation (OOM) — reachable
  in the default configuration, since ETag verification is on unless `--disable-etag-verify` is set. Each part size is
  now checked against the bytes still unread before allocating; a negative or oversized part fails closed and the object
  is reported as unverifiable, exactly like the existing part-list length check.
- Two reachable panics in the transfer paths now return errors. Copying s3-to-s3 with `--auto-chunksize
  --enable-additional-checksum` from a source of 5 MiB or more that was uploaded with a single `PutObject` and lacks the
  requested checksum crashed the process on an empty parts list; per-part verification is now skipped with a warning. And
  a failed chunk download while writing to local storage panicked inside the download task instead of reporting the
  cause — which aborted the whole process under the `release-min-size` profile, where `panic = "abort"`. A chunk whose
  length disagrees with the plan (a source modified mid-download) is now an error rather than a panic too.
- Reads of a source object are pinned to the version observed by the initial `HeadObject`, for s3-to-s3, s3-to-local and
  s3-to-stdout. Previously the first `GetObject` asked for the latest version, so an overwrite landing in that window
  produced a copy of the new object truncated to the old object's length — undetected, because the range check compares
  only the start and end offsets — or, when writing to stdout, interleaved bytes from two versions. Unversioned buckets
  are unaffected, and `--source-version-id` still takes precedence.
  **IAM impact:** the pinned reads carry a `versionId`, which S3 authorizes against `s3:GetObjectVersion` instead of
  `s3:GetObject`. Reading from a bucket that has (or ever had) versioning enabled now requires `s3:GetObjectVersion`
  (plus `s3:GetObjectVersionTagging` where tags are read, and `s3:DeleteObjectVersion` for `mv`); least-privilege
  policies granting only the unversioned actions will start failing with `AccessDenied`.
- An ETag mismatch is no longer reported as possible corruption when the source and target ETags simply have different
  shapes. A source uploaded with a single `PutObject` but larger than `--multipart-threshold` is re-uploaded as
  multipart, so a plain MD5 can never equal the composite; the message now explains the chunk-size cause and points at
  `--auto-chunksize`. Two differing single-part ETags are still reported as corruption.
- `--disable-additional-checksum-verify` is now honoured when downloading to local storage. The target-side verification
  ran regardless, still warning on a mismatch and still failing hard on a full-object mismatch.
- A single-part server-side copy no longer counts its bytes twice, which made the progress indicator and the summary
  report twice the object size as transferred.

- `--if-none-match` now applies to uploads from stdin. Both stdin paths passed a hard-coded "no condition" to the
  target, so the documented overwrite protection did nothing and an existing object was silently replaced.
- Uploading from stdin no longer drops `--cache-control`, `--content-disposition`, `--content-encoding`,
  `--content-language`, `--expires`, `--website-redirect` and `--put-last-modified-metadata` when the input is large
  enough to cross `--multipart-threshold`. Only the buffered (below-threshold) path applied them, so the same command
  produced a differently-tagged object depending purely on how much data arrived on stdin.
- `--target-request-payer` is now sent by `rm`, `head-object`, `get-object-tagging`, `put-object-tagging`,
  `restore-object`, `presign`, and the target-exists probe used by `cp --skip-existing`. The flag was parsed and then
  discarded by all of them, so each returned `403` against a Requester Pays bucket despite the documented option.
  (`delete-object-tagging` and `head-bucket` also accept the flag, but the S3 API has no request-payer parameter for
  `DeleteObjectTagging` or `HeadBucket`, so there is nothing to send.) For `presign`, the header becomes part of the
  URL's signature, so the recipient must send `x-amz-request-payer: requester` as well — see the README.

- ETag verification when copying an S3 object to stdout no longer reports spurious mismatches (exit code 3) on
  byte-correct transfers. The computed single-part ETag was the hex of the concatenated per-chunk MD5 digests, which is
  a valid ETag only when the body fit in a single chunk, and the format was chosen by comparing the body size against
  `--multipart-threshold` rather than by looking at the source's own ETag. A zero-byte object (whose empty tail was
  never hashed at all) and any single-part upload larger than `--multipart-chunksize` therefore always mismatched. The
  whole-body MD5 is now computed incrementally and the format follows the source ETag's shape.
- A multipart source is no longer split at the wrong part boundaries when the read that reaches end-of-file also
  crosses a chunk boundary. The chunk drain stopped once the byte count reached the object size, so the remainder — more
  than one chunk's worth — was hashed as a single oversized part, producing one part too few and an intermittent,
  read-framing-dependent ETag mismatch.
- Verifying a single-part or full-object additional checksum on an S3-to-stdout copy no longer buffers the entire object
  in memory; the hasher is fed incrementally as the body streams, which yields the same digest.
- A failed S3-to-stdout copy on the parallel path now exits 1 with the cause logged, instead of exiting 130 with no
  message. The worker that hits a failed chunk download or a failed stdout write cancels the pipeline token to stop its
  peers, and that cancellation was indistinguishable from a user pressing ctrl-c. The same failure on the serial path
  already exited 1, so the two paths now agree.

- JSON configuration files for the `put-*` subcommands now reject unknown fields instead of silently ignoring them,
  matching the AWS CLI's "Unknown parameter" behaviour. Previously a misspelled or wrongly nested key was dropped and
  the command replaced the whole bucket configuration with the truncated remainder. Most severely, piping the output of
  `get-public-access-block` (which is wrapped in a `PublicAccessBlockConfiguration` key) straight back into
  `put-public-access-block` parsed as "all four flags absent" and disabled every public-access protection on the bucket.
- `mv` now refuses to move an object onto itself instead of deleting it. `s3util mv s3://bucket/key s3://bucket/key`
  (and the directory-style `s3util mv s3://bucket/dir/key s3://bucket/dir/`, which resolves to the same key) copied the
  object over itself and then deleted the source — destroying the object outright on an unversioned bucket while
  reporting success. The check runs before the copy, so nothing is transferred or deleted. It fires only when both
  sides resolve to the same object: with different `--source-endpoint-url` / `--target-endpoint-url` the same bucket
  and key names are two distinct objects (e.g. migrating between storage services that share a bucket name), and an
  explicit `--source-version-id` (other than the `null` pseudo-version) is a version promotion — the copy publishes
  that version as the newest one and the delete removes only the copied version.
- On Windows, a target path ending in `/` (rather than `\`) is now recognised as a directory by target validation and
  key resolution, as it already was by the storage layer. Previously `s3util cp s3://bucket/key out/` against a
  non-existent `out` directory silently wrote nothing and exited 0, and `s3util mv` additionally deleted the source
  object.
- Corrected `ONE-ZONE_IA` to `ONEZONE_IA` in the `--storage-class` option help and the invalid-storage-class error
  message.
- Stricter format validation of `--metadata`: the whole value must be comma-separated `key=value` pairs, so a leading
  comma or two pairs without a separating comma (`a=bc=d`) are now rejected.
- A source object's `Expires` header that cannot be parsed as an HTTP date no longer causes a panic; a warning is
  reported and the value falls back to `None`.
- When downloading to local storage, object verification now runs on the temporary file before it is persisted to the
  final path, so an object that fails verification never becomes visible at the destination. The multipart download's
  size-accounting check moved in front of the persist for the same reason.

### Changed

- aws-sdk-s3 `v1.137.0 -> v1.138.1`
- MSRV `1.91.1 -> 1.94.1`
- Updated other dependencies

## [1.7.1] - 2026-07-11

### Changed

- Updated docs

## [1.7.0] - 2026-07-11

### Added

- `create-bucket`: account-level regional bucket support. Pass `--bucket-namespace account-regional` together with `--create-bucket-configuration LocationConstraint=<region>` to create a bucket in your account's regional namespace (name shape `<prefix>-<accountid>-<region>-an`). The two options are required together; `account-regional` is the only accepted `--bucket-namespace` value and `LocationConstraint=<region>` the only accepted `--create-bucket-configuration` value. When both are supplied they are sent to `CreateBucket` verbatim, bypassing the region/name-derived configuration.

### Fixed

- `get-object-annotation`: an object whose additional checksum uses an algorithm `s3util` cannot recompute (e.g. `SHA512`, `MD5`, `XXHASH*`) now fails with a clear integrity error instead of panicking. The unsupported algorithm is detected up front and rejected rather than reaching the checksum constructor.

## [1.6.0] - 2026-07-05

### Added
- Object annotation support
  - `get-object-annotation`
  - `put-object-annotation`
  - `delete-object-annotation`
  - `list-object-annotations`
- Object annotation copying in the `cp` and `mv` subcommands

## [1.5.3] - 2026-06-27

Monthly update.

### Fixed

- S3 keys are now taken verbatim from `s3://` paths. Previously `.` and `..` segments were resolved away as if the key were a filesystem path (e.g. `cp /etc/hosts s3://bucket/..` uploaded to key `hosts`), and `%XX` sequences were percent-decoded. Keys are now stored exactly as written, matching the AWS CLI.
- Downloading to a bare filename in the current directory (e.g. `cp s3://bucket/key xyz`) no longer fails with `parent directory does not exist: ''`. Previously this required an explicit `./xyz`; the current directory is now used correctly when the target has no directory component.

### Changed

- aws-sdk-s3 `v1.133.0 -> v1.137.0`
- Updated other dependencies

## [1.5.2] - 2026-05-24

### Fixed

- `rename --source-if-match`, `--source-if-none-match`, `--target-if-match`, and `--target-if-none-match` now reject empty strings supplied via environment variables (`SOURCE_IF_MATCH`, `SOURCE_IF_NONE_MATCH`, `TARGET_IF_MATCH`, `TARGET_IF_NONE_MATCH`). Previously an empty variable was accepted and forwarded as an empty ETag to the S3 `RenameObject` API.

## [1.5.1] - 2026-05-24

### Fixed

- `rename --source-if-none-match` and `rename --target-if-none-match` now require an explicit `<ETAG>` value and forward it directly to the S3 `RenameObject` API (`IfSourceNoneMatch` / `IfDestinationNoneMatch`). Previously these flags were boolean switches that silently sent `*` regardless of the caller's intent, making it impossible to express a real ETag-based none-match condition.

## [1.5.0] - 2026-05-24

### Added

- `rename`: atomically rename an object within the same S3 Express One Zone directory bucket using the `RenameObject` API. Both source and target must be in the same bucket (name must end with `--x-s3`). Supports optional conditional checks: `--source-if-match <ETAG>`, `--source-if-none-match` (sends `*`), `--target-if-match <ETAG>`, and `--target-if-none-match` (sends `*`). Supports `--dry-run`. Exits 1 (error) when the source object or bucket is not found — consistent with an unexpected operation failure rather than a "not found" query result, so exit 4 is not used.

### Changed

- aws-sdk-s3 `v1.131.0 -> v1.133.0`
- Updated other dependencies

## [1.4.0] - 2026-05-07

### Added

- `presign`: generate a pre-signed URL for downloading an S3 object (`GetObject` only), matching `aws s3 presign`. `--expires-in <seconds>` controls the URL lifetime (default 3600, max 604800). The URL is signed locally from resolved credentials — no S3 API call is made — so presign succeeds even when the target bucket or key does not exist; the resulting fetch returns the appropriate 404 server-side. The signed URL is the only thing written to stdout.

## [1.3.0] - 2026-05-06

### Added

- New replication subcommands: `get-bucket-replication`, `put-bucket-replication`, `delete-bucket-replication`. Read, install, and remove a bucket's replication configuration (cross-region or same-region rules). The configuration JSON for `put-` matches the AWS-CLI input shape for `aws s3api put-bucket-replication`.
- New transfer-acceleration subcommands: `get-bucket-accelerate-configuration`, `put-bucket-accelerate-configuration`. Read and toggle (`Enabled` / `Suspended`) S3 Transfer Acceleration on a bucket.
- New requester-pays subcommands: `get-bucket-request-payment`, `put-bucket-request-payment`. Read and switch a bucket between owner-pays (default) and requester-pays billing.
- `get-bucket-policy-status`: report whether a bucket policy makes the bucket public, as `{"PolicyStatus": {"IsPublic": true|false}}`.
- `restore-object`: initiate a restore of an archived (S3 Glacier-class) object so it becomes readable for `--days N`. Retrieval tier selectable via `--tier <Standard|Bulk|Expedited>`; specific object versions selectable via `--source-version-id`. Honors `--dry-run`. Exits 4 (NotFound) when S3 reports `NoSuchBucket`, `NoSuchKey`, or `NoSuchVersion`, matching `head-object` and `get-object-tagging`; other failures still exit 1.

### Fixed

- `put-bucket-lifecycle-configuration`: rules that use object-size filters (`ObjectSizeGreaterThan`, `ObjectSizeLessThan` — at the top level of `Filter` or under `Filter.And`) and `NewerNoncurrentVersions` (under `NoncurrentVersionExpiration` and entries of `NoncurrentVersionTransitions`) are now applied to the bucket as written. In 1.2.0 these fields parsed without error but were silently ignored, so the bucket ended up configured as if you had not specified them.
- `put-bucket-encryption`: rules can now include `BlockedEncryptionTypes` (used to block SSE-C uploads on a bucket). In 1.2.0 the field was silently ignored.
- `put-bucket-lifecycle-configuration`: the `Date` field on `Expiration` and `Transitions` now accepts the ISO 8601 date-only form (`YYYY-MM-DD`, interpreted as midnight UTC), matching what AWS CLI v2 accepts. Previously only full RFC 3339 timestamps with a time component were accepted.
- `put-bucket-logging`: `TargetGrants` is now applied to the bucket as written. Previously the field parsed without error but was silently dropped, so the bucket ended up configured as if you had not specified it. AWS CLI v2 input that includes `TargetGrants` (canonical user / `AmazonCustomerByEmail` / `Group` URI grantees with `FULL_CONTROL` / `READ` / `WRITE` permission) now round-trips correctly.
- `get-bucket-lifecycle-configuration` output now includes `ObjectSizeGreaterThan` / `ObjectSizeLessThan` (under both `Filter` and `Filter.And`), `NewerNoncurrentVersions` (under `NoncurrentVersionExpiration` and each entry of `NoncurrentVersionTransitions`), and the top-level `TransitionDefaultMinimumObjectSize`. In 1.2.0 these were stripped from the output even when set on the bucket, so the JSON did not reflect the actual configuration.
- `get-bucket-encryption` output now includes `BlockedEncryptionTypes` per rule when configured.
- `get-bucket-logging` output now includes `TargetGrants` per `LoggingEnabled` when the bucket has them configured.
- `head-object` output now includes `ContentRange` when set (returned by S3 when the request specified a byte range).
- `head-object` output now includes `ChecksumSHA512`, `ChecksumMD5`, `ChecksumXXHASH64`, `ChecksumXXHASH3`, and `ChecksumXXHASH128` when S3 returns the corresponding `x-amz-checksum-*` response header. Previously these five checksums were stripped from the JSON output, so objects uploaded with one of those algorithms appeared to have no checksum.
- `head-object` output now emits `Expires` as an ISO 8601 timestamp (the parsed value of the `Expires` HTTP header) and a separate `ExpiresString` field containing the raw header value, matching `aws s3api head-object`. Previously the `Expires` key carried the raw HTTP-date string and `ExpiresString` was not emitted at all, so scripts expecting AWS-CLI-shape `Expires` saw an unparsed RFC 7231 string instead of an ISO 8601 timestamp.
- `get-bucket-replication` output now emits the `Time` container under `Destination.ReplicationTime` and the `EventThreshold` container under `Destination.Metrics` whenever S3 populates them, even if the inner `Minutes` field happens to be absent. Previously these wrapper objects were silently dropped together with the missing `Minutes`, hiding the fact that S3 had returned the surrounding RTC / replication-metrics block.

### Changed

- `get-bucket-versioning` output now emits only `MFADelete` (the casing AWS CLI v2 uses), not the additional legacy `MfaDelete` key. Scripts that read `MFADelete` are unaffected; scripts that read the duplicate `MfaDelete` key need to switch to `MFADelete`.

## [1.2.0] - 2026-05-03

### Added

- `cp --skip-existing`: pre-flight check skips the transfer when the target object (S3 `HeadObject`) or local file already exists, exiting 0 without copying. Useful for re-runnable scripts that don't want to overwrite. Rejected in combination with `--if-none-match` (opposite intent) and with stdout target (no notion of "exists"). Target SSE-C credentials are honored on the HEAD so encrypted targets are still classifiable. Honored under `--dry-run` (the HEAD itself is read-only). Skip messages log at info level (visible with `-v`).
- `create-bucket --if-not-exists`: pre-flight `HeadBucket` skips the `CreateBucket` call when the bucket already exists, exiting 0. The `--tagging` step is intentionally not applied to a pre-existing bucket — this invocation didn't create it.
- Parallel download path for `s3://… → -` (S3 to stdout). With `--max-parallel-uploads > 1`, large objects are fetched via concurrent ranged `GetObject` requests while preserving exact byte ordering on the output stream. Previously, S3-to-stdout downloads were strictly serial.
- `cp --auto-chunksize` is now supported for the S3-to-stdout direction. Chunk boundaries align with the source's actual part sizes (read via `GetObjectAttributes`, falling back to per-part `HeadObject`), so the streamed bytes verify against the source's composite ETag exactly. The auto-chunksize path always uses the parallel pipeline.

### Changed

- README: clarified scope and operator responsibility. Resume of failed transfers, concurrency tuning beyond defaults (e.g., raising `--max-parallel-uploads` past safe limits for the host or the target's per-prefix capacity), and per-invocation API call minimization are explicitly out of scope. For workflows where API call count is the primary concern, `aws s3api` is recommended.
- README: added a memory warning for `--auto-chunksize` on client-side download paths (S3 → stdout, S3 → local, S3 → S3 without `--server-side-copy`). Peak memory ≈ the source's largest part size × `--max-parallel-uploads`. `--server-side-copy` sidesteps the issue (parts are copied via `UploadPartCopy` and never materialize locally).
- README: added a one-sentence sizing note on `--max-parallel-uploads` (host memory + target's per-prefix limits).
- README: added a top-of-file pointer asking new issues to be filed in the [s7cmd](https://github.com/nidor1998/s7cmd) umbrella repository so discussion across `s3sync` / `s3util-rs` / `s3rm-rs` / `s3ls-rs` stays in one place. Maintenance and releases continue here; existing issues are unaffected.

## [1.1.1] - 2026-05-02

### Fixed

- `--help` output for the `Tracing/Logging` flags (`--json-tracing`, `--aws-sdk-tracing`, `--span-events-tracing`, `--disable-color-tracing`) now shows a description for each flag, matching the wording used by `s3sync`. Previously these flags rendered with no description text.

## [1.1.0] - 2026-04-30

### Added

- `--dry-run` flag on every command that changes S3 state (`cp`, `mv`, `rm`, `create-bucket`, all `put-*`, and all `delete-*`). Preview an invocation safely: argument validation, JSON parsing, and SDK setup run as normal, an info-level `[dry-run]` log line describes what would have happened, and the binary exits 0 without making any AWS-side change. Read-only commands (`get-*`, `head-*`) deliberately do not accept this flag. Verbosity is forced to at least info while `--dry-run` is set so the message is visible at default verbosity.

### Changed

- README clarifies that `cp` supports objects up to Amazon S3's per-object size limit (currently 50 TB).

## [1.0.0] - 2026-04-29

### Added

- E2E tests asserting that every `put-bucket-*` subcommand which consumes JSON (`put-bucket-cors`, `put-bucket-encryption`, `put-bucket-lifecycle-configuration`, `put-bucket-logging`, `put-bucket-notification-configuration`, `put-bucket-website`, `put-public-access-block`, `put-bucket-policy`) rejects invalid JSON via both file and stdin with exit code 1.
- README link from the `s7cmd` mention to the [s7cmd repository](https://github.com/nidor1998/s7cmd).

### Changed

- Bumped version from 0.2.3 to 1.0.0.

## [0.2.3] - 2026-04-29

### Added

- Two-step CI release flow gated by a `create-release` job.
- Unit tests for the `parse_tagging_to_tags` helper.
- Unit tests covering rejection arms in `build_config_from_args`.

### Changed

- Refreshed crate description in metadata.
- Crate-level documentation now references the correct binary name.

## [0.2.2] - 2026-04-29

### Added

- Bucket-config CRUD subcommand suite: `get/put/delete-bucket-cors`, `get/put/delete-bucket-encryption`, `get/put/delete-bucket-lifecycle-configuration`, `get/put-bucket-logging`, `get/put-bucket-notification-configuration`, `get/put/delete-public-access-block`, `get/put/delete-bucket-website`.
- Categorized top-level `--help` output grouped by resource family.
- Dockerfile and `.dockerignore`.
- GitHub issue templates.
- Crates.io version and GitHub downloads badges in the README.
- Process-level CLI tests asserting exit code 2 on clap validation failures.

### Changed

- Bumped `clap_complete` and `serde_json`.
- README clarifies `cp`/`mv` scope, drops the MinIO mention, and normalizes stdin/stdout terminology.
- Removed the `docs/` directory and added it to `.gitignore`.

### Fixed

- Bare `s3util` invocation now shows the categorized help (matching `--help`).
- Tracing subscriber silently swallows `BrokenPipe` writes when output is piped to a consumer that closes early.
- Local multipart upload loop returns `Cancelled` instead of falling through `break` on cancellation.
- Dockerfile build context excludes `.git/` to keep image size small and reproducible.

## [0.2.1] - 2026-04-26

### Added

- Direct unit tests covering the mock `StorageTrait` implementations in `storage` / `transfer`.
- E2E tests for SSE-C `head-object` and object-not-found `get-object-tagging`.
- E2E test covering the SHA256 composite-checksum mismatch that arises from `s3-to-s3` chunksize divergence.

### Changed

- Consolidated the `create_large_file` helper used across storage tests.
- README's compat/parity Non-Goals collapsed into a single bullet.

## [0.2.0] - 2026-04-26

Initial release of the thin-wrapper subcommand suite.

### Added

- Object subcommands: `head-object`, `rm`, `get-object-tagging`, `put-object-tagging`, `delete-object-tagging`.
- Bucket subcommands: `head-bucket`, `create-bucket`, `delete-bucket`, `get/put/delete-bucket-tagging`, `get/put-bucket-versioning`, `get/put/delete-bucket-policy`.
- `create-bucket` supports S3 Express One Zone directory buckets (`<base>--<zone-id>--x-s3` names).
- `HeadError` type distinguishes `BucketNotFound` from subresource `NotFound` across `head-*` and `get-*` wrappers.
- `head-*` and `get-*` subcommands exit with code 4 when the target does not exist (separate from generic exit 1).
- Display-ordered `--help` puts `cp`/`mv`/`rm` first.
- Successful delete/put operations emit info-level logs (surface with `-v`).
- `get-bucket-versioning` emits both `MfaDelete` and the legacy `MFADelete` field.
- E2E coverage for create-bucket round-trip and AZ attributes for directory buckets, `--source-version-id` targeting on `head-object` / `object-tagging` / `rm`, and UTF-8 3-byte tag round-trip on object/bucket tagging.
- Renamed E2E IAM profile from `s3sync-e2e-test` to `s3util-e2e-test`.
- README rework: Non-Goals, declined multi-arg `cp`/`mv` form, exit-code 4 documentation, broader other-client list, `s7cmd` reference.

### Changed

- Thin-wrapper output aligned to `aws s3api` JSON shape.
- `parse_directory_bucket_zone` reuses the shared `EXPRESS_ONEZONE_STORAGE_SUFFIX` constant.

### Fixed

- `create-bucket` derives `LocationConstraint` from the SDK client's resolved region (honours `--target-region`, `AWS_REGION`, and the active profile's region).
- `head-object` error log distinguishes `BucketNotFound` from `NotFound`.
- `get-object-tagging` `NotFound` message clarified.
- Tracing/Logging heading casing aligned across subcommands.
