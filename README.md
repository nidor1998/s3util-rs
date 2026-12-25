# s3util

[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
[![codecov](https://codecov.io/gh/nidor1998/s3util-rs/graph/badge.svg)](https://codecov.io/gh/nidor1998/s3util-rs)

> **Note on issues:** This project continues to be maintained, and binaries will keep being released. However, to consolidate discussion across the [s3sync](https://github.com/nidor1998/s3sync) / [s3util-rs](https://github.com/nidor1998/s3util-rs) / [s3rm-rs](https://github.com/nidor1998/s3rm-rs) / [s3ls-rs](https://github.com/nidor1998/s3ls-rs) family, **please file new issues in the [s7cmd](https://github.com/nidor1998/s7cmd) repository** instead of here. [s7cmd](https://github.com/nidor1998/s7cmd) bundles these tools as subcommands built on the same underlying code, so its behavior matches the standalone binaries and it can be used in their place. **Before opening an issue, please read the Scope and Non-Goals sections in the READMEs of [s7cmd](https://github.com/nidor1998/s7cmd) and each project ([s3sync](https://github.com/nidor1998/s3sync) / [s3util-rs](https://github.com/nidor1998/s3util-rs) / [s3rm-rs](https://github.com/nidor1998/s3rm-rs) / [s3ls-rs](https://github.com/nidor1998/s3ls-rs))** — requests outside the documented scope will generally be declined. Existing issues in this repository will continue to be handled as usual.

## Tools for managing Amazon S3 objects and buckets

`s3util` is a collection of tools for managing objects and buckets on Amazon S3, built on the official [AWS SDK for Rust](https://github.com/awslabs/aws-sdk-rust) (`aws-sdk-s3`). It ports the transfer, verification, and multipart semantics of [s3sync](https://github.com/nidor1998/s3sync) into a compact CLI focused on interactive and scripted use, and is intended to become part of the future [`s7cmd`](https://github.com/nidor1998/s7cmd) toolkit.

## Table of contents

<details>
<summary>Click to expand to view table of contents</summary>

- [Overview](#overview)
    * [API call volume](#api-call-volume)
- [Features](#features)
    * [Verifiable transfers](#verifiable-transfers)
    * [Full multipart support](#full-multipart-support)
    * [All transfer directions](#all-transfer-directions)
    * [Server-side copy](#server-side-copy)
    * [stdin/stdout streaming](#stdinstdout-streaming)
    * [Express One Zone support](#express-one-zone-support)
    * [SSE and SSE-C](#sse-and-sse-c)
    * [Metadata and tagging preservation](#metadata-and-tagging-preservation)
    * [Object annotation sync](#object-annotation-sync)
    * [Rate limiting](#rate-limiting)
    * [Observability](#observability)
    * [Dry-run](#dry-run)
- [Requirements](#requirements)
- [Installation](#installation)
    * [Install from crates.io](#install-from-cratesio)
- [Usage](#usage)
    * [Upload a local file](#upload-a-local-file)
    * [Download to local](#download-to-local)
    * [S3 → S3 copy](#s3--s3-copy)
    * [S3 → S3 copy with object annotations](#s3--s3-copy-with-object-annotations)
    * [stdin → S3](#stdin--s3)
    * [S3 → stdout](#s3--stdout)
    * [Move with mv](#move-with-mv)
    * [Rename within Express One Zone](#rename-within-express-one-zone)
    * [presign](#presign)
    * [put-object-annotation](#put-object-annotation)
    * [get-object-annotation](#get-object-annotation)
    * [list-object-annotations](#list-object-annotations)
    * [delete-object-annotation](#delete-object-annotation)
    * [Additional checksum verification](#additional-checksum-verification)
    * [Multipart tuning](#multipart-tuning)
    * [Specify credentials](#specify-credentials)
    * [Specify region](#specify-region)
- [Detailed information](#detailed-information)
    * [Path and target resolution](#path-and-target-resolution)
    * [ETag verification](#etag-verification)
    * [Additional checksum verification](#additional-checksum-verification-1)
    * [Auto chunksize](#auto-chunksize)
    * [Server-side copy detail](#server-side-copy-detail)
    * [stdin/stdout handling](#stdinstdout-handling)
    * [Express One Zone detail](#express-one-zone-detail)
    * [S3 Permissions](#s3-permissions)
    * [CLI process exit codes](#cli-process-exit-codes)
- [Advanced options](#advanced-options)
    * [--max-parallel-uploads](#--max-parallel-uploads)
    * [--multipart-threshold / --multipart-chunksize](#--multipart-threshold----multipart-chunksize)
    * [--auto-chunksize](#--auto-chunksize)
    * [--additional-checksum-algorithm](#--additional-checksum-algorithm)
    * [--full-object-checksum](#--full-object-checksum)
    * [--disable-multipart-verify / --disable-etag-verify](#--disable-multipart-verify----disable-etag-verify)
    * [--server-side-copy](#--server-side-copy)
    * [--if-none-match](#--if-none-match)
    * [--source-no-sign-request](#--source-no-sign-request)
    * [--rate-limit-bandwidth](#--rate-limit-bandwidth)
    * [--dry-run](#--dry-run)
    * [-v / -q](#-v---q)
    * [--aws-sdk-tracing](#--aws-sdk-tracing)
    * [--auto-complete-shell](#--auto-complete-shell)
    * [--help](#--help)
- [CI/CD Integration](#cicd-integration)
- [About testing](#about-testing)
- [Fully AI-generated (human-verified) software](#fully-ai-generated-human-verified-software)
    * [Quality verification (by AI self-assessment)](#quality-verification-by-ai-self-assessment)
    * [AI assessment of safety and correctness (by Claude, Anthropic)](#ai-assessment-of-safety-and-correctness-by-claude-anthropic)
    * [AI assessment of safety and correctness (by Codex)](#ai-assessment-of-safety-and-correctness-by-codex)
    * [AI assessment of safety and correctness (by Gemini)](#ai-assessment-of-safety-and-correctness-by-gemini)
- [Maintenance Model](#maintenance-model)
- [Security assumptions](#security-assumptions)
- [Scope](#scope)
- [Non-Goals](#non-goals)
- [License](#license)

</details>

## Overview

`s3util` is a collection of tools for managing objects and buckets on Amazon S3, built as a companion to [s3sync](https://github.com/nidor1998/s3sync). Where `s3sync` is optimized for bulk, recursive synchronization, `s3util` is optimized for single-object transfers and direct S3 API operations: each invocation operates on one object or one bucket, verifies the result where applicable, and exits with a meaningful status code.

`s3util`'s `cp` and `mv` subcommands follow the same design principles as `s3sync` for transfer, verification, and multipart handling — but each subcommand has a deliberately narrow surface, and the binary is a single file with no recursive/directory mode.

For object transfers in particular, `s3util` emphasizes high reliability, high performance, and advanced functionality: end-to-end checksum verification (ETag plus SHA256/SHA1/CRC32/CRC32C/CRC64NVME/SHA512/MD5/XXHASH128/XXHASH3/XXHASH64, composite or full-object), parallel multipart uploads and downloads, server-side copy, SSE-KMS and SSE-C (including SSE-C re-keying across copies), stdin/stdout streaming, tag and metadata preservation, rate-limited bandwidth control, and Express One Zone support. See [Features](#features) for the full list.

**On Amazon S3, `cp` and `mv` verify transfers with CRC64NVME by default**, in addition to the ETag; no option is needed. Uploads from a local file or stdin are verified against the checksum calculated from the source; downloads and S3→S3 copies are verified against the checksum already stored on the source object.

> **Note:** By default, this verification is **not performed** for an object already in S3 that has no comparable checksum:
>
> - **S3→S3**: the source object has no checksum, or its checksum is not a full object CRC64NVME checksum.
> - **S3→Local/stdout**: the source object has no checksum, or only a composite one. A full object checksum of another algorithm (e.g., CRC32) is verified.
>
> Such an object is transferred without a warning about the missing checksum, and ETag verification still applies where possible. See [Additional checksum verification](#additional-checksum-verification-1) for the details and exceptions.

### API call volume

`cp` and `mv` are optimized for parallel transfer and end-to-end
verification, not for minimizing the number of S3 API calls per
invocation. A single transfer can issue several requests beyond the
obvious `GetObject` / `PutObject`:

- `HeadObject` upfront (to discover size and the source's stored
  ETag / additional checksum).
- `GetObjectAttributes` and/or per-part `HeadObject` calls when
  `--auto-chunksize` is set (one per source part, to align local
  chunking with the source's part layout).
- Up to `--max-parallel-uploads` concurrent ranged `GetObject`
  requests on the download side, or `UploadPart` / `UploadPartCopy`
  requests on the upload / server-side-copy side.
- `CreateMultipartUpload` + `CompleteMultipartUpload` (plus
  `AbortMultipartUpload` on cancellation) on multipart uploads.
- A second `HeadObject` after a ranged GET when the object is a
  composite-multipart source whose root composite checksum was
  needed for verification.

If keeping the API call count to a minimum is important to you (cost,
rate limits, or audit-log volume), `s3util` is not the right tool —
prefer the AWS CLI's `aws s3api put-object` / `get-object` for direct,
single-call transfers without the verification and parallelism
machinery.

### Subcommands

`s3util` provides the following subcommands. `cp` and `mv` perform single-object transfers using the full multipart and verification pipeline; the remaining subcommands are thin wrappers around individual S3 API calls with a simpler, script-friendly interface than `aws s3api`.

| Subcommand               | What it does                                                                                   |
|--------------------------|-----------------------------------------------------------------------------------------------|
| `cp`                     | Copies a single object: Local↔S3, S3↔S3, or stdin/stdout streaming; full multipart + checksum verification |
| `mv`                     | Moves a single object: same as `cp` plus deletes the source after a successful, verified copy (no stdio) |
| `rename`                 | Atomically renames an object within the same S3 Express One Zone directory bucket using the `RenameObject` API; source and target must be in the same bucket (name must end with `--x-s3`); supports conditional checks (`--source-if-match <ETAG>`, `--source-if-none-match <ETAG>`, `--target-if-match <ETAG>`, `--target-if-none-match <ETAG>`) and `--dry-run`; exits 1 on source/bucket not found |
| `rm`                     | Deletes a single S3 object; silent on success; supports `--source-version-id`                 |
| `head-object`            | Prints `HeadObject` response as JSON; supports `--source-version-id` and SSE-C reads          |
| `put-object-tagging`     | Replaces all tags from `--tagging "k=v&k2=v2"`; silent; supports `--source-version-id`       |
| `get-object-tagging`     | Prints object tags as JSON (`{"TagSet": [...], "VersionId": "..."}`); supports `--source-version-id` |
| `delete-object-tagging`  | Removes all tags from an object; silent; supports `--source-version-id`                       |
| `create-bucket`          | Creates a bucket; LocationConstraint from the SDK client's resolved region (`--target-region`, `AWS_REGION`, or profile); optional `--tagging`; `--bucket-namespace account-regional` + `--create-bucket-configuration LocationConstraint=<region>` for account-level regional buckets; exit 3 if tagging step fails after create |
| `head-bucket`            | Prints `HeadBucket` response as JSON                                                          |
| `delete-bucket`          | Deletes an empty bucket; silent on success                                                    |
| `put-bucket-policy`      | Sets bucket policy from a file path or `-` (stdin); body sent verbatim, no client-side validation; silent |
| `get-bucket-policy`      | Prints policy as JSON (`{"Policy": "<escaped-JSON-string>"}`, matching `aws s3api`); `--policy-only` prints just the inner policy as pretty-printed JSON |
| `delete-bucket-policy`   | Removes bucket policy; silent on success                                                      |
| `put-bucket-tagging`     | Replaces all tags from `--tagging "k=v&k2=v2"`; silent on success                            |
| `get-bucket-tagging`     | Prints bucket tags as JSON (`{"TagSet": [...]}`); exits 4 on `NoSuchTagSet` / `NoSuchBucket`  |
| `delete-bucket-tagging`  | Removes all tags from a bucket; silent on success                                             |
| `put-bucket-versioning`  | Enables or suspends versioning (`--enabled` / `--suspended`, mutually exclusive); silent       |
| `get-bucket-versioning`  | Prints versioning state as JSON (`{"Status": "Enabled"}`); silent when never configured (matches AWS CLI) |
| `put-bucket-lifecycle-configuration`     | Sets lifecycle configuration from a JSON file path or `-` (stdin); `--transition-default-minimum-object-size` (`varies_by_storage_class` / `all_storage_classes_128K`) sets the small-object transition cutoff, which S3 accepts only as a request parameter, not in the JSON; silent on success |
| `get-bucket-lifecycle-configuration`     | Prints lifecycle configuration as JSON (`{"Rules": […]}` matching `aws s3api`); exits 4 if no lifecycle is set |
| `delete-bucket-lifecycle-configuration`  | Removes lifecycle configuration; silent on success                                  |
| `put-bucket-encryption`                  | Sets default encryption from a JSON file path or `-` (stdin); silent on success     |
| `get-bucket-encryption`                  | Prints default encryption as JSON; exits 4 if no explicit encryption is set         |
| `delete-bucket-encryption`               | Removes default encryption; silent on success                                       |
| `put-bucket-cors`                        | Sets CORS rules from a JSON file path or `-` (stdin); silent on success             |
| `get-bucket-cors`                        | Prints CORS rules as JSON (`{"CORSRules": […]}`); exits 4 if no CORS is set         |
| `delete-bucket-cors`                     | Removes CORS rules; silent on success                                               |
| `put-public-access-block`                | Sets public-access-block from a JSON file path or `-` (stdin); silent on success    |
| `get-public-access-block`                | Prints public-access-block as JSON; exits 4 if none set                             |
| `delete-public-access-block`             | Removes public-access-block; silent on success                                      |
| `put-bucket-website`                     | Sets the website configuration from a JSON file path or `-` (stdin); silent on success |
| `get-bucket-website`                     | Prints website configuration as JSON; exits 4 if no website is configured                  |
| `delete-bucket-website`                  | Removes the website configuration; silent on success                                       |
| `put-bucket-logging`                     | Sets bucket logging from a JSON file path or `-` (stdin); empty `{}` JSON disables logging; silent on success |
| `get-bucket-logging`                     | Prints bucket logging configuration as JSON; silent when no logging is configured (matches AWS CLI) |
| `put-bucket-notification-configuration`  | Sets notification configuration from a JSON file path or `-` (stdin); empty `{}` JSON disables all notifications; silent on success |
| `get-bucket-notification-configuration`  | Prints notification configuration as JSON; silent when no notifications are configured (matches AWS CLI) |
| `put-bucket-replication`                 | Sets replication configuration from a JSON file path or `-` (stdin); silent on success |
| `get-bucket-replication`                 | Prints replication configuration as JSON; exits 4 if no replication rules are set |
| `delete-bucket-replication`              | Removes replication configuration; silent on success                                |
| `put-bucket-accelerate-configuration`    | Enables or suspends Transfer Acceleration (`--enabled` / `--suspended`, mutually exclusive); silent |
| `get-bucket-accelerate-configuration`    | Prints Transfer Acceleration state as JSON (`{"Status": "Enabled"}`); silent when never configured |
| `put-bucket-request-payment`             | Sets request-payment payer (`--requester` / `--bucket-owner`, mutually exclusive); silent |
| `get-bucket-request-payment`             | Prints request-payment configuration as JSON (`{"Payer": "BucketOwner"}`)          |
| `get-bucket-policy-status`               | Prints policy status as JSON (`{"PolicyStatus": {"IsPublic": …}}`); exits 4 if no policy is attached |
| `restore-object`                         | Restores an archived object; takes `--days` and `--tier` (Standard / Bulk / Expedited); exits 4 on `NoSuchBucket` / `NoSuchKey` / `NoSuchVersion` |
| `presign`                                | Generates a pre-signed `GetObject` URL (GET only) and prints it to stdout; signed locally with no S3 API call, so bucket/object existence is not verified; `--expires-in <SECONDS>` sets validity (default 3600, max 604800 = 7 days) |
| `put-object-annotation`                  | Attaches a named annotation payload (file or `-` stdin, 1 byte–1 MiB, UTF-8) to an S3 object via `PutObjectAnnotation`; sends `Content-MD5` for transit integrity and an explicit CRC64NVME checksum; verifies the CRC64NVME returned by S3; prints response as JSON; supports `--annotation-name`, `--annotation-payload`, `--target-version-id`, `--target-request-payer`, `--dry-run`; exits 4 on not-found, 1 on verification mismatch or other error |
| `get-object-annotation`                  | Retrieves a named annotation payload from an S3 object via `GetObjectAnnotation` and writes it to a file or stdout; when writing to a file, verifies payload integrity (ETag/MD5 for AES256-encrypted objects, plus any additional checksum — every algorithm S3 supports, including SHA512, MD5 and XXHASH*, is verified; a checksum of an algorithm the bundled AWS SDK does not model is not seen and so not verified; content-length mismatch is an error; if neither verification applies, logs warning but exits 0); writes file atomically (temp file + rename), then re-reads the saved file and recomputes its ETag/additional checksum from disk (like `cp`) — a post-write mismatch leaves the file in place and exits 1; supports `--annotation-name`, `--target-version-id`, `--target-request-payer`; exits 4 on not-found, 1 on verification mismatch or other error |
| `list-object-annotations`                | Lists annotations on an S3 object via `ListObjectAnnotations`; makes a single request (up to 1000 results, pagination is not followed); supports `--annotation-prefix`, `--target-version-id`; outputs AWS-CLI-shape JSON on stdout; exits 4 on not-found (`NoSuchBucket` / `NoSuchKey` / `NoSuchVersion`), 1 on other error |
| `delete-object-annotation`               | Removes a named annotation from an S3 object via `DeleteObjectAnnotation`; supports `--annotation-name` (required), `--target-version-id`, `--target-request-payer`, `--dry-run`; produces no output on success; exits 4 on not-found (`NoSuchBucket` / `NoSuchKey` / `NoSuchVersion`), 1 on other error |

## Features

The features described below relate to the `cp` and `mv` subcommands. For details on other subcommands, refer to the help documentation (`s3util -h` / `s3util <command> -h`) and the Amazon S3 documentation.

### Verifiable transfers

When the source is a local file or stdin, `s3util` precalculates the ETag and the additional checksum, then compares them against the S3-reported values. A mismatch is treated as an **error** (the destination object is considered corrupted).

On Amazon S3, `cp` and `mv` also verify the transfer with an additional checksum (**CRC64NVME**, full object) by default, without any option. For downloads and S3→S3 copies, this requires a comparable checksum on the source object — see [Additional checksum verification](#additional-checksum-verification-1). Use `--additional-checksum-algorithm` to choose another algorithm, or `--disable-default-checksum` to turn the default off.

For S3→S3 transfers, ETag and composite additional-checksum mismatches are downgraded to **warnings** (exit code 3), because differing multipart chunk sizes between source and destination legitimately produce different composite values. **Full-object** additional-checksum mismatches remain errors — chunk size cannot legitimately change a full-object checksum, so a mismatch indicates real corruption.

Supported algorithms:
- **ETag** (MD5 for single-part, multipart-composite hash for multipart uploads)
- **SHA256**, **SHA1**, **CRC32**, **CRC32C**, **CRC64NVME**, **SHA512**, **MD5**, **XXHASH128**, **XXHASH3**, **XXHASH64** via `--additional-checksum-algorithm`
- Full-object and composite variants via `--full-object-checksum`

Verification can be selectively disabled with `--disable-etag-verify`, `--disable-multipart-verify`, `--disable-additional-checksum-verify`, or `--disable-default-checksum` when working with S3-compatible stores that behave differently.

### Full multipart support

- Configurable threshold (`--multipart-threshold`, default `8MiB`) and chunk size (`--multipart-chunksize`, default `8MiB`).
- Parallel part uploads/downloads (`--max-parallel-uploads`, default `16`).
- `--auto-chunksize` matches the source multipart layout on S3→S3 copies so checksums line up end-to-end.
- In-flight multipart uploads are aborted cleanly on ctrl-c.
- Supports objects up to Amazon S3's [per-object size limit](https://docs.aws.amazon.com/AmazonS3/latest/userguide/UsingObjects.html) (currently 50 TB).

### All transfer directions

Transfer direction is inferred automatically from the source/target combination:

| Source        | Target        | Direction     |
|---------------|---------------|---------------|
| local path    | `s3://…`      | Local → S3    |
| `s3://…`      | local path    | S3 → Local    |
| `s3://…`      | `s3://…`      | S3 → S3       |
| `-` (stdin)   | `s3://…`      | stdin → S3    |
| `s3://…`      | `-` (stdout)  | S3 → stdout   |

S3 → S3 transfers can span **different AWS accounts** and **different regions**. The source and target are independently configured via the paired `--source-*` and `--target-*` credential, profile, region, and endpoint flags — they need not share a single S3 endpoint.

### Server-side copy

By default, S3→S3 transfers are **client-side**: `s3util` streams the object from the source through the local process and re-uploads it to the target. This is the most compatible mode — it works across different regions, endpoints, and accounts, and is required for any transfer that crosses a boundary `CopyObject` cannot.

Passing `--server-side-copy` switches to S3's `CopyObject` / `UploadPartCopy`, so the bytes never round-trip through the client. Both source and target must be S3, and the API call must be supported by the server (typically same-region, single endpoint). `s3util` does **not** fall back to client-side copy if server-side copy fails or is unsuitable — leave the flag off when in doubt.

### stdin/stdout streaming

Pipe data directly through S3 without touching the local filesystem:

```bash
pg_dump mydb | s3util cp - s3://my-bucket/backups/mydb.sql
s3util cp s3://my-bucket/backups/mydb.sql - | psql mydb
```

stdin uploads compute the ETag and additional checksum on the fly and verify against the S3-reported values.

### Express One Zone support

`s3util` supports [Amazon S3 Express One Zone](https://aws.amazon.com/s3/storage-classes/express-one-zone/) directory buckets (the `--x-s3` bucket-name suffix) and [access points for directory buckets](https://docs.aws.amazon.com/AmazonS3/latest/userguide/access-points-directory-buckets.html) (the `--xa-s3` name suffix, or the access point ARN). Additional-checksum verification is handled carefully for Express One Zone — use `--disable-express-one-zone-additional-checksum` if the defaults are too strict for your workload.

### SSE and SSE-C

- Target-side: `--sse AES256` / `aws:kms` / `aws:kms:dsse`, with `--sse-kms-key-id` for KMS variants.
- Source and target SSE-C: separate key/algorithm/MD5 flags for reading an SSE-C source and writing an SSE-C target (including re-keying across a client-side copy).

### Metadata and tagging preservation

S3→S3 copies preserve both system metadata (Content-Type, Cache-Control, Expires, Content-Disposition, Content-Encoding, Content-Language, website-redirect) and user-defined metadata by default. Use `--no-sync-system-metadata` / `--no-sync-user-defined-metadata` to opt out, or override individual headers explicitly.

Object tags are preserved on S3→S3 by default. `--tagging "k=v&k2=v2"` overrides, `--disable-tagging` clears.

### Object annotation sync

For S3 → S3 copies, `cp` and `mv` can carry an object's annotations along
with the object. Pass `--enable-sync-object-annotations` to copy the source
object's annotations to the target after the object itself is written.
Because the sync runs against the just-written target object, which has no
annotations yet, every annotation on the source object is copied.
Note that copying annotations requires additional API calls.
With `--dry-run`, each annotation that a real run would copy is displayed
(`[dry-run] would copy object annotation.`) using a read-only
`ListObjectAnnotations` call on the source object.

Annotations are synced in parallel (`--max-parallel-uploads`). With
`--server-side-copy`, Amazon S3 copies the annotations of single-part copies
entirely within Amazon S3; however, S3's `UploadPartCopy` API (used for
multipart server-side copies) does not copy annotations, so
`--enable-sync-object-annotations` is still needed to carry the annotations
of multipart objects.

Before copying, s3util compares the source and target annotation lists with
the same logic as s3sync (annotation ETags where possible, falling back to
the annotation's Last-Modified timestamp); `--disable-check-annotation-etag`
skips the ETag comparison (for example, when SSE-KMS encryption makes ETags
incomparable). Against a freshly written target object this comparison
classifies every source annotation as new, so the flag is provided for
s3sync compatibility.

If creating, updating, or deleting an annotation fails, the transfer is
treated as a failure; `mv` then leaves the source object in place.
Both storages must be S3, and S3 Express One Zone is not supported.

### Rate limiting

`--rate-limit-bandwidth <BYTES_PER_SEC>` caps throughput using a leaky-bucket algorithm. Accepts unit-suffixed values like `50MB`, `100MiB`, `1GB`. Size suffixes are case-sensitive; see [--multipart-threshold / --multipart-chunksize](#--multipart-threshold----multipart-chunksize).

### Observability

- Optional progress bar (`--show-progress`) using [indicatif](https://docs.rs/indicatif).
- Structured JSON tracing (`--json-tracing`) for log aggregation systems.
- AWS SDK tracing (`--aws-sdk-tracing`) for deep troubleshooting.
- Configurable verbosity (`-v`/`-vv`/`-vvv`, `-q`/`-qq`).

### Dry-run

`--dry-run` is supported on every mutating subcommand — `cp`, `mv`, `rename`, `rm`, `create-bucket`, `restore-object`, every `put-*`, and every `delete-*`. With `--dry-run`, `s3util` runs all preflight work (argument validation, JSON-config parsing, SDK client construction, transfer-pipeline setup), stops just before the destructive Web API call, and emits an info-level log line prefixed with `[dry-run]` (e.g. `[dry-run] would delete bucket.`, `[dry-run] would copy object.`, `[dry-run] Transfer completed.`). The exit status is `0` on success.

To make the message visible at the default `WarnLevel`, `--dry-run` automatically raises the verbosity floor to **info**. Levels you've explicitly raised (`-vv` for debug, `-vvv` for trace) are preserved unchanged; lower levels (`-q`, even full silence with `-qqq`) are still bumped to info so the line stays visible.

> **Important:** `--dry-run` performs only a **formal check**. It validates flags, parses config-file JSON, and confirms the binary can reach the point where the API call would have been issued. It does **not** verify any AWS-side state — it does not check whether the source object or bucket exists, whether your credentials are accepted, whether the target endpoint is reachable, or whether your IAM policy would have allowed the operation. A successful dry-run means "the request was well-formed and ready to send", not "the operation would have succeeded against AWS".

`get-*` and `head-*` subcommands are read-only and do **not** expose `--dry-run`.

## Requirements

- x86_64 Linux (kernel 3.2 or later)
- ARM64 Linux (kernel 4.1 or later)
- Windows 11 (x86_64, aarch64)
- macOS 11.0 or later (aarch64, x86_64)

`s3util` is written in Rust and requires Rust **1.100.0 or later** to build from source.

AWS credentials are required. `s3util` supports all standard AWS credential mechanisms:
- Environment variables (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`)
- AWS credentials file (`~/.aws/credentials`)
- AWS config file (`~/.aws/config`) with profiles. `--source-profile` / `--target-profile` take the credentials, the region and the other settings of that profile (such as `endpoint_url`); an explicit `--source-endpoint-url` / `--target-endpoint-url` or `--source-region` / `--target-region` wins
- IAM instance roles (EC2, ECS, Lambda)
- SSO/federated authentication
- Explicit `--source-*` / `--target-*` flags

For more information, see [SDK authentication with AWS](https://docs.aws.amazon.com/sdk-for-rust/latest/dg/credentials.html).

## Installation

### Install from crates.io

```bash
cargo install s3util-rs
```

The crate is published as [`s3util-rs`](https://crates.io/crates/s3util-rs); the installed binary is named `s3util`.

## Usage

```
s3util <COMMAND> [OPTIONS] <SOURCE> <TARGET>
```

Supported path forms for `<SOURCE>` / `<TARGET>`:

| Form             | Meaning                                          |
|------------------|--------------------------------------------------|
| `s3://bucket`    | Bucket with empty prefix                         |
| `s3://bucket/k`  | Specific key (or prefix ending in `/`)           |
| `/local/path`    | Local filesystem path                            |
| `-`              | stdin or stdout                                  |

Only the options in the following sections of `s3util <command> --help` are also read from an uppercase-underscore environment variable of the same name (for example `--max-parallel-uploads` ↔ `MAX_PARALLEL_UPLOADS`): AWS Configuration, Source Options, Target Options, Performance, Encryption, Tracing/Logging, Retry Options and Timeout Options (except `--sse`, `--aws-config-file` and `--aws-shared-credentials-file`). `AWS_CONFIG_FILE` and `AWS_SHARED_CREDENTIALS_FILE` are read by the AWS SDK. Precedence: CLI arguments > environment variables > defaults.

The other options must be specified on the command line, so that a variable set for another purpose cannot change what s3util does. If a variable that was supported in v1.13.0 or earlier but no longer is (e.g. `DRY_RUN`, `SOURCE_VERSION_ID`, `DISABLE_ETAG_VERIFY`) is set for an option of the command, s3util exits with an error (exit code `2`), so that it is not silently ignored. Unset it for s3util if another tool needs it, e.g. `env -u CONTENT_TYPE s3util ...`.

The examples below describe the `cp` and `mv` commands. For details on other commands (`head-bucket`, `head-object`, `rm`, the bucket-management wrappers, etc.), run `s3util -h` for the top-level subcommand list and `s3util <command> -h` for per-command options.

### Upload a local file

```bash
s3util cp ./release.tar.gz s3://my-bucket/releases/
```

If the target ends in `/` (or is a bucket root), the source basename is appended to form the key. When `--show-progress` is set, the destination path is printed on a `-> <path>` line before the transfer summary.

### Download to local

```bash
s3util cp s3://my-bucket/hosts .
```

**The target parent directory must already exist.** `s3util` does not create missing directories — it returns an error asking you to create them first.

### S3 → S3 copy

Client-side (default):

```bash
s3util cp s3://src-bucket/key s3://dst-bucket/key
```

Server-side (same account/region, avoids round-tripping bytes through the client):

```bash
s3util cp --server-side-copy --auto-chunksize \
  s3://src-bucket/key s3://dst-bucket/key
```

Client-side S3 → S3 copies can span different AWS accounts and different regions — point the `--source-*` and `--target-*` flags at independent endpoints:

```bash
# Cross-account, cross-region (separate profiles, separate regions)
s3util cp \
  --source-profile prod --source-region us-east-1 \
  --target-profile dev  --target-region us-west-2 \
  s3://prod-bucket/key s3://dev-bucket/key
```

`--server-side-copy` is incompatible with this case (it requires source and target to be reachable from a single S3 endpoint); cross-endpoint copies always run client-side.

### S3 → S3 copy with object annotations

```bash
# Copy an object together with its annotations
s3util cp --enable-sync-object-annotations s3://source-bucket/key s3://target-bucket/key

# Same, but don't use annotation ETags to detect changes
s3util cp --enable-sync-object-annotations --disable-check-annotation-etag \
  s3://source-bucket/key s3://target-bucket/key
```

### stdin → S3

```bash
pg_dump mydb | s3util cp --additional-checksum-algorithm CRC64NVME \
  - s3://my-bucket/backups/mydb-$(date +%F).sql
```

With stdin as the source there is no basename, so the target key must be spelled out.

### S3 → stdout

```bash
s3util cp s3://my-bucket/backups/mydb-2026-04-19.sql - | psql mydb
```

### Move with mv

`mv` runs the same copy pipeline as `cp` and then deletes the source on success. Transfer, verification, multipart, metadata, tagging, SSE, server-side copy, rate limiting, and progress all behave identically — only the post-copy step differs.

```bash
# S3 → S3 move
s3util mv s3://src-bucket/key s3://dst-bucket/key

# Upload then delete the local file
s3util mv ./release.tar.gz s3://my-bucket/releases/

# Download then delete the source S3 object
s3util mv s3://my-bucket/old-key ./local-copy
```

Differences from `cp`:

- **stdin/stdout is not supported.** A `-` source or target is rejected at argument-parse time.
- **The source is deleted only after a successful, verified copy.** If the copy fails, is canceled (SIGINT), or produces a verification warning, the source is left untouched and the command exits with the matching non-zero code.
- **`--no-fail-on-verify-error`** (mv only) treats a verification warning as success and proceeds to delete the source. Use only when you understand why your S3↔S3 chunksize layout produces an expected mismatch.
- **`--source-version-id`** deletes the specific source version after the copy (rather than creating a delete marker on the latest version).

### Rename within Express One Zone

`rename` uses the S3 `RenameObject` API to atomically move an object within the same [Express One Zone](https://aws.amazon.com/s3/storage-classes/express-one-zone/) directory bucket. Both source and target must be in the same bucket, and the bucket name must end with `--x-s3`.

```bash
# Basic rename
s3util rename s3://my-bucket--apne1-az4--x-s3/old-key s3://my-bucket--apne1-az4--x-s3/new-key
```

`rename` supports optional conditional checks to implement optimistic-concurrency semantics:

```bash
# Rename only if the source ETag matches (optimistic update)
s3util rename \
  --source-if-match '"d41d8cd98f00b204e9800998ecf8427e"' \
  s3://my-bucket--apne1-az4--x-s3/old-key s3://my-bucket--apne1-az4--x-s3/new-key

# Rename only if the source ETag does not match (proceed when source has changed)
s3util rename \
  --source-if-none-match '"d41d8cd98f00b204e9800998ecf8427e"' \
  s3://my-bucket--apne1-az4--x-s3/old-key s3://my-bucket--apne1-az4--x-s3/new-key

# Rename only if the destination ETag does not match (skip if destination already has this content)
s3util rename \
  --target-if-none-match '"d41d8cd98f00b204e9800998ecf8427e"' \
  s3://my-bucket--apne1-az4--x-s3/old-key s3://my-bucket--apne1-az4--x-s3/new-key

# Preview without performing the rename
s3util rename --dry-run \
  s3://my-bucket--apne1-az4--x-s3/old-key s3://my-bucket--apne1-az4--x-s3/new-key
```

Conditional check flags:

| Flag | Type | Effect |
|------|------|--------|
| `--source-if-match <ETAG>` | String | Proceed only if the source ETag matches the given value |
| `--source-if-none-match <ETAG>` | String | Proceed only if the source ETag does not match the given value |
| `--target-if-match <ETAG>` | String | Proceed only if the destination ETag matches the given value |
| `--target-if-none-match <ETAG>` | String | Proceed only if the destination ETag does not match the given value |

Exit codes: `0` on success, `1` on error (including source/bucket not found), `2` on argument-parse failure, `130` on SIGINT. Note that `rename` always exits `1` (not `4`) when the source object or bucket is not found — unlike `restore-object` and the `get-*` / `head-*` subcommands.

### presign

`presign` generates a [pre-signed URL](https://docs.aws.amazon.com/AmazonS3/latest/userguide/ShareObjectPreSignedURL.html) for a `GetObject` request and prints it to stdout. The URL grants temporary, credential-free read access to a single object: anyone holding it can download that object until it expires. The URL is signed locally from the resolved credentials — **no S3 API call is made** — so the bucket and key are not checked for existence, and signing succeeds even if the object does not exist.

```bash
# Pre-sign with the default 1-hour expiry (3600 seconds)
s3util presign s3://my-bucket/report.pdf

# Pre-sign with a custom expiry (seconds; max 604800 = 7 days)
s3util presign s3://my-bucket/report.pdf --expires-in 86400
```

Options:

| Flag | Type | Description |
|------|------|-------------|
| `--expires-in <SECONDS>` | Integer | Seconds until the URL expires. Default `3600`; must be greater than `0` and at most `604800` (7 days, S3's maximum for a SigV4 pre-signed URL) |

With `--target-request-payer`, `x-amz-request-payer` becomes part of the URL's signature (`X-Amz-SignedHeaders=host;x-amz-request-payer`), because S3 requires the header on every request to a Requester Pays bucket and SigV4 requires any `x-amz-*` header to be signed. Whoever uses the URL must therefore send that header as well — `curl -H 'x-amz-request-payer: requester' '<URL>'` — otherwise S3 rejects the request with `SignatureDoesNotMatch`. Without the flag, the URL is plain but a Requester Pays bucket answers `403`.

Common options (e.g. `--target-region`, `--target-access-key`, `--target-profile`) apply the same way as for other subcommands. `presign` covers `GetObject` only — it does not pre-sign uploads or any other operation. If the signing credentials are temporary (for example STS or SSO session credentials), the URL stops working once those credentials expire, even if `--expires-in` has not elapsed. Because no request is sent to S3, `presign` has no `--dry-run` and never returns the not-found exit code `4`: it exits `0` once the URL is printed, or `1` / `2` on a signing or argument error.

### put-object-annotation

`put-object-annotation` attaches a named annotation payload to an S3 object via the `PutObjectAnnotation` API. The payload is read from a file path, or from stdin when `--annotation-payload -` is given.

```bash
# Attach an annotation from a file
s3util put-object-annotation s3://my-bucket/my-object \
  --annotation-name my-annotation \
  --annotation-payload ./annotation.json

# Attach an annotation from stdin
echo '{"note": "approved"}' | s3util put-object-annotation s3://my-bucket/my-object \
  --annotation-name review \
  --annotation-payload -

# Target a specific object version
s3util put-object-annotation s3://my-bucket/my-object \
  --annotation-name my-annotation \
  --annotation-payload ./annotation.json \
  --target-version-id <VERSION_ID>

# Preview without making the API call
s3util put-object-annotation --dry-run s3://my-bucket/my-object \
  --annotation-name my-annotation \
  --annotation-payload ./annotation.json
```

Options:

| Flag | Type | Description |
|------|------|-------------|
| `--annotation-name <NAME>` | String | Name of the annotation to attach |
| `--annotation-payload <PATH\|->` | Path\|- | File to read the payload from; `-` reads from stdin |
| `--target-version-id <ID>` | String | Attach the annotation to a specific object version |
| `--target-request-payer` | Flag | Send `x-amz-request-payer: requester` on the API call |
| `--dry-run` | Flag | Log what would be sent and exit 0 without calling the API |

**Payload constraints:** The payload must be between 1 byte and 1 MiB (inclusive) and valid UTF-8; S3 enforces UTF-8 server-side and the size limit is enforced locally before any network call. Binary payloads must be Base64-encoded by the caller before passing them as the annotation payload.

**Verification:** `s3util` sends a `Content-MD5` header for transit integrity and an explicit CRC64NVME checksum on every `PutObjectAnnotation` call. After the call it compares the CRC64NVME value returned by S3 against the locally computed value; a mismatch is treated as an error (exit 1). The ETag is echoed in the JSON output but is not used for verification.

**SSE inheritance:** Annotation encryption inherits the parent object's server-side encryption. Objects with no SSE are annotated under SSE-S3. Objects encrypted with SSE-C cannot have annotations — `put-object-annotation` does not support SSE-C-encrypted objects.

**Output:** Prints the `PutObjectAnnotation` response as JSON on success. Fields present in the response are included; absent fields are omitted. Example fields: `Key`, `AnnotationName`, `ObjectVersionId`, `ETag`, `ChecksumCRC64NVME`, `ChecksumType`, `ServerSideEncryption`, `RequestCharged`.

Exit codes: `0` success; `4` bucket/object/version not found (`NoSuchBucket` / `NoSuchKey` / `NoSuchVersion`); `1` verification mismatch or other error.

### get-object-annotation

`get-object-annotation` retrieves a named annotation payload from an S3 object via the `GetObjectAnnotation` API and writes it to a file or stdout.

```bash
# Retrieve an annotation to a file
s3util get-object-annotation s3://my-bucket/my-object output.json \
  --annotation-name my-annotation

# Stream annotation payload to stdout
s3util get-object-annotation s3://my-bucket/my-object - \
  --annotation-name my-annotation

# Retrieve a specific object version's annotation
s3util get-object-annotation s3://my-bucket/my-object output.json \
  --annotation-name my-annotation \
  --target-version-id <VERSION_ID>
```

Options:

| Flag | Type | Description |
|------|------|-------------|
| `--annotation-name <NAME>` | String | Name of the annotation to retrieve |
| `--target-version-id <ID>` | String | Retrieve the annotation from a specific object version |
| `--target-request-payer` | Flag | Send `x-amz-request-payer: requester` on the API call |

**Output modes:** When `<OUTFILE>` is a file path, `s3util` writes the annotation payload to a temporary file, verifies it, and atomically renames it to the target location (overwriting any existing file). Only after verification passes does the file materialize on disk. When `<OUTFILE>` is `-`, the raw payload is written to stdout and JSON output is suppressed (integrity verification still runs).

**Verification:** `checksum-mode` is always `ENABLED`. The payload is integrity-checked as follows:
- If `content-length` is present and differs from the received byte count → error (exit 1).
- If the object is encrypted with `AES256`, the ETag (MD5) is verified against the payload.
- If S3 returns an additional checksum (e.g., `ChecksumCRC64NVME`), it is verified against the payload. Every algorithm S3 supports (`CRC32`, `CRC32C`, `CRC64NVME`, `SHA1`, `SHA256`, `SHA512`, `MD5`, `XXHASH128`, `XXHASH3`, `XXHASH64`) is verified.
- A checksum of an algorithm the bundled AWS SDK does not model (one S3 adds after this version was built) is not exposed to `s3util`, so it is not verified; the checks above and the fallback below still apply.
- If neither ETag nor additional checksum verification is applicable → a warning is logged but exit code remains 0.

**Output:** Prints the `GetObjectAnnotation` response as JSON on success (file mode only). Fields present in the response are included; absent fields are omitted. Example fields: `LastModified`, `ContentLength`, `ETag`, `ChecksumCRC64NVME`, `ChecksumType`, `ServerSideEncryption`, `ObjectVersionId`, `RequestCharged`.

Example JSON output:

```json
{
    "LastModified": "2026-06-18T23:04:08+00:00",
    "ContentLength": 678260,
    "ETag": "\"b373009fdd7e9a9a2b266c2044fb7948\"",
    "ChecksumCRC64NVME": "hdWdywUmntQ=",
    "ChecksumType": "FULL_OBJECT",
    "ServerSideEncryption": "AES256"
}
```

Exit codes: `0` success; `4` bucket/object/version not found (`NoSuchBucket` / `NoSuchKey` / `NoSuchVersion`); `1` verification mismatch or other error.

### list-object-annotations

`list-object-annotations` lists the annotations attached to an S3 object via the `ListObjectAnnotations` API and prints the result as JSON on stdout.

```bash
# List all annotations on an object
s3util list-object-annotations s3://my-bucket/my-object

# List annotations whose name starts with a given prefix
s3util list-object-annotations s3://my-bucket/my-object \
  --annotation-prefix my-prefix

# List annotations for a specific object version
s3util list-object-annotations s3://my-bucket/my-object \
  --target-version-id <VERSION_ID>
```

Options:

| Flag | Type | Description |
|------|------|-------------|
| `--annotation-prefix <VALUE>` | String | Only list annotations whose name starts with this prefix |
| `--target-version-id <VALUE>` | String | List annotations for a specific object version |

Common options (e.g. `--target-region`, `--target-access-key`, `--target-request-payer`, `--verbose`) apply the same way as for other subcommands.

**Behavior:** A single `ListObjectAnnotations` request is made with `max-annotation-results` fixed at 1000. Pagination (`NextContinuationToken`) is not followed. Output is written to stdout as AWS-CLI-shape JSON (there is no `<OUTFILE>` argument for this subcommand).

Example JSON output:

```json
{
    "Annotations": [
        {
            "AnnotationName": "myname",
            "LastModified": "2026-06-18T23:04:08+00:00",
            "ETag": "\"b373009fdd7e9a9a2b266c2044fb7948\"",
            "ChecksumAlgorithm": ["CRC64NVME"],
            "Size": 678260
        }
    ],
    "AnnotationCount": 1,
    "AnnotationPrefix": null,
    "Bucket": "data.cpp17.org",
    "Key": "hosts",
    "ObjectVersionId": null,
    "RequestCharged": null
}
```

Exit codes: `0` success; `4` bucket/object/version not found (`NoSuchBucket` / `NoSuchKey` / `NoSuchVersion`); `1` other error; `2` argument/usage error.

### delete-object-annotation

`delete-object-annotation` removes a named annotation from an S3 object via the `DeleteObjectAnnotation` API. On success, nothing is written to stdout.

```bash
# Delete an annotation by name
s3util delete-object-annotation s3://my-bucket/my-object \
  --annotation-name my-annotation

# Delete an annotation on a specific object version
s3util delete-object-annotation s3://my-bucket/my-object \
  --annotation-name my-annotation \
  --target-version-id <VERSION_ID>

# Preview what would be deleted without making any changes
s3util delete-object-annotation --dry-run s3://my-bucket/my-object \
  --annotation-name my-annotation
```

Options:

| Flag | Type | Description |
|------|------|-------------|
| `--annotation-name <VALUE>` | String (required) | Name of the annotation to delete |
| `--target-version-id <VALUE>` | String | Delete the annotation for a specific object version |
| `--dry-run` | Flag | Log what would be sent and exit 0 without calling the API |

Common options (e.g. `--target-region`, `--target-access-key`, `--target-request-payer`, `--verbose`) apply the same way as for other subcommands.

**Behavior:** A single `DeleteObjectAnnotation` request is made. Nothing is written to stdout on success.

Exit codes: `0` success; `4` object/bucket/version not found (`NoSuchBucket` / `NoSuchKey` / `NoSuchVersion`); `1` other error.

### Additional checksum verification

On Amazon S3, no option is needed for CRC64NVME verification; the options below choose another algorithm or also verify composite checksums.

```bash
# Upload and verify with CRC64NVME (the default on Amazon S3)
s3util cp ./release.tar.gz s3://my-bucket/releases/release.tar.gz

# Upload with SHA256 additional checksum
s3util cp --additional-checksum-algorithm SHA256 \
  ./release.tar.gz s3://my-bucket/releases/release.tar.gz

# Download and verify the additional checksum stored on the object
# (the algorithm is whatever was used at upload time)
s3util cp --enable-additional-checksum \
  s3://my-bucket/releases/release.tar.gz ./release.tar.gz
```

### Multipart tuning

```bash
# Force multipart at 64 MiB with 16 MiB chunks and 8 parallel workers
s3util cp \
  --multipart-threshold 64MiB \
  --multipart-chunksize 16MiB \
  --max-parallel-uploads 8 \
  ./big.bin s3://my-bucket/big.bin

# Match the source chunk layout on S3 → S3 copy
s3util cp --auto-chunksize s3://src-bucket/big.bin s3://dst-bucket/big.bin
```

### Specify credentials

```bash
s3util cp \
  --target-access-key YOUR_KEY \
  --target-secret-access-key YOUR_SECRET \
  ./file.bin s3://my-bucket/file.bin
```

### Specify region

```bash
s3util cp --target-region us-west-2 ./file.bin s3://my-bucket/file.bin
```

## Detailed information

### Path and target resolution

If the target is `s3://bucket`, `s3://bucket/dir/`, or a directory-style local path (an existing directory, or one ending in a path separator like `../`), the source basename is appended. When `--show-progress` is set, the destination path is printed on a `-> <path>` line before the transfer summary.

With stdin as the source there is no basename, so the target key must be spelled out.

### ETag verification

For single-part objects, the S3-reported ETag is the MD5 of the object. `s3util` computes this on the upload side and compares; for downloads it compares the source's reported ETag against the bytes actually received. Local/stdin→S3 mismatches are treated as **errors** (the upload is considered corrupted and the source is authoritative). S3→Local and S3→S3 mismatches are **warnings** (exit code 3) — for S3→S3 because multipart layout differences legitimately change the composite ETag, and for S3→Local because the file is already written and the warning lets you decide whether to redownload.

`--disable-etag-verify` turns off ETag verification entirely. `--disable-content-md5-header` additionally omits the `Content-MD5` header on single-part uploads.

### Additional checksum verification

By default, `cp` and `mv` use an additional checksum (`CRC64NVME`, full object) with Amazon S3, without any option:

- **Local/stdin → S3**: the object is uploaded with CRC64NVME, and the checksum S3 reports is compared with the one calculated from the source.
- **S3 → S3**: the target is uploaded with CRC64NVME and compared with the source object's CRC64NVME checksum, if it has one.
- **S3 → Local/stdout**: a full object checksum of the source is compared with the one calculated from the downloaded data.

A source object without a comparable checksum (none, a composite checksum, or, for S3 → S3, an algorithm other than CRC64NVME) is transferred without additional checksum verification and without a warning, so a default transfer does not call `GetObjectAttributes`. ETag verification is not affected. (With an explicit `--additional-checksum-algorithm`, or an Express One Zone target, a source object without a checksum of that algorithm is still reported with a warning.)

The default is not used:

- with `--additional-checksum-algorithm` (the given algorithm is used instead);
- with `--disable-default-checksum`;
- when a custom endpoint is configured for the source or target (`--source-endpoint-url`/`--target-endpoint-url`, `AWS_ENDPOINT_URL`/`AWS_ENDPOINT_URL_S3`, or `endpoint_url` in the profile), as S3-compatible storage may not support CRC64NVME;
- with Express One Zone, which keeps its own default (see `--disable-express-one-zone-additional-checksum`).

When `--additional-checksum-algorithm` is set, S3 stores the chosen algorithm's checksum alongside the object. Supported: `SHA256`, `SHA1`, `CRC32`, `CRC32C`, `CRC64NVME`, `SHA512`, `MD5`, `XXHASH128`, `XXHASH3`, `XXHASH64`.

- `--full-object-checksum` forces the full-object variant (required for CRC64NVME; only CRC32/CRC32C/CRC64NVME support it, so it is incompatible with SHA1/SHA256/SHA512/MD5/XXHASH128/XXHASH3/XXHASH64).
- `--enable-additional-checksum` on download tells S3 to return the additional checksum so `s3util` can verify it. With Amazon S3 a full object checksum is already verified by default; this option additionally verifies a composite checksum (of a multipart upload), which calls `GetObjectAttributes`.
- `--disable-additional-checksum-verify` uploads the additional checksum (the default one included) but skips verification; it also skips the additional checksum verification of a download.
- `--disable-default-checksum` turns the default CRC64NVME checksum off.

If a local source file is modified while it is uploaded, the checksum mismatch is reported as a modification of the source ("the source object was modified during the transfer") instead of a corruption. The command still fails: the object in the target storage does not match the source, so the transfer must be run again (`mv` does not delete the source).

### Auto chunksize

`--auto-chunksize` issues additional `HeadObject` calls to discover the source's multipart layout and then mirrors it on the destination. This keeps the S3→S3 composite ETag and additional-checksum values identical end-to-end, at the cost of one extra `HeadObject` per part.

> ⚠️ **Memory warning for `--auto-chunksize` on client-side download paths.**
> On any path where `s3util` downloads parts itself instead of letting S3 copy them server-side — that is, **S3 → stdout**, **S3 → Local**, and **S3 → S3 *without* `--server-side-copy`** — `--auto-chunksize` instructs `s3util` to use the source object's actual per-part sizes as the download chunk size, instead of `--multipart-chunksize`. Each parallel worker allocates one chunk in memory while it downloads, so peak memory usage is approximately:
>
>     source's largest part size × --max-parallel-uploads
>
> If the source was uploaded with very large parts (for example, 1 GiB parts × 16 parallel workers ≈ 16 GiB), this can exhaust available memory. Either lower `--max-parallel-uploads` to bound the allocation, or omit `--auto-chunksize` and accept that the per-part composite ETag/checksum may not verify on the resulting download.
>
> `--server-side-copy` (S3 → S3 only) sidesteps this entirely: parts are copied server-to-server via `UploadPartCopy` and never materialize in `s3util`'s memory.

### Server-side copy detail

`--server-side-copy` uses `CopyObject` (single-part) or `UploadPartCopy` (multipart). Server-side copy is only valid when both source and target endpoints can see each other in the same AWS region/account (with appropriate cross-account IAM). It is not compatible with stdin or local paths. SSE-C re-keying across a server-side copy is supported by supplying both `--source-sse-c-*` and `--target-sse-c-*` flags.

### stdin/stdout handling

- **stdin → S3** reads up to `--multipart-threshold` bytes into an in-memory buffer. If EOF arrives first, the buffered bytes are issued as a single-part PUT with a correct `Content-Length`; otherwise the buffered prefix is chained with the rest of the stream and uploaded as a multipart.
- **S3 → stdout** streams bytes straight to stdout. ETag and any requested additional checksum are computed inline from the streamed bytes and verified against the S3-reported values — the same verification as `S3 → Local`. A mismatch is logged as a warning (exit 3), or as an error if the configured additional checksum is a full-object checksum. For large objects the download runs in parallel (up to `--max-parallel-uploads` concurrent ranged GETs); peak memory is roughly `--multipart-chunksize × --max-parallel-uploads`. With `--auto-chunksize` the chunk size becomes the source's actual per-part size — see the [Auto chunksize](#auto-chunksize) memory warning before using it on objects uploaded with very large parts.

### Express One Zone detail

Directory buckets (`--x-s3` suffix) and access points for directory buckets (`--xa-s3` suffix) are automatically detected; `rename` takes the bucket name only.

An access point for directory buckets can also be specified by its ARN. `s3util` uses only the access point name of the ARN, so specify the region as usual (e.g. `--target-region`).

```bash
s3util cp ./local-file.dat s3://access-point-name--apne1-az4--xa-s3/key
s3util cp ./local-file.dat s3://arn:aws:s3express:ap-northeast-1:000000000000:accesspoint/access-point-name--apne1-az4--xa-s3/key
```

Some S3 features behave differently on Express One Zone (for example, default additional-checksum handling); `--disable-express-one-zone-additional-checksum` overrides `s3util`'s default if your bucket policy demands it.

With `--tagging`, `create-bucket` first checks with `HeadBucket` that the bucket does not exist yet, and exits 1 without creating or tagging anything if it does, or if the check cannot tell (for example, `HeadBucket` is denied because you lack `s3:ListBucket`). `PutBucketTagging` replaces the whole tag set, and in `us-east-1` `CreateBucket` succeeds for a bucket you already own, so without this check the tags of an existing bucket would be replaced. If the check cannot tell and you are sure the bucket does not exist yet, create it without `--tagging` and then run `put-bucket-tagging`. If the bucket might already exist, do not run `put-bucket-tagging` unless you mean to replace its tags. Use `put-bucket-tagging` to change the tags of an existing bucket. `--dry-run` skips only this tagging check: the `HeadBucket` check of `--if-not-exists` still runs, so a dry run with `--if-not-exists` still fails if `HeadBucket` is denied. With `--if-not-exists`, an existing bucket is still skipped with exit 0.

`create-bucket` also accepts directory-bucket names. The zone ID is parsed from the name (`<base>--<zone-id>--x-s3`) and the appropriate `Location`/`Bucket` configuration is sent. The zone type is inferred from the zone-ID shape — at most one hyphen is treated as an Availability Zone (e.g. `apne1-az4`), two or more as a Local Zone (e.g. `usw2-lax1-az1`). The active region (`--target-region` / `AWS_REGION` / profile) must match the zone's region; otherwise S3 will reject the request.

### Account-level regional buckets

To create an account-level regional bucket, pass `--bucket-namespace account-regional` together with `--create-bucket-configuration LocationConstraint=<region>`. `account-regional` is the only accepted `--bucket-namespace` value, and `LocationConstraint=<region>` is the only accepted `--create-bucket-configuration` shorthand. The two options are used together — specifying one without the other is rejected. When both are given they are sent to `CreateBucket` verbatim, bypassing the region-derived and directory-bucket configuration described above; align the `LocationConstraint` region with the client's resolved region (`--target-region` / `AWS_REGION` / profile).

```bash
s3util create-bucket \
    --bucket-namespace account-regional \
    --create-bucket-configuration LocationConstraint=ap-northeast-1 \
    --target-region ap-northeast-1 \
    s3://mybucket2-11111111-ap-northeast-1-an
```

When `--bucket-namespace` is omitted, nothing new is sent and `create-bucket` behaves exactly as before.

### S3 Permissions

The permissions below cover the `cp` and `mv` subcommands. Other subcommands have their own requirements; refer to the [AWS documentation](https://docs.aws.amazon.com/AmazonS3/latest/userguide/using-iam-policies.html) for the full set.

Required permissions depend on the transfer direction. "Source" and "target" below refer to the source and target S3 buckets; for Local↔S3 only the relevant side applies.

**Source bucket** (any `cp`/`mv` reading from S3):

- `s3:GetObject` — always. Covers `GetObject`, `HeadObject`, and `GetObjectAttributes`.
- `s3:GetObjectVersion` — when the source bucket has (or ever had) versioning enabled, or when `--source-version-id`
  is used. Reads are pinned to the version observed by the initial `HeadObject`, so the GETs carry a `versionId` and
  S3 authorizes them against this action; a policy granting only `s3:GetObject` gets `AccessDenied` on a versioned
  bucket.
- `s3:GetObjectTagging` — when source tags are read. This is the default on S3→S3; suppressed by `--disable-tagging`.
- `s3:GetObjectVersionTagging` — when the tag read addresses a pinned version (versioned source bucket or
  `--source-version-id`), same rule as `s3:GetObjectVersion`.
- `s3:DeleteObject` — when running `mv` (the source is deleted on success).
- `s3:DeleteObjectVersion` — when running `mv` from a versioned source bucket or with `--source-version-id`
  (`mv` deletes exactly the version it copied).

**Target bucket** (any `cp`/`mv` writing to S3):

- `s3:PutObject` — always. Covers `PutObject`, `CreateMultipartUpload`, `UploadPart`, `CompleteMultipartUpload`, and on `--server-side-copy` also `CopyObject` / `UploadPartCopy`.
- `s3:AbortMultipartUpload` — always (used to clean up on errors and ctrl-c).
- `s3:PutObjectTagging` — when target tags are written. This is the default on S3→S3, and also applies when `--tagging` is set.
- `s3:PutObjectAcl` — when `--acl` is set.

**Express One Zone** (directory buckets, `--x-s3` suffix):

- `s3express:CreateSession` — on each directory bucket the SDK opens a session for. Required in addition to the standard `s3:*` actions above.

**KMS-backed SSE:**

- `kms:Decrypt` — when reading SSE-KMS-encrypted source objects.
- `kms:Encrypt` and `kms:GenerateDataKey` — when writing with `--sse aws:kms` or `--sse aws:kms:dsse`.

SSE-C (`--source-sse-c*` / `--target-sse-c*`) requires no additional IAM permissions — the encryption key is supplied client-side and S3 does not store it.

### CLI process exit codes

| Code | Meaning                                                                                                             |
|------|---------------------------------------------------------------------------------------------------------------------|
| 0    | Success                                                                                                             |
| 1    | Error — transfer failed or configuration rejected                                                                   |
| 2    | Argument-parsing error — an argument is unknown, missing, or has an invalid value                                   |
| 3    | Warning — transfer completed but a non-fatal issue was logged (e.g. S3→S3 ETag mismatch explained by chunksize)     |
| 4    | Not found — `head-bucket` / `head-object` / `restore-object` / `put-object-annotation` / `get-object-annotation` / `list-object-annotations` / `delete-object-annotation` (404 NoSuchBucket / NoSuchKey / NoSuchVersion); `get-object-tagging` / `get-bucket-policy` / `get-bucket-policy-status` / `get-bucket-tagging` / `get-bucket-lifecycle-configuration` / `get-bucket-encryption` / `get-bucket-cors` / `get-public-access-block` / `get-bucket-website` / `get-bucket-replication` when the addressed resource is missing (incl. NoSuchBucketPolicy / NoSuchTagSet / NoSuchLifecycleConfiguration / ServerSideEncryptionConfigurationNotFoundError / NoSuchCORSConfiguration / NoSuchPublicAccessBlockConfiguration / NoSuchWebsiteConfiguration / ReplicationConfigurationNotFoundError); `get-bucket-versioning` / `get-bucket-logging` / `get-bucket-notification-configuration` / `get-bucket-accelerate-configuration` / `get-bucket-request-payment` only on `NoSuchBucket` — for these five, an unconfigured subresource is reported by S3 as a successful empty body (or, for request payment, a default value), which exits 0, not 4 |
| 101  | Abnormal termination (internal panic)                                                                               |
| 130  | User cancellation via SIGINT/ctrl-c (standard Unix SIGINT convention, 128 + 2)                                      |

## Advanced options

### --max-parallel-uploads

Number of parallel part uploads/downloads during multipart transfers. Default: `16`. The default is sized for typical hosts and S3's per-prefix request behavior; if you raise it, you must size it to your host (peak memory is roughly `--multipart-chunksize × --max-parallel-uploads`) and to the target service's per-prefix request and bandwidth limits. Tuning is the operator's responsibility.

### --multipart-threshold / --multipart-chunksize

Object size threshold for switching to multipart (`--multipart-threshold`, default `8MiB`) and the size of each part (`--multipart-chunksize`, default `8MiB`). Both accept unit-suffixed values (`MB`, `MiB`, `GB`, `GiB`).

The last letter of a size suffix is case-sensitive, here and in `--rate-limit-bandwidth`: an uppercase `B` means bytes, and a lowercase `b` means bits. A value written with a lowercase `b` is one eighth of the value written with an uppercase `B`, and the converted byte count must still meet the option's minimum (5MiB for these two options, 1MiB for `--rate-limit-bandwidth`), so `8mb` (1,000,000 bytes) is rejected by all three.

| Value  | Meaning     | Bytes         |
|--------|-------------|---------------|
| `8MiB` | 8 mebibytes | 8,388,608     |
| `8MB`  | 8 megabytes | 8,000,000     |
| `8Mib` | 8 mebibits  | 1,048,576     |
| `8mb`  | 8 megabits  | 1,000,000     |
| `5GiB` | 5 gibibytes | 5,368,709,120 |
| `5gib` | 5 gibibits  | 671,088,640   |

For example, `--rate-limit-bandwidth 100mb` limits the bandwidth to 12.5MB/sec, not 100MB/sec. Always write the suffix with an uppercase `B` unless you intend bits.

### --auto-chunksize

Match source/target chunk layout automatically (extra `HeadObject` per part). Recommended for S3→S3 copies where you want identical composite ETags on both sides.

### --additional-checksum-algorithm

Additional checksum algorithm for upload: `SHA256`, `SHA1`, `CRC32`, `CRC32C`, `CRC64NVME`, `SHA512`, `MD5`, `XXHASH128`, `XXHASH3`, `XXHASH64`. The checksum is calculated by `s3util` and sent with each request (the AWS SDK itself cannot calculate `SHA512`/`MD5`/`XXHASH*`). Also used to select the algorithm to verify on download (combined with `--enable-additional-checksum`).

### --full-object-checksum

Use the full-object variant of the additional checksum instead of the composite variant. Required and forced for CRC64NVME; incompatible with SHA1/SHA256/SHA512/MD5/XXHASH128/XXHASH3/XXHASH64.

### --disable-multipart-verify / --disable-etag-verify

Skip ETag or additional-checksum verification for multipart uploads. Useful when targeting S3-compatible stores that compute ETags differently.

### --server-side-copy

Use S3 server-side copy for S3→S3 transfers. Requires both endpoints to support the relevant server-side copy operations.

### --if-none-match

Upload only if the target key does not already exist. This is an optimistic "create new object" primitive at the S3 level.

The target must be `s3://`. With a local file or stdout as the target the option is rejected (exit 2); it does not protect an existing local file.

### --source-no-sign-request

Access public S3 buckets anonymously — skips the entire AWS credential chain (profile, env, IMDS, SSO) on the source side.

### --rate-limit-bandwidth

Maximum bytes per second for the transfer. Accepts unit suffixes like `MB`, `MiB`, `GB`, `GiB`. A suffix ending in a lowercase `b` means bits, not bytes (see [--multipart-threshold / --multipart-chunksize](#--multipart-threshold----multipart-chunksize)).

### --dry-run

Skip the destructive S3 Web API call and emit a `[dry-run]`-prefixed info-level log line instead. Exit status is `0` on success. Available on every mutating subcommand (`cp`, `mv`, `rename`, `rm`, `create-bucket`, `restore-object`, all `put-*`, all `delete-*`). The verbosity floor is forced to info while `--dry-run` is set so the message stays visible at default verbosity. See [Dry-run](#dry-run) under Features for the full description and the important caveat that this is a formal check only — no AWS-side state is verified.

### -v / -q

`s3util` uses [tracing-subscriber](https://docs.rs/tracing-subscriber) for tracing. More occurrences of `-v` increase verbosity (`-v`: `info`, `-vv`: `debug`, `-vvv`: `trace`). Use `-q`, `-qq` to reduce verbosity. Default: warning and error messages.

With `-v`, subcommands that are otherwise silent on success (`rm`, `create-bucket`, `restore-object`, `delete-bucket`, the `put-*` and `delete-*` bucket/object subcommands (except `put-object-annotation`, which always prints JSON on success)) emit a structured info-level event to stderr describing what was changed (e.g. `Object deleted. bucket=… key=… version_id=…`). `get-bucket-versioning`, `get-bucket-logging`, `get-bucket-notification-configuration`, and `get-bucket-accelerate-configuration` likewise log `Bucket … not configured.` when the bucket has no such configuration (each prints nothing on stdout in that case, matching `aws s3api`, since the underlying S3 API returns success with an empty body for these four).

### --aws-sdk-tracing

Enable AWS SDK for Rust's internal tracing. Useful for diagnosing endpoint/signature issues.

### --auto-complete-shell

Generate shell completion scripts:

```bash
s3util cp --auto-complete-shell bash
s3util cp --auto-complete-shell zsh
s3util cp --auto-complete-shell fish
s3util cp --auto-complete-shell powershell
s3util cp --auto-complete-shell elvish
```

### --help

For the full option list, see `s3util cp --help`.

## CI/CD Integration

`s3util` is designed for automated pipelines.

### JSON logging

Emit structured JSON logs for log aggregation systems (Datadog, Splunk, CloudWatch, etc.):

```bash
s3util cp --json-tracing ./artifact.tar.gz s3://my-bucket/artifacts/
```

### Quiet mode

Suppress info-level output for cleaner CI logs:

```bash
s3util cp -q ./artifact.tar.gz s3://my-bucket/artifacts/
```

## About testing

**Primary target: Amazon S3.**

`s3util` has been tested with Amazon S3, including Express One Zone directory buckets. `s3util` has many end-to-end tests and unit tests, and they run every time a new version is released. None of those tests run against non-AWS S3-compatible stores.

S3-compatible storage (MinIO, Wasabi, Cloudflare R2, Backblaze B2, Google Cloud Storage's S3 interop, and any other non-AWS implementation of the S3 API) is supported on a **best-effort basis**. Such services are generally usable via the endpoint and path-style flags (`--target-endpoint-url`, `--target-force-path-style`, etc. — which are also useful for AWS-internal scenarios such as FIPS endpoints and VPC endpoints; `endpoint_url` and `s3.addressing_style = path` of the AWS CLI profile are honored as well), but they are not part of the test matrix, so behaviour can differ between services and change between releases.

This is a structural consequence of building on `aws-sdk-rust`, which is generated from AWS service models and assumes Amazon S3 semantics (checksum headers, endpoint resolution, signing variants, response schemas). Features that depend on AWS-specific semantics may be unavailable or behave differently against non-AWS endpoints — notably CRC64NVME checksums and newer S3 API additions, `rename` (which requires an S3 Express One Zone directory bucket), `restore-object`, the object-annotation subcommands, and parts of the bucket-configuration family, whose management APIs such services implement partially or not at all. Core object operations (`cp`, `mv`, `rm`, `head-object`, `presign`) are the most likely to work as documented.

Bug reports about S3-compatible storage are welcome and will be looked at on a best-effort basis, but they are lower priority than Amazon S3 issues, fixes are not guaranteed, and problems that originate in the storage service itself belong with that service's operator.

## Fully AI-generated (human-verified) software

Every line of source code, every test, all documentation, CI/CD configuration, and this README were generated by AI using [Claude Code](https://docs.anthropic.com/en/docs/claude-code/overview) (Anthropic).

Human engineers authored the requirements, design specifications, and the s3sync reference architecture. They thoroughly reviewed and verified the design, all source code, and all tests. Features of the binary have been manually tested against live AWS S3. The development followed a spec-driven process: requirements and design documents were written first, and the AI generated code to match those specifications under continuous human oversight.

### Quality verification (by AI self-assessment)

Measurements below are taken at v1.14.0 (commit `b883b6f` on `main`, 2026-12-25). The coverage figures are sourced from `lcov.info` (the LCOV artifact of `cargo llvm-cov`), generated on the maintainer's machine on 2026-12-25 from a build with `--cfg e2e_test`. That report does not reflect a complete e2e run: the success paths of `rm`, `rename`, `restore-object` and the object-tagging commands, which the live-AWS e2e tests exercise, have no recorded hits. The coverage figures are therefore not directly comparable with those of earlier versions. LCOV records line and function coverage only, so no region figure is reported.

| Metric                         | Value                                                         |
|--------------------------------|---------------------------------------------------------------|
| Production code                | ~73,000 lines of Rust across 174 source files in `src/`       |
| Unit tests (in `src/`)         | 1,972 `#[test]` / `#[tokio::test]` annotations                |
| CLI integration tests          | 534 annotations across 64 `tests/cli_*.rs` files (no network access; run in CI) |
| E2E integration tests          | 1,386 annotations across 59 `tests/e2e_*.rs` files (gated behind `--cfg e2e_test`; run only by the maintainer against live AWS) |
| Code coverage (llvm-cov, unit + CLI + incomplete e2e run) | 98.26% lines (789 / 45,224 missed), 96.70% functions (155 / 4,699 missed) |
| Static analysis (clippy)       | 0 warnings (`cargo clippy --all-features`)                    |
| Formatting                     | 0 diffs (`cargo fmt --all --check`)                           |
| Supply chain (cargo-deny)      | Clean (`cargo deny -L error check`); runs per-PR in `ci.yml` and daily at 01:34 UTC in `cargo-deny.yml`; `advisories.ignore = []` |
| Code adapted from [s3sync](https://github.com/nidor1998/s3sync) | Transfer engine (`src/transfer/`), checksum verification (`src/storage/e_tag_verify.rs`, `src/storage/additional_checksum_verify.rs`), and multipart upload manager (`src/storage/s3/upload_manager.rs`) |

What these numbers do and do not show:
- They show what the recorded test run exercises — including only part of the live-AWS e2e suite — not how the binary behaves under production load over time. CI asserts only the non-e2e build (unit and CLI tests) on every push and PR.
- Coverage is a structural metric. A covered line can still be incorrect; an uncovered line can still be correct. Use it to size the test surface, not to certify behaviour.
- The e2e suite covers live-AWS paths (multipart integrity, roundtrip, cancellation, exit codes, Express One Zone, public-bucket access) but runs only on the maintainer's machine; CI does not exercise it, and reproducing the coverage figures above requires AWS credentials.

The codebase is built through spec-driven development with human review at every step. Test counts and coverage will change as subcommands and refinements are added.

### AI assessment of safety and correctness (by Claude, Anthropic)

<details>
<summary>Click to expand the full assessment</summary>

> Assessment date: 2026-12-25.
>
> Assessed version: 1.14.0, commit `a65c7b3`. Everything except this README is identical to the `v1.14.0` tag (`b883b6f`).
>
> Assessor: Claude (Anthropic), model Opus 5.6 (`claude-opus-5-6`). The software was also written by Claude models. This is therefore not an independent third-party audit.
>
> What was read: all 174 Rust files in `src/` (72,979 lines, of which 29,091 are program code and 43,888 are tests), all 124 Rust files in `tests/` (94,881 lines), `build.rs`, `Cargo.toml`, `deny.toml`, `Dockerfile`, `.cargo/` and the five GitHub Actions workflows. `Cargo.lock` was only queried. The Rust files were divided among nineteen parallel sessions of the same model with non-overlapping file lists. A script confirmed that the text of every non-blank line had been displayed to the session responsible for it; that shows the lines were displayed, not that every defect was noticed. The session that wrote this text also read the transfer, verification and `mv` code itself and checked the findings below against the code or by experiment. It knew the previous version of this section; every finding repeated from it was checked again on 1.14.0.
>
> What was run (macOS arm64, rustc 1.101.0): formatting, lint and dependency checks, the 2,496 tests that need no AWS account, and the debug binary against a small simulated S3 server on the same machine. That server returned altered, shortened or changing data on purpose. Statements marked *observed* come from those runs; the others come from reading the code.
>
> What was not done: the live-AWS (e2e) tests were not run, only compiled. `lcov.info` shows which lines they executed, not whether they passed. There was no fuzzing, formal verification, load test or penetration test, no run on Windows or Linux, and no test against a real S3-compatible service.

**Summary.** No case was found in which a comparison was made, failed, and the program still exited with 0, unless the user had passed an option that permits it. No path was found in which `mv` deletes the source after a copy that failed, was cancelled or raised a warning (again without such an option). Nineteen findings are listed in section 4: none critical or high, six medium. Five of the six medium findings are silent: the program exits 0 without a message in situations where a user would want to know. Four of those five concern `mv`, which deletes the source after copying.

**1. What the program can do**

- There are 52 subcommands: 32 change something in S3 and 20 only read. All 32 accept `--dry-run`, and in each of them the dry-run check comes before the changing request.
- Each run acts on one object or one bucket. There is no recursive, wildcard or batch operation.
- No command asks for confirmation. `rm` and the `delete-*` commands act immediately. `cp` replaces an existing destination file or object unless `--skip-existing` or, for S3 targets, `--if-none-match` is given.

**2. How transfers are checked**

| Check | Result if it fails |
|---|---|
| Length of every part and of the whole object; source unchanged between requests to S3 | Error, exit 1 |
| Full-object checksum (CRC64NVME by default on Amazon S3) | Error, exit 1 |
| ETag or checksum of an upload from a file or stdin | Error, exit 1 |
| ETag when the source is in S3; composite (per-part) checksum when the source is in S3 | Warning, exit 3 for `cp`; exit 1 and source kept for `mv` |

- By default, uploads to general purpose buckets on Amazon S3 send `Content-MD5` and a checksum, so S3 can reject data damaged on the way.
- Downloads go to a temporary file (mode 0600 on Unix), are checked there, and are then renamed into place (`src/storage/local/mod.rs:405-488`, `:856-877`).
- Reads from a versioned bucket are pinned to one version (`src/transfer/s3_to_s3.rs:84-87`). On an unversioned bucket, a changed ETag stops the transfer (`src/storage/mod.rs:227-242`; observed).
- **When nothing is compared:** the ETag of an object encrypted with SSE-KMS, DSSE-KMS or SSE-C cannot be compared (`src/storage/e_tag_verify.rs:23-29`). If such an object also has no usable checksum, only lengths and the network connection's own protection remain. See finding 1.

Results with deliberately damaged data (*observed*). The simulated server is a custom endpoint, for which the default checksum is off, so CRC64NVME was switched on explicitly where stated.

| Simulated situation | Exit | What happened to the data |
|---|---|---|
| Download, one bit altered in 9 MiB, CRC64NVME compared | 1 | Existing destination file untouched |
| Download altered, only the ETag to compare | 3 | Destination file replaced by the altered data |
| Download altered, SSE-KMS object without a checksum | **0, no message** | Destination file replaced by the altered data |
| Download cut short | 1 | Existing destination file untouched |
| Source object replaced during a download | 1 | No destination file created |
| Download to stdout, one bit altered, CRC64NVME compared | 1 | All bytes had already been written to the pipe |
| `mv` upload, stored data altered, CRC64NVME or ETag compared | 1 | Source kept; the altered object stays in the bucket |
| `mv` S3→S3, altered, CRC64NVME or ETag compared | 1 | Source kept |
| `mv` S3→S3 or S3→local, altered, SSE-KMS object without a checksum | **0, no message** | **Source deleted** |
| 200 MiB of non-repeating data, all five directions | 0 | Byte-for-byte identical |

**3. Credentials and supply chain**

- With dummy credentials at the most detailed log level including SDK logs, the secret key, session token and SSE-C key did not appear in the output (*observed*). The access key ID did.
- Secrets can be passed as command-line options, where other users of the machine may see them in the process list. Environment variables, profiles and the SDK's default credential sources are alternatives.
- No option to switch off TLS certificate checks was found. An `http://` endpoint is accepted without a warning (*observed*).
- There is no `unsafe` code outside test modules. `cargo deny` passes with an empty ignore list; it is part of CI and also runs daily.

**4. Findings.** Scale: critical, high, medium, low, info. "Silent" means exit 0 with no message at the default log level.

*Medium*

1. **A transfer can finish without its content having been compared (silent; observed).** This needs both: (a) an ETag that cannot be compared (SSE-KMS, DSSE-KMS, SSE-C), and (b) no usable checksum. Case (b) applies to an S3 source that has no checksum, only a composite one or, for S3→S3, one other than CRC64NVME, and to custom endpoints or `--disable-default-checksum`. `mv` then deletes the source, although this README says it does so only after a "verified copy". This is a missing check; damage must also occur for data to be lost.
2. **`mv` can delete data that changed during the transfer (silent; observed).** A line appended to a local file after its size had been read was not uploaded; the command exited 0 and deleted the file. An object in an unversioned bucket that was replaced after its last read was lost in the same way. Nothing is re-checked before the delete (`src/bin/s3util/cli/mv.rs:269-273`). A change in the middle of a local file was detected with CRC64NVME, the default on Amazon S3 (exit 1, file kept). Without a checksum it was not detected: a mixture of old and new content was stored with exit 0, by `cp` as well as `mv`.
3. **`mv` of an object onto itself can still destroy it (silent; observed).** Version 1.14.0 improved the guard: the same endpoint written with and without a trailing slash is now rejected (observed). Two cases still pass: two host names of one custom service (`localhost` and `127.0.0.1`), and one bucket addressed by its name and by an access point alias. In both, the simulated server lost the only copy. A versioned bucket would keep the newly written version.
4. **`mv` does not carry everything over (silent).** Object annotations are copied only with `--enable-sync-object-annotations`, except in a single-request server-side copy. Otherwise `mv` deletes the source and its annotations without mentioning them; a default `mv` made no request about annotations (observed). ACLs and Object Lock settings are not copied, and a download keeps no tags or metadata.
5. **`null` or missing fields in configuration files can weaken settings (silent; observed).** Misspelled fields are rejected, but `null` is treated as "not given". A lifecycle rule with `"Filter": {"Prefix": null}` was sent with an empty filter, which S3 applies to every object in the bucket, including for expiration. In a Public Access Block file, a missing or `null` field is sent as `false`, which switches that protection off (`src/input/json.rs:913-916`).
6. **A warning leaves unconfirmed data in place (reported, exit 3; observed).** After an ETag mismatch, a download still replaces the existing file. Code comments say that an object failing verification "never becomes visible" (`local/mod.rs:469`, `:857`); that is true only for errors. An uploaded or copied object that fails verification is also not removed.

*Low*

7. **False alarms (reported; observed).** Correct data can end with "may be corrupted" and exit 3 if it was uploaded with a different part size. A correct 9 MiB object stored in one request did so even though its CRC64NVME matched. `--auto-chunksize` avoided it. Exit 3 therefore means "not confirmed", not "damaged".
8. **Environment variables.** Version 1.14.0 no longer reads generic variables such as `SOURCE_VERSION_ID`, `SKIP_EXISTING` or `DISABLE_ETAG_VERIFY`, and stops with exit 2 if one is set for the command in use (observed). Some remain: `TARGET_ENDPOINT_URL` or `TARGET_PROFILE` decide where a command acts, and `STORAGE_CLASS` sets the storage class. `RUST_LOG=off` hides all run-time messages, including errors; the exit code stays correct (observed).
9. **`mv` from a versioned bucket permanently deletes the version it copied**, without a delete marker (observed). This is documented under the required permissions but not in the description of `mv`.
10. **Skipped checks that do not affect the exit code.** If the server does not return a checksum the user asked for, nothing is reported (`src/storage/s3/upload_manager.rs:2689`; observed). `--disable-multipart-verify`, which the program's own warning suggests, also hides a full-object checksum mismatch for multipart sources (`:2700-2711`; observed). `get-object-annotation` warns but exits 0 when it cannot verify a payload.
11. **Downloads are not forced to disk.** `fsync` is never called. A power failure shortly after `mv` from S3 could lose the new file after the source has been deleted.
12. **Special destinations are replaced (silent; observed).** Downloading onto a symbolic link or a named pipe replaces it with a regular file.
13. **`AWS_REGION` is ignored with explicit keys or a named profile (silent; observed).** The region then comes from the option or the profile file. `create-bucket` requested the profile's region although `AWS_REGION` named another; its help text lists `AWS_REGION` as a source.
14. **Interruption.** Ctrl-C exits 130; it left no temporary file and cancelled the unfinished upload (observed). SIGTERM is not handled: it left a temporary file, or an unfinished upload whose parts can be billed (observed). After a failed upload from stdin, the process waited until the sending program closed the pipe (observed). Three stdin error paths do not report a failed clean-up (`upload_manager.rs:1533`, `:1558`, `:1587`).
15. **No resume.** If the connection breaks while an object is being read, the whole transfer fails with exit 1 and must be restarted.
16. **Unexpected server replies can crash the program.** Program code contains 213 `unwrap()` calls, some on fields that Amazon S3 always returns. A server that omits them can cause a crash; in the cases traced, `mv` had not yet deleted the source.
17. **`presign` with `--target-no-sign-request` prints an unsigned URL (silent; observed).** The URL has no signature and no expiry. It grants no additional access, but it is not what the command name promises.
18. **Tests and release process.** Seven tests in files meant to run without AWS can send real requests: six change settings of a bucket named `example` if AWS credentials and a region are configured (for example `tests/cli_put_bucket_versioning.rs:74`), and one sends an unsigned `CreateBucket` request. CI does not compile the live-AWS tests. The release workflow runs no tests and does not wait for CI.

*Info*

19. **Documentation and inherent limits.** `get-bucket-encryption` is documented to exit 4 when no encryption is set, while the project's own live test expects exit 0. `s3:GetObject` is said to cover `GetObjectAttributes`, which according to the AWS SDK documentation needs its own permission. `src/lib.rs:1` calls the binary `s7cmd`. If a program feeding stdin stops early, the partial data is stored as a complete object with exit 0 (observed); s3util cannot tell the difference.

**5. Test evidence**

| Tests | Number | Where they run |
|---|---|---|
| Unit tests in `src/` | 1,972 | CI and locally |
| Command-line tests, 64 files | 534 | CI and locally |
| Live-AWS tests, 59 files | 1,386 (1 is always skipped, 6 end early unless extra settings are given) | Maintainer's AWS account only |

- Run for this assessment: 2,496 passed, 0 failed. The other 10 unit tests are compiled only on Windows (8), on Linux (1) or in the live-AWS build (1).
- Coverage from `lcov.info` (2026-12-25): **98.26% of lines** (44,435 of 45,224) and **96.70% of functions** (4,544 of 4,699) in 169 files. These totals include test code inside `src/`. Counting individual line records of program code only gives **97.79%** (14,857 of 15,193). There is no branch data.
- The report is incomplete. The success paths of `rm`, `rename`, `restore-object` and the object-tagging commands have no recorded hits, although live tests for them exist. This file therefore does not show that those paths were exercised for 1.14.0.
- In `mv.rs`, one line of program code was missed: the handling of an endpoint address that cannot be parsed. The statements that compare ETags and checksums were executed. Other missed lines include the handling of a file's group when it is replaced, a file that shrinks while being hashed, and the whole-file ETag used for single-request sources with `--auto-chunksize`; this last path gave a correct result in the experiments above.
- Strengths: many live tests compare the values stored by S3 with checksums and ETags fixed in advance. During this assessment those constants were largely recalculated with separate code and all matched; the XXHASH constants of the live tests were not recalculated. Sizes one byte below and above the part-size boundary are covered, as are all ten checksum algorithms and four encryption modes.
- Gaps: no live `cp` or `mv` test damages the transferred bytes; mismatches are produced by different part sizes or algorithms. Most large test files are zeros or a repeated 1 KiB block, so swapped parts would go unnoticed; two live tests and the 200 MiB check in section 2 use non-repeating data. Most live transfer tests switch off the default checksum; it has 13 dedicated live tests, none with SSE-KMS or SSE-C. The largest live-test object is 200 MiB. Most live transfer tests call the internal library, not the finished program.

**6. Static checks on the assessment date.** `cargo fmt --all --check`: no differences. `cargo clippy --all-features`: no warnings. `cargo deny -L error check`: passed. CI builds and tests on seven Linux, Windows and macOS targets.

**7. Conclusion: can s3util be relied on?**

**Rating: 8 out of 10.** This is the assessor's judgement, not a measurement.

*In plain terms.* s3util copies or moves one file at a time to or from Amazon S3 and checks whether the copy matches the original. The question is whether it can be trusted to do that, and to say so when it fails.

- **For copying (`cp`) on Amazon S3 with default settings: yes, if the result code is checked.** When data was damaged on purpose, the program noticed every time it compared the two sides. A 200 MiB file arrived identical in every direction. `cp` never deletes the original. The main exception is certain encrypted files that carry no checksum: there is nothing to compare, and the program does not say so (finding 1).
- **For moving (`mv`): yes, with care.** Moving deletes the original, so a mistake may not be reversible. Do not move a file that another program is still writing to. For important data, use `cp`, check the result, and then delete the original.
- **For changing bucket settings and deleting: only with a prior check.** The program does what the file or command says, immediately and without asking. `--dry-run` shows that a command is well formed, but not whether the target exists or which settings would be sent. Read the settings back afterwards.
- **For storage services other than Amazon S3: not established.** The default checksum is off there, and no test runs against such a service.

*How to read the result code.* 0 means finished. 3 means finished but not confirmed: treat it as a failure until the data has been checked. Treat every other code as a failure.

*Why not higher.* In the situations of findings 1 to 5 the program reports success without a warning although something may be wrong. The tests against the real Amazon S3 are run only by the maintainer, and the coverage record for this version is incomplete. The default checksum was introduced four days before this assessment, and version 1.14.0 was released on the same day. The first commit dates from March 2026, so there is little long-term experience.

*Why not lower.* No critical or high-severity defect was found in a complete reading. Damage was detected and reported whenever a comparison was made. The medium findings need specific circumstances, and each can be avoided by the user. Two weaknesses found in 1.13.0 were reduced in 1.14.0: leftover environment variables can no longer silently redirect a deletion to another version, and the self-move guard recognises more cases.

*Does it matter that AI wrote it?* The code was judged by what it does, not by who wrote it. AI-written code can contain mistakes, as can any code, and an AI reviewer can overlook them. This assessment lowers the uncertainty; it does not remove it. Keep a backup or enable S3 versioning for data that cannot be replaced, as with any tool that can overwrite or delete.

</details>

### AI assessment of safety and correctness (by Codex)

<details>
<summary>Click to expand the full assessment</summary>

**`s3util mv` can delete data it never copied.** A move copies the data first and deletes the source in a separate step. In two local tests, the source changed during the move, before deletion. The destination held the original contents, the replacement was gone, and the command reported success (exit code 0).

#### What the review covered

The review of `s3util` 1.14.0 at `45c5796` included all 299 tracked Rust files — 174 under `src/`, 124 under `tests/` and `build.rs`. It combined automated analysis of the full source with tracing all 52 commands from argument handling to their operations, including the five transfer directions, verification, cancellation and deletion.

On macOS with Apple silicon, `cargo test --all-features --locked --offline --quiet --no-fail-fast` reported **2,496 passed, 0 failed** (1,796 library, 166 binary and 534 CLI integration tests). The run used dummy credentials and local endpoints. Some tests return early with those settings. All 40 tests in the configuration and client builder groups also passed with the overrides removed. Clippy checked all targets with and without `e2e_test` enabled. This review did not run the live AWS tests. The [move test for denied deletion](tests/e2e_mv.rs#L659-L674) is marked as ignored even when E2E tests are enabled.

#### What the coverage numbers measure

The supplied `lcov.info` combines unit and end-to-end coverage for 169 of the 174 files under `src/`. It includes test code in those files. It provides no separate rates by suite, branch coverage or test pass counts.

| Counted across all files | Lines hit / total | Functions hit / total |
| --- | ---: | ---: |
| Sum of LCOV summaries (`LH/LF`, `FNH/FNF`) | 44,435 / 45,224 (98.26%) | 4,544 / 4,699 (96.70%) |
| Individual records with positive counts (`DA`, `FNDA`) | 42,119 / 42,631 (98.80%) | 5,545 / 6,798 (81.57%) |

The two methods give different totals. For example, [`run_cp`](src/bin/s3util/cli/cp.rs#L10) has several function entries at line 10, some with zero hits and others with 86. Coverage shows which code ran. It cannot establish whether tests checked the resulting data.

#### Ten checks of data protection

These checks used the compiled CLI, temporary files and a local server simulating S3. Each safeguard that held earned one point. The server recorded requests and controlled the timing of replacements and errors.

| Safeguard | Observed result | Point |
| --- | --- | ---: |
| Preserve a local source when upload fails | The server rejected the upload. [`mv`](src/bin/s3util/cli/mv.rs#L225-L252) exited 1 and kept the file. | 1 |
| Request deletion of the version read | When the server reported version `V1`, the [read](src/transfer/s3_to_local.rs#L49-L108) and [delete](src/storage/s3/mod.rs#L538-L557) requests both specified `V1`. | 1 |
| Keep the source after a verification warning | When the downloaded file did not match the server’s ETag, [`mv`](src/bin/s3util/cli/mv.rs#L240-L249) exited 1 without requesting deletion. | 1 |
| Respect a request to avoid overwriting an S3 object | [`cp --if-none-match`](src/storage/s3/upload_manager.rs#L2498-L2522) sent `If-None-Match: *`. The server rejected the write and the old object remained. | 1 |
| Request cleanup when a multipart upload fails | After the server rejected completion of a two-part upload from standard input, the CLI [requested an abort](src/storage/s3/upload_manager.rs#L1568-L1590) and exited 1. The supplied report records zero hits on lines 1587–1588. | 1 |
| Preview deletion without deleting | [`rm --dry-run`](src/bin/s3util/cli/rm.rs#L19-L36) exited 0 and sent no request. | 1 |
| Preserve an existing download after an ETag warning | [`cp`](src/bin/s3util/cli/cp.rs#L26-L37) exited 3. It [flagged the mismatch](src/storage/local/mod.rs#L243-L252) but still [replaced the old file](src/storage/local/mod.rs#L468-L490). | 0 |
| Preserve a replacement local file | The test replaced the local file after the server received the original bytes but before it acknowledged the upload. `mv` [removed the file by name](src/storage/local/mod.rs#L1175-L1186) and exited 0. | 0 |
| Preserve a replacement object without a version ID | The server selected the old data for download, then stored a replacement under the same key. `mv` [sent an unconditional delete](src/storage/s3/mod.rs#L538-L557), removed the replacement and exited 0. | 0 |
| Prevent a move onto the same object through two server names | The [self-move check](src/bin/s3util/cli/mv.rs#L44-L138) blocked identical endpoints. Using `localhost` and `127.0.0.1` for the same server and port, `mv --disable-tagging` wrote and then deleted the same unversioned object. It exited 0. | 0 |

#### Other limits that affect the result

- **Verification depends on the response.** With `--enable-additional-checksum`, a wrong SHA-256 checksum on the download caused exit 1 and left the old file intact. When only the preliminary metadata response carried that wrong checksum, the [single-part download](src/transfer/first_chunk.rs#L443-L465) succeeded with a matching ETag. For general-purpose buckets, an explicit custom endpoint [disables the default CRC64NVME upload checksum](src/config/args/common.rs#L1116-L1168).
- **Exit code 0 has several meanings.** [`cp --skip-existing`](src/bin/s3util/cli/cp.rs#L10-L24) returned 0 for an existing local file with different contents. It made no request. With [`mv --no-fail-on-verify-error`](src/bin/s3util/cli/mv.rs#L240-L282), the command requested deletion despite the ETag warning and exited 0.
- **Changes can be partial.** When the server refused deletion after a download, `mv` exited 1 with both copies present. [Bucket creation and tagging](src/bin/s3util/cli/create_bucket.rs#L101-L121) are also separate operations. A tagging failure leaves the bucket in place and returns 3. [Annotation synchronization](src/transfer/s3_to_s3.rs#L341-L465) can delete annotations found only at the destination.
- **A preview checks only some inputs.** In local dry runs, [`put-public-access-block`](src/bin/s3util/cli/put_public_access_block.rs#L34-L50) rejected an unknown field. [`put-bucket-policy`](src/bin/s3util/cli/put_bucket_policy.rs#L27-L42) accepted the text `not-json` because it reads the policy without parsing it. Neither sent a request.

#### Conclusion: can s3util be relied on?

**Yes for routine copies when you can keep the original and check the result. No for safeguarding the only copy of important data.** If another process can change the source, use `cp` to a new destination. Check that the copy matches the version you intend to keep before deleting anything. After a warning or error, inspect both locations because the destination may already have changed.

**Safety and correctness rating — 6/10.** Six of the ten safeguards above held. In three of the four failures, the command deleted data and reported success. The score reflects the selected checks and cannot predict the probability of data loss.

</details>

### AI assessment of safety and correctness (by Gemini)

<details>
<summary>Click to expand the full assessment</summary>

- **Assessor:** Gemini (Google)
- **Assessment Date:** 2026-12-25
- **Assessed Version:** `s3util-rs` `1.14.0` (branch `main`, commit `abbffcd`; `src/`, `tests/`, `build.rs`, `Cargo.toml`, `Cargo.lock`, `deny.toml`, `Dockerfile`, `.cargo/`, and `.github/workflows/` are identical to the `v1.14.0` tag commit `b883b6f`, dated 2026-12-25; only `README.md` changed since `b883b6f`). `lcov.info` is dated 2026-12-25 and reflects this source tree; `lcov.report` is not present in the repository.
- **Scope & Methodology:** Reanalyzed and written from scratch from the repository at `abbffcd`. Every tracked Rust file was read line-by-line in full without omission: all 174 files under `src/` (72,979 lines: 29,091 non-test lines and 43,888 `#[cfg(test)]` lines), all 64 `tests/cli_*.rs` files (12,295 lines), all 59 `tests/e2e_*.rs` files (80,541 lines), `tests/common/mod.rs` (2,045 lines), and `build.rs` (8 lines) — **299 Rust files (167,868 lines)** in total — plus `Cargo.toml`, `deny.toml`, `Dockerfile`, `.cargo/`, all 5 `.github/workflows/*.yml` files, `lcov.info`, and targeted crate queries in `Cargo.lock`. Full-file reading was partitioned across 15 disjoint audit passes covering 100% of tracked Rust files; key findings and `file:line` citations were then re-verified directly in source and tested against the compiled binary. On 2026-12-25 (macOS arm64, `rustc 1.101.0`), the following checks were executed locally:
  - `cargo fmt --all -- --check` (0 diffs)
  - `cargo clippy --all-targets --all-features -- -D warnings` (0 warnings)
  - `RUSTFLAGS="--cfg e2e_test" cargo clippy --all-targets --all-features -- -D warnings` (0 warnings)
  - `cargo deny -L error check` (`advisories ok, bans ok, licenses ok, sources ok`)
  - `cargo test --all-features --locked --offline` (**2,496 passed, 0 failed, 0 ignored** across 125 Rust test binaries and 1 doctest suite)
  - Local executions of `./target/debug/s3util` across 17 scenarios against a disposable local HTTP S3 stub server and controlled environment variables to observe real corruption, race, self-move, env-var, secret-redaction, panic, and JSON-config behaviors (marked *observed* below).
- **Limits of Evidence:** The 1,386 live-AWS e2e tests (`#![cfg(e2e_test)]`) were compiled (and linted with clippy) and read in full, not executed against AWS; their runtime execution is evidenced only by `lcov.info`, which records line and function hit counts rather than assertion outcomes and reflects an incomplete e2e run for v1.14.0. No fuzzing, Miri, sanitizers, formal verification, load/soak testing, Windows/Linux execution, or testing against non-AWS S3-compatible services was performed. Reading every line of code does not prove the absence of defects.

#### 1. Quantitative Metrics, Static Checks & Coverage Analysis

- **Codebase & Test Inventory:**
  - `src/`: 174 files, 72,979 lines (29,091 production lines + 43,888 test lines), 1,972 `#[test]` / `#[tokio::test]` annotations.
  - `tests/cli_*.rs`: 64 files, 12,295 lines, 534 test annotations (offline / local stub / CLI checks, with 7 network-sending exceptions noted in §5).
  - `tests/e2e_*.rs`: 59 files, 80,541 lines, 1,386 test annotations (1 `#[ignore]`d at `tests/e2e_mv.rs:673`), plus `tests/common/mod.rs` (2,045 lines).
  - Total test annotations: **3,892**. On macOS arm64, `cargo test --all-features --locked --offline` executed **2,496** of the 2,506 unit+CLI annotations with **0 failures and 0 ignored** (1,796 library + 166 binary + 534 CLI; the remaining 10 unit tests in `src/` are gated to Windows [8], Linux [1], or `e2e_test` [1]).
- **Coverage from `lcov.info` (combined unit + CLI + incomplete live-AWS e2e run, 2026-12-25):**
  - Across 169 recorded source files (52 files at 100% `LH/LF`): summary totals are **98.26% lines** (`LH/LF`: 44,435 / 45,224; 789 missed) and **96.70% functions** (`FNH/FNF`: 4,544 / 4,699; 155 missed).
  - Counting individual `DA:` line records yields **98.80%** (42,119 / 42,631; 512 zero-hit entries) overall, and **97.79%** (14,857 / 15,193; 336 zero-hit entries) when restricted to non-test production lines inside `src/`. Individual `FNDA:` records show hits on 5,545 / 6,798 entries (81.57%). `lcov.info` records no branch (`BRF:0`, `BRH:0`) or region coverage, includes inline `#[cfg(test)]` code inside `src/`, and does not separate unit/CLI runs from e2e runs.
  - Five `src/` files are absent from `lcov.info`: four module-declaration-only files (`src/lib.rs`, `src/input/mod.rs`, `src/output/mod.rs`, `src/config/args/value_parser/mod.rs`) and `src/config/args/tests.rs`.
  - Subsystem breakdown (`LH/LF`, `FNH/FNF`):

| Subsystem | Files | Lines (`LH/LF`) | Line % | Missed | Functions (`FNH/FNF`) | Func % |
|---|---:|---:|---:|---:|---:|---:|
| `src/storage/checksum/` | 11 | 1,171 / 1,171 | 100.00% | 0 | 141 / 141 | 100.00% |
| `src/types/` | 6 | 1,385 / 1,388 | 99.78% | 3 | 174 / 175 | 99.43% |
| `src/output/` | 1 | 4,069 / 4,079 | 99.75% | 10 | 229 / 229 | 100.00% |
| `src/input/` | 1 | 3,007 / 3,015 | 99.73% | 8 | 253 / 256 | 98.83% |
| `src/transfer/` | 8 | 8,189 / 8,244 | 99.33% | 55 | 987 / 994 | 99.30% |
| `src/storage/` (verify, annotation, part_reader, mod) | 5 | 3,009 / 3,032 | 99.24% | 23 | 271 / 285 | 95.09% |
| `src/storage/s3/` | 4 | 8,844 / 9,064 | 97.57% | 220 | 893 / 933 | 95.71% |
| `src/config/` | 70 | 6,347 / 6,543 | 97.00% | 196 | 827 / 880 | 93.98% |
| `src/storage/local/` | 2 | 2,802 / 2,890 | 96.96% | 88 | 262 / 266 | 98.50% |
| `src/bin/` | 61 | 5,612 / 5,798 | 96.79% | 186 | 507 / 540 | 93.89% |

  - **Incomplete e2e coverage in `lcov.info`:** Unlike a full e2e run, `lcov.info` for v1.14.0 records **zero hits** on the live-AWS success paths of `src/bin/s3util/cli/rm.rs:37-43`, `rename.rs:44-49,54-56`, `restore_object.rs:62-76`, `put_object_tagging.rs:48-54`, `get_object_tagging.rs:38-56`, and `delete_object_tagging.rs:33-39`, as well as the `NotFound` paths of `put_object_annotation.rs:102-110`. Other notable zero-hit (`DA:*,0`) production lines include 55 lines in `src/storage/s3/upload_manager.rs` (including auto-chunksize single-part upload `:614-618`, system/user metadata override paths `:646,650,734-799`, multipart loop cancellation `:1122`, streaming abort on complete error `:1587-1588`, and `--disable-payload-signing` multipart `:1811-1816,2147-2152`), 23 lines in `src/storage/local/mod.rs` (whole-file ETag under `--auto-chunksize` `:166-172,183-189` and unreachable dead branch `:219-223`), 24 lines in `src/storage/local/fs_util.rs` (permission/group fallback paths `:56-61,154-162,207-227`), 3 lines in `src/transfer/s3_to_stdio.rs:896,958,1012`, `src/storage/e_tag_verify.rs:188`, and `src/bin/s3util/cli/mv.rs:130` (unparseable endpoint URL fallback). Active ETag/checksum comparison statements, `mv` deletion gates, and `--dry-run` short-circuits all recorded hits.

#### 2. Transfer Integrity, Default CRC64NVME & Data Safety

**Verified behaviors:**
- All five transfer directions (`local→S3`, `S3→local`, `S3→S3`, `stdin→S3`, `S3→stdout`) implement ETag and additional-checksum verification across 10 algorithms (`CRC32`, `CRC32C`, `CRC64NVME`, `SHA1`, `SHA256`, `SHA512`, `MD5`, `XXHASH64`, `XXHASH3`, `XXHASH128`; `src/storage/checksum/mod.rs:39-75`).
- `cp` and `mv` enable full-object `CRC64NVME` by default for general-purpose Amazon S3 buckets (`src/config/args/common.rs:1106-1171`), and disable that default automatically when `--disable-default-checksum`, `--source/target-endpoint-url`, `AWS_ENDPOINT_URL`, `AWS_ENDPOINT_URL_S3`, or a profile `endpoint_url` is configured (`src/config/mod.rs:84-142`, `src/storage/s3/client_builder.rs:47-59`).
- Uploads send `Content-MD5` (unless `--disable-content-md5-header`, Express One Zone, or `--server-side-copy`) and per-part/single-part checksum headers so S3 validates data in transit (`src/storage/s3/upload_manager.rs:465-508,1311-1345,2327-2352`).
- Local/stdin→S3 ETag or additional-checksum mismatches return hard errors (exit 1; `upload_manager.rs:1034-1042,2765-2778`). Full-object additional-checksum mismatches return hard errors in every direction (`upload_manager.rs:2766-2778`, `src/storage/local/mod.rs:340-350`, `src/transfer/s3_to_stdio.rs:434-444,1181-1190`); *observed*: a tampered S3→local download with `CRC64NVME` exited **1** and left the existing destination file untouched.
- Downloads to local files write to a `0600` sibling temporary file (`src/storage/local/fs_util.rs:108-123`) and atomically rename via `persist_temp_file` (`:144-166`). Hard errors (including premature HTTP truncation and mid-multipart ETag change; *observed*: both exited **1**) drop the temporary file before rename.
- `s3_to_s3`, `s3_to_local`, and parallel `s3_to_stdio` pin reads to the `version_id` observed by the initial `HeadObject` (`s3_to_s3.rs:82-85`, `s3_to_local.rs:60-63`, `s3_to_stdio.rs:729-732`). Unversioned ranged GETs enforce `check_source_e_tag_unchanged` (`src/storage/mod.rs:220-234`, *observed* exit 1), and `--server-side-copy` passes `copy_source_if_match`. Pre-flight and streaming multipart uploads enforce S3's 10,000-part limit before part 10,001 (`upload_manager.rs:356-373,1691-1720`).

**Verified defects, gaps, and design trade-offs:**
1. **Silent unverified transfers (`exit 0`, no warning; *observed*):** When ETag verification does not apply (SSE-KMS, DSSE-KMS, SSE-C, or Express One Zone) AND no comparable checksum applies (an S3 source with no checksum or only a composite checksum, an S3→S3 source with a non-CRC64NVME checksum under default mode, a custom endpoint, or `--disable-default-checksum`), `s3util` finishes with exit `0` and empty stderr. *Observed*: a tampered single-part SSE-KMS download with no checksum exited **0** with empty stderr and overwrote the existing destination file; under `mv`, it exited **0**, wrote the corrupted bytes, and **deleted the source object**. Three additional silent-skip paths exist in code:
   - In `src/storage/s3/upload_manager.rs:2689`, when `source_checksum` is `Some` and the target response omits `target_checksum` (`None`), `validate_checksum` silently returns `Ok(())` (*observed*: exit **0**, empty stderr).
   - In `src/transfer/first_chunk.rs:353-358`: on ranged transfers, if the secondary `head_object` in `get_final_checksum` fails, it logs a warning without setting warning status and returns `None` (in `s3_to_s3.rs:217`, `final_checksum.clone().or(source_additional_checksum_raw)` then falls back to the range-scoped first-chunk checksum rather than the whole-object checksum).
   - In `src/transfer/first_chunk.rs:370-394` & `src/types/mod.rs:267-345`: on `s3_to_local`/`s3_to_stdio`, if a source object carries both a composite checksum (e.g. `SHA256` `-N`) and an S3-auto-added full-object `CRC64NVME`, `detect_additional_checksum*` selects the composite checksum first (CRC64NVME is ranked last) and `checksum_to_verify` discards it under default mode without falling back to the `CRC64NVME` present on the same response.
2. **Warning-level verification failures (`exit 3`) still persist and overwrite destination data (*observed*):** On `S3→local`, all ETag mismatches (including single-part MD5 mismatches) and all composite (`-N`) additional-checksum mismatches log a warning, set exit `3`, and return `Ok(())` (`src/storage/local/mod.rs:220-252,352-363`), after which `persist_temp_file` (`local/mod.rs:488,877`) **overwrites any existing destination file** — contradicting comments at `local/mod.rs:467-470,855-858`. *Observed*: a tampered single-part download exited **3** and replaced an existing local file with corrupted bytes. Likewise, `S3→S3` ETag mismatches (even between two single-part MD5 ETags, `upload_manager.rs:1034-1055`) and `--auto-chunksize` composite checksum mismatches (`upload_manager.rs:2727-2730,2765-2791`) warn and leave the target object in place; uploads failing post-complete verification (exit 1) also leave the committed object in S3.
3. **`--disable-multipart-verify` suppresses full-object checksum mismatches on multipart sources (*observed*, `src/storage/s3/upload_manager.rs:2700-2715`):** The guard `source_remote_storage && is_multipart_upload_e_tag(source_e_tag) && self.config.disable_multipart_verify` executes *before* checking `is_full_object_checksum`. *Observed*: an S3→S3 copy of a multipart source whose full-object `CRC64NVME` mismatched failed with exit **1** normally, but exited **0** with empty stderr when `--disable-multipart-verify` was added.
4. **Application-level length checks skipped on single-part downloads when ETag does not apply:** In `src/storage/local/mod.rs:146-276`, `else if source_content_length != target_content_length` (`:267`) runs only when `disable_etag_verify || source_express_onezone_storage`. When ETag verification is enabled but `verify_e_tag` returns `None` (SSE-KMS, DSSE-KMS, SSE-C, missing ETag, or `--disable-multipart-verify`), `put_object_single_part` relies solely on HTTP framing (which caught mid-body TCP close in *observed* testing, exit 1) with no application-level size check. `s3_to_stdio.rs:173-342` (`transfer_serial`) similarly never inspects `get_object_output.content_length()`.
5. **Composite checksum defects on downloads:**
   - On `S3→local` without `--auto-chunksize`, `src/storage/local/mod.rs:301-333` sets `parts = vec![source_content_length as i64]` (`:307`) instead of chunking by `multipart_chunksize`, producing a 1-part composite (`...-1`) and guaranteeing a mismatch warning on multi-part composite sources.
   - On `S3→stdout`, `src/transfer/s3_to_stdio.rs:207,711` passes `config.full_object_checksum` instead of `!checksum_is_multipart` into `AdditionalChecksum::new` (guaranteeing a mismatch if `--full-object-checksum` is combined with a composite CRC32/CRC32C source), and `:725` gates `--auto-chunksize` part lookup solely on `is_multipart_upload_e_tag` rather than also checking `checksum_is_multipart`.
6. **No durability sync (`fsync`/`sync_all`) on local writes & post-rename mtime race:** Neither `src/storage/local/mod.rs`, `src/storage/local/fs_util.rs`, nor `src/bin/s3util/cli/get_object_annotation.rs` calls `sync_all()` / `sync_data()`. Power loss immediately after exit `0` (including after `mv` deletes the source) can lose the newly written file. `set_last_modified_for_path` runs by path *after* `persist_temp_file` (`local/mod.rs:490,879`), which follows symlinks if the destination is concurrently replaced; `fs_util::get_file_size`/`get_last_modified` (`fs_util.rs:13-21`) use `File::open` rather than `metadata()`, blocking on Unix FIFOs; and `persist_temp_file` replaces a symlink or FIFO destination with a regular file.
7. **Stdio streaming boundaries & memory allocation:** `s3_to_stdio` writes and flushes bytes to stdout before verification runs (`s3_to_stdio.rs:264-342,996-1086`). `stdio_to_s3.rs:24` eagerly allocates `Vec::with_capacity(multipart_threshold)` (up to 5 GiB) before reading stdin; `upload_stream` computes synthetic ETag part count via `calculate_parts_count(total_size as i64)` (`upload_manager.rs:1601`, which produces `0` instead of `parts.len()` if `total_size < multipart_threshold`), drops `version_id` from `CompleteMultipartUploadOutput` (`:1643-1645`), and trusts clean EOF after a 100 ms grace period (`src/types/token.rs:9-23`). Multipart loops allocate part buffers before acquiring `parallel_upload_semaphore` (`upload_manager.rs:1166-1199,1693-1758,1970-2003`; `local/mod.rs:637-651`, where parts >= 2 temporarily hold ~2× `chunksize` each). Under `--auto-chunksize` on non-server-side paths, chunk buffers scale to the source's largest part size (up to 5 GiB per worker).
8. **Cancellation, abort & detached-task gaps:**
   - Three error paths in `upload_stream` silently discard `abort_multipart_upload` errors (`let _ = ...`, `upload_manager.rs:1533,1558,1587`).
   - Cancellation is not polled inside `singlepart_upload` (`upload_manager.rs:2285-2595`), during semaphore permit waits (`upload_manager.rs:1192-1199,1751-1758,1996-2003`), after stdin EOF in `upload_parts_stream` (`:1880`), inside `put_object_single_part` for transfers smaller than `multipart_chunksize` (`local/mod.rs:444-454`), inside `sync_object_annotations` (`s3_to_s3.rs:341-465`), or inside `s3_to_stdio` body/write/rate-limit awaits (`s3_to_stdio.rs:253-267,594,619`).
   - Dropping `FuturesUnordered<JoinHandle<_>>` on error/cancellation in `local/mod.rs:605-827` and `s3_to_s3.rs:363-429` detaches remaining spawned tasks instead of aborting them.
   - `main.rs:27-29` calls `runtime.shutdown_background()` only when Ctrl-C was received; on a non-SIGINT error during `stdin→S3`, dropping the Tokio runtime waits until the upstream writer closes stdin.
9. **S3 storage, client-builder & annotation-sync bugs:**
   - `src/storage/s3/client_builder.rs:208-234`: `AWS_REGION` / `AWS_DEFAULT_REGION` are ignored when using static credentials (`--*-access-key`) or a named `--*-profile` (contradicting the `create-bucket` help text at `src/config/args/mod.rs:148-150` and `src/storage/s3/api.rs:661-662`). Ambient `~/.aws/config` settings (including `s3.addressing_style = path`) still load for static-key and `--*-no-sign-request` clients (`:116-130,163-165,219-233`), and `resolve_force_path_style` (`:103-107,326-328`) excludes `arn:`, `-s3alias`, and `--ol-s3`, but does **not** exclude Express One Zone `--x-s3` / `--xa-s3` buckets/access points.
   - `src/storage/s3/mod.rs:352-369` (`get_object_parts_attributes`): an empty `parts()` on a second or later page executes `return Ok(vec![])`, discarding all previously collected parts; omitted `is_truncated()` panics at `:361`; `is_truncated == true` with `next_part_number_marker == None` loops indefinitely.
   - `src/storage/s3/mod.rs:401` (`put_object`) unconditionally unwraps `object_checksum.as_ref().unwrap()` despite checking `if object_checksum.is_some()` four lines later (`:405`); `generate_copy_source_key` (`:816`) interpolates `version_id` without URL-encoding; `remove_s3_prefix` (`:828`) uses `replacen(..., 1)` instead of `strip_prefix`.
   - `src/storage/s3/mod.rs:646-755,858-886` (`copy_object_annotation`): prioritizes `Crc64Nvme` ahead of `Crc32`/`Crc32C`/`Xxhash*` (inconsistent with `types/mod.rs:267-345`), forwards all 10 `checksum_*` headers simultaneously, ignores `--disable-content-md5-header` and `--disable-etag-verify`/`--disable-check-annotation-etag`, and treats `None == None` ETags as matching (`:730`); `s3_to_s3.rs:268` passes HEAD `source_version_id` instead of `effective_version_id` to `sync_object_annotations`, which ignores `acquire_owned()` errors (`:401,446`) and has no Express One Zone guard.
   - `src/storage/checksum/crc32_c.rs:32-44`: calling `finalize()` without `update()` returns `"AAAAAA=="` without pushing `[0,0,0,0]` into `total_hash` (masked in `part_reader.rs:21-24` by `consume(&[])`).
   - `--disable-content-md5-header` also disables ETag verification on `S3→S3` and `--server-side-copy` (`upload_manager.rs:942-947,2558-2561`), `local_to_s3.rs:120` passes `target_key` instead of `source_key` into `build_object_checksum`, and Express One Zone's default checksum is independent of `--disable-default-checksum` (`common.rs:1128-1168`).

#### 3. Destructive Operations, CLI Validation & Configuration Parsing

**Verified behaviors:**
- `src/config/args/mod.rs:150-326` defines **52 subcommands**: 32 mutating (all 32 expose `--dry-run`) and 20 non-mutating (none expose `--dry-run`). Every command operates on a single object or single bucket (no recursive, wildcard, or batch operations). No command prompts for confirmation.
- Every mutating subcommand short-circuits before any mutating S3 API call or local write under `--dry-run`. Three read-only calls still execute under `--dry-run`: `cp --skip-existing` (`HeadObject`, *observed* at `src/bin/s3util/cli/cp.rs:11-24,43-69`), `create-bucket --if-not-exists` (`HeadBucket`, `create_bucket.rs:51-59`), and `cp`/`mv --enable-sync-object-annotations` (`ListObjectAnnotations`, `cli/mod.rs:367-372`).
- `mv` (`src/bin/s3util/cli/mv.rs:225-279`) gates source deletion behind four sequential checks (observed cancellation, copy `Ok`, no warning unless `--no-fail-on-verify-error`, defensive cancellation re-check). On versioned S3 buckets, `mv` deletes the specific version ID it copied (`mv.rs:251,271` — permanently removing that version rather than creating a delete marker).
- **v1.14.0 improvements verified:**
  - `check_not_self_move` (`src/bin/s3util/cli/mv.rs:44-223`) now parses URLs via `Url::parse` (normalizing case, default port, and trailing slashes), recognizes 7 AWS partitions and EC2/ELB customer hosts, and rejects empty `--source-version-id ""` and `"null"`. *Observed*: both trailing-slash endpoint mismatches (exit **1**, 0 requests) and `--source-version-id ""` (exit **2**, 0 requests) are now blocked with the source intact.
  - `src/config/args/removed_env.rs` removes env bindings from **65** non-infrastructure options (16 dropped in v1.13.0 + 49 dropped in v1.14.0, including `SOURCE_VERSION_ID`, `SKIP_EXISTING`, `DISABLE_ETAG_VERIFY`, `NO_FAIL_ON_VERIFY_ERROR`, `AUTO_COMPLETE_SHELL`, and all `*_CONFIGURATION` positionals) and explicitly rejects them with exit **2** without echoing values (`main.rs:62-70`; *observed*: `SOURCE_VERSION_ID=v1 s3util rm s3://b/k` exited **2** naming the variable).
- `create-bucket --tagging` probes `HeadBucket` first and exits 1 if the bucket exists or if the probe fails (`create_bucket.rs:51-86`).
- All 57 JSON input structs in `src/input/json.rs` carry `#[serde(deny_unknown_fields)]`, rejecting misspelled keys. All 20 output serializers in `src/output/json.rs` cover 100% of `aws-sdk-s3 1.166.0` output fields (omitting only the streamed `annotation_payload` body) and pass unknown enums verbatim via `.as_str()`.
- HTTP 403 (`AccessDenied`/`Forbidden`) is classified as `Other` (exit 1), never `NotFound` (exit 4) (`src/storage/s3/api.rs:250-288,356-364,623-641`).

**Verified defects and operational hazards:**
1. **Concurrent modification (TOCTOU) on `mv` and `--skip-existing` (*observed*):** `mv` deletes local files by path (`mv.rs:271`, `local/mod.rs:1175-1187`) and unversioned S3 objects by key alone (`storage/s3/mod.rs:538-567`), without re-checking source identity or ETag before deleting. *Observed*: (a) replacing a local file after `PUT` read it caused `mv` to exit **0** and **delete the newer replacement** whose bytes were never uploaded; (b) replacing an unversioned S3 object after `GET` and before `DELETE` caused `mv` to exit **0** and **delete the newer S3 object**. Likewise, `cp --skip-existing` probes existence before an unconditional write (`cp.rs:11-24`).
2. **Remaining `mv` self-move guard bypasses (*observed*):** `check_not_self_move` (`mv.rs:44-223`) still cannot detect two host names for one custom endpoint (`http://localhost:<port>` vs `http://127.0.0.1:<port>`), EC2/ELB customer-host aliases, one bucket addressed by name vs access-point alias/ARN (`mv.rs:57`), or a virtual-hosted standard-AWS bucket whose name starts with `us-gov-` (`mv.rs:171-180`). *Observed*: `mv` using `http://127.0.0.1:<port>` as source and `http://localhost:<port>` as target bypassed the guard, executed `HEAD`→`GET`→`PUT`→`DELETE`, **deleted the sole copy**, and exited **0** with empty stderr. With `--no-fail-on-verify-error`, `mv` deletes the source and exits **0** (not 3) after a warning (`mv.rs:237-274`). Also, `mv` does not copy object annotations unless `--enable-sync-object-annotations` is passed (except single-part `--server-side-copy`), and does not preserve ACLs, Object Lock settings, or (on download) tags/metadata.
3. **`null` and omitted fields in JSON configuration files weaken protections or broaden destructive scope (*observed*, `src/input/json.rs`):**
   - `PublicAccessBlockConfigurationJson::into_sdk` (`input/json.rs:911-918`) coerces both omitted and `null` booleans to `false`. *Observed*: `{"BlockPublicAcls": null}` sent `<BlockPublicAcls>false</BlockPublicAcls>` and `false` for all 4 protection flags.
   - `LifecycleRuleFilterJson` (`:82-88,206-230`) and `ReplicationRuleFilterJson` (`:1465-1470,1652-1677`) treat `null` as absent. *Observed*: `{"Filter": {"Prefix": null}}` sent an empty `<Filter></Filter>`, which S3 applies to **every object in the bucket** (including for `Expiration`). Similar `null` broadening occurs in replication `Not`/`And` exclusions, notification key filters, encryption `KMSMasterKeyID`/`BlockedEncryptionTypes`, website `Condition`/`Protocol`, and `{"LoggingEnabled": null}`.
   - `put-bucket-policy` sends input verbatim without local JSON parsing; the 9 `put_bucket_*` handlers read files/stdin with unbounded `read_to_string`; `ReplicationTimeJson::Time` (`:1567`) is required on input even though `output/json.rs:1555-1565` omits it when absent.
4. **Remaining environment variable nuances (*observed*):**
   - **39** infrastructure/encryption/logging env vars remain active on `CommonTransferArgs` (`common.rs`), **20** on `CommonClientArgs` (`common_client.rs`), **17** on `RenameArgs` (`rename.rs`), and **3** (`SOURCE_SSE_C*`) on `HeadObjectArgs` (`head_object.rs`), including `TARGET_ENDPOINT_URL`, `TARGET_PROFILE`, `STORAGE_CLASS`, and `SSE_KMS_KEY_ID` (the last two can cause unrelated transfers to fail validation when set in the environment).
   - Because `check_removed_env_vars` runs *after* clap argument parsing (`main.rs:58-70`), relying on a removed env var for a required positional argument (e.g. `POLICY=/tmp/x s3util put-bucket-policy s3://b`) fails with a generic missing-argument error rather than the `"no longer supported"` message (*observed*).
   - `RUST_LOG=off` (without `--aws-sdk-tracing`) suppresses all runtime tracing output, including errors and `[dry-run]` messages, while preserving exit codes (*observed*: failing `rm` exited **1** with empty stderr).
5. **Argument validation, `presign`, partial-failure & signal edge cases:**
   - `presign --target-no-sign-request` is accepted without error and prints an **unsigned URL with no signature or expiry** (`exit 0`; *observed*: `https://s3.us-east-1.amazonaws.com/b/k?x-id=GetObject`).
   - `src/config/args/value_parser/tagging.rs:6` uses an unanchored/optional-delimiter regex that accepts missing `&` (`"a=bc=d"`), leading `&` (`"&k=v"`), duplicate tag keys, and invalid `%ZZ` escapes; `restore_object.rs:31-33` performs no bounds check on `--days` (accepting `<= 0`); `head_object.rs:27-37` does not validate or couple its SSE-C flags; `value_parser/sse.rs:25` lists KMS variants in the SSE-C error message; 49 thin-wrapper subcommands validate S3 paths/annotation names in runtime handlers and exit **1** rather than **2**; `rename` exits **1** (not 4) on missing bucket/key (`rename.rs:51-56`).
   - No rollback on partial failures: `create-bucket --tagging` leaves an untagged bucket if tagging fails (exit 3); `put-object-annotation` leaves the stored annotation on CRC64NVME mismatch (exit 1); `get-object-annotation` performs its post-write disk check *after* atomic rename (`get_object_annotation.rs:175,325-343`, leaving a failed file in place with exit 1) and exits **0** with a warning when neither ETag nor additional checksum applies (`:299-304`); `list-object-annotations` makes a single request capped at 1,000 results (`api.rs:578`).
   - **Signals:** Ctrl-C handling (exit 130) is installed only for `cp` and `mv` (`cli/mod.rs:177`); **SIGTERM is not handled** anywhere (leaving temporary files and incomplete multipart uploads uncleaned on termination).

#### 4. Panic Paths, Arithmetic Safety, Credentials & Supply Chain

- **`unsafe` code:** **0** occurrences in production code; **5** occurrences in `#[cfg(test)]` modules (`src/bin/s3util/tracing_init/mod.rs:136,172` and `src/storage/s3/client_builder.rs:394,403,404`) calling `std::env::set_var`/`remove_var` without mutex synchronization across parallel test threads. No `#![forbid(unsafe_code)]` is set (`src/lib.rs:1-8`, whose line 1 doc comment still refers to `s7cmd`).
- **Panic paths & integer arithmetic:** Non-test code in `src/` contains **213** `.unwrap()` and **14** `.expect()` calls (plus `panic!()`/`unimplemented!()` sites). Several unwrap S3 response fields that Amazon S3 normally populates but a non-AWS or malformed server can omit:
  - *Observed*: a `CreateMultipartUpload` response omitting `<UploadId>` panicked (**exit 101**) at `src/storage/s3/upload_manager.rs:831`.
  - Additional response/metadata unwraps: `upload_manager.rs:548,596-601,666,976,1094,1233,1535,1644,1927,1961-1967,2026` (plus unchecked `ObjectPart.size() as usize` at `:1961-1975`, where `0` underflows `offset + 0 - 1` at `:2017`); `src/storage/s3/mod.rs:288,312,361,395,401,658`; `src/storage/local/mod.rs:158,304,317,326,386,408,534,564` (plus server-controlled `i64 as usize` passed to `Vec::with_capacity` at `:564-566,716-726`); `src/storage/mod.rs:399-476,517-587`; `src/transfer/first_chunk.rs:75,223,275,448`; `src/transfer/s3_to_stdio.rs:803` (`p.size().unwrap() as u64`, where `0` underflows `:935`).
  - Non-UTF-8 Unix filenames panic inside `debug!` logs via `path.to_str().unwrap()` (`src/storage/e_tag_verify.rs:99,136,198,211`, `src/storage/additional_checksum_verify.rs:37,80,95,104,128,168,183,192,210,228,256,271`) and `src/storage/local/fs_util.rs:312` (`:318` also panics on empty path `""`).
  - `src/types/async_callback.rs:66-70` calls `tokio::task::block_in_place` inside `poll_read` (panics on a `current_thread` runtime); `src/types/mod.rs:377,428` and `src/storage/checksum/mod.rs:73` panic on unknown `ChecksumAlgorithm` variants; `src/types/filter_message.rs:14` panics on unknown filter names.
  - Release profiles (`Cargo.toml:99-111`) do not enable `overflow-checks = true`, and `release-min-size` (used for Linux musl release binaries in `.github/workflows/cd.yml:100,194`) sets `panic = "abort"`, which bypasses `Drop` cleanup (`NamedTempFile`, `ZeroizeOnDrop`).
- **Secrets & TLS:**
  - `AccessKeys`, `SseKmsKeyId`, and `SseCustomerKey` (`src/types/mod.rs:476-523`) derive `Zeroize` + `ZeroizeOnDrop` and redact secrets as `"** redacted **"` in `Debug`. All credential and SSE-C CLI flags set `hide_env_values = true` (`src/config/args/tests.rs:2079-2100`; `sse_kms_key_id` at `common.rs:372` does not). *Observed*: at `-vvv --aws-sdk-tracing`, dummy secret access key, session token, and SSE-C key did **not** appear in stdout or stderr (the access key ID did).
  - Unzeroized `String` copies of secrets exist in `src/bin/s3util/cli/cp.rs:55` (`--skip-existing`), `src/bin/s3util/cli/head_object.rs:32` (into `api::HeadObjectOpts` at `api.rs:234`), `client_builder.rs:177-185` (into SDK `Credentials`), `upload_manager.rs:1133-1143,1737-1739,1949-1958`, and `Debug`-derived args structs (`CommonTransferArgs`, `CommonClientArgs`, `HeadObjectArgs`, `RenameArgs`). Secrets passed as CLI flags are also visible to local users via process listings.
  - TLS uses `rustls 0.23.49` with `aws-lc-rs 1.20.0` via `aws-sdk-s3 1.166.0` (`default-https-client`); `openssl-sys` and `native-tls` are absent from `Cargo.lock`, `openssl-sys` is banned in `deny.toml:36-38`, and no TLS certificate-verification bypass exists. Plaintext `http://` endpoint URLs are accepted without warning (*observed*). Environments without readable OS CA certificates panic during SDK client construction (`TrustStore configured to enable native roots but no valid root certificates parsed!`; *observed* inside sandbox; `Dockerfile:9` installs `ca-certificates`).
- **Supply chain & CI/CD:**
  - `cargo deny -L error check` passed on 2026-12-25 (`advisories.ignore = []`, crates.io-only sources, `deny.toml:10,42-45`), and runs per push/PR (`ci.yml`) and daily at 01:34 UTC (`cargo-deny.yml`). `.cargo/min-publish-age.toml` sets `global-min-publish-age = "3 days"`.
  - `ci.yml` runs debug-profile `cargo build` and `cargo test` across 7 targets (Linux x86_64/aarch64 glibc & musl, Windows x86_64/aarch64, macOS aarch64), plus `cargo fmt --all --check` and `cargo clippy -- -D warnings`. CI does not compile `--cfg e2e_test`, does not test `release` or `release-min-size` binaries, and omits `--all-features --all-targets` from its blocking clippy job.
  - `cd.yml` builds with `--locked`, attaches build-provenance attestations (`actions/attest-build-provenance@v4`), and publishes to crates.io via OIDC (`rust-lang/crates-io-auth-action@v1`), but runs no tests, lints, or `cargo deny`, does not gate on CI status, and pins GitHub Actions by mutable tag rather than commit SHA.

#### 5. Test Suite Structure & Limitations

- **Offline vs. live network boundaries:** 7 tests in 4 `tests/cli_*.rs` files whose headers claim no AWS credentials or network access execute mutating subcommands without `--dry-run` or an endpoint override (`tests/cli_create_bucket.rs:70-92`, `tests/cli_put_bucket_versioning.rs:73-98`, `tests/cli_put_bucket_accelerate_configuration.rs:66-78,123-135`, `tests/cli_put_bucket_request_payment.rs:62-71,116-128`), 6 of them targeting `s3://example` with ambient credentials and asserting only `code != Some(2)` while ignoring `ok`.
- **No live-AWS byte-corruption tests:** Across all 1,386 e2e tests, **zero** tests inject corrupted bytes or tampered payloads; every negative verification e2e test triggers mismatches exclusively via differing chunk layouts or differing algorithms. Real mismatch detection on identical layouts is tested only at the unit level and against local HTTP stub servers (`tests/cli_additional_checksum_upload.rs`, `tests/cli_stub_server.rs`).
- **In-process vs. binary execution & default-checksum coverage in e2e:** **1,104 of 1,386 e2e tests (79.7%)** call library functions in-process (`cp_test_data*`), bypassing `main.rs`, CLI exit-code mapping, progress rendering, and OS pipes; **282 (20.3%)** invoke the `s3util` binary. **1,058 of 1,386 e2e tests** pass `--disable-default-checksum`. `tests/e2e_default_checksum.rs` (13 tests) covers default `CRC64NVME` on basic paths, but has zero tests for SSE-KMS, SSE-C, Express One Zone, custom endpoint suppression (despite the comment at `:515`), or multipart S3→S3/S3→local/stdio; `local_to_s3_disable_default_checksum_stores_no_crc64nvme` (`:122-149`) never calls `head_object` to confirm no `CRC64NVME` was stored.
- **Payload uniformity & size limits:** Nearly all multipart e2e tests use all-zero buffers (`tests/common/mod.rs:978-990,1244-1249`) or a single 1,024-byte seed tiled identically across every 5 MiB/8 MiB chunk (`common/mod.rs:1253-1298`), where swapping full parts produces identical bytes and composite hashes (defeating the part-ordering claim in `tests/e2e_stdio_integrity_check.rs:1149-1201`). Only 2 tests (`tests/e2e_stdio_integrity_check.rs:4349-4430,5905-5980`, 200 MiB) use non-repeating PRNG data. No non-stdio e2e test exceeds `30 MiB + 1 B` (`tests/e2e_multipart_integrity_check_30mb_file_8mb_chunk.rs`).
- **Specific test defects:**
  - `tests/e2e_progress.rs` (all 3 tests) calls `cp_test_data` in-process, which never runs the binary's progress indicator, so progress rendering is not exercised there.
  - `tests/e2e_cancel_test.rs:19-74` contains zero assertions; `e2e_cancel_test.rs:51,133,272`, `tests/e2e_stdio.rs:30,72`, and `tests/e2e_mv.rs:777` wrap assertions inside `if let Ok(...)` so spawn failures pass vacuously.
  - `tests/common/mod.rs:344-354` (`is_bucket_exist`) and `:514-534` (`is_object_exist`) return `true` for any non-404 service error (including 400/403/5xx), masking the unauthenticated `HeadObject` 400 error on SSE-C objects in `tests/e2e_stdio_sse.rs:187`.
  - `tests/e2e_public_access_block.rs:38-45` (all-`true` PAB) and `tests/e2e_bucket_encryption.rs:38-47` (`AES256`) match AWS S3's post-2023 bucket defaults and cannot detect a no-op `put`. `tests/e2e_bucket_replication.rs` has no happy-path round-trip. `tests/e2e_head_object.rs:121-140` tests a nonexistent bucket rather than a missing key. `tests/e2e_s3_to_local.rs:2580-2648` claims to test `..` key traversal while uploading `"safe_name.dat"`.
  - 1 e2e test is `#[ignore]`d (`tests/e2e_mv.rs:673`, and cannot trigger `AccessDenied` as written because it uses `"s3util-e2e-test"` on a newly created bucket without applying a Deny-DeleteObject policy), and 6 e2e tests silently return early and pass when optional env vars are unset (`tests/e2e_s3_to_s3.rs:6288,6337`, `tests/e2e_create_delete_bucket.rs:117`, `tests/e2e_express_one_zone.rs:568-574` gating `:581,623,662`).
  - All 6 SIGINT process tests in `tests/cli_sigint_exit_code.rs` are Unix-only (`#[cfg(target_family = "unix")]`), leaving Windows Ctrl-C untested.
  - **Documentation mismatches observed in code/tests:** `README.md` states `get-bucket-encryption` exits `4` when unconfigured, whereas `tests/e2e_bucket_encryption.rs:112-115,170-210` expects exit `0` (AWS default `AES256`); `README.md` states `--dry-run` does not check AWS-side state, while `cp --dry-run --skip-existing` issues a live `HeadObject` (*observed*); `README.md` implies `mv` without `--source-version-id` creates a delete marker on versioned buckets, whereas `mv.rs:251,271` permanently deletes the copied version; `README.md` says `s3:GetObject` covers `GetObjectAttributes` (AWS requires `s3:GetObjectAttributes`).

#### Conclusion: can s3util be relied on?

**Rating: 7/10.** This is an assessor's qualitative judgment grounded in the full-source audit, coverage data, and local behavioral experiments above — not a statistical failure probability.

**In plain language (for non-engineers):** `s3util` copies, moves, inspects, or changes settings for one Amazon S3 file or bucket at a time. Across a full line-by-line review of all 299 Rust files in v1.14.0, no defect was found where the program detects a checksum or ETag mismatch and still exits with clean success (`0`) unless the user explicitly passed an opt-out flag, nor any path where `mv` deletes the original file after a failed, warning-flagged, or Ctrl-C-cancelled copy (without `--no-fail-on-verify-error`). Production code has zero `unsafe` blocks, uses modern Rust TLS with zero known dependency advisories on 2026-12-25, verifies Amazon S3 transfers with `CRC64NVME` by default, and passes all 2,496 local tests. Version 1.14.0 also fixed two concrete safety hazards present in v1.13.0: 65 generic environment variables are now rejected with exit `2` instead of silently changing command behavior, and the `mv` self-move check now catches trailing-slash URL differences and empty `--source-version-id ""`.

However, the audit and direct local experiments still show **five concrete situations where data can be corrupted, overwritten, or lost without warning**:

1. **Moving a file (`mv`) can destroy data if anything else modifies it, or if two host/bucket aliases point to the same object (*observed*).** Because `mv` copies first and deletes in a separate step without re-checking the original, updating a local file or unversioned S3 object right after the copy causes `mv` to delete the newer version and exit `0`. Moving an unversioned S3 object onto itself via `localhost` and `127.0.0.1` (or via a bucket name and an access-point alias) also bypasses the self-move check and deletes the sole copy with exit `0`.
2. **A warning (`exit 3`) still overwrites the destination file (*observed*).** When a download fails an ETag or composite checksum check, `s3util` reports exit code `3` ("warning") **after replacing any existing local file with the unverified data**. Any user or script that does not treat exit `3` as a failure may read corrupted data.
3. **Encrypted objects without a comparable checksum can transfer silently unverified (*observed*).** For objects using SSE-KMS, DSSE-KMS, or SSE-C that lack a comparable full-object checksum (such as older S3 objects, composite-only objects, or transfers on custom endpoints where default `CRC64NVME` is off), `s3util` cannot compare contents and exits `0` with no warning — even when bytes are altered, and even before `mv` deletes the source. Passing `--disable-multipart-verify` on a multipart S3 source also silently hides a real full-object `CRC64NVME` mismatch (*observed*).
4. **Omitted or `null` fields in JSON configuration files quietly weaken protections or widen deletions (*observed*).** Omitting or setting a Public Access Block flag to `null` turns that protection off (`false`), and `"Prefix": null` in a lifecycle rule sends an empty filter that applies to every object in the bucket.
5. **Verification evidence for v1.14.0 has structural gaps.** Live-AWS tests run only on the maintainer's AWS account (not in public CI), inject zero byte corruptions, and the v1.14.0 `lcov.info` artifact reflects an incomplete e2e run (recording zero hits on the success paths of `rm`, `rename`, `restore-object`, and object-tagging commands). Non-AWS S3-compatible services are untested (and missing response fields such as `UploadId` trigger exit `101` panics; *observed*), and the release workflow publishes artifacts without running tests or gating on CI.

**Why 7/10 (not higher, not lower):** Version 1.14.0 hardened environment-variable isolation and URL/version-ID self-move checks, and every active checksum comparison caught deliberately damaged data. It does not score higher because the core silent data-loss/overwrite behaviors above remain directly reproducible in v1.14.0, and the supplied v1.14.0 coverage file is incomplete.

**Bottom line:**
- **For routine single-file copies (`cp`) on Amazon S3 with default settings:** **Yes, `s3util` can be relied on**, provided you check the exit code (`0` = finished; treat `3` as unverified and inspect the file; any other code = failure) and note that SSE-KMS/SSE-C sources without a full-object checksum are not content-verified.
- **For moving (`mv`) the only copy of important data:** **Do not rely on `mv` alone** when another process may modify the file, on unversioned buckets, or on SSE-KMS/SSE-C objects lacking a full-object checksum. Copy with `cp`, confirm the destination, and delete the original yourself.
- **For destructive or security-sensitive bucket settings (`delete-*`, `put-public-access-block`, `put-bucket-lifecycle-configuration`, etc.):** **Only with caution** — specify every JSON field explicitly (avoid `null` or partial files), preview with `--dry-run`, and read the configuration back afterward.
- **For non-AWS S3-compatible storage services:** **Not established** — default `CRC64NVME` is disabled there, no automated tests target them, and non-standard responses can panic (`exit 101`).

</details>

## Maintenance Model

s3util is maintained as a personal project. The project is considered functionally complete, and development going forward is limited to maintenance. New features are not actively solicited. If you need guaranteed enterprise support, this is not the tool for you.

**Dependency update policy**

The AWS SDK for Rust and the other dependencies are updated on a regular, roughly monthly cadence, and sooner when a security advisory requires it.

When an update introduces new S3 features, API additions, or client settings, they are evaluated and adopted as needed — that is, when they matter for correctness, safety, or the existing feature set. Not every new SDK capability will be surfaced as an s3util option; additions that fall outside the documented [Scope](#scope) are intentionally left out.

Critical bug fixes are applied on a best-effort basis.

## Contributing

- Bug reports are welcome, but responses are not guaranteed.
- Since this project is considered functionally complete, I will not accept any feature requests.
- If you find this project useful, feel free to fork and modify it as you wish.

**Issue and PR lifecycle**

To keep the tracker focused, an issue or PR with no activity for 30 days is labeled `stale` and closed 7 days later unless a new comment (or, for PRs, a new commit) is added. Items labeled `pinned` or `security` are exempt; PRs are also exempt from `pinned`. Closed items can always be reopened.

## Security assumptions

s3util is built on a fundamental security assumption: **both the object storage system and the specific bucket you
operate on must be trusted.**

Within this trust model, s3util implements the security measures you would reasonably expect of an S3 utility:
encrypted transport (TLS/HTTPS) for data in transit, end-to-end integrity verification (ETag, MD5, SHA256, and CRC
checksums), support for server-side encryption, and secure handling of credentials through the standard AWS credential
providers. These measures protect the confidentiality and integrity of your data against transport-level and accidental
threats.

However, s3util assumes that the storage endpoint is honest and non-adversarial — that it correctly implements the S3
API and returns the data, metadata, and checksum values it actually stores, without tampering. The integrity
verification features are **not** a defense against a malicious or compromised storage backend that deliberately returns
falsified data or forged checksums. Against such an adversarial endpoint, these guarantees do not hold.

Crucially, trust must extend to the **bucket**, not just the storage provider. Even when the object storage system
itself is fully trustworthy, a bucket can still be adversarial — for example, a bucket you do not control, a shared
bucket writable by others, or one whose objects, metadata, or checksums were crafted by an attacker. If you copy or read
*from* such a bucket, the data and metadata it serves are already untrusted at the source, and s3util's guarantees no
longer apply. A trusted storage provider hosting an untrusted bucket is, for the purposes of this security model, an
untrusted source.

Operating on an untrusted, compromised, or non-conformant endpoint or bucket is outside s3util's security model.
Selecting a trustworthy storage provider, and ensuring that every bucket you operate on is one you control or trust —
including its credentials, encryption, and access policies — remains your responsibility.

## Scope

s3util is designed to cover **common single-object and bucket-management operations** — single-object transfers (`cp` / `mv`), single-object restore from archive (`restore-object`), and common bucket management (creation/deletion, tagging, versioning, policy, policy status, lifecycle, encryption, CORS, public-access-block, website, logging, notifications, replication, Transfer Acceleration, request payment). For any S3 use case outside that scope, use a more comprehensive tool such as the [AWS CLI](https://aws.amazon.com/cli/) (`aws s3` / `aws s3api`); for recursive or bulk synchronization, use [s3sync](https://github.com/nidor1998/s3sync).

The `cp` and `mv` subcommands operate on one object at a time; the thin S3 API wrappers each issue a single S3 API call. s3util is **not** intended to be a drop-in replacement for, or behaviorally compatible with, any other S3 client — including the AWS CLI (`aws s3`, `aws s3api`) and tools such as `s3cmd`, `s5cmd`, `rclone`, and `mc`. Its command-line flags, transfer semantics, verification rules, and exit codes are designed around safe, verifiable single-object transfers and explicit per-API operations — not interoperability with another tool's interface. Output formats and flag names will not be adjusted to match any external tool, and scripts written against another S3 client should not be expected to work with `s3util` unmodified.

## Non-Goals

The following are out of scope:

- Recursive or directory-mode transfers — use [s3sync](https://github.com/nidor1998/s3sync) instead.
- Glob or wildcard expansion in S3 keys. For pattern-based matching, use [s3sync](https://github.com/nidor1998/s3sync), which supports regular expressions.
- Multiple source or destination arguments to `cp` / `mv` (e.g. `s3util cp a.txt b.txt s3://bucket/dest/`). Each invocation transfers exactly one object.
- Resuming a failed or interrupted transfer. `s3util` does not
  provide a resume feature for `cp` / `mv`, including for large
  multipart uploads and downloads. There is no checkpoint file,
  no part-list reuse, and no partial-progress state persisted
  between invocations: if a transfer is interrupted (network
  error, ctrl-c, process kill, host shutdown, etc.), the next
  invocation re-transfers the whole object from the start.
  In-flight multipart uploads are best-effort aborted on ctrl-c
  and on error paths, but for crashes or other non-graceful
  exits, cleaning up any leftover incomplete multipart uploads
  (e.g. via a bucket lifecycle rule or
  `aws s3api abort-multipart-upload`) is the operator's
  responsibility.
- A plugin or extension mechanism.

## License

This project is licensed under the Apache-2.0 License.
