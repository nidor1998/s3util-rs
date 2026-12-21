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

Most long flags also read from an uppercase-underscore environment variable of the same name (for example `--max-parallel-uploads` ↔ `MAX_PARALLEL_UPLOADS`). Precedence: CLI arguments > environment variables > defaults. Options whose names are too generic (e.g., `--dry-run`, `--content-type`, `--tagging`) are not read from environment variables, to avoid conflicts with variables set for other purposes; `s3util <command> -h` shows `[env: ...]` next to each option that is.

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

Measurements below are taken at v1.12.2 (commit `6e3a1aa` on `main`, 2026-12-16). The coverage figures are sourced from `lcov.info` (the LCOV artifact of `cargo llvm-cov`) and reflect a single combined run — `RUSTFLAGS="--cfg e2e_test" cargo llvm-cov --all-features` on the maintainer's machine, 2026-12-08 — so the unit tests, the CLI integration tests, and the live-AWS e2e suite are all included in the report. `src/` and `tests/` are unchanged between that run and the measured commit (only dependency updates landed in between). LCOV records line and function coverage only, so no region figure is reported.

| Metric                         | Value                                                         |
|--------------------------------|---------------------------------------------------------------|
| Production code                | ~69,600 lines of Rust across 173 source files in `src/`       |
| Unit tests (in `src/`)         | 1,867 `#[test]` / `#[tokio::test]` annotations                |
| CLI integration tests          | 519 annotations across 63 `tests/cli_*.rs` files (no network access; run in CI) |
| E2E integration tests          | 1,364 annotations across 58 `tests/e2e_*.rs` files (gated behind `--cfg e2e_test`; run only by the maintainer against live AWS) |
| Code coverage (llvm-cov, combined unit + CLI + e2e run) | 98.49% lines (650 / 42,994 missed), 97.13% functions (128 / 4,464 missed) |
| Static analysis (clippy)       | 0 warnings (`cargo clippy --all-features`)                    |
| Formatting                     | 0 diffs (`cargo fmt --all --check`)                           |
| Supply chain (cargo-deny)      | Clean (`cargo deny -L error check`); runs per-PR in `ci.yml` and daily at 01:34 UTC in `cargo-deny.yml`; `advisories.ignore = []` |
| Code adapted from [s3sync](https://github.com/nidor1998/s3sync) | Transfer engine (`src/transfer/`), checksum verification (`src/storage/e_tag_verify.rs`, `src/storage/additional_checksum_verify.rs`), and multipart upload manager (`src/storage/s3/upload_manager.rs`) |

What these numbers do and do not show:
- They show what the combined test run exercises — including the live-AWS e2e suite — not how the binary behaves under production load over time. CI asserts only the non-e2e build (unit and CLI tests) on every push and PR.
- Coverage is a structural metric. A covered line can still be incorrect; an uncovered line can still be correct. Use it to size the test surface, not to certify behaviour.
- The e2e suite covers live-AWS paths (multipart integrity, roundtrip, cancellation, exit codes, Express One Zone, public-bucket access) but runs only on the maintainer's machine; CI does not exercise it, and reproducing the coverage figures above requires AWS credentials.

The codebase is built through spec-driven development with human review at every step. Test counts and coverage will change as subcommands and refinements are added.

### AI assessment of safety and correctness (by Claude, Anthropic)

<details>
<summary>Click to expand the full assessment</summary>

> Assessment date: 2026-12-17.
>
> Assessed version: 1.12.2 (branch `docs/readme-quality-verification-v1.12.2`, commit `7c36a30`). `src/`, `tests/` and `build.rs` have no commits after `7581a67` (2026-12-05); the commits since then change only dependencies, CI configuration and this README. `lcov.info` is dated 2026-12-08, so it describes the same source tree.
>
> Assessor: Claude (Anthropic), model Fable 5.2 (`claude-fable-5-2`).
>
> Method and scope of evidence: this assessment was written from scratch; every statement below was re-derived from the repository at this commit. The whole source was read, not a sample: all 173 Rust files under `src/` (69,634 lines, inline test modules included), all 63 `tests/cli_*.rs` files (11,706 lines), all 58 `tests/e2e_*.rs` files (77,840 lines), `tests/common/mod.rs` (2,027 lines), `build.rs`, `Cargo.toml`, `deny.toml`, `Dockerfile`, `.cargo/`, and the five GitHub Actions workflows. `Cargo.lock` was queried for specific crates, not read line by line. The reading was split across fourteen parallel sessions of the same model, each assigned a disjoint set of files and required to read every line; the session that wrote this text then re-opened the code behind every finding and every `file:line` reference below and confirmed it. `lcov.info` was parsed directly. On the assessment date the following were run locally (macOS arm64, rustc 1.100.1): `cargo fmt --all --check`, `cargo clippy --all-features`, `cargo deny -L error check`, `cargo test --all-features`, and `RUSTFLAGS="--cfg e2e_test" cargo check --all-features --tests` (compile only). The debug binary was also run offline (with `--dry-run` or with arguments that fail before any request) to confirm behaviours cited in findings 2 and 10. Line numbers refer to commit `7c36a30`.
>
> Limits of the evidence: the live-AWS (e2e) suite was not run for this assessment; its results are known only through `lcov.info`, which records that the lines were executed, not that the assertions passed. No fuzzing, sanitizer, Miri, formal verification, load testing or penetration testing was done. Nothing was tested against a non-AWS S3-compatible service. Windows and Linux builds were not executed. Reading ~160,000 lines does not find every defect; §6 lists what this review found, and the absence of a finding is not proof of absence of a defect.

**Summary.** No defect was found that causes `s3util` to report success (exit 0) for a transfer whose verification detected a mismatch, to delete an `mv` source before the copy succeeded, or to act on an object other than the one named. Sixteen issues are listed in §6. None is rated critical or high. The three with the most practical weight are: a transfer that ends with a verification *warning* (exit 3) leaves the unverified data at the destination; many options, including ones that weaken verification, can be switched on by generically named environment variables; and a partial Public Access Block document turns the omitted protections off. The live-AWS tests that support the integrity claims run only on the maintainer's account, and they provoke mismatches only through differing part layouts, never through corrupted bytes; corrupted-data detection is tested only at the unit and local-stub level.

**1. What the program can do.** The command tree (`src/config/args/mod.rs:150-324`) has 52 subcommands: 32 change S3 state and 20 only read. Two of them write local files (`cp` to a local path and `get-object-annotation`). All 32 mutating subcommands accept `--dry-run`; none of the 20 read-only ones do. There is no interactive confirmation anywhere. Every subcommand addresses exactly one object or one bucket per invocation: no recursive, prefix, wildcard or batch operation exists in the code. `rm` issues a single `DeleteObject` (`src/bin/s3util/cli/rm.rs:29-36`). In every mutating runtime the `--dry-run` check returns before the mutating API call; no mutating call reachable under `--dry-run` was found. A dry run still reads input files, builds SDK clients, and may issue read-only requests (HeadBucket for `create-bucket --if-not-exists`, HeadObject for `cp --skip-existing`, an annotation listing for S3-to-S3 annotation sync).

**2. Transfer integrity.** The transfer engine (`src/transfer/`, `src/storage/`) verifies in all five directions (local→S3, S3→local, S3→S3, stdin→S3, S3→stdout).

- *What is compared.* By default the ETag is recomputed from the bytes actually handled and compared with S3's value. With `--additional-checksum-algorithm` (uploads) or `--enable-additional-checksum` (downloads and copies) an additional checksum is compared too. Ten algorithms are implemented (`src/storage/checksum/mod.rs:39-75`): CRC32, CRC32C, CRC64NVME, SHA-1, SHA-256, SHA-512, MD5, XXHASH64, XXHASH3, XXHASH128. Uploads also send `Content-MD5` and an explicitly computed checksum header on each PutObject and UploadPart, so S3 itself rejects a body damaged in transit.
- *When a mismatch is an error (exit 1).* If the source is a local file or stdin, the expected value is computed locally, and any ETag or checksum mismatch fails the command (`src/storage/s3/upload_manager.rs:1035-1043`, `2657-2669`). In every direction, a mismatch of a full-object (non-composite) additional checksum fails the command (`src/storage/local/mod.rs:340-349`, `src/transfer/s3_to_stdio.rs:452-461`).
- *When a mismatch is a warning (exit 3).* If the source is S3, an ETag mismatch or a composite (`-N`) checksum mismatch is logged as a warning and the command exits 3 (`upload_manager.rs:1045-1056`, `local/mod.rs:226-252`, `351-360`, `s3_to_stdio.rs:399-415`). The reason is that a different part size produces a different ETag for identical bytes, so the code cannot tell a layout difference from corruption. See finding 1 for the consequence.
- *When nothing is compared.* ETag comparison is skipped for SSE-C, for server-side encryption other than SSE-S3 (for example SSE-KMS, whose ETag is not an MD5), for Express One Zone, and under `--disable-etag-verify`, `--disable-content-md5-header`, or `--disable-multipart-verify` on a multipart source (`src/storage/e_tag_verify.rs:23-46`, `upload_manager.rs:937-940`). In those cases, unless an additional checksum is in use, exit 0 means "transferred without a reported error", not "verified end to end". Express One Zone transfers default to CRC64NVME.
- *Downloads to a file.* Data is written to a temporary file in the destination directory, created with mode 0600 (`src/storage/local/fs_util.rs:108-123`). Before the rename, the code checks each part's length against its `Content-Length` and against the planned size, that the source ETag did not change between requests, and that the bytes written sum to the source size (`local/mod.rs:578`, `741`, `772`, `837-848`). On an error or cancellation the function returns before the rename and the temporary file is removed, so a failed download does not leave a partial file under the destination name.
- *Downloads to stdout.* Each ranged response is checked for a matching `Content-Range`, an unchanged source ETag, short reads and over-reads before any of its bytes are written (`s3_to_stdio.rs:553-562`, `604-649`). With `--auto-chunksize` the transfer refuses to start if the source's part list does not sum to its length or is missing (`s3_to_stdio.rs:786-829`). Verification necessarily happens after the bytes have been written to the pipe.
- *Source changing during a transfer.* The version ID returned by the initial HEAD is used for every later request (`src/transfer/s3_to_s3.rs:84-87`, `s3_to_local.rs:60-63`, `s3_to_stdio.rs:697-700`). On an unversioned bucket there is no version to pin; a changed ETag on a later request fails the transfer, and server-side copy sends `copy-source-if-match`.
- *Multipart uploads.* An upload needing more than 10,000 parts is rejected before any request (`upload_manager.rs:357-373`). The sum of uploaded part sizes must equal the source size before `CompleteMultipartUpload` (`1435-1449`). On failure or cancellation `AbortMultipartUpload` is called (`832-849`).
- *Memory.* Multipart paths hold about one chunk per parallel worker. An object below the multipart threshold is buffered whole (the threshold is limited to 5 GiB). With `--auto-chunksize` the chunk size is the source's part size, which S3 allows to be up to 5 GiB each.

**3. Deleting and moving.**

- `mv` is a copy followed by a delete. The delete runs only if, in order: the run was not cancelled, the transfer returned success, there was no verification warning (unless `--no-fail-on-verify-error`), cancellation is re-checked, and `--dry-run` is not set (`src/bin/s3util/cli/mv.rs:93-135`). No path was found where the delete precedes a successful copy. Unit tests in the same file drive each gate with a fake storage and assert the number of delete calls and the version ID passed.
- On a versioned bucket `mv` deletes the specific version it copied, which removes that version permanently instead of adding a delete marker (`mv.rs:124`).
- `mv` refuses to move an object onto itself (`mv.rs:39-91`); see finding 5 for the limit of that check.
- For S3-to-S3 `mv`, if the source has tags that cannot be read, the command stops before copying (`s3_to_s3.rs:563-592`), because deleting the source would lose them.
- `rm`, `delete-bucket` and the other `delete-*` commands each make one API call. `delete-bucket` relies on S3 to refuse a non-empty bucket.

**4. Bucket configuration input.** The eight `put-*` commands that take a JSON document parse it into 57 typed structures, all of which reject unknown keys (`#[serde(deny_unknown_fields)]`, `src/input/json.rs`). A misspelled key, a wrong-case key, or the wrapped document printed by the corresponding `get-*` command is therefore an error, not a silently ignored field. Each structure's field set was compared by script with the corresponding `aws-sdk-s3` 1.163.0 type, and each field mapping in `src/input/json.rs` and `src/output/json.rs` was read; no missing, extra or mis-mapped field was found. Enumerated string values are not validated locally and are passed to S3 to judge. `put-bucket-policy` sends the file to S3 unparsed. Three behaviours follow the AWS CLI and can surprise: see finding 3.

**5. Credentials and supply chain.**

- Credentials and SSE-C keys are held in types that zero their memory on drop and print `** redacted **` in debug output (`src/types/mod.rs:476-525`). Options that carry secrets hide their environment values in `--help`; a unit test walks the whole command tree to enforce this (`src/config/args/tests.rs:2078-2106`). Logs go to stderr. No log statement that prints a secret was found. Some intermediate copies of an SSE-C key are plain strings that are not zeroed (`src/bin/s3util/cli/cp.rs:55`).
- There is no `unsafe` code outside test modules (six uses, all in tests, mutate environment variables). No lint forbids `unsafe`.
- TLS uses rustls 0.23.48 through the AWS SDK's default HTTPS client; `openssl-sys` and `native-tls` are absent from `Cargo.lock` and `openssl-sys` is banned in `deny.toml`. No certificate-verification override exists in the client construction code (`src/storage/s3/client_builder.rs`).
- `cargo deny -L error check` passed on the assessment date (advisories, bans, licenses, sources); `deny.toml` has an empty advisory ignore list and allows crates.io only. It runs on every push and pull request and daily at 01:34 UTC.
- The release workflow (`.github/workflows/cd.yml`) builds with `--locked`, attaches build-provenance attestations, and publishes to crates.io through OIDC trusted publishing. It runs no tests, lints or dependency checks of its own, and third-party actions are referenced by tag, not by commit hash (finding 15).

**6. Findings.** Severity scale: critical, high, medium, low, info. None is critical or high.

1. *Medium (by design) — a verification warning leaves the data in place.* When an S3-to-local download ends with an ETag or composite-checksum mismatch, the file is still renamed into place, replacing any existing file, and the command exits 3 (`src/storage/local/mod.rs:226-252`, then `:488` and `:877`). The comment at `local/mod.rs:468-470` says a failed verification never becomes visible at the destination; that is true only for the hard-error cases. Likewise an S3-to-S3 copy with a mismatching ETag stays at the target and exits 3, and S3-to-stdout has already emitted the bytes. A mismatch between two single-part MD5 ETags cannot be explained by part layout, yet it is also only a warning. When an upload fails verification with exit 1, the uploaded object is not deleted either. Scripts must treat exit 3 as "not verified", not as success.
2. *Low — generically named environment variables change behaviour.* Almost every long option is also read from an environment variable named after it (`#[arg(long, env)]`), including `DRY_RUN`, `ACL`, `STORAGE_CLASS`, `SSE`, `TAGGING`, `DISABLE_ETAG_VERIFY`, `DISABLE_MULTIPART_VERIFY` (`src/config/args/common.rs:248-252`) and `NO_FAIL_ON_VERIFY_ERROR` (`src/config/args/mv.rs:21`). The config-file argument of nine `put-*` commands is read from `POLICY`, `CORS_CONFIGURATION` and similar names. Confirmed by running the binary: with `POLICY=<file>` set, `put-bucket-policy s3://bucket --dry-run` accepted the file without it being on the command line; with `AUTO_COMPLETE_SHELL=bash` set, `rm s3://bucket/key` printed a completion script and did not perform the operation. Source and target arguments are not environment-backed, so a stray variable cannot redirect a command to another bucket.
3. *Low — configuration documents with inherited AWS CLI semantics.* In a Public Access Block document, absent fields are sent as `false` (`src/input/json.rs:911-918`), so `{"BlockPublicAcls": true}` turns the other three protections off and `{}` turns all four off. An empty `{}` for `put-bucket-logging` disables logging, and for `put-bucket-notification-configuration` removes all notifications. In a lifecycle `Date`, an all-digit string that is not eight digits is read as epoch seconds (`"2024"` becomes a 1970 timestamp). Duplicate JSON keys resolve to the last value without a warning.
4. *Low — local files are overwritten without notice.* `cp` to a local path and `get-object-annotation` to a file replace an existing file (`src/storage/local/fs_util.rs:165`). `cp --skip-existing` is the opt-in guard. `get-object-annotation` re-reads and re-verifies the file after the rename; on a mismatch it exits 1 with the new file left in place (`src/bin/s3util/cli/get_object_annotation.rs:335-350`).
5. *Low — the `mv` self-move check compares text.* It compares bucket name, endpoint URL text and resolved key (`src/bin/s3util/cli/mv.rs:54-70`). If source and target name the same object through two spellings of one endpoint, the check passes; on an unversioned bucket the copy then overwrites the object and the delete removes it, with exit 0. The code comment acknowledges that the endpoint comparison is best-effort.
6. *Low — `mv --no-fail-on-verify-error` exits 0 after a verification warning* and deletes the source (`mv.rs:109`), where `cp` would exit 3. This is an explicit opt-in, but the exit code then carries no signal.
7. *Low — operations that are not rolled back.* `create-bucket --tagging` exits 3 and leaves an untagged bucket if tagging fails after creation (`src/bin/s3util/cli/create_bucket.rs:108-116`). `put-object-annotation` exits 1 on a post-write checksum mismatch with the annotation already stored. If annotation sync fails after an S3-to-S3 copy, the command exits 1 with the object written and its annotations incomplete. In three streaming-upload error paths the result of `AbortMultipartUpload` is discarded without a log line (`src/storage/s3/upload_manager.rs:1528`, `1553`, `1582`), so a failed abort can leave an orphaned multipart upload unreported.
8. *Low — panics instead of errors on malformed responses.* Non-test code calls `unwrap()` on response fields that Amazon S3 always returns, for example `content_length()` (`src/storage/s3/mod.rs:282`, `src/storage/local/mod.rs:386`), `upload_id()` (`upload_manager.rs:830`) and part sizes (`src/transfer/s3_to_stdio.rs:811`). A service that omits them makes the process panic. The release profile does not enable integer overflow checks, and some server-supplied sizes are cast from signed to unsigned without a range check (`s3_to_stdio.rs:811`). The musl builds use `panic = "abort"`, under which a panic skips cleanup such as temporary-file removal. This matters for non-AWS S3-compatible services, which are outside the test matrix.
9. *Low — downloads are not fsynced.* The temporary file is flushed but `sync_all` is never called before the rename (no occurrence in `src/`), so exit 0 does not guarantee the data survives a power loss that follows immediately.
10. *Low — exit-code inconsistencies.* `rename` exits 1 for a missing bucket or object (`src/bin/s3util/cli/rename.rs:51-56`) where the `get-*`/`head-*` commands exit 4. `rm`, the `delete-*` and the `put-*` commands exit 1 for every failure, including a missing bucket. A wrongly shaped target (for example `rm /local/path`) exits 1 for the thin-wrapper commands but 2 for `cp`/`mv`/`rename`. Three `cp` argument shapes (stdin to local, local to stdout, an S3 source with no key) pass argument validation and fail later with exit 1, before any transfer starts.
11. *Low — `list-object-annotations` is one request of at most 1,000 entries* (`src/storage/s3/api.rs:556-572`). The JSON output includes `IsTruncated` and `NextContinuationToken`, so truncation is visible. The annotation sync used by `cp --enable-sync-object-annotations` does follow pagination.
12. *Info — stdin end-of-file is trusted.* If the process feeding stdin dies without an error reaching `s3util`, the bytes received so far are uploaded as a complete object. This is inherent to reading a pipe. A stdin EOF caused by Ctrl-C is detected and not committed.
13. *Info — `-qqq` suppresses error messages.* Errors are reported through the logger, so at maximum quietness only the exit code remains.
14. *Low — test-suite weaknesses.* (a) Seven CLI tests run a mutating subcommand with no endpoint override and no `--dry-run` (`tests/cli_put_bucket_versioning.rs:74,89`, `cli_put_bucket_accelerate_configuration.rs:67,124`, `cli_put_bucket_request_payment.rs:63,117`, `cli_create_bucket.rs:71`); if AWS credentials are resolvable in the environment they send a real request to Amazon S3 for a bucket the tester does not own (named `example` in six of them), which the tests expect to fail. The file headers state that they run without network access. (b) No live-AWS test corrupts data; live mismatches come only from differing part layouts. Corruption detection is asserted by unit tests and by local stub servers (for example `tests/cli_additional_checksum_upload.rs`, where a wrong checksum returned by the stub must give exit 1). (c) Most multipart test payloads are zero-filled or repeat a 1 KiB seed (`tests/common/mod.rs:1241-1287`), so comparing content cannot reveal swapped or misplaced parts; two 200 MiB stdio tests use non-repeating data. (d) Many live tests check only that a checksum is present on the object, or only the tool's own counters, not an independently computed value; others do compare bytes fetched through the SDK and independently computed ETags and checksums. (e) A few tests can pass without asserting: `tests/e2e_stdio.rs:30` skips its assertions if the process fails to start, `tests/e2e_cancel_test.rs:20-77` has no assertions, and the helper `is_object_exist` returns true for any error other than not-found (`tests/common/mod.rs:514-522`). (f) One live test is `#[ignore]`d (`tests/e2e_mv.rs:673`, delete denied after a successful copy); the same gate is covered by a unit test with a fake storage. (g) The largest object in the live suite is 200 MiB; the 10,000-part limit and multi-gigabyte behaviour are tested only against local stubs. (h) All six signal-delivery CLI tests are Unix-only, so Ctrl-C on Windows has no process-level test.
15. *Low — CI and release gaps.* CI never compiles the e2e test code. CI's blocking clippy job runs without `--all-features` or test targets (a separate non-blocking workflow uses `--all-features`). CI builds and tests the debug profile only, so the shipped `release` and `release-min-size` binaries are not tested by any workflow. The release workflow does not check that CI passed for the tagged commit. Actions are pinned by tag.
16. *Info — documentation nits.* `src/lib.rs:1` names the binary `s7cmd`. The comment at `src/storage/local/mod.rs:468-470` overstates the guarantee (finding 1).

Checked and found correct: a 403 from HeadObject or HeadBucket is reported as an error (exit 1), never as "not found" (`src/storage/s3/api.rs:277-288`); other commands classify "not found" only by exact S3 error code (`api.rs:356-364`); Ctrl-C during `cp`/`mv` exits 130, and a worker failure that cancels its peers is reported as the underlying error, not as a cancellation (`src/bin/s3util/cli/mod.rs:532-572`).

**7. Test evidence.**

| Layer | Count | Where it runs |
|---|---|---|
| Unit tests in `src/` | 1,867 annotations | CI and locally |
| CLI process tests (`tests/cli_*.rs`, 63 files) | 519 annotations | CI and locally |
| Live-AWS tests (`tests/e2e_*.rs`, 58 files) | 1,364 annotations (1 ignored) | maintainer's AWS account only |

- Local run on the assessment date: `cargo test --all-features` executed 2,376 tests, 0 failed, 0 ignored. The other 10 of the 2,386 unit and CLI annotations are compiled only on Windows (8), on Linux (1) or under `e2e_test` (1). The e2e code compiled under `--cfg e2e_test`; it was not run.
- Coverage from `lcov.info` (one combined unit + CLI + live-AWS run): 98.49% of lines (42,344 of 42,994; 650 missed) and 97.13% of functions (4,336 of 4,464; 128 missed) across 168 files; 60 files have no missed line. Five `src/` files do not appear in the report: four that contain only module declarations (`lib.rs` and three `mod.rs` files) and the test-only `config/args/tests.rs`. The figures include the inline test modules in those files. LCOV has no branch or region data here.
- The lowest-covered files are thin command wrappers (`cli/delete_bucket.rs` 86.7%, `cli/put_bucket_policy.rs` 86.7%, `cli/delete_bucket_policy.rs` 88.9%), `help.rs` (89.4%), and `storage/local/fs_util.rs` (95.6%). The files under `src/transfer/` are between 98.3% and 100%; `upload_manager.rs` is 97.4%.
- The 650 missed lines were examined file by file. Most are error-mapping closures for conditions the argument parser already excludes, closing braces of optional-field branches, Windows-only branches, and lines inside test helpers. Missed lines that are safety-relevant: three early-return checks taken when a parallel S3-to-stdout worker observes a peer's failure (`src/transfer/s3_to_stdio.rs:966`, `1020`, `1121`), the group-ownership fallback when replacing a file (`src/storage/local/fs_util.rs:207-227`), the arm for a local file that shrinks while being hashed (`src/storage/e_tag_verify.rs:188`), and the error mapping for a failed source HEAD in S3-to-S3 (`src/transfer/s3_to_s3.rs:61`). None of the missed lines is an ETag or checksum comparison, an `mv` delete gate, a `--dry-run` gate or a multipart abort.
- What the live suite covers, from reading it: all ten checksum algorithms in single-part and multipart form; full-object CRC checksums; SSE-S3, SSE-KMS, DSSE-KMS and SSE-C; sizes at 5 MiB and 8 MiB boundaries ±1 byte; 0-byte and 1-byte objects; `mv` on versioned buckets and its failure cases; `--dry-run` for every mutating subcommand; Express One Zone; exit codes 0, 1, 2, 3, 4 and 130; SIGINT with a check that no multipart upload is left behind. Most transfer tests call the library functions in-process; the process exit code path is covered by the smaller set of tests that start the binary.
- What the CLI layer adds without AWS: stub servers that return crafted error codes and wrong checksums, a recording server that checks the exact checksum header on every uploaded part against an independently computed value, a refused-connection endpoint for every command's error path, and SIGINT delivery against a stalled server.

**8. Static checks (run on the assessment date).** `cargo fmt --all --check`: no differences. `cargo clippy --all-features`: no warnings. `cargo deny -L error check`: advisories, bans, licenses and sources ok. CI runs build and tests on seven targets (Linux x86_64 and aarch64 with glibc and musl, Windows x86_64 and aarch64, macOS aarch64), plus `cargo fmt --check`, `cargo clippy -- -D warnings` and `cargo deny`.

**9. What this assessment cannot establish.** That the code is free of defects. That the live-AWS suite passes today, or on an account other than the maintainer's. How the tool behaves against non-AWS S3-compatible services, on Windows under real use, with objects of many gigabytes, or under sustained production load. That future vulnerabilities in dependencies will be fixed in time. That the result is trustworthy when verification is disabled or not applicable (§2, "When nothing is compared").

**Conclusion: is this software reliable?**

In plain terms: the purpose of this tool is to move one file at a time to or from Amazon S3 and to check that what arrived is what was sent. A complete read of the code found that it does this checking in every direction by default, that it stops with an error rather than continuing when a check it can be sure about fails, that it does not delete the original in a move until the copy has finished without error or warning, and that it never acts on more than the one object or bucket named on the command line. No mistake was found that would make it lose or silently damage data while reporting success. The repository contains about 3,750 tests of these behaviours, and 98.49% of the lines of the code were executed by them in the recorded run.

That is evidence of careful construction, not a guarantee. Three facts limit how far the evidence reaches. First, the tests that talk to the real Amazon S3 are run only by the maintainer; they are not repeated automatically by an independent system, and this assessment did not run them. Second, in some situations the tool cannot verify a transfer (certain encryption modes, or when the user turns verification off), and then it reports success on the strength of the network transport alone. Third, when the tool finishes with a *warning* instead of an error, the transferred data is left in place even though it was not confirmed to be correct.

For a person deciding whether to use it: on Amazon S3, with default settings, for objects of the sizes the tests cover, the evidence supports relying on it for single-object transfers, provided the exit code is checked every time. Exit 0 means completed. Exit 3 means completed but not confirmed, and should be treated as a failure until the data is checked. Any other value means it failed. Destructive commands should be previewed with `--dry-run`, because the tool never asks for confirmation. Irreplaceable data should additionally be protected by S3 bucket versioning or a backup, which is true of any tool. For S3-compatible services other than Amazon S3 the evidence is much thinner, and this assessment does not support the same statement.

</details>

### AI assessment of safety and correctness (by Codex)

**Reliability conclusion.** The evidence supports using s3util for routine copies when you keep the original and check the result. I would not rely on it alone to protect the only copy of a file. A move can delete a newer file that took the original’s place, and a verification warning can leave a questionable copy at the destination.

<details>
<summary>Review scope, test results and failure cases</summary>

#### What was checked

The review covered all 296 tracked Rust files at revision `f9bba44` (version 1.12.2) on 2026-12-17. That includes 173 files under `src/`, 122 under `tests/` and `build.rs`. Repository-wide static checks included Clippy with all targets, all features and `e2e_test` enabled. The local test suite passed outside the sandbox with `cargo test --all-features --locked --offline`. That command excludes the live AWS end-to-end tests. Those tests were not rerun for this review.

The supplied `lcov.info` combines unit and end-to-end execution. Summing the file summaries across its 168 source records gives these results.

| Measure | Exercised | Reported total | Coverage |
| --- | ---: | ---: | ---: |
| Lines (`LH/LF`) | 42,344 | 42,994 | 98.49% |
| Functions (`FNH/FNF`) | 4,336 | 4,464 | 97.13% |

The report includes test code within `src/`. Its individual line entries (`DA`) count 40,284 executed lines out of 40,652, which differs from the summary totals above. It provides no separate rates for the two suites and no branch coverage. For example, the cancellation return at [upload_manager.rs line 1118](src/storage/s3/upload_manager.rs#L1118) has zero recorded executions. Coverage measures which code ran. It cannot tell users how often a transfer will succeed or whether every result was correct.

#### What happens when something goes wrong

- **Downloading a file.** [Local storage](src/storage/local/mod.rs) writes to a temporary file. When a whole-object checksum is checked and fails, the download stops before replacing the destination. A mismatch in a checksum assembled from multiple parts can instead produce a warning and leave the new file in place. [`cp`](src/bin/s3util/cli/cp.rs) reports that warning with exit code 3. When [streaming to standard output](src/transfer/s3_to_stdio.rs), another program may already have consumed the bytes before the final check.
- **Moving a file.** [`mv`](src/bin/s3util/cli/mv.rs) copies first and deletes separately. A copy error, cancellation observed before deletion or a verification warning normally prevents deletion. `--no-fail-on-verify-error` allows deletion after a warning. If deletion fails, the destination copy can remain even though the command reports failure.
- **Concurrent changes.** A move uses the requested or captured S3 version ID when available. Without one, [S3 deletion](src/storage/s3/mod.rs) targets the key alone. Local deletion uses the file path. If another process replaces an unversioned object or local file between copying and deletion, the move can delete the replacement. Likewise, `cp --skip-existing` checks the destination before copying. Another writer can create it after that check.
- **Deleting objects and changing permissions.** [`rm`](src/bin/s3util/cli/rm.rs) requests deletion directly, without making a copy. [`put-bucket-policy`](src/bin/s3util/cli/put_bucket_policy.rs) reads the policy text and sends it without parsing it. A successful dry run skips that request, so it cannot establish whether S3 will accept the policy or whether it grants the intended access.

For irreplaceable data, keep a recoverable original, prevent other writers from changing the source during a move, and verify the destination independently before deleting the original.

</details>

### AI assessment of safety and correctness (by Gemini)

<details>
<summary>Click to expand the full assessment</summary>

- **Assessor:** Gemini (Google), Gemini 4 Neon (High)
- **Assessment Date:** 2026-12-17
- **Assessed Version:** 1.12.2 (branch `docs/readme-quality-verification-v1.12.2`, commit `a069685`). No commits touch `src/`, `tests/`, or `build.rs` after `7581a67` (2026-12-05); `lcov.info` is dated 2026-12-08 and reflects the same source tree. `lcov.report` is not present in the repository at this commit.
- **Scope & Methodology:** Written from scratch from the repository at `a069685`. Every tracked Rust file was read in full without omission: all 173 files under `src/` (69,634 lines, including inline test modules), all 63 `tests/cli_*.rs` files (11,706 lines), all 58 `tests/e2e_*.rs` files (77,840 lines), `tests/common/mod.rs` (2,027 lines), and `build.rs` (8 lines) — 296 Rust files (161,215 lines) in total — plus `Cargo.toml`, `deny.toml`, `Dockerfile`, `.cargo/`, all 5 `.github/workflows/*.yml` files, `lcov.info`, and targeted crate queries in `Cargo.lock`. Full-file reading was partitioned across nine disjoint audit passes covering every file; every finding and `file:line` citation below was then re-opened and directly verified in the source code. On 2026-12-17 (macOS arm64, `rustc 1.100.1`), the following checks were executed locally:
  - `cargo fmt --all -- --check` (0 diffs)
  - `cargo clippy --all-targets --all-features -- -D warnings` (0 warnings)
  - `RUSTFLAGS="--cfg e2e_test" cargo clippy --all-targets --all-features -- -D warnings` (0 warnings)
  - `RUSTFLAGS="--cfg e2e_test" cargo check --all-features --tests --locked --offline` (compiled cleanly)
  - `cargo deny -L error check` (`advisories ok, bans ok, licenses ok, sources ok`)
  - `cargo test --all-features --locked --offline` (2,376 passed, 0 failed, 0 ignored across 124 test binaries)
  - Offline invocations of `./target/debug/s3util` to verify specific CLI argument and environment-variable edge cases cited in §3.
- **Limits of Evidence:** The 1,364 live-AWS e2e tests (`#![cfg(e2e_test)]`) were compiled and read, not executed against AWS; their runtime behavior is known only through `lcov.info`, which records line/function execution counts rather than assertion outcomes. No fuzzing, sanitizers, Miri, formal verification, load/soak testing, Windows/Linux execution, or testing against non-AWS S3-compatible services was performed. Reading the full codebase does not prove the absence of defects.

#### 1. Quantitative Metrics, Static Checks & Coverage Analysis

- **Codebase & Test Inventory:**
  - `src/`: 173 files, 69,634 lines (production code and inline `#[cfg(test)]` modules), 1,867 `#[test]` / `#[tokio::test]` annotations.
  - `tests/cli_*.rs`: 63 files, 11,706 lines, 519 test annotations (offline / local stub / CLI checks, with 7 exceptions noted in §5).
  - `tests/e2e_*.rs`: 58 files, 77,840 lines, 1,364 test annotations (1 `#[ignore]`d at `tests/e2e_mv.rs:673`), plus `tests/common/mod.rs` (2,027 lines).
  - Total test annotations: 3,750. On macOS arm64, `cargo test --all-features --locked --offline` ran 2,376 of the 2,386 unit+CLI annotations (the remaining 10 are gated to Windows, Linux, or `e2e_test`) with 0 failures and 0 ignored.
- **Coverage from `lcov.info` (single combined unit + CLI + live-AWS run, 2026-12-08):**
  - Across 168 recorded files (60 files at 100% line coverage): summary totals (`LH/LF`) are **98.49% lines** (42,344 / 42,994; 650 missed) and **97.13% functions** (`FNH/FNF`: 4,336 / 4,464; 128 missed).
  - Counting individual `DA:` line records yields **99.09%** (40,284 / 40,652; 368 zero-count entries); `lcov.info` records no branch (`BRF:0`, `BRH:0`) or region coverage, does not separate unit/CLI from e2e runs, and includes inline `#[cfg(test)]` code inside `src/`.
  - Five `src/` files are absent from `lcov.info`: four module-declaration-only files (`src/lib.rs`, `src/input/mod.rs`, `src/output/mod.rs`, `src/config/args/value_parser/mod.rs`) and `src/config/args/tests.rs`.
  - Subsystem breakdown (`LH/LF`, `FNH/FNF`):

| Subsystem | Files | Lines (`LH/LF`) | Line % | Missed | Functions (`FNH/FNF`) | Func % |
|---|---:|---:|---:|---:|---:|---:|
| `src/storage/checksum/` | 11 | 1,171 / 1,171 | 100.00% | 0 | 141 / 141 | 100.00% |
| `src/types/` | 6 | 1,367 / 1,370 | 99.78% | 3 | 172 / 173 | 99.42% |
| `src/storage/` (verify, annotation, part_reader, mod) | 5 | 3,017 / 3,032 | 99.51% | 15 | 277 / 285 | 97.19% |
| `src/input/` | 1 | 2,852 / 2,872 | 99.30% | 20 | 243 / 246 | 98.78% |
| `src/output/` | 1 | 3,848 / 3,875 | 99.30% | 27 | 213 / 213 | 100.00% |
| `src/transfer/` | 8 | 7,954 / 8,011 | 99.29% | 57 | 974 / 980 | 99.39% |
| `src/bin/` | 61 | 5,355 / 5,457 | 98.13% | 102 | 479 / 511 | 93.74% |
| `src/storage/s3/` | 4 | 8,011 / 8,179 | 97.95% | 168 | 785 / 807 | 97.27% |
| `src/storage/local/` | 2 | 2,814 / 2,887 | 97.47% | 73 | 263 / 266 | 98.87% |
| `src/config/` | 69 | 5,955 / 6,140 | 96.99% | 185 | 789 / 842 | 93.71% |

  - **Safety-relevant zero-hit (`DA:*,0`) lines observed in `lcov.info`:** `src/storage/s3/upload_manager.rs:1118` (cancellation check at top of multipart loop) and `:1548` (abort failure warning on cancelled streaming upload); `src/transfer/s3_to_stdio.rs:966,1020,1121` (early exits when a peer worker has already failed); `src/storage/local/fs_util.rs:207-227` (`fchown` failure fallback restricting group bits when replacing an existing file); `src/storage/e_tag_verify.rs:188` (shrinking local file returning `UNKNOWN` during auto-chunksize hashing); `src/transfer/s3_to_s3.rs:61` (source HEAD error mapping). None of the core ETag/checksum comparison branches, `mv` deletion gates, or `--dry-run` short-circuits had zero hits.

#### 2. Transfer Integrity, Verification & Data Safety

**Verified behaviors:**
- All five transfer directions (`local→S3`, `S3→local`, `S3→S3`, `stdin→S3`, `S3→stdout`) implement ETag and optional additional-checksum verification across 10 algorithms (`CRC32`, `CRC32C`, `CRC64NVME`, `SHA1`, `SHA256`, `SHA512`, `MD5`, `XXHASH64`, `XXHASH3`, `XXHASH128`; `src/storage/checksum/mod.rs:39-75`).
- Uploads send `Content-MD5` (unless `--disable-content-md5-header`, Express One Zone, or server-side copy) and per-part/single-part checksum headers so S3 validates payloads in transit (`src/storage/s3/upload_manager.rs:409-534,1294-1327,2316-2340`).
- Local/stdin→S3 ETag or additional-checksum mismatches return hard errors (exit 1; `upload_manager.rs:1035-1043,2657-2669`). Full-object (non-composite) additional-checksum mismatches return hard errors in every direction (`upload_manager.rs:2657-2669`, `src/storage/local/mod.rs:340-349`, `src/transfer/s3_to_stdio.rs:452-461`).
- Downloads to local files write to a `0600` temporary file in the destination parent directory (`src/storage/local/fs_util.rs:108-123`) and rename via `persist_temp_file` (`:144-167`). On hard errors or cancellation, the temp file drops before rename.
- `s3_to_s3`, `s3_to_local`, and parallel `s3_to_stdio` pin subsequent reads to the `version_id` from the initial `HeadObject` (`s3_to_s3.rs:84-87`, `s3_to_local.rs:60-63`, `s3_to_stdio.rs:697-700`). On unversioned buckets, subsequent ranged GETs check `check_source_e_tag_unchanged`, and server-side copies pass `copy_source_if_match`.
- Pre-flight and streaming multipart uploads enforce S3's 10,000-part limit before sending part 10,001 (`upload_manager.rs:357-373,1667-1699`).

**Verified defects, gaps, and design trade-offs:**
1. **Verification warnings (exit 3) persist unverified data at the destination:** On `S3→local`, all ETag mismatches (including single-part MD5 mismatches) and all composite (`-N`) additional-checksum mismatches log a warning, set the warning flag (exit 3), and return `Ok(())` (`src/storage/local/mod.rs:214-252,337-361`). Execution then calls `fs_util::persist_temp_file(temp_file, &real_path)?` (`local/mod.rs:488,877`), replacing any existing destination file — directly contradicting the comments at `local/mod.rs:468-470` and `:856-858`. Similarly, `S3→S3` ETag mismatches (even between two single-part MD5 ETags, `upload_manager.rs:1007-1056`) warn and leave the target object in place with exit 3, and uploads that fail post-complete verification (exit 1) leave the committed object in S3.
2. **Application-level length check skipped on single-part local downloads when ETag verification does not apply:** In `src/storage/local/mod.rs:144-275`, `else if source_content_length != target_content_length` (`:267-275`) runs only when `disable_etag_verify || source_express_onezone_storage`. When ETag verification is enabled but `verify_e_tag` returns `None` (SSE-KMS, SSE-C, missing ETag, or multipart with `--disable-multipart-verify`) and `--enable-additional-checksum` is not set, `put_object_single_part` (`:426-488`) performs no application-level check comparing bytes written against `source_content_length` (relying solely on HTTP body framing) and exits 0. In all directions, when ETag verification is skipped (SSE-KMS, SSE-C, Express One Zone, or `--disable-etag-verify` / `--disable-content-md5-header`, note `--disable-content-md5-header` also disables ETag verification on `S3→S3` at `upload_manager.rs:939,2549`) and no additional checksum is used, exit 0 reflects transport completion rather than end-to-end digest verification.
3. **No durability sync (`fsync`/`sync_all`) on local writes:** Neither `src/storage/local/mod.rs` nor `src/storage/local/fs_util.rs` nor `src/bin/s3util/cli/get_object_annotation.rs` calls `sync_all()` / `sync_data()`. Files are flushed to the OS page cache and renamed; an immediate power loss or OS crash after exit 0 can lose or leave unpersisted data.
4. **Stdio streaming boundaries:** `s3_to_stdio` writes and flushes chunks to stdout before final ETag/checksum verification runs (`src/transfer/s3_to_stdio.rs:258-342,1059-1087`), so downstream pipes consume bytes before a mismatch is reported. `stdio_to_s3` trusts pipe EOF after a 100 ms cancellation grace period (`src/transfer/stdio_to_s3.rs:155-157`, `upload_manager.rs:1540`); if an upstream producer dies without sending SIGINT to `s3util`, the partial stream is uploaded as a complete object.
5. **Multipart cleanup, cancellation & detached tasks:**
   - In `upload_manager.rs:1528,1553,1582`, three error paths in `upload_stream` discard `abort_multipart_upload` errors (`let _ = ...`) without logging, so a failed abort can leave an orphaned multipart upload silently.
   - Cancellation is not polled inside `singlepart_upload` (`upload_manager.rs:2278-2583`), inside `UploadPartTasks::join_all` (`:165-186`), while awaiting semaphore permits (`:1188-1195,1739-1746,1994-2001`), or inside `s3_to_stdio` body read/write/rate-limit awaits (`s3_to_stdio.rs:264,272,276,589,619,1059`).
   - On early return or cancellation in `local/mod.rs:607-827` (`put_object_multipart`) and `s3_to_s3.rs:429,464` (`sync_object_annotations`), `FuturesUnordered<JoinHandle<_>>` is dropped without aborting spawned tasks; on Windows, open handles in still-running local download tasks can prevent `NamedTempFile` unlink.
6. **Version-pinning, pagination & copy-source bugs:**
   - `src/storage/s3/mod.rs:805-813` (`generate_copy_source_key`) percent-encodes `key` but interpolates `version_id` raw into `?versionId={version_id}`.
   - `src/storage/s3/mod.rs:346-349` (`get_object_parts_attributes`): if a second or later pagination page returns empty `parts()`, `return Ok(vec![])` discards previously accumulated parts instead of breaking.
   - `src/transfer/s3_to_s3.rs:268`: `sync_object_annotations` passes `source_version_id` from HEAD instead of `effective_version_id`.
   - `src/storage/checksum/crc32_c.rs:33-35`: calling `finalize()` without a prior `update()` returns `"AAAAAA=="` early without appending `[0,0,0,0]` to `total_hash` (masked in `part_reader.rs:22-24` because 0-byte reads call `consume(&[])`).
   - `src/storage/s3/client_builder.rs:128-170`: when static credentials (`--source-access-key` / `--target-access-key`) are passed without an explicit region flag, region resolution skips `AWS_REGION`, IMDS, and custom `--aws-config-file`, consulting only default `~/.aws/config`.
7. **Memory allocation behavior:** Single-part objects are buffered whole in memory (up to `--multipart-threshold`, max 5 GiB). `stdio_to_s3.rs:24` eagerly allocates `Vec::with_capacity(multipart_threshold)`. Multipart upload loops allocate each part buffer before acquiring the concurrency semaphore (`upload_manager.rs:1167-1195,1672-1746,1973-2001`), yielding peak memory near `(max_parallel_uploads + 1) × chunksize`. Under `--auto-chunksize` on non-server-side paths, chunk size equals the source's largest part size (up to S3's 5 GiB part limit per worker).

#### 3. Destructive Operations, CLI Validation & Configuration Parsing

**Verified behaviors:**
- `src/config/args/mod.rs:150-324` defines **52 subcommands**: 32 mutating (all 32 expose `--dry-run`) and 20 read-only (none expose `--dry-run`). Every subcommand operates on a single object or single bucket; no recursive, wildcard, or batch delete/copy code exists. No interactive confirmation prompts exist.
- Every mutating subcommand returns before any mutating S3 API call when `--dry-run` is set. Read-only requests still execute under `--dry-run` in three commands: `create-bucket --if-not-exists` (`HeadBucket`, `create_bucket.rs:51-53`), `cp --skip-existing` (`HeadObject` / local `try_exists`, `cp.rs:11,60,66`), and `cp`/`mv` with `--enable-sync-object-annotations` (`ListObjectAnnotations`, `cli/mod.rs:394-399`).
- `mv` (`src/bin/s3util/cli/mv.rs:93-155`) gates source deletion behind four sequential checks (cancellation observed, copy `Ok`, no verification warning unless `--no-fail-on-verify-error`, defensive cancellation re-check) before calling `delete_object`. On versioned S3 buckets, `mv` deletes the specific version ID it copied (`mv.rs:124`). For `S3→S3 mv`, unreadable source tags abort before copying or deleting (`s3_to_s3.rs:588-592`).
- `create-bucket --tagging` probes with `HeadBucket` first and exits 1 if the bucket already exists or if the probe fails (`create_bucket.rs:51-87`), preventing silent tag overwrite in `us-east-1`.
- All 57 JSON input structs in `src/input/json.rs` carry `#[serde(deny_unknown_fields)]`, rejecting misspelled keys or wrapped `get-*` output. All 20 output serializers in `src/output/json.rs` serialize all SDK fields and convert unknown enums via `.as_str()`.
- `src/storage/s3/api.rs:277-288,356-387,629-640` classify HTTP 403 (`AccessDenied`/`Forbidden`) as `Other` (exit 1), never as `NotFound` (exit 4).

**Verified defects and operational hazards:**
1. **Concurrent modification (TOCTOU) on unversioned `mv` and `--skip-existing`:** When moving an unversioned S3 object or a local file, `mv` issues an unconditional delete by key or path (`src/storage/s3/mod.rs:532-561`, `mv.rs:137-140`). If another writer replaces the source between copy and delete, `mv` deletes the newer replacement. Likewise, `cp --skip-existing` checks existence before copying and conflicts with `--if-none-match`, so a concurrent target write can be overwritten.
2. **`mv` self-move guard bypasses and exit code:** `check_not_self_move` (`mv.rs:39-91`) compares bucket name, raw endpoint string, and resolved key. Two different spellings of the same endpoint bypass it. In addition, passing `--source-version-id ""` satisfies `is_some_and(|v| v != "null")` (`mv.rs:77-83`) and bypasses the self-move check (confirmed offline: `s3util mv --dry-run --source-version-id "" s3://example/key s3://example/key` bypassed the guard, whereas omitting `--source-version-id` rejected it with exit 1). With `--no-fail-on-verify-error`, `mv` deletes the source and exits **0** (not 3) after a verification warning (`mv.rs:109,148`).
3. **Unprefixed generic environment variables alter command behavior:** 97 long flags and 9 JSON-config positional arguments bind directly to unprefixed uppercase env vars (`#[arg(..., env)]`), including `DRY_RUN`, `ACL`, `SSE`, `TAGGING`, `DISABLE_ETAG_VERIFY`, `DISABLE_MULTIPART_VERIFY`, `NO_FAIL_ON_VERIFY_ERROR`, `POLICY`, `CORS_CONFIGURATION`, and `AUTO_COMPLETE_SHELL`. Confirmed offline: with `AUTO_COMPLETE_SHELL=bash` set, `s3util rm s3://example/key` prints a completion script and exits 0 without executing `rm`. Positional `source`, `target`, and `outfile` arguments do not bind to env vars.
4. **JSON configuration and AWS-CLI-inherited hazards (`src/input/json.rs`):**
   - `PublicAccessBlockConfigurationJson::into_sdk` (`input/json.rs:911-918`) converts omitted or `null` boolean fields to `false`; `{}` disables all four protections and a partial object disables the omitted ones.
   - Empty `{}` disables logging in `put-bucket-logging` (`:1069-1071`) and removes all notifications in `put-bucket-notification-configuration` (`:1236-1241`). `put-bucket-policy` sends input verbatim without local JSON parsing.
   - `epoch_seconds_to_sdk` (`:423-428`) accepts year `0000`, and `parse_iso8601`/`Rfc2822` (`:449-467`) do not check UTC year `1..=9999` (which `aws-smithy-types` requires on wire formatting). All-digit non-8-digit lifecycle `Date` strings (e.g., `"2024"`) parse as epoch seconds.
   - `ReplicationTimeJson::Time` (`:1567`) is required on input while optional in the SDK and omitted when absent by `output/json.rs:1555-1564`.
5. **Argument validation & exit-code inconsistencies:**
   - All 48 thin-wrapper subcommands validate S3 paths, `--annotation-name`, and config files inside runtime handlers and exit **1**, whereas `cp`, `mv`, `rename`, and the 3 state-flag commands exit **2** on validation errors. `rename` exits **1** on missing bucket/key (`rename.rs:51-56`) rather than **4**.
   - `restore-object --days` (`src/config/args/restore_object.rs:31`) accepts `0`, negative values (confirmed offline: `--days=-5` passes clap parsing), or omission; `head-object` (`src/config/args/head_object.rs:27-36`) does not validate or couple its SSE-C flags; `value_parser/tagging.rs:6` accepts a leading `&` (confirmed offline: `--tagging "&a=b"` passes validation); `value_parser/sse.rs:25` lists `aws:kms` / `aws:kms:dsse` in the SSE-C error message even though only `AES256` is valid.
   - Partial-failure operations with no rollback: `create-bucket --tagging` leaves an untagged bucket on tagging failure (exit 3; `create_bucket.rs:109-116`); `put-object-annotation` leaves the stored annotation on CRC64NVME mismatch (exit 1; `put_object_annotation.rs:88-90`); `get-object-annotation` leaves the renamed file on disk if post-write re-verification fails (exit 1; `get_object_annotation.rs:335-350`), and exits 0 (with a warning) when neither ETag nor additional checksum applies (`:305-312`); `s3_to_s3` annotation sync leaves partial annotations if it fails after the object write.
   - `list-object-annotations` (`src/storage/s3/api.rs:556-600`) issues a single request capped at 1,000 entries and does not follow `NextContinuationToken` (truncation is visible via `IsTruncated` in JSON output).
   - **Progress indicator close race (`src/bin/s3util/cli/indicator.rs:71-105`):** The indicator exits when `stats_receiver.is_closed()` becomes `true` without performing a final `try_recv()` drain, so a `SyncError` sent immediately before `stats_sender.close()` (`cli/mod.rs:515-522`) can be missed in the summary line (exit code is unaffected).
   - **SIGINT scope:** `spawn_ctrl_c_handler` (exit 130) is installed only for `cp` and `mv` (`cli/mod.rs:194`); the other 50 subcommands use OS default signal handling.

#### 4. Panic Paths, Arithmetic Safety, Credentials & Supply Chain

- **`unsafe` code:** 0 occurrences in production code; 6 occurrences in `#[cfg(test)]` modules (`src/bin/s3util/tracing_init/mod.rs:136,172`, `src/storage/s3/client_builder.rs:275,284,285`, plus doc comment at `:261`) for Rust 2024 `std::env::set_var`/`remove_var`. No `#![forbid(unsafe_code)]` lint is set (`src/lib.rs:6-8`).
- **Panic paths & unchecked integer casts:** Production code contains unguarded `.unwrap()` and `panic!()` calls on response fields and internal options that Amazon S3 normally populates but a non-AWS or malformed endpoint may omit, including:
  - `src/storage/s3/mod.rs:282,306` (`content_length()`), `:355` (`is_truncated()`), `:389` (`last_modified()`), `:395` (unconditional `object_checksum.as_ref().unwrap()` despite `if object_checksum.is_some()` at `:399`), `:652` (`content_length.unwrap() as usize`).
  - `src/storage/s3/upload_manager.rs:521` (`e_tag()` inside a `Mutex` lock), `:830,1519` (`upload_id()`), `:977,1622` (`e_tag()`), `:1102,1230,1905,2037` (`content_length()`), `:2802,2845` (`panic!("unknown algorithm")`).
  - `src/storage/local/mod.rs:158,304` (`part.size()`), `:317` (`parts.first()`), `:386,564` (`content_length()`), `:408,534` (`last_modified()`).
  - `src/storage/mod.rs:399-476,517-587` (`copy_object_result()` / `copy_part_result()`).
  - `src/transfer/first_chunk.rs:76,208,260,390` and `src/transfer/s3_to_stdio.rs:811` (`p.size().unwrap() as u64`, where a 0-byte part also underflows `offset + size - 1` at `:971` and a negative value wraps before `offset += size` at `:813`).
  - `src/storage/e_tag_verify.rs:99,136,198,211` and `src/storage/additional_checksum_verify.rs:37,80,128,210` call `path.to_str().unwrap()` inside `debug!` logs (panicking on non-UTF-8 Unix filenames).
  - `src/types/mod.rs:385,428` (`panic!("unknown algorithm")`), `src/types/filter_message.rs:13`, and `src/types/async_callback.rs:66-70` (`block_in_place` panics on a `current_thread` runtime).
  - Release profiles (`Cargo.toml:99-111`) do not enable `overflow-checks = true`, and `release-min-size` (used for Linux musl releases in `.github/workflows/cd.yml:100,194`) sets `panic = "abort"`, which skips `Drop` cleanup such as `NamedTempFile` removal and `ZeroizeOnDrop`.
- **Secrets & TLS:**
  - `AccessKeys`, `SseKmsKeyId`, and `SseCustomerKey` (`src/types/mod.rs:478-525`) derive `Zeroize` + `ZeroizeOnDrop` and print `** redacted **` in `Debug`. All 18 secret CLI flags set `hide_env_values = true`, enforced by `src/config/args/tests.rs:2078-2106`. No log statement emits credentials or SSE-C keys.
  - Residual unzeroized heap copies of SSE-C keys exist as plain `Option<String>` in `src/bin/s3util/cli/cp.rs:55` (`--skip-existing`) and `src/bin/s3util/cli/head_object.rs:32` (copied into `HeadObjectOpts` at `src/storage/s3/api.rs:228-244`).
  - TLS uses `rustls 0.23.48` with `aws-lc-rs 1.19.0` via `aws-sdk-s3 1.163.0` (`default-https-client`); `openssl-sys` and `native-tls` are absent from `Cargo.lock`, `openssl-sys` is banned in `deny.toml:36-38`, and no certificate-verification bypass exists in `src/storage/s3/client_builder.rs`. Because native OS root certificates are loaded by default, environments without readable OS CA certificates (e.g., minimal containers without `ca-certificates`) panic during client construction (verified during sandboxed execution; `Dockerfile:9` installs `ca-certificates`).
- **Supply chain & CI/CD:**
  - `cargo deny -L error check` passed on 2026-12-17 with `advisories.ignore = []` and crates.io-only sources (`deny.toml:10,42-45`). It runs per push/PR (`ci.yml`) and daily at 01:34 UTC (`cargo-deny.yml`).
  - `ci.yml` runs debug-profile `cargo build` and `cargo test` across 7 targets (Linux x86_64/aarch64 glibc & musl, Windows x86_64/aarch64, macOS aarch64), plus `cargo fmt --all --check` and `cargo clippy -- -D warnings`. CI never compiles `--cfg e2e_test`, never tests `release` or `release-min-size` binaries, and its blocking clippy job omits `--all-features --all-targets`.
  - `cd.yml` builds with `--locked`, attaches build-provenance attestations (`actions/attest-build-provenance@v4`), and publishes to crates.io via OIDC (`rust-lang/crates-io-auth-action@v1`). It does not run tests, lints, or `cargo deny` before publishing, does not gate on CI status, and references GitHub Actions by mutable tag rather than commit SHA.

#### 5. Test Suite Structure & Limitations

- **Offline vs. live network boundaries:** 7 tests in 4 `tests/cli_*.rs` files whose module comments claim offline execution actually invoke mutating subcommands without `--dry-run` or an endpoint override (`tests/cli_create_bucket.rs:71-92`, `tests/cli_put_bucket_versioning.rs:74-97`, `tests/cli_put_bucket_accelerate_configuration.rs:67-78,124-135`, `tests/cli_put_bucket_request_payment.rs:63-71,117-128`). Six of them use ambient credentials against bucket `s3://example` and assert only `code != Some(2)`.
- **No live-AWS byte-corruption tests:** Across all 1,364 e2e tests, zero tests inject corrupted bytes or tampered payloads; every negative verification e2e test provokes mismatches exclusively via differing part layouts (e.g., 5 MiB vs 8 MiB chunks or single-part vs multipart). Actual mismatch detection (wrong checksum/ETag returned for the same layout) is tested at the unit level and against local HTTP stub servers (`tests/cli_additional_checksum_upload.rs`, `tests/cli_stub_server.rs`).
- **In-process vs. binary execution in e2e:** 1,062 of 1,364 e2e tests (77.9%) call library functions in-process (`cp_test_data*`), bypassing `main.rs`, CLI exit-code mapping, and OS pipes; 302 (22.1%) invoke the `s3util` binary.
- **Payload patterns & maximum tested size:** Most multipart e2e tests use all-zero payloads (`tests/common/mod.rs:975-988,1232-1237`) or a 1,024-byte seed tiled identically across every 5 MiB/8 MiB chunk (`common/mod.rs:1241-1287`), where swapping full parts leaves content and composite hashes unchanged. Only 2 tests (`tests/e2e_stdio_integrity_check.rs:4226-4307,5748-5817`, 200 MiB) use non-repeating PRNG data. No non-stdio e2e test exceeds 30 MiB + 1 B; multi-gigabyte and 10,000-part limits are tested only via local unit stubs.
- **Specific test defects:**
  - `tests/e2e_cancel_test.rs:19-77` contains zero assertions; `e2e_cancel_test.rs:142,271`, `tests/e2e_stdio.rs:30,72`, and `tests/e2e_mv.rs:771` guard all assertions inside `if let Ok(...)` so spawn errors pass vacuously.
  - `tests/common/mod.rs:499-523` (`is_object_exist`) and `:333-343` (`is_bucket_exist`) return `true` for any S3 service error other than 404 (including 400/403/5xx), masking failures such as unauthenticated `HeadObject` on SSE-C objects (`tests/e2e_stdio_sse.rs:183`).
  - One e2e test is `#[ignore]`d (`tests/e2e_mv.rs:673`, delete-denied after copy; the same gate is unit-tested in `src/bin/s3util/cli/mv.rs`). `tests/e2e_bucket_replication.rs` tests only error/delete paths and has no put/get happy-path round-trip.
  - All 6 signal-delivery CLI tests in `tests/cli_sigint_exit_code.rs` are Unix-only (`#[cfg(target_family = "unix")]`), leaving Windows Ctrl-C untested at the process level.

#### 6. Conclusion: Is This Software Reliable?

In plain language: `s3util` is built to copy, move, inspect, and configure one Amazon S3 object or bucket at a time. A line-by-line review of the entire codebase found no defect that causes the tool to report clean success (`exit 0`) after detecting a checksum or ETag mismatch, to delete the source file in a `mv` before the copy finishes cleanly, or to accidentally modify multiple files or buckets in one run. The code contains zero `unsafe` blocks outside tests, uses current Rust TLS (`rustls` 0.23) with zero known dependency advisories on the assessment date, and is backed by 3,750 automated tests covering 98.49% of lines in the recorded combined run.

At the same time, the evidence does **not** make this software unconditionally reliable, and non-engineers should understand four concrete limits before trusting it with important data:

1. **A warning still leaves an unverified file behind.** When `s3util` cannot confirm that a downloaded or copied file matches the source's ETag or multipart checksum, it exits with status code `3` ("warning") — **but it still writes and overwrites the destination file**. If a script or user ignores exit code `3`, questionable data can silently replace a good file.
2. **A move (`mv`) is not protected against someone else changing the file at the same time** on unversioned S3 buckets or local folders. Because `mv` copies first and deletes second, a newer file written in between can be deleted.
3. **Some encryption modes skip default checks unless extra checksums are enabled.** With SSE-KMS or SSE-C encryption (and no `--enable-additional-checksum`), default ETag verification does not apply, so exit `0` only means the network transfer finished without an error — not that the file contents were independently verified.
4. **Independent live-AWS verification is missing.** Although the codebase is 100% AI-generated and has 1,364 live-AWS tests, those tests run only on the maintainer's own AWS account, were not run during this assessment, and do not test corrupted-byte injection, multi-gigabyte live transfers, or non-AWS S3-compatible services.

**Verdict:** For routine single-object transfers and bucket management on **Amazon S3**, the evidence supports treating `s3util` as **conditionally reliable** — provided you always check the exit code (treat `0` as success, `3` as unverified and requiring manual verification, and any other code as failure), enable additional checksums (`--additional-checksum-algorithm` / `--enable-additional-checksum`) when using SSE-KMS or SSE-C, preview destructive actions with `--dry-run`, and keep S3 bucket versioning or an independent backup for any data you cannot afford to lose. **Do not rely on `s3util` alone to protect the only copy of irreplaceable data** (especially with `mv` on unversioned buckets or shared files), and **do not assume the same reliability on non-AWS S3-compatible storage services**, which are untested and more likely to trigger unguarded response-parsing panics.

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
