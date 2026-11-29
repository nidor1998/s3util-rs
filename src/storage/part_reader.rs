use tokio::io::{AsyncRead, AsyncReadExt};

/// The most bytes of a part held in memory at once while hashing a local file.
pub(crate) const MAX_PIECE_SIZE: usize = 1024 * 1024;

/// Reads exactly `size` bytes from `reader` and hands them to `consume` in order.
///
/// A part can be as large as the whole object (a single-part or full-object
/// checksum of a multi-gigabyte download), so it is never loaded as one buffer:
/// `consume` receives pieces of at most [`MAX_PIECE_SIZE`] bytes, and `buffer`
/// is reused between calls.
///
/// A zero-sized part is consumed as one empty piece, so that a hasher sees the
/// same calls as it would for a whole-part buffer. Like `read_exact`, a reader
/// that ends early is an `UnexpectedEof` error.
pub(crate) async fn read_part_in_pieces<R: AsyncRead + Unpin>(
    reader: &mut R,
    size: u64,
    buffer: &mut Vec<u8>,
    mut consume: impl FnMut(&[u8]),
) -> std::io::Result<()> {
    if size == 0 {
        consume(&[]);
        return Ok(());
    }

    let mut remaining = size;
    while 0 < remaining {
        let piece_size = remaining.min(MAX_PIECE_SIZE as u64) as usize;
        if buffer.len() < piece_size {
            buffer.resize(piece_size, 0);
        }
        reader.read_exact(&mut buffer[..piece_size]).await?;
        consume(&buffer[..piece_size]);
        remaining -= piece_size as u64;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_data(size: usize) -> Vec<u8> {
        (0..size).map(|i| (i % 251) as u8).collect()
    }

    #[tokio::test]
    async fn a_large_part_is_consumed_in_bounded_pieces_and_in_order() {
        // Three full pieces and a 5 byte tail.
        let data = test_data(3 * 1024 * 1024 + 5);
        let mut reader = data.as_slice();
        let mut buffer = Vec::new();
        let mut piece_sizes = Vec::new();
        let mut consumed = Vec::new();

        read_part_in_pieces(&mut reader, data.len() as u64, &mut buffer, |piece| {
            piece_sizes.push(piece.len());
            consumed.extend_from_slice(piece);
        })
        .await
        .unwrap();

        assert_eq!(piece_sizes, vec![1024 * 1024, 1024 * 1024, 1024 * 1024, 5]);
        assert!(consumed == data);
        assert!(buffer.capacity() <= 1024 * 1024);
    }

    #[tokio::test]
    async fn only_the_requested_size_is_read() {
        let data = test_data(100);
        let mut reader = data.as_slice();
        let mut buffer = Vec::new();
        let mut consumed = Vec::new();

        read_part_in_pieces(&mut reader, 60, &mut buffer, |piece| {
            consumed.extend_from_slice(piece)
        })
        .await
        .unwrap();

        assert_eq!(consumed, data[..60]);
        assert_eq!(reader.len(), 40);
    }

    #[tokio::test]
    async fn a_zero_sized_part_is_consumed_as_one_empty_piece() {
        let mut reader: &[u8] = b"abc";
        let mut buffer = Vec::new();
        let mut piece_sizes = Vec::new();

        read_part_in_pieces(&mut reader, 0, &mut buffer, |piece| {
            piece_sizes.push(piece.len())
        })
        .await
        .unwrap();

        assert_eq!(piece_sizes, vec![0]);
        assert_eq!(reader.len(), 3);
    }

    #[tokio::test]
    async fn a_reader_that_ends_early_is_unexpected_eof() {
        let data = test_data(2 * 1024 * 1024);
        let mut reader = data.as_slice();
        let mut buffer = Vec::new();

        let error = read_part_in_pieces(&mut reader, data.len() as u64 + 1, &mut buffer, |_| {})
            .await
            .unwrap_err();

        assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof);
    }
}
