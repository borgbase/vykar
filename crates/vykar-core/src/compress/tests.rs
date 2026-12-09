use super::*;

#[test]
fn decompress_rejects_lz4_bomb() {
    // Craft a payload with a huge size prefix (1 GiB) but tiny compressed data
    let mut bomb = (1u32 << 30).to_le_bytes().to_vec();
    bomb.extend_from_slice(&[0u8; 10]);
    // Prepend LZ4 tag
    let mut data = vec![TAG_LZ4];
    data.extend_from_slice(&bomb);
    assert!(decompress(&data).is_err());
}

#[test]
fn decompress_rejects_lz4_impossible_declared_size() {
    // A declared size within the bomb limit but far beyond what the tiny
    // payload could expand to (max 255x) must be rejected BEFORE the
    // output buffer is zero-filled to the declared size.
    let mut forged = (16u32 << 20).to_le_bytes().to_vec(); // declares 16 MiB
    forged.extend_from_slice(&[0u8; 8]); // 8-byte body: max ~2 KiB output
    let mut data = vec![TAG_LZ4];
    data.extend_from_slice(&forged);
    let err = decompress(&data).unwrap_err().to_string();
    assert!(err.contains("impossible"), "got {err:?}");
}

#[test]
fn decompress_rejects_lz4_short_payload() {
    // Only tag + 2 bytes (need at least 4 for size prefix)
    let data = vec![TAG_LZ4, 0x00, 0x00];
    assert!(decompress(&data).is_err());
}

#[test]
fn compress_decompress_lz4_roundtrip() {
    let original = b"hello world, this is a test of lz4 compression";
    let compressed = compress(Compression::Lz4, original).unwrap();
    let decompressed = decompress(&compressed).unwrap();
    assert_eq!(decompressed, original);
}

#[test]
fn decompress_with_hint_matches_decompress() {
    let payloads: &[&[u8]] = &[b"", b"short", b"this payload is long enough to compress"];
    let codecs = [
        Compression::None,
        Compression::Lz4,
        Compression::Zstd { level: 3 },
    ];

    for codec in codecs {
        for payload in payloads {
            let encoded = compress(codec, payload).unwrap();
            let plain_a = decompress(&encoded).unwrap();
            let plain_b = decompress_with_hint(&encoded, Some(payload.len())).unwrap();
            assert_eq!(plain_a, plain_b);
        }
    }
}

#[test]
fn decompress_with_hint_caps_large_hint() {
    let payload = vec![0xAB; 1024];
    let encoded = compress(Compression::Zstd { level: 3 }, &payload).unwrap();
    let decoded = decompress_with_hint(&encoded, Some(usize::MAX)).unwrap();
    assert_eq!(decoded, payload);
}

#[test]
fn compressed_size_bound_is_upper_bound() {
    let codecs = [
        Compression::None,
        Compression::Lz4,
        Compression::Zstd { level: 3 },
    ];
    // Test a range of sizes including edge cases
    let sizes: &[usize] = &[0, 1, 15, 256, 4096, 65536];
    for codec in codecs {
        for &size in sizes {
            let data = vec![0xAB; size];
            let bound = compressed_size_bound(codec, size);
            let compressed = compress(codec, &data).unwrap();
            assert!(
                compressed.len() <= bound,
                "{codec:?} size={size}: compressed len {} > bound {bound}",
                compressed.len(),
            );
        }
    }
}

#[test]
fn compress_append_matches_compress() {
    let codecs = [
        Compression::None,
        Compression::Lz4,
        Compression::Zstd { level: 3 },
    ];
    let payloads: &[&[u8]] = &[
        b"",
        b"short",
        b"this payload is long enough to actually compress well with lz4",
    ];
    for codec in codecs {
        for payload in payloads {
            let standalone = compress(codec, payload).unwrap();
            let mut appended = Vec::new();
            compress_append(codec, payload, &mut appended).unwrap();
            assert_eq!(
                standalone,
                appended,
                "{codec:?} payload len {}: standalone vs append mismatch",
                payload.len(),
            );
            // Both must decompress to the original
            let recovered = decompress(&appended).unwrap();
            assert_eq!(recovered, *payload);
        }
    }
}

#[test]
fn compress_append_into_prefilled_buffer() {
    // Verify compress_append works correctly when the buffer already has data
    let prefix = b"existing-data";
    let payload = b"hello world, this is a test of appending into a non-empty buffer";
    let codecs = [
        Compression::None,
        Compression::Lz4,
        Compression::Zstd { level: 3 },
    ];
    for codec in codecs {
        let mut buf = prefix.to_vec();
        compress_append(codec, payload, &mut buf).unwrap();
        assert_eq!(&buf[..prefix.len()], prefix);
        let recovered = decompress(&buf[prefix.len()..]).unwrap();
        assert_eq!(recovered, payload);
    }
}

#[test]
fn compress_does_not_leave_oversized_buffer() {
    // Verify compress() shrinks after LZ4 compress_append (which resizes
    // to worst-case then truncates). shrink_to_fit is best-effort, so we
    // check that capacity isn't wildly above len rather than exact equality.
    let payload = vec![0x42; 8192];
    let compressed = compress(Compression::Lz4, &payload).unwrap();
    let excess = compressed.capacity() - compressed.len();
    assert!(
        excess <= compressed.len() / 4,
        "excess capacity {excess} is too large relative to len {}",
        compressed.len(),
    );
}

#[test]
fn decompress_metadata_roundtrip_all_codecs() {
    let payload = b"metadata payload for roundtrip test".to_vec();
    let codecs = [
        Compression::None,
        Compression::Lz4,
        Compression::Zstd { level: 3 },
    ];
    for codec in codecs {
        let compressed = compress(codec, &payload).unwrap();
        let decompressed = decompress_metadata(&compressed).unwrap();
        assert_eq!(decompressed, payload, "roundtrip failed for {codec:?}");
    }
}

#[test]
fn decompress_metadata_succeeds_above_chunk_limit() {
    // Data >32 MiB should fail with decompress() but succeed with decompress_metadata()
    let size = (MAX_DECOMPRESS_SIZE as usize) + 1024;
    let payload = vec![0x42; size];
    let compressed = compress(Compression::Zstd { level: 1 }, &payload).unwrap();

    // decompress() should fail (exceeds 32 MiB limit)
    assert!(decompress(&compressed).is_err());

    // decompress_metadata() should succeed (4 GiB limit)
    let decompressed = decompress_metadata(&compressed).unwrap();
    assert_eq!(decompressed, payload);
}

/// A zstd frame whose first block is compressed with declared size 0,
/// followed by a last raw block of 6 bytes. libzstd 1.5.7's streaming
/// decoder accepts it; the one-shot decoder rejects it.
pub(crate) const ZSTD_EMPTY_COMPRESSED_BLOCK: &[u8] = &[
    TAG_ZSTD, 0x28, 0xb5, 0x2f, 0xfd, 0x00, 0x34, 0x04, 0x00, 0x00, 0x31, 0x00, 0x00, 0x73, 0x48,
    0x9c, 0x6b, 0x93, 0x8f,
];

#[test]
fn chunk_decoders_reject_empty_compressed_block() {
    let frame = ZSTD_EMPTY_COMPRESSED_BLOCK;
    assert!(decompress(frame).is_err());
    assert!(decompress_with_hint(frame, Some(6)).is_err());
    let mut output = Vec::new();
    assert!(decompress_into_with_hint(frame, None, &mut output).is_err());
}

#[test]
fn chunk_decoders_reject_empty_zstd_payload() {
    let tag_only = [TAG_ZSTD];
    assert!(decompress(&tag_only).is_err());
    assert!(decompress_with_hint(&tag_only, Some(0)).is_err());
    assert!(decompress_metadata(&tag_only).is_err());
}

#[test]
fn decompress_rejects_unsized_zstd_frame_above_chunk_limit() {
    let size = (MAX_DECOMPRESS_SIZE as usize) + 1024;
    let mut compressed = Vec::new();
    compress_stream_zstd(&mut compressed, 1, |w| {
        std::io::Write::write_all(w, &vec![0x42; size])?;
        Ok(())
    })
    .unwrap();
    // Fails if zstd's `experimental` feature is on: `upper_bound` would then
    // return a block-count estimate here instead of `None`.
    assert!(zstd::bulk::Decompressor::upper_bound(&compressed[1..]).is_none());
    assert!(decompress(&compressed).is_err());
    assert_eq!(decompress_metadata(&compressed).unwrap().len(), size);
}

#[test]
fn decompress_unsized_zstd_frame_does_not_keep_limit_capacity() {
    let payload = vec![0x42; 4096];
    let mut compressed = Vec::new();
    compress_stream_zstd(&mut compressed, 1, |w| {
        std::io::Write::write_all(w, &payload)?;
        Ok(())
    })
    .unwrap();
    let decoded = decompress(&compressed).unwrap();
    assert_eq!(decoded, payload);
    assert!(decoded.capacity() < 1 << 20);
}

#[test]
fn decode_metadata_msgpack_matches_buffered_decode_all_codecs() {
    let value: std::collections::BTreeMap<String, Vec<u64>> = (0..2000)
        .map(|i| (format!("key-{i}"), (0..i % 17).collect()))
        .collect();
    let encoded = rmp_serde::to_vec(&value).unwrap();
    for codec in [
        Compression::None,
        Compression::Lz4,
        Compression::Zstd { level: 3 },
    ] {
        let compressed = compress(codec, &encoded).unwrap();
        let (decoded, size): (std::collections::BTreeMap<String, Vec<u64>>, u64) =
            decode_metadata_msgpack(&compressed).unwrap();
        assert_eq!(decoded, value, "{codec:?}");
        assert_eq!(size, encoded.len() as u64, "{codec:?}");
    }
}

#[test]
fn msgpack_stream_reader_reads_across_refills_and_counts() {
    let data: Vec<u8> = (0..400_000u32).map(|i| (i * 7 + i / 3) as u8).collect();
    let mut r = MsgpackStreamReader::new(&data[..]);
    let mut out = Vec::new();
    // Mixed exact reads straddling the 64 KiB buffer boundary.
    let mut sizes = [1usize, 3, 32, 7, 65_535, 2, 100_000].iter().cycle();
    while out.len() < 250_000 {
        let n = *sizes.next().unwrap();
        let mut chunk = vec![0u8; n];
        r.read_exact(&mut chunk).unwrap();
        out.extend_from_slice(&chunk);
    }
    let mut tail = vec![0u8; 10];
    let n = r.read(&mut tail).unwrap();
    out.extend_from_slice(&tail[..n]);
    assert_eq!(out[..], data[..out.len()]);
    assert_eq!(r.drain().unwrap(), data.len() as u64);

    let mut short = MsgpackStreamReader::new(&data[..10]);
    let mut buf = [0u8; 11];
    assert_eq!(
        short.read_exact(&mut buf).unwrap_err().kind(),
        std::io::ErrorKind::UnexpectedEof
    );
}

#[test]
fn decode_metadata_msgpack_rejects_truncated_zstd_tail() {
    // A frame truncated after the msgpack value must still be rejected,
    // as the buffered path would: the frame is read to its end.
    let mut encoded = rmp_serde::to_vec(&vec![7u64; 1000]).unwrap();
    encoded.extend((0..200_000u32).map(|i| (i.wrapping_mul(2_654_435_761) >> 24) as u8));
    let mut compressed = compress(Compression::Zstd { level: 3 }, &encoded).unwrap();
    compressed.truncate(compressed.len() - 16);
    assert!(decompress_metadata(&compressed).is_err());
    assert!(decode_metadata_msgpack::<Vec<u64>>(&compressed).is_err());
}

#[test]
fn decompress_metadata_rejects_empty_input() {
    assert!(decompress_metadata(&[]).is_err());
}

#[test]
fn decompress_metadata_rejects_unknown_tag() {
    assert!(decompress_metadata(&[0xFF]).is_err());
}

#[test]
fn roundtrip_none() {
    let data = b"hello world, no compression";
    let compressed = compress(Compression::None, data).unwrap();
    let decompressed = decompress(&compressed).unwrap();
    assert_eq!(decompressed, data);
}

#[test]
fn roundtrip_zstd() {
    let data = b"hello world, zstd compression test data here";
    let compressed = compress(Compression::Zstd { level: 3 }, data).unwrap();
    let decompressed = decompress(&compressed).unwrap();
    assert_eq!(decompressed, data);
}

#[test]
fn lz4_actually_compresses() {
    let data = vec![0x42u8; 10_000];
    let compressed = compress(Compression::Lz4, &data).unwrap();
    assert!(compressed.len() < data.len());
}

#[test]
fn decompress_empty_data_fails() {
    let result = decompress(b"");
    assert!(result.is_err());
    match result.unwrap_err() {
        VykarError::Decompression(msg) => assert_eq!(msg, "empty data"),
        other => panic!("expected Decompression error, got: {other}"),
    }
}

#[test]
fn decompress_unknown_tag_fails() {
    let result = decompress(&[0xFF, 0x00, 0x01]);
    assert!(result.is_err());
    match result.unwrap_err() {
        VykarError::UnknownCompressionTag(0xFF) => {}
        other => panic!("expected UnknownCompressionTag(0xFF), got: {other}"),
    }
}

#[test]
fn roundtrip_empty_payload_none() {
    let compressed = compress(Compression::None, b"").unwrap();
    let decompressed = decompress(&compressed).unwrap();
    assert_eq!(decompressed, b"");
}

#[test]
fn roundtrip_empty_payload_lz4() {
    let compressed = compress(Compression::Lz4, b"").unwrap();
    let decompressed = decompress(&compressed).unwrap();
    assert_eq!(decompressed, b"");
}

#[test]
fn roundtrip_empty_payload_zstd() {
    let compressed = compress(Compression::Zstd { level: 3 }, b"").unwrap();
    let decompressed = decompress(&compressed).unwrap();
    assert_eq!(decompressed, b"");
}

#[test]
fn from_config_valid() {
    assert_eq!(
        Compression::from_config("none", 3).unwrap(),
        Compression::None
    );
    assert_eq!(
        Compression::from_config("lz4", 3).unwrap(),
        Compression::Lz4
    );
    assert_eq!(
        Compression::from_config("zstd", 5).unwrap(),
        Compression::Zstd { level: 5 }
    );
}

#[test]
fn from_config_invalid() {
    let result = Compression::from_config("brotli", 3);
    assert!(result.is_err());
}

#[test]
fn from_config_rejects_out_of_range_zstd_level() {
    assert!(matches!(
        Compression::from_config("zstd", 23),
        Err(VykarError::Config(_))
    ));
    assert_eq!(
        Compression::from_config("zstd", -3).unwrap(),
        Compression::Zstd { level: -3 }
    );
    // The level is unused for lz4 and none.
    assert_eq!(
        Compression::from_config("lz4", 23).unwrap(),
        Compression::Lz4
    );
}

#[test]
fn from_config_auto() {
    assert_eq!(
        Compression::from_config("auto", 3).unwrap(),
        Compression::Auto { level: 3 }
    );
    assert_eq!(
        Compression::from_config("auto", -3).unwrap(),
        Compression::Auto { level: -3 }
    );
    assert!(matches!(
        Compression::from_config("auto", 23),
        Err(VykarError::Config(_))
    ));
}

#[test]
fn default_is_auto_level_3() {
    assert_eq!(DEFAULT_ZSTD_LEVEL, 3);
    assert_eq!(
        Compression::default(),
        Compression::Auto {
            level: DEFAULT_ZSTD_LEVEL
        }
    );
}

/// Kept at 3 so that the metadata bytes stay the same as those of
/// released binaries.
#[test]
fn metadata_zstd_level_is_3() {
    assert_eq!(METADATA_ZSTD_LEVEL, 3);
}

/// Pins the range the docs state; a zstd-sys upgrade that moves it must
/// update `configuration.md` too.
#[test]
fn zstd_level_range_matches_bundled_libzstd() {
    let range = zstd_level_range();
    assert_eq!(range, -131072..=22);
    for ok in [*range.start(), -5, -1, 0, 1, 3, 22, *range.end()] {
        assert_eq!(zstd_level_error(ok), None, "level {ok}");
    }
    for bad in [range.end() + 1, range.start() - 1, i32::MAX, i32::MIN] {
        let reason = zstd_level_error(bad).unwrap_or_else(|| panic!("level {bad}"));
        assert!(reason.contains(&bad.to_string()), "{reason}");
    }
}

const CHUNK_CODECS: [Compression; 2] = [Compression::Lz4, Compression::Zstd { level: 3 }];

fn chunk_payload(compression: Compression, data: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    compress_chunk_append(compression, data, &mut out).unwrap();
    out
}

#[test]
fn incompressible_fixture_does_not_compress() {
    let data = crate::testutil::incompressible_bytes(64 * 1024);
    for codec in CHUNK_CODECS {
        let compressed = compress(codec, &data).unwrap();
        // Not smaller than raw storage (`1 + len` bytes).
        assert!(compressed.len() > data.len(), "{codec:?}");
    }
}

#[test]
fn compress_chunk_append_stores_incompressible_data_raw() {
    let data = crate::testutil::incompressible_bytes(64 * 1024);
    for codec in [
        Compression::Lz4,
        Compression::Zstd { level: 3 },
        Compression::Zstd { level: -5 },
        Compression::Zstd { level: 19 },
    ] {
        let out = chunk_payload(codec, &data);
        assert_eq!(out[0], TAG_NONE, "{codec:?}");
        assert_eq!(&out[1..], &data[..], "{codec:?}");
        assert_eq!(out.len(), 1 + data.len(), "{codec:?}");
        assert_eq!(decompress(&out).unwrap(), data, "{codec:?}");
    }
}

#[test]
fn compress_chunk_append_keeps_smaller_output() {
    let data = vec![0x42; 10_000];
    for (codec, tag) in CHUNK_CODECS.into_iter().zip([TAG_LZ4, TAG_ZSTD]) {
        let out = chunk_payload(codec, &data);
        assert_eq!(out, compress(codec, &data).unwrap(), "{codec:?}");
        assert_eq!(out[0], tag, "{codec:?}");
    }
}

#[test]
fn compress_chunk_append_tiny_and_empty_inputs() {
    for data in [&b""[..], b"x", b"short"] {
        for codec in CHUNK_CODECS {
            let out = chunk_payload(codec, data);
            assert_eq!(out[0], TAG_NONE, "{codec:?} {data:?}");
            assert_eq!(&out[1..], data, "{codec:?} {data:?}");
        }
        assert_eq!(
            chunk_payload(Compression::None, data),
            compress(Compression::None, data).unwrap()
        );
    }
}

#[test]
fn compress_chunk_append_into_prefilled_buffer() {
    let prefix = b"existing-data";
    let incompressible = crate::testutil::incompressible_bytes(4096);
    let compressible = vec![0x42; 4096];
    for codec in CHUNK_CODECS {
        let mut buf = prefix.to_vec();
        compress_chunk_append(codec, &incompressible, &mut buf).unwrap();
        assert_eq!(&buf[..prefix.len()], prefix, "{codec:?}");
        assert_eq!(buf[prefix.len()], TAG_NONE, "{codec:?}");
        assert_eq!(&buf[prefix.len() + 1..], &incompressible[..], "{codec:?}");

        let mut buf = prefix.to_vec();
        compress_chunk_append(codec, &compressible, &mut buf).unwrap();
        assert_eq!(&buf[..prefix.len()], prefix, "{codec:?}");
        assert_eq!(
            &buf[prefix.len()..],
            &compress(codec, &compressible).unwrap()[..],
            "{codec:?}"
        );
    }
}

#[test]
fn keeps_compressed_is_strict() {
    assert!(keeps_compressed(10, 10));
    assert!(!keeps_compressed(11, 10));
    assert!(!keeps_compressed(12, 10));
}

#[test]
fn compress_chunk_append_within_size_bound() {
    let payloads = [
        Vec::new(),
        b"x".to_vec(),
        b"short".to_vec(),
        vec![0x42; 10_000],
        crate::testutil::incompressible_bytes(64 * 1024),
    ];
    for data in &payloads {
        for codec in [
            Compression::None,
            Compression::Lz4,
            Compression::Zstd { level: 3 },
            Compression::Auto { level: 3 },
        ] {
            let out = chunk_payload(codec, data);
            assert!(out.len() <= compressed_size_bound(codec, data.len()));
            assert!(out.len() <= 1 + data.len());
        }
        assert_eq!(
            compressed_size_bound(Compression::Auto { level: 3 }, data.len()),
            compressed_size_bound(Compression::Zstd { level: 3 }, data.len())
        );
    }
}

#[test]
fn order0_entropy_bits_known_histograms() {
    let mut one_bin = [0u32; 256];
    one_bin[7] = 1000;
    assert_eq!(order0_entropy_bits(&one_bin), 0.0);

    let mut two_bins = [0u32; 256];
    two_bins[0] = 500;
    two_bins[255] = 500;
    assert!((order0_entropy_bits(&two_bins) - 1.0).abs() < 1e-12);

    let uniform = [64u32; 256];
    assert!((order0_entropy_bits(&uniform) - 8.0).abs() < 1e-12);

    assert_eq!(order0_entropy_bits(&[0u32; 256]), 0.0);
}

#[test]
fn probe_windows_are_evenly_spaced() {
    const W: usize = AUTO_PROBE_WINDOW_LEN;
    let starts = |len: usize| -> Vec<usize> {
        (0..AUTO_PROBE_WINDOWS)
            .map(|i| probe_window_start(len, i))
            .collect()
    };
    assert_eq!(starts(4 * W), vec![0, W, 2 * W, 3 * W]);

    let len = 1024 * 1024;
    let s = starts(len);
    assert_eq!(s[0], 0);
    assert_eq!(s[AUTO_PROBE_WINDOWS - 1], len - W);
    let gaps: Vec<usize> = s.windows(2).map(|w| w[1] - w[0]).collect();
    let (min, max) = (gaps.iter().min().unwrap(), gaps.iter().max().unwrap());
    assert!(max - min <= 1, "{gaps:?}");
}

#[test]
fn auto_probe_flags_random_and_passes_redundant_data() {
    for n in [4096, 64 * 1024, 2 * 1024 * 1024] {
        let data = crate::testutil::incompressible_bytes(n);
        assert!(sample_entropy_bits(&data) >= AUTO_RAW_ENTROPY_BITS, "{n}");
        assert_eq!(auto_codec(3, &data), Compression::None, "{n}");
    }
    let text = b"the quick brown fox ".repeat(2 * 1024 * 1024 / 20);
    for data in [vec![0x42; 2 * 1024 * 1024], text] {
        assert!(sample_entropy_bits(&data) < AUTO_RAW_ENTROPY_BITS);
        assert_eq!(auto_codec(3, &data), Compression::Zstd { level: 3 });
    }
}

#[test]
fn auto_probe_samples_beyond_the_first_window() {
    const MIB: usize = 1024 * 1024;
    // First window random, the other three zeros: about 2.5 bits/byte.
    let mut data = crate::testutil::incompressible_bytes(MIB);
    data.resize(4 * MIB, 0);
    assert!(sample_entropy_bits(&data) < AUTO_RAW_ENTROPY_BITS);
    assert_eq!(auto_codec(3, &data), Compression::Zstd { level: 3 });

    // Every sampled window random; a zero run between windows is not
    // seen.
    let mut data = crate::testutil::incompressible_bytes(4 * MIB);
    let gap = AUTO_PROBE_WINDOW_LEN..probe_window_start(data.len(), 1);
    assert!(!gap.is_empty());
    data[gap].fill(0);
    assert_eq!(auto_codec(3, &data), Compression::None);
}

#[test]
fn compress_chunk_append_auto() {
    let auto = Compression::Auto { level: 3 };

    let random = crate::testutil::incompressible_bytes(64 * 1024);
    let out = chunk_payload(auto, &random);
    assert_eq!(out[0], TAG_NONE);
    assert_eq!(&out[1..], &random[..]);
    assert_eq!(out.len(), 1 + random.len());

    let redundant = vec![0x42; 10_000];
    let out = chunk_payload(auto, &redundant);
    assert_eq!(out[0], TAG_ZSTD);
    assert_eq!(
        out,
        compress(Compression::Zstd { level: 3 }, &redundant).unwrap()
    );

    // Low entropy but zstd does not shrink it: the raw fallback applies.
    let out = chunk_payload(auto, b"short");
    assert_eq!(out[0], TAG_NONE);
    assert_eq!(&out[1..], b"short");

    let out = chunk_payload(Compression::Auto { level: -5 }, &redundant);
    assert_eq!(out[0], TAG_ZSTD);
    assert_eq!(decompress(&out).unwrap(), redundant);

    // High order-0 entropy but LZ-redundant: zstd shrinks it, auto's
    // probe stores it raw. This tells auto apart from zstd.
    let repeated = crate::testutil::incompressible_bytes(32 * 1024).repeat(8);
    let zstd_out = chunk_payload(Compression::Zstd { level: 3 }, &repeated);
    assert_eq!(zstd_out[0], TAG_ZSTD);
    assert!(zstd_out.len() < repeated.len() / 2, "{}", zstd_out.len());
    let out = chunk_payload(auto, &repeated);
    assert_eq!(out[0], TAG_NONE);
    assert_eq!(&out[1..], &repeated[..]);
}

#[test]
fn compress_auto_matches_probe() {
    let auto = Compression::Auto { level: 3 };
    let random = crate::testutil::incompressible_bytes(64 * 1024);
    let out = compress(auto, &random).unwrap();
    assert_eq!(out[0], TAG_NONE);
    assert_eq!(decompress(&out).unwrap(), random);

    let redundant = vec![0x42; 10_000];
    assert_eq!(
        compress(auto, &redundant).unwrap(),
        compress(Compression::Zstd { level: 3 }, &redundant).unwrap()
    );
}

#[test]
fn zstd_level_change_reinit() {
    let data = b"hello world, test zstd level change reinit path";

    let compressed_1 = compress(Compression::Zstd { level: 1 }, data).unwrap();
    let decompressed_1 = decompress(&compressed_1).unwrap();
    assert_eq!(decompressed_1, data);

    let compressed_9 = compress(Compression::Zstd { level: 9 }, data).unwrap();
    let decompressed_9 = decompress(&compressed_9).unwrap();
    assert_eq!(decompressed_9, data);
}

#[test]
fn compress_stream_zstd_roundtrip() {
    let payload = b"hello world, this is a stream compression test payload";
    let mut buf = Vec::new();
    compress_stream_zstd(&mut buf, 3, |encoder| {
        use std::io::Write;
        encoder
            .write_all(payload)
            .map_err(|e| VykarError::Other(format!("write: {e}")))?;
        Ok(())
    })
    .unwrap();

    // First byte should be the ZSTD tag
    assert_eq!(buf[0], TAG_ZSTD);

    // Should decompress to the original payload
    let decompressed = decompress(&buf).unwrap();
    assert_eq!(decompressed, payload);
}

#[test]
fn compress_stream_zstd_into_prefilled_buffer() {
    let prefix = b"existing-data";
    let payload = b"stream compressed payload";
    let mut buf = prefix.to_vec();
    compress_stream_zstd(&mut buf, 3, |encoder| {
        use std::io::Write;
        encoder
            .write_all(payload)
            .map_err(|e| VykarError::Other(format!("write: {e}")))?;
        Ok(())
    })
    .unwrap();

    assert_eq!(&buf[..prefix.len()], prefix);
    let decompressed = decompress(&buf[prefix.len()..]).unwrap();
    assert_eq!(decompressed, payload);
}

#[test]
fn compress_stream_zstd_mixed_write_sizes_roundtrip() {
    // Tiny writes (staged), a write larger than the staging buffer
    // (passed through), and tiny writes again: the stream must decode to
    // exactly the concatenation, in order.
    use std::io::Write;
    let mut expected = Vec::new();
    let mut buf = Vec::new();
    compress_stream_zstd(&mut buf, 3, |w| {
        for i in 0..100_000u32 {
            let b = [(i % 251) as u8];
            w.write_all(&b)?;
            expected.extend_from_slice(&b);
        }
        let big: Vec<u8> = (0..(ZSTD_STREAM_INPUT_BUFFER * 3 + 17))
            .map(|i| (i * 7 % 256) as u8)
            .collect();
        w.write_all(&big)?;
        expected.extend_from_slice(&big);
        for i in 0..1000u32 {
            let b = i.to_le_bytes();
            w.write_all(&b)?;
            expected.extend_from_slice(&b);
        }
        Ok(())
    })
    .unwrap();
    assert_eq!(buf[0], TAG_ZSTD);
    assert_eq!(decompress(&buf).unwrap(), expected);
}

#[test]
fn decompress_into_with_hint_matches_decompress() {
    let payloads: &[&[u8]] = &[
        b"",
        b"tiny",
        b"larger test payload for decompress_into hint checks",
    ];
    let codecs = [
        Compression::None,
        Compression::Lz4,
        Compression::Zstd { level: 3 },
    ];

    let mut output = Vec::new();
    for codec in codecs {
        for payload in payloads {
            let encoded = compress(codec, payload).unwrap();
            let expected = decompress(&encoded).unwrap();
            // With exact hint
            decompress_into_with_hint(&encoded, Some(payload.len()), &mut output).unwrap();
            assert_eq!(output, expected, "{codec:?} hint=Some(exact)");
            // Without hint
            output.clear();
            decompress_into_with_hint(&encoded, None, &mut output).unwrap();
            assert_eq!(output, expected, "{codec:?} hint=None");
        }
    }
}

#[test]
fn decompress_into_with_hint_reuses_buffer() {
    let mut output = Vec::with_capacity(1024);
    let ptr_before = output.as_ptr();

    let data1 = b"first payload for buffer reuse test";
    let encoded1 = compress(Compression::Lz4, data1).unwrap();
    decompress_into_with_hint(&encoded1, Some(data1.len()), &mut output).unwrap();
    assert_eq!(output, data1);

    let data2 = b"second payload";
    let encoded2 = compress(Compression::Lz4, data2).unwrap();
    decompress_into_with_hint(&encoded2, Some(data2.len()), &mut output).unwrap();
    assert_eq!(output, data2);

    // Buffer should still be using the same allocation (data2 fits in original capacity)
    assert_eq!(output.as_ptr(), ptr_before);
}

#[test]
fn decompress_into_with_hint_caps_large_hint() {
    let payload = vec![0xAB; 1024];
    let encoded = compress(Compression::Zstd { level: 3 }, &payload).unwrap();
    let mut output = Vec::new();
    decompress_into_with_hint(&encoded, Some(usize::MAX), &mut output).unwrap();
    assert_eq!(output, payload);
}

#[test]
fn decompress_into_with_hint_empty_data_fails() {
    let mut output = Vec::new();
    let result = decompress_into_with_hint(b"", None, &mut output);
    assert!(result.is_err());
    match result.unwrap_err() {
        VykarError::Decompression(msg) => assert_eq!(msg, "empty data"),
        other => panic!("expected Decompression error, got: {other}"),
    }
}

#[test]
fn zstd_metadata_reader_reads_a_frame_and_rejects_it_truncated() {
    let payload: Vec<u8> = (0..200_000u32)
        .map(|i| (i.wrapping_mul(2_654_435_761) >> 24) as u8)
        .collect();
    let mut compressed = Vec::new();
    compress_stream_zstd(&mut compressed, 3, |w| {
        std::io::Write::write_all(w, &payload)?;
        Ok(())
    })
    .unwrap();

    let mut out = Vec::new();
    zstd_metadata_reader(&compressed)
        .unwrap()
        .read_to_end(&mut out)
        .unwrap();
    assert_eq!(out, payload);

    for cut in [compressed.len() / 2, compressed.len() - 1] {
        let mut out = Vec::new();
        let read = zstd_metadata_reader(&compressed[..cut])
            .unwrap()
            .read_to_end(&mut out);
        assert!(read.is_err(), "cut at {cut} must fail");
        assert!(decompress_metadata(&compressed[..cut]).is_err());
    }
}

#[test]
fn zstd_metadata_reader_rejects_other_codecs() {
    let none = compress(Compression::None, b"x").unwrap();
    let lz4 = compress(Compression::Lz4, b"x").unwrap();
    for data in [&[][..], &none, &lz4] {
        assert!(matches!(
            zstd_metadata_reader(data),
            Err(VykarError::Decompression(_))
        ));
    }
    assert!(matches!(
        zstd_metadata_reader(&[0xEE, 1, 2, 3]),
        Err(VykarError::UnknownCompressionTag(0xEE))
    ));
}

#[test]
fn limited_read_fails_once_past_its_limit() {
    let mut out = Vec::new();
    let at_limit = LimitedRead {
        inner: &[7u8; 10][..],
        left: 10,
    }
    .read_to_end(&mut out);
    assert_eq!(at_limit.unwrap(), 10);

    let err = LimitedRead {
        inner: &[7u8; 10][..],
        left: 9,
    }
    .read_to_end(&mut Vec::new())
    .unwrap_err();
    assert!(err.to_string().contains("exceeds limit"), "got {err}");
}

/// Patterned plaintext of `len` bytes that zstd and lz4 compress well.
fn patterned(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8).collect()
}

const ABOVE_DATA_LIMIT: usize = 40 << 20;

#[test]
fn tree_kind_decodes_zstd_and_lz4_above_data_limit() {
    let payload = patterned(ABOVE_DATA_LIMIT);
    for codec in [Compression::Zstd { level: 1 }, Compression::Lz4] {
        let compressed = compress(codec, &payload).unwrap();
        let mut out = Vec::new();
        decompress_chunk_into(&compressed, None, ChunkKind::Tree, &mut out).unwrap();
        assert!(out == payload, "{codec:?}");
        decompress_chunk_into(&compressed, Some(payload.len()), ChunkKind::Tree, &mut out).unwrap();
        assert!(out == payload, "{codec:?} with hint");
        assert!(
            decompress_chunk_into(&compressed, None, ChunkKind::Data, &mut out).is_err(),
            "{codec:?}"
        );
        assert!(
            decompress_into_with_hint(&compressed, None, &mut out).is_err(),
            "{codec:?}"
        );
    }
}

#[test]
fn none_tag_is_not_size_checked_for_either_kind() {
    let payload = patterned(ABOVE_DATA_LIMIT);
    let stored = compress(Compression::None, &payload).unwrap();
    for kind in [ChunkKind::Data, ChunkKind::Tree] {
        let mut out = Vec::new();
        decompress_chunk_into(&stored, None, kind, &mut out).unwrap();
        assert!(out == payload, "{kind:?}");
    }
}

#[test]
fn tree_kind_decodes_unsized_zstd_frame_above_data_limit() {
    let payload = patterned(ABOVE_DATA_LIMIT);
    let mut compressed = Vec::new();
    compress_stream_zstd(&mut compressed, 1, |w| {
        std::io::Write::write_all(w, &payload)?;
        Ok(())
    })
    .unwrap();
    assert!(zstd::bulk::Decompressor::upper_bound(&compressed[1..]).is_none());
    let mut out = Vec::new();
    decompress_chunk_into(&compressed, None, ChunkKind::Tree, &mut out).unwrap();
    assert!(out == payload);
    assert!(decompress_chunk_into(&compressed, None, ChunkKind::Data, &mut out).is_err());
}

#[test]
fn tree_kind_unsized_zstd_frame_does_not_keep_limit_capacity() {
    let payload = vec![0x42; 4096];
    let mut compressed = Vec::new();
    compress_stream_zstd(&mut compressed, 1, |w| {
        std::io::Write::write_all(w, &payload)?;
        Ok(())
    })
    .unwrap();
    let mut out = Vec::new();
    decompress_chunk_into(&compressed, None, ChunkKind::Tree, &mut out).unwrap();
    assert_eq!(out, payload);
    assert!(out.capacity() < 1 << 20);
}

/// The first one-shot attempt for an unsized frame reserves at most the
/// data-chunk limit, whatever the kind; every other case is unchanged.
#[test]
fn zstd_bulk_capacity_first_attempt() {
    let data = MAX_DECOMPRESS_SIZE as usize;
    let tree = MAX_TREE_DECOMPRESS_SIZE as usize;
    // Unsized frame: the data limit first, for both kinds.
    assert_eq!(zstd_bulk_capacity(None, None, tree).unwrap(), (data, false));
    assert_eq!(zstd_bulk_capacity(None, None, data).unwrap(), (data, false));
    // Data results as before the tree kind existed.
    assert_eq!(zstd_bulk_capacity(Some(0), None, data).unwrap(), (1, true));
    assert_eq!(
        zstd_bulk_capacity(Some(100), None, data).unwrap(),
        (100, true)
    );
    assert_eq!(
        zstd_bulk_capacity(Some(data + 1), None, data).unwrap(),
        (data, true)
    );
    assert_eq!(zstd_bulk_capacity(None, Some(0), data).unwrap(), (1, true));
    assert_eq!(
        zstd_bulk_capacity(None, Some(data), data).unwrap(),
        (data, true)
    );
    assert!(zstd_bulk_capacity(None, Some(data + 1), data).is_err());
    // A recorded size between the two limits is accepted only as a tree chunk.
    assert_eq!(
        zstd_bulk_capacity(None, Some(data + 1), tree).unwrap(),
        (data + 1, true)
    );
    assert!(zstd_bulk_capacity(None, Some(tree + 1), tree).is_err());
}

#[test]
fn tree_kind_rejects_corrupt_zstd_frames() {
    let mut out = Vec::new();
    assert!(decompress_chunk_into(&[TAG_ZSTD], None, ChunkKind::Tree, &mut out).is_err());
    assert!(
        decompress_chunk_into(ZSTD_EMPTY_COMPRESSED_BLOCK, None, ChunkKind::Tree, &mut out)
            .is_err()
    );
    assert!(
        decompress_chunk_into(
            ZSTD_EMPTY_COMPRESSED_BLOCK,
            Some(6),
            ChunkKind::Tree,
            &mut out
        )
        .is_err()
    );
}
