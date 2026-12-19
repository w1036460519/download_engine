//! 模拟 Kad 搜索结果。无法定位下一条记录时整包丢弃，可解码的无效来源只跳过一条。
use super::{packets::*, *};
const KEY: [u8; 16] = *b"file-tag-fixture";
const SIZE: u64 = (1u64 << 32) + 7;

async fn lookup(batches: Vec<Vec<Vec<u8>>>, expected: &[[u8; 16]]) {
    let f = Fixture::new().await;
    let udp = UdpSocket::bind(listen()).await.unwrap();
    let node = bind(&f, vec![address(&udp)]).await;
    let t = f.add(&url(SIZE, KEY)).await;
    let track = node.track(&t, READER, local()).await.unwrap();
    let wire = async {
        route(&udp, &node, KEY, 2).await;
        assert_eq!(recv(&udp, &node).await, query(KEY, SIZE));
        for rows in batches {
            send(&udp, &node, &result(KEY, &rows)).await;
        }
    };
    let (r, ()) = tokio::join!(track.search(deadline()), wire);
    let report = r.unwrap();
    let mut users: Vec<_> = report.peers.iter().map(|p| p.user_hash()).collect();
    users.sort();
    assert_eq!(users, expected);
    assert_eq!((report.requests, report.responses), (1, 1));
    node.shutdown().await;
    f.close().await;
}

fn tagged(count: u8, extra: &[u8]) -> Vec<u8> {
    let mut row = hit([2; 16], 4700, 4, 0, None);
    row[16] += count;
    row.extend(extra);
    row
}

fn good() -> Vec<u8> {
    hit(USER, 4701, 4, 0, Some(SIZE))
}

#[tokio::test]
async fn size_blob_is_little_endian_and_must_match_all_eight_bytes() {
    let mut blob = vec![10, 1, 0, 2, 8];
    blob.extend(SIZE.to_le_bytes());
    let mut low_only = tagged(1, &blob);
    low_only[..16].copy_from_slice(&wire_id([3; 16]));
    let high = low_only.len() - 4;
    low_only[high] = 0;
    lookup(vec![vec![low_only, tagged(1, &blob)]], &[[2; 16]]).await;
}

#[tokio::test]
async fn opaque_extension_tags_and_long_names_preserve_record_alignment() {
    let mut extra = vec![1, 1, 0, 0x71];
    extra.extend([0; 16]);
    extra.extend([2, 1, 0, 0x72, 2, 0, 1, 2, 4, 1, 0, 0x73, 0, 0, 0, 0]);
    extra.extend([10, 1, 0, 0x74, 2, 7, 8, 9, 2, 0, 0xfd, 0, 1]);
    let row = tagged(5, &extra);
    lookup(vec![vec![row, good()]], &[[2; 16], USER]).await;
}

#[tokio::test]
async fn invalid_tag_layout_discards_prior_rows_in_the_same_datagram() {
    let mut many = tagged(0, &[]);
    many[16] = 33;
    let mut batches = Vec::new();
    for bad in [
        many,
        tagged(1, &[0x7f, 1, 0, 3]),
        tagged(1, &[10, 1, 0, 2, 1, 7]),
        tagged(1, &[9, 1, 0, 0xff, 4]),
        tagged(2, &[2, 1, 0, 0xf8, 1, 0, b'1', 2, 1, 0, 0xf8, 1, 0, b'2']),
    ] {
        batches.push(vec![hit([8; 16], 4708, 4, 0, None), bad]);
    }
    batches.push(vec![good()]);
    lookup(batches, &[USER]).await;
}

#[tokio::test]
async fn oversized_integer_fields_cannot_wrap_into_valid_endpoint_or_options() {
    let mut rows = Vec::new();
    for (n, key, value) in [
        (1, 0xfdu8, 65537u64),
        (2, 0xfc, 65537),
        (3, 0xf3, 256),
        (4, 0xfe, 0x1_7f000001),
    ] {
        let mut row = wire_id([n; 16]).to_vec();
        row.push(5);
        for (field, normal) in [
            (0xff, 4),
            (0xfe, 0x7f000001),
            (0xfd, 4700 + n as u64),
            (0xfc, 4800),
            (0xf3, 0),
        ] {
            row.extend([11, 1, 0, field]);
            row.extend(if field == key { value } else { normal }.to_le_bytes());
        }
        rows.push(row);
    }
    rows.push(good());
    lookup(vec![rows], &[USER]).await;
}

#[tokio::test]
async fn unusable_peer_does_not_hide_the_next_valid_entry() {
    let rows = vec![
        hit([0; 16], 4702, 4, 0, None),
        hit([1; 16], 0, 4, 0, None),
        hit([2; 16], 4703, 4, 0, Some(0)),
        hit([3; 16], 4704, 2, 0, None),
        hit([4; 16], 4705, 6, 0, None),
        good(),
    ];
    lookup(vec![rows], &[USER]).await;
}
