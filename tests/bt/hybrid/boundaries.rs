//! 仅变更一处布局或发现标志，避免解析器因为无关字段缺失而提前拒绝。
use super::*;

fn v1(files: &[Vec<u8>], private: usize) -> Result<Torrent, BtError> {
    let info = dict(&[
        (b"files", list(files)),
        (b"name", bytes(b"archive")),
        (b"piece length", int(SIZE)),
        (b"pieces", bytes(&Sha1::digest(b"abc"))),
        (b"private", int(private)),
    ]);
    Torrent::parse(&dict(&[(b"info", info)]))
}

#[test]
fn private_flag_must_be_zero_or_one_before_discovery_is_allowed() {
    let files = [entry(&[b"file"], 3)];
    assert!(!v1(&files, 0).unwrap().is_private());
    assert!(v1(&files, 1).unwrap().is_private());
    for value in [2, 255] {
        assert_eq!(v1(&files, value).unwrap_err(), BtError::Metainfo);
    }
}

#[test]
fn utf8_root_alias_must_agree_with_the_hybrid_root() {
    for name in [b"archive", b"another"] {
        let mut info = Sample::new(true).info();
        let at = info
            .windows(15)
            .position(|s| s == b"12:piece length")
            .unwrap();
        let mut alias = bytes(b"name.utf-8");
        alias.extend(bytes(name));
        info.splice(at..at, alias);
        let parsed = Torrent::parse(&metainfo(&info, dict(&[])));
        if name == b"archive" {
            parsed.unwrap();
        } else {
            assert_eq!(parsed.unwrap_err(), BtError::Metainfo);
        }
    }
}

#[test]
fn v1_real_files_need_a_path_of_one_to_128_components() {
    let valid = entry(&[b"a".as_slice(); 128], 3);
    assert_eq!(v1(&[valid], 0).unwrap().files()[0].path.len(), 129);
    for bad in [
        entry(&[], 3),
        entry(&[b"a".as_slice(); 129], 3),
        dict(&[(b"length", int(3))]),
    ] {
        assert_eq!(v1(&[bad], 0).unwrap_err(), BtError::Metainfo);
    }
}

#[test]
fn virtual_padding_cannot_expand_a_tiny_metainfo_beyond_the_resource_ceiling() {
    assert_eq!(
        v1(&[entry(&[b"a"], 3), pad(64 * 1024 * 1024 + 1)], 0).unwrap_err(),
        BtError::Unsupported
    );
}

#[test]
fn parent_path_collisions_are_rejected_in_either_file_order() {
    let a = entry(&[b"a"], 1);
    let child = entry(&[b"a", b"b"], 2);
    for files in [[a.clone(), child.clone()], [child, a]] {
        assert_eq!(v1(&files, 0).unwrap_err(), BtError::Metainfo);
    }
    v1(&[entry(&[b"a"], 1), entry(&[b"ab", b"b"], 2)], 0).unwrap();
}
