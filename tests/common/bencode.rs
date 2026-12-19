//! 测试对端独立拼接字典。键的顺序由测试指定。
pub(crate) fn bytes(data: &[u8]) -> Vec<u8> {
    let mut out = format!("{}:", data.len()).into_bytes();
    out.extend(data);
    out
}
pub(crate) fn int(n: usize) -> Vec<u8> {
    format!("i{n}e").into_bytes()
}
pub(crate) fn dict(items: &[(&[u8], Vec<u8>)]) -> Vec<u8> {
    let mut out = vec![b'd'];
    for (key, value) in items {
        out.extend(bytes(key));
        out.extend(value);
    }
    out.push(b'e');
    out
}
