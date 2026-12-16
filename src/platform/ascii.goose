import std;

// --- ASCII / string utilities ---
fn to_ascii_lower_byte(c: u8) -> u8 {
    if c >= 'A' && c <= 'Z' { return c + 32; }
    return c;
}

fn ascii_eq_ignore_case(a: const u8[:], b: const u8[:]) -> bool {
    if a.len != b.len { return false; }
    for i in a.len {
        if to_ascii_lower_byte(a[i]) != to_ascii_lower_byte(b[i]) { return false; }
    }
    return true;
}

fn ascii_starts_with(s: const u8[:], prefix: const u8[:]) -> bool {
    if s.len < prefix.len { return false; }
    return s[..prefix.len] == prefix;
}

fn ascii_ends_with(s: const u8[:], suffix: const u8[:]) -> bool {
    if s.len < suffix.len { return false; }
    return s[s.len - suffix.len..] == suffix;
}

fn ascii_starts_with_ci(s: const u8[:], prefix: const u8[:]) -> bool {
    if s.len < prefix.len { return false; }
    return ascii_eq_ignore_case(s[..prefix.len], prefix);
}

fn ascii_trim(s: const u8[:]) -> const u8[:] {
    var lo: i64 = 0;
    var hi: i64 = s.len;
    while lo < hi && (s[lo] == ' ' || s[lo] == '\t' || s[lo] == '\r' || s[lo] == '\n') { lo += 1; }
    while hi > lo && (s[hi - 1] == ' ' || s[hi - 1] == '\t' || s[hi - 1] == '\r' || s[hi - 1] == '\n') { hi -= 1; }
    return s[lo..hi];
}

fn append_ascii_lower(out: u8[>..]&, s: const u8[:]) {
    for c in s { out.push(to_ascii_lower_byte(c)); }
}

fn find_byte(s: const u8[:], needle: u8, start: i64) -> i64 {
    var i = start;
    while i < s.len {
        if s[i] == needle { return i; }
        i += 1;
    }
    return -1;
}

fn find_sub(hay: const u8[:], needle: const u8[:], start: i64) -> i64 {
    if needle.len == 0 { return start; }
    if hay.len < needle.len { return -1; }
    var i = start;
    let limit = hay.len - needle.len;
    while i <= limit {
        if hay[i] == needle[0] && hay[i..i + needle.len] == needle { return i; }
        i += 1;
    }
    return -1;
}
