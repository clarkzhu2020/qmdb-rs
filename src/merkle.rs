const EMPTY_ROOT: [u8; 32] = [0u8; 32];

pub fn empty_root() -> [u8; 32] {
    EMPTY_ROOT
}

pub fn leaf_hash(key: &[u8], value: &[u8]) -> [u8; 32] {
    hash_parts(&[b"leaf", key, value])
}

pub fn build_root(mut leaves: Vec<[u8; 32]>) -> [u8; 32] {
    if leaves.is_empty() {
        return empty_root();
    }

    while leaves.len() > 1 {
        let mut next = Vec::with_capacity(leaves.len().div_ceil(2));
        let mut index = 0;
        while index < leaves.len() {
            let left = leaves[index];
            let right = if index + 1 < leaves.len() {
                leaves[index + 1]
            } else {
                left
            };
            next.push(parent_hash(left, right));
            index += 2;
        }
        leaves = next;
    }

    leaves[0]
}

pub fn to_hex(hash: [u8; 32]) -> String {
    let mut output = String::with_capacity(64);
    for byte in hash {
        output.push(nibble_to_hex(byte >> 4));
        output.push(nibble_to_hex(byte & 0x0f));
    }
    output
}

pub fn from_hex(hex: &str) -> Option<[u8; 32]> {
    if hex.len() != 64 {
        return None;
    }

    let mut output = [0u8; 32];
    for (index, chunk) in hex.as_bytes().chunks(2).enumerate() {
        output[index] = (hex_value(chunk[0])? << 4) | hex_value(chunk[1])?;
    }
    Some(output)
}

fn parent_hash(left: [u8; 32], right: [u8; 32]) -> [u8; 32] {
    hash_parts(&[b"node", &left, &right])
}

fn hash_parts(parts: &[&[u8]]) -> [u8; 32] {
    let mut states = [
        0xcbf29ce484222325u64,
        0x84222325cbf29ce4u64,
        0x9e3779b185ebca87u64,
        0x517cc1b727220a95u64,
    ];

    for (lane, state) in states.iter_mut().enumerate() {
        for part in parts {
            mix_part(*part, state, lane as u64);
        }
    }

    let mut out = [0u8; 32];
    for (index, state) in states.iter().enumerate() {
        out[index * 8..(index + 1) * 8].copy_from_slice(&state.to_le_bytes());
    }
    out
}

fn mix_part(part: &[u8], state: &mut u64, lane: u64) {
    for &byte in part {
        *state ^= u64::from(byte) + lane.wrapping_mul(0x9e3779b1);
        *state = state.wrapping_mul(0x100000001b3);
        *state ^= *state >> 32;
        *state = state.rotate_left(13);
    }
    *state ^= part.len() as u64;
    *state = state.wrapping_mul(0xff51afd7ed558ccd);
    *state ^= *state >> 33;
}

fn nibble_to_hex(nibble: u8) -> char {
    match nibble {
        0..=9 => (b'0' + nibble) as char,
        _ => (b'a' + (nibble - 10)) as char,
    }
}

fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}
