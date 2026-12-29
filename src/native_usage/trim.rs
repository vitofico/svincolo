use super::{MAX_BUFFER_BYTES, RawValue, append};

pub(super) const VECTOR_LIMIT: usize = MAX_BUFFER_BYTES * 2;

/// Collapse complete JSON number arrays in embedding results, and cut the
/// long strings of base64 vectors. The outer JSON, including the usage object
/// and every bracket, is still parsed at EOF. Validate each number and
/// delimiter, including across chunk boundaries.
pub(super) struct VectorTrimmer {
    strings: LongStringTrimmer,
    start: bool,
    vector: bool,
    number: Vec<u8>,
    after_number: bool,
}

// A batch repeats one vector per input, so keep little of each. This is still
// longer than every usage field, so a cut name never matches one.
const KEPT_VECTOR_BYTES: usize = 16;

impl Default for VectorTrimmer {
    fn default() -> Self {
        Self {
            strings: LongStringTrimmer::new(KEPT_VECTOR_BYTES),
            start: false,
            vector: false,
            number: Vec::new(),
            after_number: false,
        }
    }
}

impl VectorTrimmer {
    pub(super) fn complete(&self) -> bool {
        !self.vector && !self.strings.open
    }

    pub(super) fn feed(&mut self, buffer: &mut Vec<u8>, mut bytes: &[u8]) -> bool {
        loop {
            bytes = self.strings.skip_cut(bytes);
            let Some((&byte, rest)) = bytes.split_first() else {
                return true;
            };
            bytes = rest;
            let space = matches!(byte, b' ' | b'\t' | b'\n' | b'\r');
            if self.start && !space {
                self.start = false;
                self.vector = matches!(byte, b'-' | b'0'..=b'9');
            }
            if self.vector {
                if space || matches!(byte, b',' | b']') {
                    if !self.number.is_empty() {
                        if serde_json::from_slice::<&RawValue>(&self.number).is_err() {
                            return false;
                        }
                        self.number.clear();
                        self.after_number = true;
                    }
                    if space {
                        continue;
                    }
                    if !self.after_number {
                        return false;
                    }
                    self.after_number = false;
                    if byte == b',' {
                        continue;
                    }
                    self.vector = false;
                } else {
                    if self.after_number
                        || self.number.len() >= 64
                        || !matches!(byte, b'-' | b'+' | b'0'..=b'9' | b'.' | b'e' | b'E')
                    {
                        return false;
                    }
                    self.number.push(byte);
                    continue;
                }
            } else if byte == b'[' && !self.strings.open {
                self.start = true;
            }
            if self.strings.keep(byte) {
                if buffer.len() >= VECTOR_LIMIT {
                    return false;
                }
                append(buffer, &[byte], VECTOR_LIMIT);
            }
        }
    }
}

/// Copies JSON while keeping only the first bytes of each long string, so the
/// usage of a large answer can be read without holding its text or base64
/// data. A string is only cut outside an escape, before a byte that starts a
/// character and is not a backslash, so the copy stays valid JSON and UTF-8.
pub(super) struct LongStringTrimmer {
    limit: usize,
    open: bool,
    escaped: bool,
    hex_left: u8,
    kept: usize,
    cut: bool,
}

const KEPT_STRING_BYTES: usize = 256;

impl Default for LongStringTrimmer {
    fn default() -> Self {
        Self::new(KEPT_STRING_BYTES)
    }
}

impl LongStringTrimmer {
    const fn new(limit: usize) -> Self {
        Self {
            limit,
            open: false,
            escaped: false,
            hex_left: 0,
            kept: 0,
            cut: false,
        }
    }

    pub(super) fn feed(&mut self, buffer: &mut Vec<u8>, mut bytes: &[u8]) -> bool {
        loop {
            bytes = self.skip_cut(bytes);
            let Some((&byte, rest)) = bytes.split_first() else {
                return true;
            };
            bytes = rest;
            if self.keep(byte) {
                if buffer.len() >= MAX_BUFFER_BYTES {
                    return false;
                }
                append(buffer, &[byte], MAX_BUFFER_BYTES);
            }
        }
    }

    /// Passes over the rest of a cut string without copying it.
    fn skip_cut<'a>(&self, bytes: &'a [u8]) -> &'a [u8] {
        if self.cut && !self.escaped && self.hex_left == 0 {
            let end = memchr::memchr2(b'"', b'\\', bytes).unwrap_or(bytes.len());
            &bytes[end..]
        } else {
            bytes
        }
    }

    fn keep(&mut self, byte: u8) -> bool {
        let keep = if !self.open {
            if byte == b'"' {
                self.open = true;
                self.kept = 0;
            }
            true
        } else if self.escaped {
            self.escaped = false;
            if byte == b'u' {
                self.hex_left = 4;
            }
            !self.cut
        } else if self.hex_left > 0 {
            self.hex_left -= 1;
            !self.cut
        } else if byte == b'"' {
            self.open = false;
            self.cut = false;
            true
        } else if byte == b'\\' {
            self.escaped = true;
            !self.cut
        } else {
            // Backslashes never start a cut (see above), so a surrogate
            // pair of escapes is kept or dropped whole.
            if self.kept >= self.limit && !is_continuation(byte) {
                self.cut = true;
            }
            !self.cut
        };
        if keep && self.open {
            self.kept += 1;
        }
        keep
    }
}

const fn is_continuation(byte: u8) -> bool {
    byte & 0xC0 == 0x80
}
