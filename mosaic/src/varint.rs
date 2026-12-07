//! LEB128 varints and zigzag, the only integer encoding the format uses
//! before zstd.

#[inline]
pub fn put_u(buf: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        buf.push((v as u8) | 0x80);
        v >>= 7;
    }
    buf.push(v as u8);
}

#[inline]
pub fn zigzag(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}

#[inline]
pub fn unzigzag(v: u64) -> i64 {
    ((v >> 1) as i64) ^ -((v & 1) as i64)
}

#[inline]
pub fn put_i(buf: &mut Vec<u8>, v: i64) {
    put_u(buf, zigzag(v));
}

/// Sequential reader. Reading past the end sets `err` and yields zeros, so
/// decoders check once per frame instead of once per value.
pub struct Rd<'a> {
    b: &'a [u8],
    p: usize,
    pub err: bool,
}

impl<'a> Rd<'a> {
    pub fn new(b: &'a [u8]) -> Self {
        Rd { b, p: 0, err: false }
    }

    #[inline]
    pub fn get_u(&mut self) -> u64 {
        let b = self.b;
        let mut p = self.p;
        if p < b.len() {
            let x = b[p];
            if x < 0x80 {
                self.p = p + 1;
                return x as u64;
            }
        }
        let mut v = 0u64;
        let mut shift = 0u32;
        loop {
            if p >= b.len() || shift > 63 {
                self.err = true;
                self.p = b.len();
                return 0;
            }
            let x = b[p];
            p += 1;
            v |= ((x & 0x7f) as u64) << shift;
            if x < 0x80 {
                break;
            }
            shift += 7;
        }
        self.p = p;
        v
    }

    #[inline]
    pub fn get_i(&mut self) -> i64 {
        unzigzag(self.get_u())
    }

    #[inline]
    pub fn get_u8(&mut self) -> u8 {
        if self.p < self.b.len() {
            let x = self.b[self.p];
            self.p += 1;
            x
        } else {
            self.err = true;
            0
        }
    }

    pub fn take(&mut self, n: usize) -> &'a [u8] {
        if self.p + n <= self.b.len() {
            let s = &self.b[self.p..self.p + n];
            self.p += n;
            s
        } else {
            self.err = true;
            self.p = self.b.len();
            &[]
        }
    }

    pub fn pos(&self) -> usize {
        self.p
    }

    pub fn at_end(&self) -> bool {
        self.p >= self.b.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip() {
        let vals = [0i64, 1, -1, 127, 128, -129, i64::MAX, i64::MIN, 1 << 40];
        let mut b = Vec::new();
        for v in vals {
            put_i(&mut b, v);
        }
        let mut r = Rd::new(&b);
        for v in vals {
            assert_eq!(r.get_i(), v);
        }
        assert!(r.at_end() && !r.err);
        assert_eq!(r.get_u(), 0);
        assert!(r.err);
    }
}
