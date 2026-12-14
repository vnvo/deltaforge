//! A cumulative base-2 exponential histogram (the OTLP
//! `ExponentialHistogram` model): bucket `i` at scale `s` holds values in
//! `(2^(i / 2^s), 2^((i + 1) / 2^s)]`. It starts at the finest scale and
//! halves its resolution whenever one side would need more than
//! [`MAX_BUCKETS`] buckets, so the size stays bounded whatever the unit or
//! range of the values.

use super::proto;

/// Buckets per side (positive, negative), the OpenTelemetry SDK default.
pub const MAX_BUCKETS: usize = 160;
/// The starting (finest) scale, the OpenTelemetry SDK default.
pub const MAX_SCALE: i32 = 20;
/// The coarsest scale: one bucket per power of 2^(2^10), wider than any f64.
const MIN_SCALE: i32 = -10;

#[derive(Clone, Debug, Default, PartialEq)]
struct Side {
    /// Index of `counts[0]`.
    offset: i32,
    counts: Vec<u64>,
}

impl Side {
    fn range_with(&self, index: i32) -> (i32, i32) {
        if self.counts.is_empty() {
            return (index, index);
        }
        let last = self.offset + self.counts.len() as i32 - 1;
        (self.offset.min(index), last.max(index))
    }

    fn add(&mut self, index: i32) {
        if self.counts.is_empty() {
            self.offset = index;
            self.counts.push(1);
            return;
        }
        if index < self.offset {
            let grow = (self.offset - index) as usize;
            self.counts.splice(0..0, std::iter::repeat_n(0, grow));
            self.offset = index;
        }
        let at = (index - self.offset) as usize;
        if at >= self.counts.len() {
            self.counts.resize(at + 1, 0);
        }
        self.counts[at] += 1;
    }

    /// Halve the resolution `by` times: index `i` becomes `i >> by`.
    fn downscale(&mut self, by: u32) {
        if by == 0 || self.counts.is_empty() {
            return;
        }
        let offset = self.offset >> by;
        let last = (self.offset + self.counts.len() as i32 - 1) >> by;
        let mut counts = vec![0; (last - offset + 1) as usize];
        for (i, c) in self.counts.iter().enumerate() {
            let index = (self.offset + i as i32) >> by;
            counts[(index - offset) as usize] += c;
        }
        self.offset = offset;
        self.counts = counts;
    }

    fn proto(&self) -> Option<proto::Buckets> {
        (!self.counts.is_empty()).then(|| proto::Buckets {
            offset: self.offset,
            bucket_counts: self.counts.clone(),
        })
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct ExpHistogram {
    scale: i32,
    count: u64,
    sum: f64,
    zero_count: u64,
    min: f64,
    max: f64,
    positive: Side,
    negative: Side,
}

impl Default for ExpHistogram {
    fn default() -> Self {
        Self {
            scale: MAX_SCALE,
            count: 0,
            sum: 0.0,
            zero_count: 0,
            min: f64::INFINITY,
            max: f64::NEG_INFINITY,
            positive: Side::default(),
            negative: Side::default(),
        }
    }
}

/// The bucket index of `abs` (> 0, finite) at `scale`.
fn index(abs: f64, scale: i32) -> i32 {
    // Upper-inclusive buckets: an exact power of the base belongs to the
    // bucket below it.
    let i = (abs.log2() * 2f64.powi(scale)).ceil() - 1.0;
    i.clamp(i32::MIN as f64, i32::MAX as f64) as i32
}

impl ExpHistogram {
    /// Record `value`. NaN and infinities are not representable and are
    /// skipped.
    pub fn record(&mut self, value: f64) {
        if !value.is_finite() {
            return;
        }
        self.count += 1;
        self.sum += value;
        self.min = self.min.min(value);
        self.max = self.max.max(value);
        if value == 0.0 {
            self.zero_count += 1;
            return;
        }
        let positive = value > 0.0;
        let abs = value.abs();
        // Coarsen until the value fits within MAX_BUCKETS on its side.
        loop {
            let i = index(abs, self.scale);
            let side = if positive {
                &self.positive
            } else {
                &self.negative
            };
            let (lo, hi) = side.range_with(i);
            if (hi as i64 - lo as i64 + 1) as usize <= MAX_BUCKETS
                || self.scale <= MIN_SCALE
            {
                let side = if positive {
                    &mut self.positive
                } else {
                    &mut self.negative
                };
                side.add(i);
                return;
            }
            // Smallest k with (hi >> k) - (lo >> k) + 1 <= MAX_BUCKETS.
            let mut k = 1;
            while ((hi >> k) as i64 - (lo >> k) as i64 + 1) as usize
                > MAX_BUCKETS
            {
                k += 1;
            }
            let k = k.min((self.scale - MIN_SCALE) as u32);
            self.positive.downscale(k);
            self.negative.downscale(k);
            self.scale -= k as i32;
        }
    }

    pub fn count(&self) -> u64 {
        self.count
    }

    pub fn scale(&self) -> i32 {
        self.scale
    }

    /// The OTLP data point (attributes and times filled by the caller).
    pub fn data_point(&self) -> proto::ExponentialHistogramDataPoint {
        let some = self.count > 0;
        proto::ExponentialHistogramDataPoint {
            attributes: Vec::new(),
            start_time_unix_nano: 0,
            time_unix_nano: 0,
            count: self.count,
            sum: Some(self.sum),
            scale: self.scale,
            zero_count: self.zero_count,
            positive: self.positive.proto(),
            negative: self.negative.proto(),
            min: some.then_some(self.min),
            max: some.then_some(self.max),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The bounds of bucket `i` at `scale`.
    fn bounds(i: i32, scale: i32) -> (f64, f64) {
        let base = 2f64.powf(2f64.powi(-scale));
        (base.powi(i), base.powi(i + 1))
    }

    fn holds(h: &ExpHistogram, v: f64) -> bool {
        let side = if v > 0.0 { &h.positive } else { &h.negative };
        let i = index(v.abs(), h.scale);
        let at = i - side.offset;
        let (lo, hi) = bounds(i, h.scale);
        at >= 0
            && (at as usize) < side.counts.len()
            && side.counts[at as usize] > 0
            && lo < v.abs() * (1.0 + 1e-9)
            && v.abs() <= hi * (1.0 + 1e-9)
    }

    #[test]
    fn values_land_in_buckets_that_contain_them() {
        let mut h = ExpHistogram::default();
        for v in [0.001, 0.5, 1.0, 1.5, 2.0, 3.0, 1e3] {
            h.record(v);
        }
        assert_eq!(h.count(), 7);
        for v in [0.001, 0.5, 1.0, 1.5, 2.0, 3.0, 1e3] {
            assert!(holds(&h, v), "{v} at scale {}", h.scale);
        }
        let p = h.data_point();
        assert_eq!(p.min, Some(0.001));
        assert_eq!(p.max, Some(1e3));
        assert!((p.sum.unwrap() - 1008.001).abs() < 1e-9);
        let total: u64 = p.positive.unwrap().bucket_counts.iter().sum();
        assert_eq!(total, 7);
    }

    /// A wide range downscales instead of growing: every side stays within
    /// MAX_BUCKETS and no count is lost.
    #[test]
    fn a_wide_range_stays_bounded_and_keeps_every_count() {
        let mut h = ExpHistogram::default();
        let mut v = 1e-9;
        let mut n = 0;
        while v < 1e12 {
            h.record(v);
            h.record(-v);
            v *= 1.37;
            n += 2;
        }
        h.record(0.0);
        assert!(h.scale() < MAX_SCALE);
        let p = h.data_point();
        let pos = p.positive.unwrap();
        let neg = p.negative.unwrap();
        assert!(pos.bucket_counts.len() <= MAX_BUCKETS);
        assert!(neg.bucket_counts.len() <= MAX_BUCKETS);
        let sum = |b: &proto::Buckets| b.bucket_counts.iter().sum::<u64>();
        assert_eq!(sum(&pos) + sum(&neg) + p.zero_count, n + 1);
        assert_eq!(p.count, n + 1);
        assert_eq!(p.zero_count, 1);
        for x in [1e-9, 3.3, 7.7e11] {
            assert!(holds(&h, x) && holds(&h, -x), "{x}");
        }
    }

    #[test]
    fn non_finite_values_are_skipped() {
        let mut h = ExpHistogram::default();
        h.record(f64::NAN);
        h.record(f64::INFINITY);
        assert_eq!(h.count(), 0);
        let p = h.data_point();
        assert_eq!((p.min, p.max, p.positive), (None, None, None));
    }
}
