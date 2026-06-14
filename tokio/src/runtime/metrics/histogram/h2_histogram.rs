//! H2 histogram 配置与 bucket 映射。
//!
//! # 与 Tokio metrics 的关系
//!
//! 该文件只描述 bucket layout，不存储计数。外层 `Histogram` 负责持有原子
//! bucket，`LogHistogram` 负责把 poll 耗时映射到 bucket，并把 bucket 反解为
//! 可展示的范围。

use crate::runtime::metrics::batch::duration_as_u64;
use std::cmp;
use std::error::Error;
use std::fmt::{Display, Formatter};
use std::time::Duration;

const DEFAULT_MIN_VALUE: Duration = Duration::from_nanos(100);
const DEFAULT_MAX_VALUE: Duration = Duration::from_secs(60);

/// 默认精度：`2^-2`，即最大误差约 `25%`。
const DEFAULT_PRECISION: u32 = 2;

/// 最高支持精度。
///
/// 更高精度会显著增加 bucket 数量，因此 builder 会把 `max_error` 推导出的
/// precision 限制在该值以内。
const MAX_PRECISION: u32 = 10;

/// Log Histogram（对数直方图）。
///
/// 这是 [H2 Histogram](https://iop.systems/blog/h2-histogram/) 的实现。它类似于
/// HdrHistogram，但性能更好，并保证误差上界为 `2^-p`。
///
/// 与传统 H2 histogram 相比，这里有两个小改动：
/// 1. 第 0 个 bucket 覆盖 `0..min_value`。这样可以截断大量覆盖极短时间尺度的 bucket，
///    这些时间尺度通常不是用户关心的范围。
/// 2. 最后一个 bucket 一直延伸到 `u64::MAX`；传统 H2 histogram 会截断或拒绝这些值。
///
/// 默认配置的信息见 [`LogHistogramBuilder`]。
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct LogHistogram {
    /// histogram 的 bucket 数量。
    pub(crate) num_buckets: usize,

    /// histogram 精度，误差上界为 `2^-p`。
    pub(crate) p: u32,

    /// 被折叠进第 0 个 bucket 的原始 bucket 数量。
    ///
    /// 所有 `idx < bucket_offset` 的原始 bucket 都归入公开 bucket `0`，
    /// 以提高最小可观测值并减少短时区间占用的 bucket。
    pub(crate) bucket_offset: usize,
}

impl Default for LogHistogram {
    fn default() -> Self {
        LogHistogramBuilder::default().build()
    }
}

impl LogHistogram {
    /// 直接根据 `n` 和 `p` 创建 Histogram 配置。
    ///
    /// # Panics
    /// - 如果 `bucket_offset` 大于指定 bucket 数 `(n - p + 1) * 2^p`
    fn from_n_p(n: u32, p: u32, bucket_offset: usize) -> Self {
        assert!(n >= p, "{n} (n) must be at least as large as {p} (p)");
        let num_buckets = ((n - p + 1) << p) as usize - bucket_offset;
        Self {
            num_buckets,
            p,
            bucket_offset,
        }
    }

    /// 截断 histogram，使倒数第二个 bucket 能覆盖请求的最大值边界。
    ///
    /// 最后一个 bucket 始终保留为 `max_value..u64::MAX` 的溢出 bucket。
    fn truncate_to_max_value(&self, max_value: u64) -> LogHistogram {
        let mut hist = *self;
        while hist.max_value() >= max_value {
            hist.num_buckets -= 1;
        }
        hist.num_buckets += 1;
        hist
    }

    /// 创建 [`LogHistogram`] 的 builder。
    pub fn builder() -> LogHistogramBuilder {
        LogHistogramBuilder::default()
    }

    /// 此 histogram 在截断前可存储的最大值。
    pub fn max_value(&self) -> u64 {
        self.bucket_range(self.num_buckets - 2).end
    }

    pub(crate) fn value_to_bucket(&self, value: u64) -> usize {
        let index = bucket_index(value, self.p);
        // `bucket_offset` 把非常小的原始 bucket 折叠到公开 bucket 0；
        // `saturating_sub` 保证小于 offset 的值不会下溢。
        let offset_bucket = index.saturating_sub(self.bucket_offset as u64);
        let max = self.num_buckets - 1;
        offset_bucket.min(max as u64) as usize
    }

    /// 返回公开 bucket 覆盖的半开区间。
    ///
    /// 第 0 个 bucket 从 `0` 开始，最后一个 bucket 到 `u64::MAX` 结束；
    /// 中间 bucket 按 H2 layout 保持连续且不重叠。
    pub(crate) fn bucket_range(&self, bucket: usize) -> std::ops::Range<u64> {
        let LogHistogram {
            p,
            bucket_offset,
            num_buckets,
        } = self;
        let input_bucket = bucket;
        let bucket = bucket + bucket_offset;
        let range_start_0th_bucket = match input_bucket {
            0 => Some(0_u64),
            _ => None,
        };
        let range_end_last_bucket = match input_bucket {
            n if n == num_buckets - 1 => Some(u64::MAX),
            _ => None,
        };
        if bucket < 1 << p {
            // 第一组原始 bucket 的宽度均为 1。
            let bucket = bucket as u64;
            range_start_0th_bucket.unwrap_or(bucket)..range_end_last_bucket.unwrap_or(bucket + 1)
        } else {
            // 先定位 bucket group，再定位 group 内偏移。
            // 每个 group 内有 `2^p` 个 bucket，组宽按 2 的幂增长。
            let bucket = bucket as u64;
            let p = *p as u64;
            let w = (bucket >> p) - 1;
            let base_bucket = (w + 1) * (1_u64 << p);
            let offset = bucket - base_bucket;
            let s = 1_u64 << (w + p);
            let start = s + (offset << w);
            let end = s + ((offset + 1) << w);

            range_start_0th_bucket.unwrap_or(start)..range_end_last_bucket.unwrap_or(end)
        }
    }
}

/// [`LogHistogram`] 的配置。
///
/// log-scaled histogram 实现了一个 H2 histogram：第一个 bucket 覆盖从 0 到
/// [`LogHistogramBuilder::min_value`] 的范围，最后一个 bucket 覆盖从
/// [`LogHistogramBuilder::max_value`] 到无穷大的范围。精度受指定的
/// [`LogHistogramBuilder::max_error`] 约束。具体来说，precision 会选取下一个
/// 更小的 `2^-p`，使其小于请求的最大误差。也可以通过
/// [`LogHistogramBuilder::precision_exact`] 直接选择 `p`。
///
/// 所需 bucket 数会随参数变化。为了确保 histogram 大小可接受，调用者可以调用
/// [`LogHistogramBuilder::max_buckets`]。如果生成的 histogram 需要更多 bucket，
/// 该方法会返回错误。
///
/// ## 默认值
/// 默认配置提供以下设置：
/// 1. `min_value`: 100ns
/// 2. `max_value`: 68 秒。最后一个 bucket 覆盖所有大于 68 秒的值
/// 3. `precision`: 最大误差 25%
///
/// 该配置会使用 237 个 64-bit bucket。
#[derive(Default, Debug, Copy, Clone)]
pub struct LogHistogramBuilder {
    /// 请求的非溢出最大值。
    max_value: Option<Duration>,

    /// 请求的最小有效分辨率。
    min_value: Option<Duration>,

    /// 精度参数 `p`。
    precision: Option<u32>,
}

impl From<LogHistogramBuilder> for LogHistogram {
    fn from(value: LogHistogramBuilder) -> Self {
        value.build()
    }
}

impl LogHistogramBuilder {
    /// 设置此 histogram 的 precision。
    ///
    /// 该函数会决定满足请求 precision 的最小 `p` 值，使 `2^-p` 小于 `precision`。
    /// 如需直接设置 `p`，请使用 [`LogHistogramBuilder::precision_exact`]。
    ///
    /// Precision 控制“bucket group”（范围大小相同的连续 bucket）的大小。当 `p` 为 0 时，
    /// 每个 bucket 的大小都是前一个 bucket 的两倍。若要匹配旧版 log histogram 实现的行为，
    /// 请使用 `builder.precision_exact(0)`。
    ///
    /// 默认值为 25% (`2^-2`)。
    ///
    /// 支持的最高精度为 `0.0977%` (`2^-10`)。小于该值的输入会被截断。
    ///
    /// # Panics
    /// - `max_error` <= 0
    /// - `max_error` >= 1
    pub fn max_error(mut self, max_error: f64) -> Self {
        assert!(max_error > 0.0, "max_error must be greater than 0");
        assert!(max_error < 1.0, "max_error must be less than 1");
        let mut p = 2;
        while 2_f64.powf(-(p as f64)) > max_error && p <= MAX_PRECISION {
            p += 1;
        }
        self.precision = Some(p);
        self
    }

    /// 直接设置此 histogram 的 precision。
    ///
    /// precision（含义：对某个给定 `n`，`n/bucket_range(n)` 的比值）将为 `2^-p`。
    ///
    /// Precision 控制有相同范围大小的连续 bucket 数量。当 `p` 为 0 时，每个 bucket 的大小都是前一个
    /// bucket 的两倍（bucket group 只有一个 bucket 宽）。
    ///
    /// 若要匹配旧实现（[`HistogramScale::Log`]）的行为，请使用 `builder.precision_exact(0)`。
    ///
    /// # Panics
    /// - `p` > 10
    ///
    /// [`HistogramScale::Log`]: [crate::runtime::HistogramScale]
    pub fn precision_exact(mut self, p: u32) -> Self {
        assert!(p <= MAX_PRECISION, "precision must be <= {MAX_PRECISION}");
        self.precision = Some(p);
        self
    }

    /// 设置此 histogram 可以准确存储的最小 duration。
    ///
    /// 这会设置分辨率。第一个 bucket 不会大于提供的 duration。设置此值会减少所需 bucket 数，
    /// 有时减少幅度会很明显。
    pub fn min_value(mut self, duration: Duration) -> Self {
        self.min_value = Some(duration);
        self
    }

    /// 设置此 histogram 在不截断情况下可表示的最大值。
    ///
    /// 大于该值的值会落入延伸到 `u64::MAX` 的最后一个 bucket。
    ///
    /// # Panics
    /// 提供的值为 0。
    pub fn max_value(mut self, duration: Duration) -> Self {
        if duration.is_zero() {
            panic!("max value must be greater than 0");
        }
        self.max_value = Some(duration);
        self
    }

    /// 构建 log histogram，并强制检查最大 bucket 数要求。
    pub fn max_buckets(
        &mut self,
        max_buckets: usize,
    ) -> Result<LogHistogram, InvalidHistogramConfiguration> {
        let histogram = self.build();
        if histogram.num_buckets > max_buckets {
            return Err(InvalidHistogramConfiguration::TooManyBuckets {
                required_bucket_count: histogram.num_buckets,
            });
        }
        Ok(histogram)
    }

    /// 构建 log histogram。
    pub fn build(&self) -> LogHistogram {
        let requested_max_value = duration_as_u64(self.max_value.unwrap_or(DEFAULT_MAX_VALUE));
        let max_value = requested_max_value.next_power_of_two();
        let min_value = duration_as_u64(self.min_value.unwrap_or(DEFAULT_MIN_VALUE));
        let p = self.precision.unwrap_or(DEFAULT_PRECISION);
        // 通过 `min_value` 找到可折叠的 bucket offset。
        //
        // 这里减 1 是为了保证第 0 个公开 bucket 的上界不会超过请求的最小分辨率，
        // 即至少和调用者要求的一样精细。
        let bucket_offset = cmp::max(bucket_index(min_value, p), 1) - 1;
        // H2 layout 要求 `n >= p`。
        let n = max_value.ilog2().max(p) + 1;
        LogHistogram::from_n_p(n, p, bucket_offset as usize)
            .truncate_to_max_value(requested_max_value)
    }
}

/// 构造 histogram 时的配置错误。
#[derive(Debug)]
pub enum InvalidHistogramConfiguration {
    /// 所需 bucket 数超过调用者设置的上限。
    TooManyBuckets {
        /// 实际需要的 bucket 数。
        required_bucket_count: usize,
    },
}

impl Display for InvalidHistogramConfiguration {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            InvalidHistogramConfiguration::TooManyBuckets { required_bucket_count } =>
                write!(f, "The configuration for this histogram would have required {required_bucket_count} buckets")
        }
    }
}

impl Error for InvalidHistogramConfiguration {}

/// 计算给定 `value` 和精度 `p` 对应的原始 bucket index。
///
/// 该函数不检查返回值是否落在最终 histogram 的 bucket 数量内；调用者需要自行处理
/// offset 和溢出 bucket。
fn bucket_index(value: u64, p: u32) -> u64 {
    // 算法见 <https://iop.systems/blog/h2-histogram/>。
    // 先找到最高非零 bit，再根据 `p` 计算 group 和 group 内偏移。
    if value == 0 {
        return 0;
    }
    let h = 63 - value.leading_zeros();
    if h <= p {
        value
    } else {
        let w = h - p;
        ((w + 1) * (1_u32 << p)) as u64 + ((value - (1_u64 << h)) >> w)
    }
}

#[cfg(test)]
mod test {
    use super::InvalidHistogramConfiguration;
    use crate::runtime::metrics::histogram::h2_histogram::LogHistogram;
    use crate::runtime::metrics::histogram::HistogramType;

    #[cfg(not(target_family = "wasm"))]
    mod proptests {
        use super::*;
        use crate::runtime::metrics::batch::duration_as_u64;
        use crate::runtime::metrics::histogram::h2_histogram::MAX_PRECISION;
        use proptest::prelude::*;
        use std::time::Duration;

        fn valid_log_histogram_strategy() -> impl Strategy<Value = LogHistogram> {
            (1..=50u32, 0..=MAX_PRECISION, 0..100usize).prop_map(|(n, p, bucket_offset)| {
                let p = p.min(n);
                let base = LogHistogram::from_n_p(n, p, 0);
                LogHistogram::from_n_p(n, p, bucket_offset.min(base.num_buckets - 1))
            })
        }

        fn log_histogram_settings() -> impl Strategy<Value = (u64, u64, u32)> {
            (
                duration_as_u64(Duration::from_nanos(1))..duration_as_u64(Duration::from_secs(20)),
                duration_as_u64(Duration::from_secs(1))..duration_as_u64(Duration::from_secs(1000)),
                0..MAX_PRECISION,
            )
        }

        // 使用大量不同 histogram 配置进行测试，以确保不变量成立。
        proptest! {
            #[test]
            fn log_histogram_settings_maintain_invariants((min_value, max_value, p) in log_histogram_settings()) {
                if max_value < min_value {
                    return Ok(())
                }
                let (min_value, max_value) = (Duration::from_nanos(min_value), Duration::from_nanos(max_value));
                let histogram = LogHistogram::builder().min_value(min_value).max_value(max_value).precision_exact(p).build();
                let first_bucket_end = Duration::from_nanos(histogram.bucket_range(0).end);
                let last_bucket_start = Duration::from_nanos(histogram.bucket_range(histogram.num_buckets - 1).start);
                let second_last_bucket_start = Duration::from_nanos(histogram.bucket_range(histogram.num_buckets - 2).start);
                prop_assert!(
                    first_bucket_end  <= min_value,
                    "first bucket {first_bucket_end:?} must be less than {min_value:?}"
                );
                prop_assert!(
                    last_bucket_start > max_value,
                    "last bucket start ({last_bucket_start:?} must be at least as big as `max_value` ({max_value:?})"
                );

                // bucket 数应当恰好正确，倒数第二个 bucket 应严格小于最大值。
                prop_assert!(
                    second_last_bucket_start < max_value,
                    "second last bucket end ({second_last_bucket_start:?} must be at least as big as `max_value` ({max_value:?})"
                );
            }

            #[test]
            fn proptest_log_histogram_invariants(histogram in valid_log_histogram_strategy()) {
                // 1. 确认第一个 bucket 总是从 0 开始。
                let first_range = histogram.bucket_range(0);
                prop_assert_eq!(first_range.start, 0, "First bucket doesn't start at 0");

                // 检查 bucket range 互不相交且连续。
                let mut prev_end = 0;
                let mut prev_size = 0;
                for bucket in 0..histogram.num_buckets {
                    let range = histogram.bucket_range(bucket);
                    prop_assert_eq!(range.start, prev_end, "Bucket ranges are not contiguous");
                    prop_assert!(range.start < range.end, "Bucket range is empty or reversed");

                    let size = range.end - range.start;

                    // 2. 确认 bucket 大小总是 2 的幂。
                    if bucket > 0 && bucket < histogram.num_buckets - 1 {
                        prop_assert!(size.is_power_of_two(), "Bucket size is not a power of 2");
                    }

                    if bucket > 1 {
                        // 确认 bucket 大小单调递增。
                        // （从第一个 bucket 之后开始，因为它可能小于第 0 个 bucket。）
                        prop_assert!(size >= prev_size, "Bucket sizes are not monotonically increasing: This size {size} (previous: {prev_size}). Bucket: {bucket}");
                    }


                    // 4. 确认 bucket 大小始终位于 `2^-p` 的误差上界内。
                    if bucket > 0 && bucket < histogram.num_buckets - 1 {
                        let p = histogram.p as f64;
                        let error_bound = 2.0_f64.powf(-p);
                        // 最大误差是 range 长度的一半。
                        let relative_error = ((size as f64 - 1.0) / 2.0) / range.start as f64;
                        prop_assert!(
                            relative_error <= error_bound,
                            "Bucket size error exceeds bound: {:?} > {:?} ({range:?})",
                            relative_error,
                            error_bound
                        );
                    }

                    prev_end = range.end;
                    prev_size = size;
                }
                prop_assert_eq!(prev_end, u64::MAX, "Last bucket should end at u64::MAX");

                // 检查 `value_to_bucket` 与 `bucket_range` 之间的双射关系。
                for bucket in 0..histogram.num_buckets {
                    let range = histogram.bucket_range(bucket);
                    for value in [range.start, range.end - 1] {
                        prop_assert_eq!(
                            histogram.value_to_bucket(value),
                            bucket,
                            "value_to_bucket is not consistent with bucket_range"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn bucket_ranges_are_correct() {
        let p = 2;
        let config = HistogramType::H2(LogHistogram {
            num_buckets: 1024,
            p,
            bucket_offset: 0,
        });

        // 检查精确 bucket。共有 2^(p+1) 个精确 bucket。
        for i in 0..2_usize.pow(p + 1) {
            assert_eq!(
                config.value_to_bucket(i as u64),
                i,
                "{i} should be in bucket {i}"
            );
        }

        let mut value = 2_usize.pow(p + 1);
        let current_bucket = value;
        while value < current_bucket * 2 {
            assert_eq!(
                config.value_to_bucket(value as u64),
                current_bucket + ((value - current_bucket) / 2),
                "bucket for {value}"
            );
            value += 1;
        }
    }

    // 用已知值测试 bucket。
    #[test]
    fn bucket_computation_spot_check() {
        let p = 9;
        let config = HistogramType::H2(LogHistogram {
            num_buckets: 4096,
            p,
            bucket_offset: 0,
        });
        struct T {
            v: u64,
            bucket: usize,
        }
        let tests = [
            T { v: 1, bucket: 1 },
            T {
                v: 1023,
                bucket: 1023,
            },
            T {
                v: 1024,
                bucket: 1024,
            },
            T {
                v: 2048,
                bucket: 1536,
            },
            T {
                v: 2052,
                bucket: 1537,
            },
        ];
        for test in tests {
            assert_eq!(config.value_to_bucket(test.v), test.bucket);
        }
    }

    #[test]
    fn last_bucket_goes_to_infinity() {
        let conf = HistogramType::H2(LogHistogram::from_n_p(16, 3, 10));
        assert_eq!(conf.bucket_range(conf.num_buckets() - 1).end, u64::MAX);
    }

    #[test]
    fn bucket_offset() {
        // 跳过前 10 个 bucket。
        let conf = HistogramType::H2(LogHistogram::from_n_p(16, 3, 10));
        for i in 0..10 {
            assert_eq!(conf.value_to_bucket(i), 0);
        }
        // 共有 16 个单元素 bucket。跳过其中 10 个后，第一个双元素 bucket 从 16 开始。
        assert_eq!(conf.value_to_bucket(10), 0);
        assert_eq!(conf.value_to_bucket(16), 6);
        assert_eq!(conf.value_to_bucket(17), 6);
        assert_eq!(conf.bucket_range(6), 16..18);
    }

    #[test]
    fn max_buckets_enforcement() {
        let error = LogHistogram::builder()
            .max_error(0.001)
            .max_buckets(5)
            .expect_err("this produces way more than 5 buckets");
        let num_buckets = match error {
            InvalidHistogramConfiguration::TooManyBuckets {
                required_bucket_count,
            } => required_bucket_count,
        };
        assert_eq!(num_buckets, 27291);
    }

    #[test]
    fn default_configuration_size() {
        let conf = LogHistogram::builder().build();
        assert_eq!(conf.num_buckets, 119);
    }
}
