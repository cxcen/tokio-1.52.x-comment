use super::{FastRand, RngSeed};

use std::sync::Mutex;

/// 用于生成种子和其它生成器的确定性生成器。
///
/// 给定相同初始种子时，该生成器会输出相同的种子序列。
///
/// 该种子生成器会保存在 runtime handle 中，因此需要用 `Mutex` 包装 `FastRand` 使其线程安全。
/// 与线程本地存储中的 `FastRand` 不同，种子生成预期不会非常频繁，因此 mutex 成本很小。
#[derive(Debug)]
pub(crate) struct RngSeedGenerator {
    /// 种子生成器的内部状态。
    ///
    /// 使用 `Mutex` 保存，确保可安全地跨线程使用。
    state: Mutex<FastRand>,
}

impl RngSeedGenerator {
    /// 用给定种子返回新的生成器。
    pub(crate) fn new(seed: RngSeed) -> Self {
        Self {
            state: Mutex::new(FastRand::from_seed(seed)),
        }
    }

    /// 返回序列中的下一个种子。
    pub(crate) fn next_seed(&self) -> RngSeed {
        let mut rng = self
            .state
            .lock()
            .expect("RNG seed generator is internally corrupt");

        let s = rng.fastrand();
        let r = rng.fastrand();

        RngSeed::from_pair(s, r)
    }

    /// 直接使用下一个种子创建生成器。
    pub(crate) fn next_generator(&self) -> Self {
        RngSeedGenerator::new(self.next_seed())
    }
}

impl FastRand {
    /// 用给定种子替换随机数生成器状态，并返回表示旧状态的种子。
    ///
    /// 替换后，该随机数生成器等价于使用相同种子新建的生成器。
    pub(crate) fn replace_seed(&mut self, seed: RngSeed) -> RngSeed {
        let old_seed = RngSeed::from_pair(self.one, self.two);

        self.one = seed.s;
        self.two = seed.r;

        old_seed
    }
}
