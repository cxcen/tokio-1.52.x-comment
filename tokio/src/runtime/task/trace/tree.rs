use std::collections::{hash_map::DefaultHasher, HashMap, HashSet};
use std::fmt;
use std::hash::{Hash, Hasher};

use super::{Backtrace, Symbol, SymbolTrace, Trace};

/// # 执行树的邻接表表示
///
/// `Tree` 是 `Trace` 格式化前的中间表示：
///
/// - `roots` 保存执行树根节点。
/// - `edges` 保存符号到子符号集合的邻接关系。
pub(super) struct Tree {
    /// 执行树根节点集合。
    ///
    /// 正常情况下只有一个 root，但实现允许多个 root 以兼容不完整或异常的 backtrace。
    roots: HashSet<Symbol>,

    /// 执行树中符号之间的邻接表。
    edges: HashMap<Symbol, HashSet<Symbol>>,
}

impl Tree {
    /// 从 `Trace` 构造 `Tree`。
    pub(super) fn from_trace(trace: Trace) -> Self {
        let mut roots: HashSet<Symbol> = HashSet::default();
        let mut edges: HashMap<Symbol, HashSet<Symbol>> = HashMap::default();

        for trace in trace.backtraces {
            let trace = to_symboltrace(trace);

            if let Some(first) = trace.first() {
                roots.insert(first.to_owned());
            }

            let mut trace = trace.into_iter().peekable();
            while let Some(frame) = trace.next() {
                let subframes = edges.entry(frame).or_default();
                if let Some(subframe) = trace.peek() {
                    subframes.insert(subframe.clone());
                }
            }
        }

        Tree { roots, edges }
    }

    /// 返回指定符号的子符号集合。
    fn consequences(&self, frame: &Symbol) -> Option<impl ExactSizeIterator<Item = &Symbol>> {
        Some(self.edges.get(frame)?.iter())
    }

    /// 将 `Tree` 格式化为文本树。
    fn display<W: fmt::Write>(
        &self,
        f: &mut W,
        root: &Symbol,
        is_last: bool,
        prefix: &str,
    ) -> fmt::Result {
        let root_fmt = format!("{root}");

        let current;
        let next;

        if is_last {
            current = format!("{prefix}└╼\u{a0}{root_fmt}");
            next = format!("{prefix}\u{a0}\u{a0}\u{a0}");
        } else {
            current = format!("{prefix}├╼\u{a0}{root_fmt}");
            next = format!("{prefix}│\u{a0}\u{a0}");
        }

        write!(f, "{}", {
            let mut current = current.chars();
            current.next().unwrap();
            current.next().unwrap();
            &current.as_str()
        })?;

        if let Some(consequences) = self.consequences(root) {
            let len = consequences.len();
            for (i, consequence) in consequences.enumerate() {
                let is_last = i == len - 1;
                writeln!(f)?;
                self.display(f, consequence, is_last, &next)?;
            }
        }

        Ok(())
    }
}

impl fmt::Display for Tree {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for root in &self.roots {
            self.display(f, root, true, " ")?;
        }
        Ok(())
    }
}

/// 将一组 `backtrace::BacktraceFrame` 解析为一组 `Symbol`。
fn to_symboltrace(backtrace: Backtrace) -> SymbolTrace {
    // 将 backtrace frame 解析为符号。
    let backtrace: Backtrace = {
        let mut backtrace = backtrace::Backtrace::from(backtrace);
        backtrace.resolve();
        backtrace.into()
    };

    // 按从根到叶的顺序累积符号，并用滚动 hash 区分递归深度。
    let mut symboltrace: SymbolTrace = vec![];
    let mut state = DefaultHasher::new();
    for frame in backtrace.into_iter().rev() {
        for symbol in frame.symbols().iter().rev() {
            let symbol = Symbol {
                symbol: symbol.clone(),
                parent_hash: state.finish(),
            };
            symbol.hash(&mut state);
            symboltrace.push(symbol);
        }
    }

    symboltrace
}
