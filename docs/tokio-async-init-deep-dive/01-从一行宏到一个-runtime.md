# 第 1 章 · 从一行宏到一个 runtime

> **上一章我们卡在哪**：还没开始——这是第一章。
> **这一章要解决的问题**：用户写下 `#[tokio::main] async fn main()` 这一行，编译器要让它跑起来。这背后到底要做什么？

---

## 30 秒预览

这一章会说清三件事：

1. `#[tokio::main]` 是个 **过程宏**——编译期改写代码，把 `async fn main` 变成普通 `fn main`。
2. 它做了三件核心动作：**删 `async`、拼 `Builder` 链、套一层 `block_on`**。
3. 看起来三步而已，但背后有 **5 个工程坑**——它们决定了宏的工程实现细节（IDE 体验、错误指向、编译期类型校验等）。

读完之后你会知道：为什么这是个过程宏（不是声明宏）、为什么 `#[tokio::main(workers = 4)]` 拼错也能让 IDE 继续工作、为什么注释里写 `return` 是故意的。

---

## 1.1 提出问题

打开任何一份 Tokio 程序，第一行几乎都是这样：

```rust
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    loop {
        let (sock, _) = listener.accept().await?;
        tokio::spawn(handle(sock));
    }
}
```

`#[tokio::main]` 看起来人畜无害——加一行就能让 `async fn main` 跑起来。

但仔细想就会发现一个尴尬：

- Rust 规定 `main` 必须是同步函数 `fn main()`（操作系统调用入口的契约）。
- 而用户写的 `async fn main()` 不是同步函数——它的真实类型是"返回 `impl Future<Output = T>` 的函数"。

也就是说：**操作系统不知道怎么调一个 `async fn`**。需要有人在中间做翻译。`#[tokio::main]` 就是那个翻译官。

> **`#[tokio::main]` 究竟把这一行翻译成了什么？我们如果自己来设计这个翻译，会怎么做？**

### 一点小背景：什么叫"过程宏"

Rust 有两种宏：

| 类型 | 写法 | 能力 |
|------|------|------|
| **声明宏** | `macro_rules! foo { ... }` | 只能"按模式拼接 token"（替换文本，能力受限）|
| **过程宏**（proc-macro）| `#[proc_macro_attribute] fn ...` | 拿到代码的 AST（语法树），可以**任意改写**再输出 |

`#[tokio::main]` 必须是过程宏——因为它要把 `async fn main` 改成 `fn main`，这是结构性修改，声明宏做不到。

```mermaid
flowchart LR
    SRC["源码 - async fn main"]
    PROC["proc-macro - 拿 AST 改写"]
    OUT["输出 - 普通 fn main 内含 Builder + block_on"]
    COMPILE["rustc 正常编译"]

    SRC --> PROC --> OUT --> COMPILE
```

---

## 1.2 朴素思路

如果你完全没看过 Tokio 源码，但要在 30 秒内"模拟"出 `#[tokio::main]` 的效果，最直接的写法是：

```rust
// 假装"没有"宏，自己手写
fn main() {
    let body = async {
        let listener = TcpListener::bind("127.0.0.1:8080").await.unwrap();
        loop {
            let (sock, _) = listener.accept().await.unwrap();
            tokio::spawn(handle(sock));
        }
    };

    // 造一个能驱动 future 的东西
    let rt = SomeRuntime::new();
    rt.block_on(body);
}
```

三步：

1. 把 `async fn main` 的函数体打包成 `async {}` 块
2. 造一个 runtime
3. 让 runtime 把 future 跑完

`#[tokio::main]` 的工作就是**让宏自动生成这三步**。直觉上简单。但真要做成 proc-macro，会撞到一连串具体问题。

---

## 1.3 朴素方案的具体问题

```mermaid
flowchart TD
    NAIVE["朴素方案 - 把 async fn 改成 fn 函数体包成 async 块 调 block_on"]

    Q1["问题 1 函数签名怎么改 - 不能改源代码"]
    Q2["问题 2 运行时参数 worker_threads / flavor 怎么传给 Builder"]
    Q3["问题 3 用户函数返回类型与 future Output 怎么保证一致"]
    Q4["问题 4 宏展开失败时 IDE 还要不要补全"]
    Q5["问题 5 错误提示指到哪个 span 用户能看懂吗"]

    NAIVE --> Q1
    NAIVE --> Q2
    NAIVE --> Q3
    NAIVE --> Q4
    NAIVE --> Q5
```

逐个看。

### 问题 1：函数签名不能改源代码

朴素方案要求"把 `async fn` 改成 `fn`"——但用户写的就是 `async fn`，编译器看到的也是 `async fn`，没办法改源文件。

唯一的口子是 **proc-macro**：编译期我们拿到 `async fn main` 的 AST，**重写**它再返回。

### 问题 2：运行时参数怎么传

用户希望写：

```rust
#[tokio::main(worker_threads = 4)]
async fn main() { ... }
```

参数得有地方塞。`async fn main` 函数体内部不能放（用户不知道存在）；只能塞在 attribute 括号里：`#[tokio::main(...)]`。

宏要正确解析这些 KV 翻译到 Builder 链：

```rust
Builder::new_multi_thread()
    .worker_threads(4)        // ← 来自 attribute
    .enable_all()
    .build()
```

需要支持 `worker_threads = 4`、`flavor = "current_thread"`、`unhandled_panic = "shutdown_runtime"` 等多种 KV 形式。

### 问题 3：返回类型一致性

朴素写法把 `async fn main() -> T` 的函数体包成 `async {...}`，那这个块的 `Output` **必须等于 T**。

```rust
#[tokio::main]
async fn main() -> Result<(), Error> {
    Ok(())  // body 真实 Output 是 Result<(), Error>
}
```

如果 body 实际产出类型与函数声明返回类型不匹配，编译会失败——但失败发生的位置可能在很深的展开层（`block_on` 内部），用户看到一堆莫名其妙的类型错误。**朴素方案没考虑这一点**——直接 `block_on(body)` 然后听天由命。

### 问题 4：IDE 体验

假设用户拼错了参数：

```rust
#[tokio::main(workers = 4)]   // 拼错了 workers
async fn main() { ... }
```

朴素方案：解析失败，宏抛错，编译终止。

代价是**rust-analyzer 看不到 main 函数体里任何符号**。用户在 IDE 里写代码时，一行错全文件丧失补全和跳转——开发体验崩溃。

理想做法：即使参数错了，宏也要**继续展开一个"形状正确但带错误标签"的版本**，让 IDE 仍能解析符号。

### 问题 5：错误 span 锚定

宏展开后的代码里，`Builder::new_multi_thread()` 这一行实际是宏生成的——它在源文件里**没有对应的字符位置**。

如果展开后某行出问题（例如 `worker_threads(0)` panic）：

- 默认 span 指到 `call_site`（`#[tokio::main]` 这个 attribute 的位置），用户看不出哪里错
- 也不能指到 `tokio-macros` 内部的某行——用户根本没源码

最佳做法：把所有展开 token 的 span 锚定到**用户函数的最后一条语句**——出问题时编译器把箭头指到一个用户能看懂的位置。

---

## 1.4 逐步优化：Tokio 的实际方案

回到 `tokio-macros/src/entry.rs`。Tokio 是怎么逐项解决这五个问题的？

### 优化 1：用 proc-macro 重写函数签名

`entry.rs:440` `parse_knobs` 函数的第一行：

```rust
fn parse_knobs(mut input: ItemFn, is_test: bool, config: FinalConfig) -> TokenStream {
    input.sig.asyncness = None;       // ← 第一刀，删 async
    // ...
}
```

直接拿到用户函数的 AST，把 `asyncness` 字段置 `None`。从此 `main` 在生成的 token 中就是普通同步函数。

```mermaid
flowchart LR
    IN["用户写的 ItemFn - sig.asyncness = Some"]
    OP["proc-macro 修改 - input.sig.asyncness = None"]
    OUT["展开后 ItemFn - sig.asyncness = None 同步函数"]
    IN --> OP --> OUT
```

### 优化 2：把 attribute KV 翻译成 Builder 链

`build_config`（`entry.rs:340`）解析所有合法 KV：

```rust
match ident.as_str() {
    "worker_threads"  => config.set_worker_threads(...)?,
    "flavor"          => config.set_flavor(...)?,
    "start_paused"    => config.set_start_paused(...)?,
    "unhandled_panic" => config.set_unhandled_panic(...)?,
    "name"            => config.set_name(...)?,
    "crate"           => config.set_crate_name(...)?,
}
```

`parse_knobs` 再按 `FinalConfig` 拼 Builder 链：

```rust
let mut rt = match config.flavor {
    RuntimeFlavor::CurrentThread | RuntimeFlavor::Local => {
        quote_spanned! {span=> Builder::new_current_thread() }
    }
    RuntimeFlavor::Threaded => quote_spanned! {span=> Builder::new_multi_thread() },
};

if let Some(v) = config.worker_threads {
    rt = quote_spanned! {span=> #rt.worker_threads(#v) };
}
// ... start_paused / unhandled_panic / name 同理
```

`quote_spanned!` 是 quote crate 提供的宏，作用是"生成 token 流时把所有 token 的 span 设置成指定值"——下面优化 5 会用到。

### 优化 3：编译期类型断言（零运行时开销）

主路径（`is_test=false`）的 body 翻译（`entry.rs:563-572`）：

```rust
quote! {
    let body = async #body;
    let body = {
        if false {
            let _: &dyn ::core::future::Future<Output = #output_type> = &body;
        }
        body
    };
}
```

关键就是这段 `if false` 块。**它怎么做到"编译能查、运行时零开销"？**

`if false { ... }` 内部代码：

- **运行时永远不会执行**——`false` 永远不进入这个分支
- **编译期必须类型检查**——Rust 借用检查器在抽象语义层做检查，不关心代码是否会被执行

具体来说：

```mermaid
flowchart TD
    SRC["if false - 编译器看到一个 if 表达式"]
    BC["借用检查器 - 必须验证两个分支类型一致"]
    TC["类型检查器 - 必须验证 &amp;dyn Future&lt;Output=T&gt; = &amp;body 这一行成立"]
    LLVM["LLVM 优化 - 看到 false 是常量 直接删掉整个 if 块"]
    BIN["最终二进制 - 没有这段代码"]

    SRC --> BC
    SRC --> TC
    BC --> LLVM
    TC --> LLVM
    LLVM --> BIN

    NOTE["Rust 类型系统在 编译器前端 做检查 LLVM 在 后端 做优化 两个阶段独立 所以零运行时开销 + 完整类型校验"]
    BIN -.-> NOTE
```

如果用户函数声明返回 `Result<(), E>` 但 body 实际产出 `Result<i32, E>`，**这一行编译期就会失败**，错误信息直接指出"body 的 Output 与函数返回类型不匹配"——比报错出现在 `block_on` 内部友好得多。

### 优化 4：错误兜底保留 IDE 体验

`entry.rs:582` `main` 入口函数：

```rust
match config {
    Ok(config) => parse_knobs(input, false, config),
    Err(e) => token_stream_with_error(
        parse_knobs(input, false, DEFAULT_ERROR_CONFIG),  // ← 仍然展开
        e,
    ),
}
```

即使 `build_config` 返回 `Err`：

1. 仍然用 **`DEFAULT_ERROR_CONFIG`** 走完 `parse_knobs`，生成"形状正确"的代码
2. 把编译错误**追加到 token 流末尾**

`token_stream_with_error` 简单地拼接：

```rust
fn token_stream_with_error(mut tokens: TokenStream, error: syn::Error) -> TokenStream {
    tokens.extend(error.into_compile_error());
    tokens
}
```

效果：rust-analyzer 仍能看到 `fn main(...)` 的完整结构，函数体内部所有符号正常补全；编译时用户看到正常的错误提示。

注释里写得很直白：

> "If any of the steps for this macro fail, we still want to expand to an item that is as close to the expected output as possible. **This helps out IDEs such that completions and other related features keep working.**"

```mermaid
flowchart TD
    A["build_config 解析 attribute"]
    B{"是否成功"}
    C["parse_knobs(input, config)"]
    D["parse_knobs(input, DEFAULT_ERROR_CONFIG) + 追加 compile_error"]
    E["输出 形状正确的 fn main 加 错误"]
    F["输出 正常 fn main"]

    A --> B
    B -->|"是"| C --> F
    B -->|"否"| D --> E

    note["IDE 始终能看到 fn main 完整骨架 函数体里的符号都能补全"]
    E -.-> note
```

### 优化 5：span 锚定到用户最后一条语句

`parse_knobs` 入口取 span：

```rust
let (last_stmt_start_span, last_stmt_end_span) = {
    let mut last_stmt = input.stmts.last().cloned().unwrap_or_default().into_iter();
    let start = last_stmt.next().map_or_else(Span::call_site, |t| t.span());
    let end = last_stmt.last().map_or(start, |t| t.span());
    (start, end)
};
```

`last_stmt_start_span` 取的是**用户函数体最后一条语句的第一个 token 的 span**。

后续所有 `quote_spanned!` 都用它做 span。效果：宏展开后的 `Builder::new_*()` 看起来出现在"用户最后一条语句"的位置。如果展开后这一行出错（`worker_threads(0)` panic），编译器箭头指到用户的最后一条语句——一个用户能看懂的位置。

### 优化 6：注释里写的 `return` 是故意的

最终展开（`entry.rs:509-522`）：

```rust
let last_block = quote_spanned! {last_stmt_end_span=>
    #[allow(clippy::expect_used, clippy::diverging_sub_expression,
            clippy::needless_return, clippy::unwrap_in_result)]
    {
        use #crate_path::runtime::Builder;
        return #rt
            .enable_all()
            .#build
            .expect("Failed building the Runtime")
            .block_on(#body_ident);
    }
};
```

注释里写：

> "This explicit `return` is intentional. See tokio-rs/tokio#4636"

为什么？如果用户函数返回 `!`、`impl Trait` 或其他特殊形式，少了 `return` 会触发某些类型推断 bug。Tokio 选择用 `return` 一刀切。

### 完整生成结果

走完所有优化，宏展开的最终代码大致是：

```rust
// 用户原本写的：
// #[tokio::main]
// async fn main() -> anyhow::Result<()> { ... }

fn main() -> anyhow::Result<()> {
    let body = async {
        // 用户函数体 ...
    };
    let body = {
        if false {
            let _: &dyn ::core::future::Future<Output = anyhow::Result<()>> = &body;
        }
        body
    };
    {
        use tokio::runtime::Builder;
        return Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("Failed building the Runtime")
            .block_on(body);
    }
}
```

### 五个优化合在一起

```mermaid
flowchart TD
    P0["#&#35;[tokio::main] proc-macro 入口"]

    P0 --> P1["1 input.sig.asyncness = None - 解决签名重写"]
    P0 --> P2["2 build_config 解析 KV - 链式生成 Builder"]
    P0 --> P3["3 if false 编译期类型断言 - 解决类型一致性"]
    P0 --> P4["4 错误也走 parse_knobs - 解决 IDE 体验"]
    P0 --> P5["5 quote_spanned 锚定 last_stmt - 解决错误 span"]

    P1 --> OUT["展开后 同步 fn main 内含 body 加 block_on"]
    P2 --> OUT
    P3 --> OUT
    P4 --> OUT
    P5 --> OUT
```

---

## 1.5 三种 flavor 展开差异

`#[tokio::main]` 默认 multi_thread。如果用户写：

```rust
#[tokio::main(flavor = "current_thread")]
```

`config.flavor = RuntimeFlavor::CurrentThread`，`parse_knobs` 这一段：

```rust
let mut rt = match config.flavor {
    RuntimeFlavor::CurrentThread | RuntimeFlavor::Local => {
        quote_spanned! {..=> Builder::new_current_thread() }
    }
    RuntimeFlavor::Threaded => quote_spanned! {..=> Builder::new_multi_thread() },
};

let build = if let RuntimeFlavor::Local = config.flavor {
    quote_spanned! {..=> build_local(Default::default())}
} else {
    quote_spanned! {..=> build()}
};
```

三个 flavor 走三条不同分支：

```mermaid
flowchart LR
    subgraph CT["flavor = current_thread"]
        CT1["Builder::new_current_thread()"]
        CT2[".enable_all()"]
        CT3[".build()"]
        CT4[".block_on(body)"]
        CT1 --> CT2 --> CT3 --> CT4
    end

    subgraph MT["flavor = multi_thread 默认"]
        MT1["Builder::new_multi_thread()"]
        MT2[".worker_threads(N) - 可选"]
        MT3[".enable_all()"]
        MT4[".build()"]
        MT5[".block_on(body)"]
        MT1 --> MT2 --> MT3 --> MT4 --> MT5
    end

    subgraph LO["flavor = local unstable"]
        LO1["Builder::new_current_thread()"]
        LO2[".enable_all()"]
        LO3[".build_local(Default::default())"]
        LO4[".block_on(body) - 返回 LocalRuntime"]
        LO1 --> LO2 --> LO3 --> LO4
    end
```

注意：**三种 flavor 下 `block_on(body)` 都跑在调用线程**——这是分享反复强调的"`block_on` 真的会 block 当前线程"。多线程 flavor 的"并发"来自 worker 池，不来自 main 函数本身。

---

## 1.6 测试路径的额外优化

`is_test = true` 时（即 `#[tokio::test]`），body 处理多一道工序：

```rust
let body = if is_test {
    quote! {
        let body = async #body;
        #crate_path::pin!(body);
        let body: ::core::pin::Pin<&mut dyn ::core::future::Future<Output = #output_type>> = body;
    }
}
```

把 body 显式 pin 到栈，再 coerce 为 `Pin<&mut dyn Future<Output = T>>`——动态分发。

注释明确写了原因：

> "For test functions pin the body to the stack and use `Pin<&mut dyn Future>` **to reduce the amount of `Runtime::block_on` (and related functions) copies we generate during compilation due to the generic parameter `F`**."

通俗解释——**减少单态化爆炸**：

```mermaid
flowchart LR
    subgraph TEST["#&#35;[tokio::test] 路径"]
        T1["每个 test 函数都是独立的 fn"]
        T2["body 类型 F 各不相同"]
        T3["不装箱 - block_on 给每个 F 单独单态化一份"]
        T4["上百个 test 编译期膨胀严重"]
        T1 --> T2 --> T3 --> T4
    end

    subgraph FIX["装箱后"]
        F1["body coerce 为 Pin&lt;&amp;mut dyn Future&gt;"]
        F2["block_on::&lt;Pin&lt;&amp;mut dyn Future&gt;&gt; 只单态化一次"]
        F3["编译期开销稳定"]
        F1 --> F2 --> F3
    end

    T4 --> FIX
```

main 路径不做这个优化——一个程序只有一个 main 函数，单态化一次的成本可以忽略。

---

## 1.7 一个具体例子完整跑一遍

输入：

```rust
#[tokio::main(worker_threads = 4, name = "my-rt")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("hello");
    Ok(())
}
```

展开（语义等价代码）：

```rust
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let body = async {
        println!("hello");
        Ok(())
    };
    let body = {
        if false {
            let _: &dyn ::core::future::Future<Output = Result<(), Box<dyn std::error::Error>>>
                = &body;
        }
        body
    };
    {
        use ::tokio::runtime::Builder;
        return Builder::new_multi_thread()
            .worker_threads(4)
            .name("my-rt")
            .enable_all()
            .build()
            .expect("Failed building the Runtime")
            .block_on(body);
    }
}
```

完全平铺，没有任何"魔法"。

---

## 1.8 章末

我们解决了第一章的总问题：

> **`#[tokio::main]` 把 `async fn main()` 翻译成"建 Builder + block_on(body)"。三件核心动作（删 async、拼 Builder、套 block_on）+ 五项工程优化（proc-macro 重写、KV 解析、编译期类型断言、错误兜底、span 锚定）拼出最终展开。**

但宏展开后留下一个核心调用没解释：

```rust
return Builder::new_multi_thread()
    .enable_all()
    .build()
    .expect("Failed building the Runtime")
    .block_on(body);   // ← 这里
```

**`block_on` 到底"block"了什么？它怎么能在没有运行时的入口线程上驱动一个 future？**

下一章我们就来设计这个 `block_on`。

---

## 自检小问

读完本章，试着回答（不带答案，自己琢磨）：

1. 为什么 `#[tokio::main]` 必须是过程宏，不能是声明宏 `macro_rules!`？
2. `if false { ... }` 这段代码为什么能"做编译期类型检查但运行时零开销"？
3. 用户写错了 `#[tokio::main(workers = 4)]`（拼错了），为什么 IDE 仍能补全 `main` 函数体的内容？
4. 为什么 `quote_spanned!` 的 span 全部锚定到 `last_stmt_start_span`？指到 `call_site` 不行吗？
5. 为什么 `#[tokio::test]` 要把 body coerce 成 `Pin<&mut dyn Future>`，但 `#[tokio::main]` 不需要？
