# 第 1 章 · 从一行宏到一个 runtime

> **上一章我们卡在哪**：还没开始——这是第一章。
> **这一章要解决的问题**：用户写下 `#[tokio::main] async fn main()` 这一行，编译器要让它跑起来。这背后到底要做什么？

---

## 30 秒预览

这一章会说清三件事：

1. `#[tokio::main]` 是个 **属性过程宏（attribute proc-macro）**——它在编译流水线的"词法分析之后、语法分析之前"这一段插队，把 `async fn main` 改写成普通 `fn main`。
2. 它做了三件核心动作：**删 `async`、把 attribute 参数拼成 `Builder` 链、套一层 `block_on`**。
3. 看起来三步而已，但要做成一个工业级的宏，背后藏着 **5 个工程坑**——它们决定了实现细节（自己造 AST 类型、IDE 体验、编译期类型校验、错误指向哪一行）。

读完之后你会知道：为什么这是个过程宏（不是声明宏）、为什么 Tokio 不用 `syn::ItemFn` 而要自己写一个、为什么 `#[tokio::main(workers = 4)]` 拼错了 IDE 也能继续补全、为什么生成的代码里那句 `return` 是故意写的。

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

- Rust 规定 `main` 必须是同步函数 `fn main()`（这是操作系统调用程序入口的契约：进来一个普通函数，跑完返回一个退出码）。
- 而用户写的 `async fn main()` 不是同步函数——它脱糖（desugar）之后，真实类型是"一个**返回 `impl Future<Output = T>` 的普通函数**"。调用它不会执行函数体，只会拿到一个还没跑的 future。

也就是说：**操作系统不知道怎么调一个 `async fn`**。中间需要有人做翻译：把 future 拿过来，找个东西把它推到完成，再把结果交回去。`#[tokio::main]` 就是那个翻译官。

> **`#[tokio::main]` 究竟把这一行翻译成了什么？如果我们自己来设计这个翻译，会怎么做？**

### 一点小背景：两种宏，本质区别在"看得到什么"

Rust 有两类宏，区别不在语法糖多少，而在**它们能拿到代码的哪一层表示**：

| 类型 | 写法 | 输入 | 能力 |
|------|------|------|------|
| **声明宏** | `macro_rules! foo { ... }` | 一段 token，按你写的模式去匹配 | 只能"按模式拼接 token"——本质是结构化的文本替换，**看不到也改不了语义结构** |
| **过程宏**（proc-macro）| `#[proc_macro_attribute] fn ...` | 一整个 `TokenStream` | 拿到原始 token 流，可以用 `syn` 解析成 AST、**任意改写**、再用 `quote` 生成新 token 流返回 |

`#[tokio::main]` 必须是过程宏。原因很直接：它要把 `async fn main` 的 **`async` 关键字删掉**、要在函数体外面**再套一层 runtime 启动代码**——这是对函数结构的外科手术。声明宏只能做"匹配-替换"，没法做这种"拆开再缝回去"的事。

### 它在编译流水线的哪一步插队

很多人以为宏是"预处理器"，其实属性过程宏跑得比那晚得多——它跑在 **token 化之后、构建正式 AST 之前**这一窄缝里：

```mermaid
flowchart TD
    A["源文件 .rs 纯文本"]
    B["词法分析 - 切成 token 流"]
    C["发现 #&#35;[tokio::main] 是属性过程宏"]
    D["把被标注的 async fn main 的 token 交给宏"]
    E["entry::main 运行 - 解析 + 改写 + 重新生成 token"]
    F["产出新 token - 同步 fn main 内含 Builder 链 + block_on"]
    G["rustc 拿新 token 构建正式 AST"]
    H["类型检查 + 借用检查 - 编译器前端"]
    I["LLVM codegen + 优化 - 编译器后端"]
    J["可执行文件"]

    A --> B --> C --> D --> E --> F --> G --> H --> I --> J

    NOTE["关键: 宏看到的是 token 不是字符串 也还不是最终 AST 它输出的 token 之后要再走一遍正常编译 所以宏生成的烂代码 同样会被类型检查器抓出来"]
    F -.-> NOTE
```

记住这张图最右边那条:**宏的输出会再走一遍完整编译**。这点等下解释"编译期类型断言"时是核心——宏塞进去的 `if false { ... }` 不是注释，是会被类型检查器认真检查的真代码。

---

## 1.2 朴素思路

如果你完全没看过 Tokio 源码，但要在 30 秒内"手工模拟"出 `#[tokio::main]` 的效果，最直接的写法是：

```rust
// 假装没有宏，自己手写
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

1. 把 `async fn main` 的函数体打包成 `async {}` 块；
2. 造一个 runtime；
3. 让 runtime 把这个 future 跑完。

`#[tokio::main]` 的工作就是**让宏自动生成这三步**。直觉上简单。但真要把它做成一个所有人都能用、不会动不动给出莫名其妙报错的 proc-macro，会撞到一连串具体问题。

---

## 1.3 朴素方案的五个具体问题

```mermaid
flowchart TD
    NAIVE["朴素方案 - 把 async fn 改成 fn 函数体包成 async 块 调 block_on"]

    Q1["问题 1 - 函数签名怎么改 不能动用户源代码"]
    Q2["问题 2 - 运行时参数 worker_threads / flavor 怎么传给 Builder"]
    Q3["问题 3 - 用户函数返回类型 与 future 的 Output 怎么保证一致"]
    Q4["问题 4 - 宏展开失败时 IDE 还要不要补全"]
    Q5["问题 5 - 出错时编译器箭头 指到哪一行 用户才看得懂"]

    NAIVE --> Q1
    NAIVE --> Q2
    NAIVE --> Q3
    NAIVE --> Q4
    NAIVE --> Q5
```

逐个看。

### 问题 1：函数签名不能改源代码

朴素方案要求"把 `async fn` 改成 `fn`"——但用户写的就是 `async fn`，编译器看到的也是 `async fn`，我们没办法去改用户的源文件。

唯一的口子是 **proc-macro**：编译期我们拿到 `async fn main` 的 token，把它解析成可改写的结构，重写之后再返回。

这里还藏着一个更细的问题：**用什么结构来表示这个函数？** `syn` crate 提供了现成的 `syn::ItemFn`，能把整个函数（包括函数体里每一条语句）完整解析成 AST。但"完整解析函数体"代价不小，而且我们其实**只关心签名**——函数体只是要原样搬走、塞进 `async {}` 里而已。这个取舍后面优化 1 会讲到。

### 问题 2：运行时参数怎么传

用户希望写：

```rust
#[tokio::main(worker_threads = 4)]
async fn main() { ... }
```

参数得有地方塞。`async fn main` 的函数体内部不能放（那是用户的业务代码）；只能塞在 attribute 的括号里：`#[tokio::main(...)]`。

宏要把这些 `key = value` 解析出来，再翻译成 Builder 链上对应的方法调用：

```rust
Builder::new_multi_thread()
    .worker_threads(4)        // ← 来自 attribute 的 worker_threads = 4
    .enable_all()
    .build()
```

而且要支持一整套：`flavor`、`worker_threads`、`start_paused`、`unhandled_panic`、`name`、`crate`——还得对写错的、过时的（如 `core_threads`）给出友好提示。

### 问题 3：返回类型一致性

朴素写法把 `async fn main() -> T` 的函数体包成 `async {...}`，那这个块的 `Output` **必须等于 `T`**：

```rust
#[tokio::main]
async fn main() -> Result<(), Error> {
    Ok(())  // body 真实 Output 是 Result<(), Error>
}
```

如果 body 实际产出类型与函数声明的返回类型不匹配，编译当然会失败——但失败发生的位置可能深埋在展开层里（`block_on` 内部的泛型约束），用户看到的是一串指向 Tokio 内部、莫名其妙的类型错误。**朴素方案没考虑这一点**——直接 `block_on(body)` 然后听天由命。

### 问题 4：IDE 体验

假设用户拼错了参数：

```rust
#[tokio::main(workers = 4)]   // 拼错了，应该是 worker_threads
async fn main() { ... }
```

朴素方案：解析失败，宏直接 `panic!` 或返回一个 `compile_error!`，**什么都不展开**，编译终止。

代价是 **rust-analyzer 看不到 `main` 函数体里任何符号**。用户正在 IDE 里写代码，仅仅因为 attribute 上一个拼写错误，整个函数体的补全、跳转、类型提示全部失效——开发体验崩盘。

理想做法：哪怕参数错了，宏也要**照常展开一个"形状正确、只是带着一条错误标签"的版本**，让 IDE 仍能解析出 `fn main` 的骨架和函数体里的符号。

### 问题 5：错误 span 锚定

宏展开生成的 `Builder::new_multi_thread()` 这一行，在用户的源文件里**没有任何对应的字符位置**——它是宏凭空造出来的 token。

那么一旦展开后的代码出问题（比如类型不匹配，或者运行时 `worker_threads(0)` 触发 panic），编译器/调试器的箭头该指到哪？

- 指到 `call_site`（也就是 `#[tokio::main]` 这一行）：用户只看到"你这个 attribute 有问题"，看不出具体哪里。
- 指到 `tokio-macros` 内部某一行：用户根本没有那份源码，等于指了个寂寞。

最佳做法：把展开 token 的 span **锚定到用户函数体里一个真实存在的位置**——具体是"最后一条语句"。出问题时编译器把箭头落在用户自己写的代码上。

---

## 1.4 逐步优化：Tokio 的实际方案

回到 `tokio-macros/src/entry.rs`。Tokio 是怎么逐项解决这五个问题的？

### 优化 1：自定义 `ItemFn` + proc-macro 重写签名

第一个有意思的细节：Tokio **没有用 `syn::ItemFn`**，而是自己定义了一个同名的 `ItemFn`（`entry.rs:658`）：

```rust
struct ItemFn {
    outer_attrs: Vec<Attribute>,
    vis: Visibility,
    sig: Signature,
    brace_token: syn::token::Brace,
    inner_attrs: Vec<Attribute>,
    stmts: Vec<proc_macro2::TokenStream>,   // ← 函数体不解析，原样保留为 token
}
```

注意最后一个字段 `stmts`：它的类型是 `Vec<TokenStream>`，而**不是** `Vec<syn::Stmt>`。也就是说，签名（`sig`）、可见性、属性都正经解析成 AST，但**函数体里的每条语句只按 `;` 切开、原样保留成 token 流，并不递归解析**。

它的 `Parse` 实现（`entry.rs:718`）把这个意图写得很清楚：手写一个 parse，遇到 `;` 就把当前 buffer 收成一条语句，否则就吞下一个 `TokenTree` 接着攒。注释解释了两个动机：

> "We do our own statements parsing to avoid recursively parsing entire statements and only look for the parts we're interested in."（自己解析语句，避免递归解析整条语句，只挑我们关心的部分。）

为什么这么做？因为宏对函数体**只有一个需求：原样搬进 `async {}`**。完整解析成 `syn::Stmt` 不但更慢，还会在用户函数体里有宏内部新语法、或暂时不合法的代码时平白失败——而我们其实根本不需要看懂函数体。这是"少解析 = 更快 + 更鲁棒"的典型取舍。

```mermaid
flowchart LR
    subgraph SYN["如果用 syn::ItemFn"]
        S1["签名 解析成 AST"]
        S2["函数体 每条语句递归解析成 Stmt"]
        S3["慢 + 体内有奇怪语法就解析失败"]
        S1 --> S2 --> S3
    end

    subgraph TOK["Tokio 自定义 ItemFn"]
        K1["签名 解析成 AST - 要改 asyncness 所以必须懂"]
        K2["函数体 只按分号切开 保留为 token"]
        K3["快 + 体内写啥都不影响搬运"]
        K1 --> K2 --> K3
    end
```

拿到这个 `ItemFn` 之后，删 `async` 就是一行的事（`parse_knobs`，`entry.rs:440`）：

```rust
fn parse_knobs(mut input: ItemFn, is_test: bool, config: FinalConfig) -> TokenStream {
    input.sig.asyncness = None;       // ← 第一刀，删 async
    // ...
}
```

直接把 `sig.asyncness` 字段置 `None`。从此 `main` 在生成的 token 里就是个普通同步函数。

```mermaid
flowchart LR
    IN["用户写的 ItemFn - sig.asyncness = Some(async)"]
    OP["parse_knobs - input.sig.asyncness = None"]
    OUT["展开后 ItemFn - sig.asyncness = None 同步函数"]
    IN --> OP --> OUT
```

顺带一提，在删 `async` **之前**，`build_config`（`entry.rs:346`）会先检查 `input.sig.asyncness.is_none()`——如果用户压根没写 `async`，直接报错"the `async` keyword is missing from the function declaration"，错误 span 精确锚定在 `fn` 关键字上。

### 优化 2：把 attribute 的 KV 翻译成 Builder 链

这一步分两段：**先解析、后生成**。

**解析**在 `build_config`（`entry.rs:340`）里。它遍历 attribute 的每个参数，按 `key` 分派到 `Configuration` 上对应的 setter（`entry.rs:369`）：

```rust
match ident.as_str() {
    "worker_threads"  => config.set_worker_threads(lit.clone(), span)?,
    "flavor"          => config.set_flavor(lit.clone(), span)?,
    "start_paused"    => config.set_start_paused(lit.clone(), span)?,
    "core_threads"    => return Err(/* 已改名为 worker_threads */),
    "crate"           => config.set_crate_name(lit.clone(), span)?,
    "unhandled_panic" => config.set_unhandled_panic(lit.clone(), span)?,
    "name"            => config.set_name(lit.clone(), span)?,
    name => return Err(/* Unknown attribute ... 列出所有合法名 */),
}
```

每个 setter 都做两件事：查重（设置过两次就报"set multiple times"）+ 校验值（比如 `worker_threads` 解析成整数且不为 0）。最后 `Configuration::build()`（`entry.rs:192`）做**跨字段的合法性校验**，产出一个干净的 `FinalConfig`——比如：`current_thread` flavor 配 `worker_threads` 要报错；`multi_thread` 配 `start_paused` 要报错；选了 `multi_thread` 但没开 `rt-multi-thread` feature 也要报错。

**生成**在 `parse_knobs` 里。它按 `FinalConfig` 一段一段拼 Builder 链（`entry.rs:468`）：

```rust
let mut rt = match config.flavor {
    RuntimeFlavor::CurrentThread | RuntimeFlavor::Local => {
        quote_spanned! {last_stmt_start_span=> Builder::new_current_thread() }
    }
    RuntimeFlavor::Threaded => quote_spanned! {last_stmt_start_span=>
        Builder::new_multi_thread()
    },
};

if let Some(v) = config.worker_threads {
    rt = quote_spanned! {last_stmt_start_span=> #rt.worker_threads(#v) };
}
// start_paused / unhandled_panic / name 同理，逐个 if let 往 rt 上接
```

这里的写法值得停一下：它把 `rt` 当成一个**不断被包裹的 token 流**——每接一个可选配置，就把旧的 `#rt` 嵌进新的 `quote_spanned!` 里。`quote_spanned!` 是 `quote` crate 提供的宏，作用是"生成 token 时，把这批 token 的 span 全设成指定值"——优化 5 会专门讲这个 span 为什么重要。

```mermaid
flowchart TD
    C["FinalConfig - flavor / worker_threads / start_paused / name ..."]
    R0["rt = Builder::new_multi_thread()"]
    R1["有 worker_threads - rt = #rt.worker_threads(N)"]
    R2["有 start_paused - rt = #rt.start_paused(b)"]
    R3["有 unhandled_panic - rt = #rt.unhandled_panic(...)"]
    R4["有 name - rt = #rt.name(s)"]
    DONE["最终 rt token 流 - 一条 Builder 链"]

    C --> R0 --> R1 --> R2 --> R3 --> R4 --> DONE
```

### 优化 3：编译期类型断言（条件生成 + 零运行时开销）

主路径（`is_test = false`）的 body 翻译在 `entry.rs:543` 起。先看它最终生成的形状（`entry.rs:564`）：

```rust
quote! {
    let body = async #body;
    // Compile-time assertion that the future's output matches the return type.
    let body = {
        #check_block
        body
    };
}
```

注意 `#check_block`——它不是固定的，而是**根据返回类型条件生成**的（`entry.rs:551`）：

```rust
let check_block = match &input.sig.output {
    // 返回类型是 ! (never) 或含 impl Trait：不插断言
    syn::ReturnType::Type(_, t)
        if matches!(**t, syn::Type::Never(_)) || contains_impl_trait(t) =>
    {
        quote! {}
    }
    // 其余情况：插入 if false 类型断言
    _ => quote! {
        if false {
            let _: &dyn ::core::future::Future<Output = #output_type> = &body;
        }
    },
};
```

也就是说，常规返回类型才会生成那段 `if false`；返回 `!` 或 `impl Trait` 时 `check_block` 是**空的**。原因：`&dyn Future<Output = !>` 这种 trait object 没法写，`impl Trait` 也没法在 `dyn` 约束里被命名为具体 `Output`——硬塞断言反而编译不过。所以这两种情况直接跳过断言，交给后面的 `block_on` 去做类型检查。

那对常规情况，这段 `if false` **怎么做到"编译能查、运行时零开销"？** 关键在于 Rust 把"类型检查"和"死代码消除"放在了流水线的**两个不同阶段**：

- `if false { ... }` 内部代码**运行时永远不执行**——`false` 是常量，控制流到不了里面；
- 但它**编译期必须通过类型检查**——类型检查器工作在语义层，不关心某段代码运行时会不会被走到。`let _: &dyn Future<Output = T> = &body;` 这一行会强制编译器验证 `body`（一个 `async {}`）的 `Output` 确实是 `T`。

```mermaid
flowchart TD
    SRC["if false 块 - 编译器先看到它"]
    TC["类型检查器 前端 - 验证 &amp;dyn Future&lt;Output=T&gt; = &amp;body 成立 否则在这一行报错"]
    LLVM["LLVM 后端 - false 是常量 整个 if 块判定为死代码 直接删除"]
    BIN["最终二进制 - 这段代码完全不存在"]

    SRC --> TC --> LLVM --> BIN

    NOTE["类型系统在编译器前端做检查 死代码消除在后端做优化 两阶段独立 = 完整类型校验 + 零运行时开销"]
    BIN -.-> NOTE
```

效果：如果用户声明返回 `Result<(), E>` 但 body 实际产出 `Result<i32, E>`，**就在这一行**编译失败，报错直白地指出"`body` 的 `Output` 与函数返回类型不匹配"——比让错误冒泡到 `block_on` 的泛型约束里友好得多。

### 优化 4：错误兜底，保住 IDE 体验

`main` 入口（`entry.rs:582`）的收尾逻辑：

```rust
match config {
    Ok(config) => parse_knobs(input, false, config),
    Err(e) => token_stream_with_error(
        parse_knobs(input, false, DEFAULT_ERROR_CONFIG),  // ← 出错也照常展开
        e,
    ),
}
```

即使 `build_config` 返回 `Err`：

1. 仍然用一份兜底配置 **`DEFAULT_ERROR_CONFIG`**（`entry.rs:65`，等价于一个最朴素的 current_thread 配置）走完 `parse_knobs`，生成"形状正确"的 `fn main`；
2. 再把编译错误**追加到 token 流末尾**。

`token_stream_with_error`（`entry.rs:577`）就是简单拼接：

```rust
fn token_stream_with_error(mut tokens: TokenStream, error: syn::Error) -> TokenStream {
    tokens.extend(error.into_compile_error());
    tokens
}
```

`into_compile_error()` 把 `syn::Error` 变成一段 `compile_error!(...)` 的 token。于是最终输出 = "一个形状完整的 `fn main`" + "一条 `compile_error!`"。效果：rust-analyzer 仍能解析出 `fn main(...)` 的完整结构，函数体里的符号照常补全跳转；而编译时用户依然会看到那条明确的错误。

`main`/`test` 两个入口函数顶部的注释把意图说得很直白：

> "If any of the steps for this macro fail, we still want to expand to an item that is as close to the expected output as possible. **This helps out IDEs such that completions and other related features keep working.**"

```mermaid
flowchart TD
    A["build_config 解析 attribute"]
    B{"成功吗"}
    C["parse_knobs(input, 真实 config)"]
    D["parse_knobs(input, DEFAULT_ERROR_CONFIG) + 追加 compile_error!"]
    F["输出 - 正常的 fn main"]
    E["输出 - 形状正确的 fn main + 一条错误"]

    A --> B
    B -->|"是"| C --> F
    B -->|"否"| D --> E

    NOTE["两条路都产出一个完整 fn main 骨架 IDE 永远看得到函数体符号"]
    E -.-> NOTE
    F -.-> NOTE
```

而在最最前面——如果连 `syn::parse2` 把 `item` 解析成 `ItemFn` 都失败了（用户函数语法都不完整），`main`/`test` 会直接 `token_stream_with_error(item, e)`：把**用户原始的 token 原样**带上错误返回，这样 IDE 至少还能基于用户已经敲进去的半截代码工作。

### 优化 5：span 锚定到最后一条语句 + 那句"故意的 `return`"

`parse_knobs` 一进来就先算两个 span（`entry.rs:444`）：

```rust
// If type mismatch occurs, the current rustc points to the last statement.
let (last_stmt_start_span, last_stmt_end_span) = {
    let mut last_stmt = input.stmts.last().cloned().unwrap_or_default().into_iter();
    let start = last_stmt.next().map_or_else(Span::call_site, |t| t.span());
    let end = last_stmt.last().map_or(start, |t| t.span());
    (start, end)
};
```

`input.stmts.last()` 是函数体最后一条语句的 token 流；`start` 取它**第一个 token** 的 span，`end` 取它**最后一个 token** 的 span。注释也点明了用 first/last 两个 token 的动机：stable Rust 上 `Span` 只能指向单个 token，靠取首尾两个 token 来"圈"出一段范围（`syn::Error::new_spanned` 也是这么做的）。

之后 Builder 链全用 `last_stmt_start_span` 做 span，**最后那段启动块**则用 `last_stmt_end_span`（`entry.rs:509`）：

```rust
// This explicit `return` is intentional. See tokio-rs/tokio#4636
let last_block = quote_spanned! {last_stmt_end_span=>
    #[allow(clippy::expect_used, clippy::diverging_sub_expression,
            clippy::needless_return, clippy::unwrap_in_result)]
    {
        #use_builder
        return #rt
            .enable_all()
            .#build
            .expect("Failed building the Runtime")
            .block_on(#body_ident);
    }
};
```

两个细节在这里合流：

**其一，那句 `return` 是故意写的**（注释 `entry.rs:508` 引了 issue #4636）。按常理，块的尾表达式 `#rt...block_on(body)` 本身就是 `fn main` 的返回值，不需要 `return`。但 Tokio 偏要显式写 `return`，目的就是配合上面那行注释——"rustc 在类型不匹配时会把箭头指向最后一条语句"。把这句 `return ...block_on(body)` 的 span 钉死在 `last_stmt_end_span`（用户的最后一条语句），一旦 body 的 `Output` 和声明返回类型对不上，编译器的箭头就落在**用户自己写的最后一行**，而不是飘到宏生成的、用户看不见的位置。正因为这个 `return` 在尾位置会触发 `clippy::needless_return`，所以上面的 `#[allow(...)]` 里专门把它压掉了。

**其二，span 锚定的整体效果**：`Builder::new_*()`、`.worker_threads(...)` 这些凭空生成的 token，本来没有源码位置；锚定到 `last_stmt_start_span` 之后，它们在编译器眼里"仿佛出现在用户的最后一条语句处"。于是无论是编译期类型错误，还是运行期 `worker_threads(0)` 触发的 panic，箭头/回溯都落在一个用户能看懂的位置。

```mermaid
flowchart TD
    STMTS["用户函数体 stmts - 取最后一条语句"]
    S1["last_stmt_start_span = 首 token 的 span"]
    S2["last_stmt_end_span = 末 token 的 span"]
    USE["Builder 链全部 quote_spanned 到 start_span"]
    RET["return ...block_on(body) quote_spanned 到 end_span"]
    ERR["类型不匹配 / panic 时 箭头落在用户最后一条语句"]

    STMTS --> S1 --> USE --> ERR
    STMTS --> S2 --> RET --> ERR
```

补一句 `#use_builder`（`entry.rs:464`）：那行 `use #crate_path::runtime::Builder;` 是单独 `quote_spanned!` 出来的，span 用 `Span::call_site().located_at(last_stmt_start_span)`。`#crate_path` 默认是 `tokio`，但若用户写了 `#[tokio::main(crate = "tokio1")]`，这里就换成 `tokio1`——这正是"重命名 crate"场景的落点。

### 完整生成结果

走完上面所有优化，宏展开的最终代码大致是这样（以最常见的默认 multi_thread、无返回值为例）：

```rust
// 用户原本写的：
// #[tokio::main]
// async fn main() { ... }

fn main() {
    let body = async {
        // 用户函数体 ...
    };
    let body = {
        if false {
            let _: &dyn ::core::future::Future<Output = ()> = &body;
        }
        body
    };
    #[allow(clippy::expect_used, /* ... */)]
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

完全平铺，没有任何"魔法"。

### 五项优化合在一起

```mermaid
flowchart TD
    P0["#&#35;[tokio::main] proc-macro 入口 entry::main"]

    P0 --> P1["1 自定义 ItemFn + input.sig.asyncness = None - 解决签名重写"]
    P0 --> P2["2 build_config 解析 KV + parse_knobs 拼 Builder 链 - 解决参数传递"]
    P0 --> P3["3 if false 条件生成的类型断言 - 解决返回类型一致性"]
    P0 --> P4["4 出错也走 parse_knobs + 追加 compile_error - 解决 IDE 体验"]
    P0 --> P5["5 quote_spanned 锚定 last_stmt + 显式 return - 解决错误指向"]

    P1 --> OUT["展开后 - 同步 fn main 内含 body + Builder 链 + block_on"]
    P2 --> OUT
    P3 --> OUT
    P4 --> OUT
    P5 --> OUT
```

---

## 1.5 三种 flavor 的展开差异

`#[tokio::main]` 默认 `multi_thread`（`Configuration::new` 里 `is_test = false` 时 `default_flavor` 取 `Threaded`，`entry.rs:91`）。如果用户改写 `flavor`，`parse_knobs` 的两段分支会走不同路（`entry.rs:468` 与 `entry.rs:479`）：

```rust
let mut rt = match config.flavor {
    RuntimeFlavor::CurrentThread | RuntimeFlavor::Local => {
        quote_spanned! {span=> Builder::new_current_thread() }
    }
    RuntimeFlavor::Threaded => quote_spanned! {span=> Builder::new_multi_thread() },
};

let build = if let RuntimeFlavor::Local = config.flavor {
    quote_spanned! {span=> build_local(Default::default())}
} else {
    quote_spanned! {span=> build()}
};
```

注意 `Local` 与 `CurrentThread` 共用 `new_current_thread()` 这个起点，区别只在收尾：`Local` 用 `build_local(Default::default())`，其余用 `build()`。三个 flavor 三条链：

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
        MT2[".worker_threads(N) 可选"]
        MT3[".enable_all()"]
        MT4[".build()"]
        MT5[".block_on(body)"]
        MT1 --> MT2 --> MT3 --> MT4 --> MT5
    end

    subgraph LO["flavor = local unstable"]
        LO1["Builder::new_current_thread()"]
        LO2[".enable_all()"]
        LO3[".build_local(Default::default())"]
        LO4[".block_on(body)"]
        LO1 --> LO2 --> LO3 --> LO4
    end
```

注意：**三种 flavor 下 `block_on(body)` 都跑在调用 `main` 的那个线程上**——这是后面反复强调的"`block_on` 真的会 block 当前线程"。多线程 flavor 的"并发"来自背后的 worker 线程池，不来自 `main` 函数本身。

---

## 1.6 一个被 feature 决定的细节：`main` / `main_rt` / `main_fail`

你可能注意到 `entry::main` 多了个参数 `rt_multi_thread: bool`。它从哪来？答案在 tokio crate 的 `lib.rs`（`tokio/src/lib.rs:657`）：根据开了哪些 feature，`tokio::main` 这个名字其实会指向 `tokio-macros` 里**三个不同的过程宏**之一：

| 开启的 feature | `tokio::main` 实际指向 | 行为 |
|---|---|---|
| `rt` + `rt-multi-thread` | `tokio_macros::main` → `entry::main(.., true)` | 完整功能，允许 `multi_thread` |
| `rt`（无 multi-thread） | `tokio_macros::main_rt` → `entry::main(.., false)` | 只允许 current_thread 系，选 multi_thread 会报错 |
| 连 `rt` 都没开 | `tokio_macros::main_fail` | 直接编译报错："requires rt or rt-multi-thread" |

```mermaid
flowchart TD
    M["用户写 #&#35;[tokio::main]"]
    Q1{"开了 feature rt 吗"}
    Q2{"开了 rt-multi-thread 吗"}
    F1["main_fail - 直接 compile_error 需要 rt 或 rt-multi-thread"]
    F2["main_rt → entry::main(.., false) - 禁用 multi_thread flavor"]
    F3["main → entry::main(.., true) - 允许 multi_thread"]

    M --> Q1
    Q1 -->|"否"| F1
    Q1 -->|"是"| Q2
    Q2 -->|"否"| F2
    Q2 -->|"是"| F3
```

这个 `rt_multi_thread` 标志最终在 `Configuration::build()`（`entry.rs:206`）里被读：选了 `multi_thread` 但标志为 `false` 时，给出"requires the `rt-multi-thread` feature"的精确报错。`#[tokio::test]` 走的是完全对称的 `test` / `test_rt` / `test_fail` 三件套。

---

## 1.7 测试路径的额外优化：用 `Pin<&mut dyn Future>` 防单态化爆炸

`is_test = true` 时（即 `#[tokio::test]`），body 处理走另一条分支（`entry.rs:543`）：

```rust
let body = if is_test {
    quote! {
        let body = async #body;
        #crate_path::pin!(body);
        let body: ::core::pin::Pin<&mut dyn ::core::future::Future<Output = #output_type>> = body;
    }
} else {
    // ... 优化 3 的 if false 断言路径
};
```

它把 body 用 `pin!` 钉到栈上，再 coerce 成 `Pin<&mut dyn Future<Output = T>>`——也就是从"具体类型的 future"变成"**动态分发的 trait object**"。注释写明了动机：

> "For test functions pin the body to the stack and use `Pin<&mut dyn Future>` **to reduce the amount of `Runtime::block_on` (and related functions) copies we generate during compilation due to the generic parameter `F`** (the future to block on)."

通俗讲就是**压住单态化（monomorphization）膨胀**：`block_on<F: Future>` 是泛型函数，每出现一个不同的具体 `F`，编译器就要为它**单独生成一份机器码**。一个程序通常只有一个 `main`，无所谓；但一个测试 crate 里可能有几百个 `#[tokio::test]`，每个 test 的 body 都是一个互不相同的匿名 future 类型——若不装箱，`block_on` 就被单态化几百份，编译期开销爆炸。

把 body 统一 coerce 成 `Pin<&mut dyn Future<Output = T>>` 后，所有 test 传给 `block_on` 的**都是同一个类型**（只是 `Output` 可能不同），`block_on` 这一族函数对每个 `Output` 只单态化一次，编译开销稳定下来。代价是一次动态分发——但反正只在测试里，可忽略。

```mermaid
flowchart LR
    subgraph TEST["不装箱 - 每个 test 一个具体 future 类型"]
        T1["test_a 的 body 类型 Fa"]
        T2["test_b 的 body 类型 Fb"]
        T3["... 几百个各不相同的 F"]
        T4["block_on 给每个 F 各单态化一份 - 编译期膨胀"]
        T1 --> T4
        T2 --> T4
        T3 --> T4
    end

    subgraph FIX["装箱后 - 统一成 trait object"]
        F1["所有 body coerce 为 Pin&lt;&amp;mut dyn Future&gt;"]
        F2["block_on 按 Output 只单态化一次"]
        F3["编译期开销稳定"]
        F1 --> F2 --> F3
    end

    T4 --> FIX
```

此外 test 路径还会在签名前补一行 `#[::core::prelude::v1::test]`（`entry.rs:499` 的 `generated_attrs`），把生成的同步函数登记成普通的 `#[test]`；同时 `is_test_attribute`（`entry.rs:610`）会检测用户是否**重复**写了 `#[test]`，重复就报"second test attribute is supplied"。main 路径不做这些——`generated_attrs` 是空的，单态化也不优化（一个程序只有一个 main，省不出什么）。

---

## 1.8 一个具体例子完整跑一遍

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
    #[allow(clippy::expect_used, /* ... */)]
    {
        use tokio::runtime::Builder;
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

完全平铺，没有任何"魔法"——只是把我们前面拆解的五项优化拼到了一起。

---

## 1.9 章末

我们解决了第一章的总问题：

> **`#[tokio::main]` 把 `async fn main()` 翻译成"建 Builder + block_on(body)"。三件核心动作（删 async、拼 Builder 链、套 block_on）+ 五项工程优化（自定义 ItemFn 重写签名、KV 解析、条件式编译期类型断言、错误兜底、span 锚定与显式 return）拼出最终展开。**

但宏展开后留下一个核心调用没解释：

```rust
return Builder::new_multi_thread()
    .enable_all()
    .build()
    .expect("Failed building the Runtime")
    .block_on(body);   // ← 这里
```

宏的任务到 `block_on(body)` 这一行就交棒了：它造好了 runtime、把用户的 future 递了过去。可是——

**`block_on` 到底"block"了什么？它怎么能在一个还没有任何运行时、刚刚才 `build()` 出来的入口线程上，把一个 future 一路驱动到完成？**

下一章我们就跟着它走进去，自己动手设计这个 `block_on`。

---

## 自检小问

读完本章，试着回答（不带答案，自己琢磨）：

1. 为什么 `#[tokio::main]` 必须是过程宏，不能是声明宏 `macro_rules!`？它在编译流水线的哪一步运行？
2. Tokio 为什么不直接用 `syn::ItemFn`，而要自己写一个把函数体存成 `Vec<TokenStream>` 的 `ItemFn`？
3. `if false { ... }` 这段代码为什么能"做编译期类型检查但运行时零开销"？又为什么在返回 `!` 或 `impl Trait` 时反而要**跳过**这段断言？
4. 用户写错了 `#[tokio::main(workers = 4)]`（拼错了参数名），为什么 IDE 仍能补全 `main` 函数体里的内容？兜底走的是哪份配置？
5. 生成代码末尾那句 `return` 在尾位置本是多余的，为什么 Tokio 偏要写它，还专门 `#[allow(clippy::needless_return)]`？它和 `last_stmt_end_span` 是怎么配合的？
6. 为什么 `#[tokio::test]` 要把 body coerce 成 `Pin<&mut dyn Future>`，但 `#[tokio::main]` 不需要？
