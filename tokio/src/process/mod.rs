//! Tokio 的异步进程管理实现。
//!
//! 本模块提供 [`Command`] 结构体，其接口模仿标准库 [`std::process::Command`]，但为创建进程的函数
//! 提供异步版本。这些函数（`spawn`、`status`、`output` 及其变体）返回能与 Tokio 协作的
//! future-aware 类型。异步进程支持在 Unix 上通过信号处理实现，在 Windows 上通过系统 API 实现。
//!
//! [`std::process::Command`]: std::process::Command
//!
//! # 示例
//!
//! 下面的示例会启动 `echo hello world`，然后等待它完成。
//!
//! ```no_run
//! use tokio::process::Command;
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     // 用法与标准库的 `Command` 类型类似。
//!     let mut child = Command::new("echo")
//!         .arg("hello")
//!         .arg("world")
//!         .spawn()
//!         .expect("failed to spawn");
//!
//!     // 等待命令完成。
//!     let status = child.wait().await?;
//!     println!("the command exited with: {}", status);
//!     Ok(())
//! }
//! ```
//!
//! 下面的示例不仅启动 `echo hello world`，还会捕获它的输出。
//!
//! ```no_run
//! use tokio::process::Command;
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     // 与上例类似，但这里使用 `output`；它会返回 future，而不是立即返回 `Child`。
//!     let output = Command::new("echo").arg("hello").arg("world")
//!                         .output();
//!
//!     let output = output.await?;
//!
//!     assert!(output.status.success());
//!     assert_eq!(output.stdout, b"hello world\n");
//!     Ok(())
//! }
//! ```
//!
//! 也可以逐行读取输出。
//!
//! ```no_run
//! use tokio::io::{BufReader, AsyncBufReadExt};
//! use tokio::process::Command;
//!
//! use std::process::Stdio;
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     let mut cmd = Command::new("cat");
//!
//!     // 指定把命令的标准输出通过 pipe 传回当前进程。默认情况下，标准输入/输出/错误会从当前进程继承
//!     // （例如，如果当前进程从命令行启动，标准输入来自键盘，标准输出/错误会直接写到终端）。
//!     cmd.stdout(Stdio::piped());
//!
//!     let mut child = cmd.spawn()
//!         .expect("failed to spawn command");
//!
//!     let stdout = child.stdout.take()
//!         .expect("child did not have a handle to stdout");
//!
//!     let mut reader = BufReader::new(stdout).lines();
//!
//!     // 确保子进程等待逻辑在 runtime 中运行，这样我们等待输出时它也能继续推进。
//!     tokio::spawn(async move {
//!         let status = child.wait().await
//!             .expect("child process encountered an error");
//!
//!         println!("child status was: {}", status);
//!     });
//!
//!     while let Some(line) = reader.next_line().await? {
//!         println!("Line: {}", line);
//!     }
//!
//!     Ok(())
//! }
//! ```
//!
//! 下面的示例使用 `sort`，向子进程标准输入写入数据，并捕获排序后的文本输出。
//!
//! ```no_run
//! use tokio::io::AsyncWriteExt;
//! use tokio::process::Command;
//!
//! use std::process::Stdio;
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     let mut cmd = Command::new("sort");
//!
//!     // 指定同时 pipe 输出和输入。与捕获输出类似，把 stdin 配置为 pipe 后即可把它当作异步写入器。
//!     cmd.stdout(Stdio::piped());
//!     cmd.stdin(Stdio::piped());
//!
//!     let mut child = cmd.spawn().expect("failed to spawn command");
//!
//!     // 这些是要排序的动物名。
//!     let animals: &[&str] = &["dog", "bird", "frog", "cat", "fish"];
//!
//!     let mut stdin = child
//!         .stdin
//!         .take()
//!         .expect("child did not have a handle to stdin");
//!
//!     // 把动物名写给子进程。注意，`sort` 会先缓冲所有输入，再写出任何输出。一般而言，建议在单独
//!     // 任务中写入子进程，同时等待其退出或输出，以避免死锁。例如，子进程尝试写出输出却卡在等待
//!     // 父进程读取，而父进程又卡在等待完整写入输入后才读取输出。
//!     stdin
//!         .write(animals.join("\n").as_bytes())
//!         .await
//!         .expect("could not write to stdin");
//!
//!     // 在这里丢弃句柄，向子进程发出 EOF，表示 pipe 上没有更多数据。
//!     drop(stdin);
//!
//!     let op = child.wait_with_output().await?;
//!
//!     // 结果应按排序后的顺序返回。
//!     assert_eq!(op.stdout, "bird\ncat\ndog\nfish\nfrog\n".as_bytes());
//!
//!     Ok(())
//! }
//! ```
//!
//! 通过适当协调，也可以把一个命令的输出 pipe 到另一个命令。
//!
//! ```no_run
//! use tokio::join;
//! use tokio::process::Command;
//! use std::process::Stdio;
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     let mut echo = Command::new("echo")
//!         .arg("hello world!")
//!         .stdout(Stdio::piped())
//!         .spawn()
//!         .expect("failed to spawn echo");
//!
//!     let tr_stdin: Stdio = echo
//!         .stdout
//!         .take()
//!         .unwrap()
//!         .try_into()
//!         .expect("failed to convert to Stdio");
//!
//!     let tr = Command::new("tr")
//!         .arg("a-z")
//!         .arg("A-Z")
//!         .stdin(tr_stdin)
//!         .stdout(Stdio::piped())
//!         .spawn()
//!         .expect("failed to spawn tr");
//!
//!     let (echo_result, tr_output) = join!(echo.wait(), tr.wait_with_output());
//!
//!     assert!(echo_result.unwrap().success());
//!
//!     let tr_output = tr_output.expect("failed to await tr");
//!     assert!(tr_output.status.success());
//!
//!     assert_eq!(tr_output.stdout, b"HELLO WORLD!\n");
//!
//!     Ok(())
//! }
//! ```
//!
//! # 注意事项
//!
//! ## 丢弃/取消
//!
//! 与标准库行为类似，且不同于“丢弃 future 即取消”的 future 惯例，默认情况下，即使 `Child` 句柄已被
//! 丢弃，已启动的进程仍会继续执行。
//!
//! 可以使用 [`Command::kill_on_drop`] 修改该行为：如果 `Child` 包装器在子进程退出前被丢弃，
//! 则终止该子进程。
//!
//! ## Unix 进程
//!
//! 在 Unix 平台上，进程退出后必须由父进程 reap，才能释放所有 OS 资源。已经退出但尚未被父进程
//! reap 的子进程被视为“僵尸”进程。这类进程仍会计入系统限制，僵尸进程过多可能阻止继续启动新进程。
//!
//! Tokio runtime 会尽力尝试 reap 并清理它启动的任何进程，但不保证该清理过程发生得多快或多频繁。
//!
//! 如果需要更严格的清理保证，建议避免在 [`Child`] 进程句柄被完整 `await` 前丢弃它。
//!
//! [`Command`]: crate::process::Command
//! [`Command::kill_on_drop`]: crate::process::Command::kill_on_drop
//! [`Child`]: crate::process::Child

#[path = "unix/mod.rs"]
#[cfg(unix)]
mod imp;

#[cfg(unix)]
pub(crate) mod unix {
    pub(crate) use super::imp::*;
}

#[path = "windows.rs"]
#[cfg(windows)]
mod imp;

mod kill;

use crate::io::{AsyncRead, AsyncWrite, ReadBuf};
use crate::process::kill::Kill;

use std::ffi::OsStr;
use std::future::Future;
use std::io;
use std::path::Path;
use std::pin::Pin;
use std::process::{Child as StdChild, Command as StdCommand, ExitStatus, Output, Stdio};
use std::task::{ready, Context, Poll};

#[cfg(unix)]
use std::os::unix::process::CommandExt;
#[cfg(windows)]
use std::os::windows::process::CommandExt;

cfg_windows! {
    use crate::os::windows::io::{AsRawHandle, RawHandle};
}

/// 用于配置并启动子进程的构建器。
///
/// 该结构体在 API 形状上接近标准库的 [`std::process::Command`]，但把创建进程后需要等待的操作替换为
/// 异步变体。主要异步入口包括 [spawn](Command::spawn)、[status](Command::status) 和
/// [output](Command::output)。
///
/// `Command` 会返回 Tokio 的异步进程类型，例如 [`Child`]，让退出状态等待和 stdio 管道读写都能挂接到
/// 当前运行时。
///
/// [`std::process::Command`]: std::process::Command
/// [`Child`]: struct@Child
#[derive(Debug)]
pub struct Command {
    std: StdCommand,
    kill_on_drop: bool,
}

pub(crate) struct SpawnedChild {
    child: imp::Child,
    stdin: Option<imp::ChildStdio>,
    stdout: Option<imp::ChildStdio>,
    stderr: Option<imp::ChildStdio>,
}

impl Command {
    /// 为启动 `program` 路径处的程序构造新的 `Command`，默认配置如下：
    ///
    /// * 不向程序传递参数。
    /// * 继承当前进程环境变量。
    /// * 继承当前进程工作目录。
    /// * `spawn` 或 `status` 继承 stdin/stdout/stderr，但 `output` 会创建 pipe。
    ///
    /// 可以使用构造器方法修改这些默认值并继续配置进程。
    ///
    /// 如果 `program` 不是绝对路径，会以 OS 定义的方式搜索 `PATH`。
    ///
    /// 可以通过在 Command 上设置 `PATH` 环境变量控制搜索路径，但这在 Windows 上有一些实现限制
    /// （见 [rust-lang/rust#37519]）。
    ///
    /// # 示例
    ///
    /// 基本用法：
    ///
    /// ```no_run
    /// use tokio::process::Command;
    /// let mut command = Command::new("sh");
    /// # let _ = command.output(); // 断言借用检查器接受该用法。
    /// ```
    ///
    /// [rust-lang/rust#37519]: https://github.com/rust-lang/rust/issues/37519
    pub fn new<S: AsRef<OsStr>>(program: S) -> Command {
        Self::from(StdCommand::new(program))
    }

    /// 低成本转换为 `&std::process::Command`，用于需要标准库类型的地方。
    pub fn as_std(&self) -> &StdCommand {
        &self.std
    }

    /// 低成本转换为 `&mut std::process::Command`，用于需要标准库类型的地方。
    pub fn as_std_mut(&mut self) -> &mut StdCommand {
        &mut self.std
    }

    /// 低成本转换为 `std::process::Command`。
    ///
    /// 注意，Tokio 特有选项会丢失。目前这只影响 [`kill_on_drop`]。
    ///
    /// [`kill_on_drop`]: Command::kill_on_drop
    pub fn into_std(self) -> StdCommand {
        self.std
    }

    /// 添加一个要传给程序的参数。
    ///
    /// 每次调用只能传入一个参数。因此不要这样写：
    ///
    /// ```no_run
    /// let mut command = tokio::process::Command::new("sh");
    /// command.arg("-C /path/to/repo");
    ///
    /// # let _ = command.output(); // 断言借用检查器接受该用法。
    /// ```
    ///
    /// 应该这样写：
    ///
    /// ```no_run
    /// let mut command = tokio::process::Command::new("sh");
    /// command.arg("-C");
    /// command.arg("/path/to/repo");
    ///
    /// # let _ = command.output(); // 断言借用检查器接受该用法。
    /// ```
    ///
    /// 如需传递多个参数，参见 [`args`]。
    ///
    /// [`args`]: method@Self::args
    ///
    /// # 示例
    ///
    /// 基本用法：
    ///
    /// ```no_run
    /// # async fn test() { // 允许示例中使用 await。
    /// use tokio::process::Command;
    ///
    /// let output = Command::new("ls")
    ///         .arg("-l")
    ///         .arg("-a")
    ///         .output().await.unwrap();
    /// # }
    ///
    /// ```
    pub fn arg<S: AsRef<OsStr>>(&mut self, arg: S) -> &mut Command {
        self.std.arg(arg);
        self
    }

    /// 添加多个要传给程序的参数。
    ///
    /// 传递单个参数见 [`arg`]。
    ///
    /// [`arg`]: method@Self::arg
    ///
    /// # 示例
    ///
    /// 基本用法：
    ///
    /// ```no_run
    /// # async fn test() { // 允许示例中使用 await。
    /// use tokio::process::Command;
    ///
    /// let output = Command::new("ls")
    ///         .args(&["-l", "-a"])
    ///         .output().await.unwrap();
    /// # }
    /// ```
    pub fn args<I, S>(&mut self, args: I) -> &mut Command
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        self.std.args(args);
        self
    }

    cfg_windows! {
        /// 将字面文本追加到命令行，不执行任何引用或转义。
        ///
        /// 这适合向 `cmd.exe /c` 传递参数，因为它不遵循 `CommandLineToArgvW` 转义规则。
        pub fn raw_arg<S: AsRef<OsStr>>(&mut self, text_to_append_as_is: S) -> &mut Command {
            self.std.raw_arg(text_to_append_as_is);
            self
        }
    }

    /// 插入或更新环境变量映射。
    ///
    /// 注意，环境变量名在 Windows 上大小写不敏感但会保留大小写；在其它平台上大小写敏感。
    ///
    /// # 示例
    ///
    /// 基本用法：
    ///
    /// ```no_run
    /// # async fn test() { // 允许示例中使用 await。
    /// use tokio::process::Command;
    ///
    /// let output = Command::new("ls")
    ///         .env("PATH", "/bin")
    ///         .output().await.unwrap();
    /// # }
    /// ```
    pub fn env<K, V>(&mut self, key: K, val: V) -> &mut Command
    where
        K: AsRef<OsStr>,
        V: AsRef<OsStr>,
    {
        self.std.env(key, val);
        self
    }

    /// 添加或更新多个环境变量映射。
    ///
    /// # 示例
    ///
    /// 基本用法：
    ///
    /// ```no_run
    /// # async fn test() { // 允许示例中使用 await。
    /// use tokio::process::Command;
    /// use std::process::{Stdio};
    /// use std::env;
    /// use std::collections::HashMap;
    ///
    /// let filtered_env : HashMap<String, String> =
    ///     env::vars().filter(|&(ref k, _)|
    ///         k == "TERM" || k == "TZ" || k == "LANG" || k == "PATH"
    ///     ).collect();
    ///
    /// let output = Command::new("printenv")
    ///         .stdin(Stdio::null())
    ///         .stdout(Stdio::inherit())
    ///         .env_clear()
    ///         .envs(&filtered_env)
    ///         .output().await.unwrap();
    /// # }
    /// ```
    pub fn envs<I, K, V>(&mut self, vars: I) -> &mut Command
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<OsStr>,
        V: AsRef<OsStr>,
    {
        self.std.envs(vars);
        self
    }

    /// 移除一个环境变量映射。
    ///
    /// # 示例
    ///
    /// 基本用法：
    ///
    /// ```no_run
    /// # async fn test() { // 允许示例中使用 await。
    /// use tokio::process::Command;
    ///
    /// let output = Command::new("ls")
    ///         .env_remove("PATH")
    ///         .output().await.unwrap();
    /// # }
    /// ```
    pub fn env_remove<K: AsRef<OsStr>>(&mut self, key: K) -> &mut Command {
        self.std.env_remove(key);
        self
    }

    /// 清空子进程的整个环境变量映射。
    ///
    /// # 示例
    ///
    /// 基本用法：
    ///
    /// ```no_run
    /// # async fn test() { // 允许示例中使用 await。
    /// use tokio::process::Command;
    ///
    /// let output = Command::new("ls")
    ///         .env_clear()
    ///         .output().await.unwrap();
    /// # }
    /// ```
    pub fn env_clear(&mut self) -> &mut Command {
        self.std.env_clear();
        self
    }

    /// 设置子进程的工作目录。
    ///
    /// # 平台特定行为
    ///
    /// 如果程序路径是相对路径（例如 `"./script.sh"`），它应相对于父进程工作目录还是相对于
    /// `current_dir` 解释会存在歧义。这种情况下的行为是平台特定且不稳定的，建议改用
    /// [`canonicalize`] 获取绝对程序路径。
    ///
    /// [`canonicalize`]: crate::fs::canonicalize()
    ///
    /// # 示例
    ///
    /// 基本用法：
    ///
    /// ```no_run
    /// # async fn test() { // 允许示例中使用 await。
    /// use tokio::process::Command;
    ///
    /// let output = Command::new("ls")
    ///         .current_dir("/bin")
    ///         .output().await.unwrap();
    /// # }
    /// ```
    pub fn current_dir<P: AsRef<Path>>(&mut self, dir: P) -> &mut Command {
        self.std.current_dir(dir);
        self
    }

    /// 设置子进程标准输入 (stdin) 句柄的配置。
    ///
    /// 默认值为 [`inherit`]。
    ///
    /// [`inherit`]: std::process::Stdio::inherit
    ///
    /// # 示例
    ///
    /// 基本用法：
    ///
    /// ```no_run
    /// # async fn test() { // 允许示例中使用 await。
    /// use std::process::{Stdio};
    /// use tokio::process::Command;
    ///
    /// let output = Command::new("ls")
    ///         .stdin(Stdio::null())
    ///         .output().await.unwrap();
    /// # }
    /// ```
    pub fn stdin<T: Into<Stdio>>(&mut self, cfg: T) -> &mut Command {
        self.std.stdin(cfg);
        self
    }

    /// 设置子进程标准输出 (stdout) 句柄的配置。
    ///
    /// 与 `spawn` 或 `status` 一起使用时默认值为 [`inherit`]；与 `output` 一起使用时默认值为
    /// [`piped`]。
    ///
    /// [`inherit`]: std::process::Stdio::inherit
    /// [`piped`]: std::process::Stdio::piped
    ///
    /// # 示例
    ///
    /// 基本用法：
    ///
    /// ```no_run
    /// # async fn test() { // 允许示例中使用 await。
    /// use tokio::process::Command;
    /// use std::process::Stdio;
    ///
    /// let output = Command::new("ls")
    ///         .stdout(Stdio::null())
    ///         .output().await.unwrap();
    /// # }
    /// ```
    pub fn stdout<T: Into<Stdio>>(&mut self, cfg: T) -> &mut Command {
        self.std.stdout(cfg);
        self
    }

    /// 设置子进程标准错误 (stderr) 句柄的配置。
    ///
    /// 与 `spawn` 或 `status` 一起使用时默认值为 [`inherit`]；与 `output` 一起使用时默认值为
    /// [`piped`]。
    ///
    /// [`inherit`]: std::process::Stdio::inherit
    /// [`piped`]: std::process::Stdio::piped
    ///
    /// # 示例
    ///
    /// 基本用法：
    ///
    /// ```no_run
    /// # async fn test() { // 允许示例中使用 await。
    /// use tokio::process::Command;
    /// use std::process::{Stdio};
    ///
    /// let output = Command::new("ls")
    ///         .stderr(Stdio::null())
    ///         .output().await.unwrap();
    /// # }
    /// ```
    pub fn stderr<T: Into<Stdio>>(&mut self, cfg: T) -> &mut Command {
        self.std.stderr(cfg);
        self
    }

    /// 控制对应的 `Child` 句柄被丢弃时，是否对子进程执行 `kill` 操作。
    ///
    /// 默认值为 `false`，表示下一次启动的进程不会在句柄 drop 时被终止，与标准库行为类似。
    ///
    /// # 注意事项
    ///
    /// 在 Unix 平台上，进程退出后必须由父进程 reap，才能释放所有 OS 资源。已经退出但尚未被父进程
    /// reap 的子进程被视为“僵尸”进程。这类进程仍会计入系统限制，僵尸进程过多可能阻止继续启动新进程。
    ///
    /// 虽然向子进程发送 `kill` 信号是同步操作，但为了避免阻塞其它任务，析构函数内部无法 `.await`
    /// 随后产生的僵尸进程。Tokio runtime 会尽力在后台 reap 并清理这些进程，但不保证清理发生得多快
    /// 或多频繁。
    ///
    /// 如果需要更强保证，建议尽量避免直接丢弃 [`Child`] 句柄，改用 `child.wait().await` 或
    /// `child.kill().await`。
    pub fn kill_on_drop(&mut self, kill_on_drop: bool) -> &mut Command {
        self.kill_on_drop = kill_on_drop;
        self
    }

    cfg_windows! {
        /// 设置要传给 `CreateProcess` 的 [process creation flags][1]。
        ///
        /// 这些标志始终会与 `CREATE_UNICODE_ENVIRONMENT` 按位或。
        ///
        /// [1]: https://msdn.microsoft.com/en-us/library/windows/desktop/ms684863(v=vs.85).aspx
        pub fn creation_flags(&mut self, flags: u32) -> &mut Command {
            self.std.creation_flags(flags);
            self
        }
    }

    /// 设置子进程的用户 ID。这会转换为子进程中的 `setuid` 调用；如果 `setuid` 调用失败，
    /// spawn 也会失败。
    #[cfg(unix)]
    #[cfg_attr(docsrs, doc(cfg(unix)))]
    pub fn uid(&mut self, id: u32) -> &mut Command {
        #[cfg(target_os = "nto")]
        let id = id as i32;
        self.std.uid(id);
        self
    }

    /// 与 `uid` 类似，但设置的是子进程的组 ID。其语义与 `uid` 字段相同。
    #[cfg(unix)]
    #[cfg_attr(docsrs, doc(cfg(unix)))]
    pub fn gid(&mut self, id: u32) -> &mut Command {
        #[cfg(target_os = "nto")]
        let id = id as i32;
        self.std.gid(id);
        self
    }

    /// 设置可执行文件参数。
    ///
    /// 将第一个进程参数 `argv[0]` 设置为不同于默认可执行文件路径的值。
    #[cfg(unix)]
    #[cfg_attr(docsrs, doc(cfg(unix)))]
    pub fn arg0<S>(&mut self, arg: S) -> &mut Command
    where
        S: AsRef<OsStr>,
    {
        self.std.arg0(arg);
        self
    }

    /// 安排一个闭包在调用 `exec` 函数前运行。
    ///
    /// 该闭包可以返回 I/O 错误，其 OS 错误码会传回父进程，并作为请求 spawn 时的错误返回。
    ///
    /// 可以注册多个闭包，它们会按注册顺序调用。如果某个闭包返回 `Err`，后续闭包不会再调用，
    /// spawn 操作会立即失败返回。
    ///
    /// # 安全性
    ///
    /// 该闭包会在 `fork` 后的子进程上下文中运行。这主要意味着该闭包对内存所做的任何修改都**不会**
    /// 对父进程可见。这通常是一个约束很强的环境，`malloc` 或获取 mutex 这类普通操作不保证可用
    /// （因为执行 `fork` 时其它线程可能仍在运行）。
    ///
    /// 这也意味着文件描述符、内存映射区域等所有资源都被复制。调用方必须确保闭包不会错误使用这些副本，
    /// 从而违反库不变量。
    ///
    /// 当该闭包运行时，stdio 文件描述符和工作目录等设置已经成功改变，因此写向这些位置的输出可能不会出现在预期位置。
    #[cfg(unix)]
    #[cfg_attr(docsrs, doc(cfg(unix)))]
    pub unsafe fn pre_exec<F>(&mut self, f: F) -> &mut Command
    where
        F: FnMut() -> io::Result<()> + Send + Sync + 'static,
    {
        unsafe { self.std.pre_exec(f) };
        self
    }

    /// 设置子进程的进程组 ID (PGID)。这等价于在子进程中调用 `setpgid`，但可能更高效。
    ///
    /// 进程组决定哪些进程会接收信号。
    ///
    /// # 示例
    ///
    /// 在终端按 Ctrl-C 会向当前前台进程组中的所有进程发送 `SIGINT`。把 `sleep` 子进程放到新的进程组后，
    /// 它不会收到来自终端的 `SIGINT`。
    ///
    /// 父进程可以安装 [signal handler]，并按自己的策略管理该进程。
    ///
    /// 进程组 ID 为 0 时，会使用进程 ID 作为 PGID。
    ///
    /// ```no_run
    /// # async fn test() { // 允许示例中使用 await。
    /// use tokio::process::Command;
    ///
    /// let output = Command::new("sleep")
    ///     .arg("10")
    ///     .process_group(0)
    ///     .output()
    ///     .await
    ///     .unwrap();
    /// # }
    /// ```
    ///
    /// [signal handler]: crate::signal
    #[cfg(unix)]
    #[cfg_attr(docsrs, doc(cfg(unix)))]
    pub fn process_group(&mut self, pgroup: i32) -> &mut Command {
        self.std.process_group(pgroup);
        self
    }

    /// 把命令作为子进程启动，并返回管理该子进程的句柄。
    ///
    /// 默认情况下，stdin、stdout 和 stderr 从父进程继承。
    ///
    /// 该方法会同步执行底层 spawn 系统调用，然后返回一个支持 future 的子进程句柄。返回的 `Child` 自身
    /// 实现 `Future`，可用于获取子进程的 `ExitStatus`；同时也提供方法和字段访问 stdin、stdout、
    /// stderr 流。
    ///
    /// 该子进程相关的异步 I/O 会注册到当前默认运行时的事件循环。
    ///
    /// # 示例
    ///
    /// 基本用法：
    ///
    /// ```no_run
    /// use tokio::process::Command;
    ///
    /// async fn run_ls() -> std::process::ExitStatus {
    ///     Command::new("ls")
    ///         .spawn()
    ///         .expect("ls command failed to start")
    ///         .wait()
    ///         .await
    ///         .expect("ls command failed to run")
    /// }
    /// ```
    ///
    /// # 注意事项
    ///
    /// ## 丢弃/取消
    ///
    /// 与标准库行为类似，且不同于“丢弃 future 即取消”的 future 惯例，默认情况下，即使 `Child` 句柄已被
    /// 丢弃，已启动的进程仍会继续执行。
    ///
    /// 可以使用 [`Command::kill_on_drop`] 修改该行为：如果 `Child` 包装器在子进程退出前被丢弃，
    /// 则终止该子进程。
    ///
    /// ## Unix 进程
    ///
    /// 在 Unix 平台上，进程退出后必须由父进程 reap，才能释放所有 OS 资源。已经退出但尚未被父进程
    /// reap 的子进程被视为“僵尸”进程。这类进程仍会计入系统限制，僵尸进程过多可能阻止继续启动新进程。
    ///
    /// Tokio runtime 会尽力尝试 reap 并清理它启动的任何进程，但不保证该清理过程发生得多快或多频繁。
    ///
    /// 如果需要更严格的清理保证，建议避免在 [`Child`] 进程句柄被完整 `await` 前丢弃它。
    ///
    /// [`Command`]: crate::process::Command
    /// [`Command::kill_on_drop`]: crate::process::Command::kill_on_drop
    /// [`Child`]: crate::process::Child
    ///
    /// # 错误
    ///
    /// 在 Unix 平台上，如果达到系统进程数量限制（包括系统中运行的其它应用），本方法会以
    /// `std::io::ErrorKind::WouldBlock` 失败。
    #[inline]
    pub fn spawn(&mut self) -> io::Result<Child> {
        // 拆成两行，避免触发可变借用检查限制。
        let child = self.std.spawn()?;
        self.build_child(child)
    }

    /// 使用自定义启动函数把命令作为子进程执行，并返回其句柄。
    ///
    /// 除启动动作本身外，本方法与 [`Self::spawn`] 完全相同：这里通过 `with` 参数自定义启动逻辑，
    /// 而不是默认执行常规 spawn。实际上，[`Self::spawn`] 就是使用 [`StdCommand::spawn`] 的
    /// [`Self::spawn_with`]。
    ///
    /// 目前这主要在 Windows 上有用，因为该平台暴露了特殊 API，可以在启动子进程时通过各种属性精确配置
    /// spawn 操作行为。
    ///
    /// # 示例
    ///
    /// 基本用法：
    ///
    /// ```no_run
    /// # async fn test() { // 允许示例中使用 await。
    /// use std::process::Stdio;
    ///
    /// let output = tokio::process::Command::new("ls")
    ///     .stdin(Stdio::null())
    ///     .stdout(Stdio::piped())
    ///     .stderr(Stdio::piped())
    ///     .spawn_with(std::process::Command::spawn)
    ///     .unwrap()
    ///     .wait_with_output()
    ///     .await
    ///     .unwrap();
    /// # }
    /// ```
    ///
    /// 在 Windows 上实际自定义 spawn：
    ///
    /// ```ignore
    /// #![feature(windows_process_extensions_raw_attribute)]
    /// # #[cfg(windows)]   // 这里使用 Windows 专用 nightly API。
    /// # async fn test() { // 允许示例中使用 await。
    /// use std::os::windows::process::{CommandExt, ProcThreadAttributeList};
    /// use std::process::Stdio;
    /// use tokio::process::Command;
    ///
    /// let parent = Command::new("cmd").spawn().unwrap();
    /// let parent_process_handle = parent.raw_handle();
    ///
    /// const PROC_THREAD_ATTRIBUTE_PARENT_PROCESS: usize = 0x00020000;
    /// let attribute_list = ProcThreadAttributeList::build()
    ///     .attribute(PROC_THREAD_ATTRIBUTE_PARENT_PROCESS, &parent_process_handle)
    ///     .finish()
    ///     .unwrap();
    ///
    /// let _output = Command::new("ls")
    ///     .stdin(Stdio::null())
    ///     .stdout(Stdio::piped())
    ///     .stderr(Stdio::piped())
    ///     .spawn_with(|cmd| cmd.spawn_with_attributes(&attribute_list))
    ///     .unwrap()
    ///     .wait_with_output()
    ///     .await
    ///     .unwrap();
    /// # }
    /// ```
    #[cfg(tokio_unstable)]
    #[cfg_attr(docsrs, doc(cfg(tokio_unstable)))]
    #[inline]
    pub fn spawn_with(
        &mut self,
        with: impl FnOnce(&mut StdCommand) -> io::Result<StdChild>,
    ) -> io::Result<Child> {
        // 拆成两行，避免触发可变借用检查限制。
        let child = with(&mut self.std)?;
        self.build_child(child)
    }

    /// spawn 实现使用的小型间接层。
    ///
    /// 这是供 [`Self::spawn`] 和 [`Self::spawn_with`] 共用的实现入口：由于 [`Self::spawn_with`]
    /// 位于 `tokio_unstable` 后面，[`Self::spawn`] 不能直接依赖它。这里接收已经启动的子进程，
    /// 而不是接收 command 和自定义 spawn 函数，也能减少单态化膨胀。
    fn build_child(&self, child: StdChild) -> io::Result<Child> {
        let spawned_child = imp::build_child(child)?;

        Ok(Child {
            child: FusedChild::Child(ChildDropGuard {
                inner: spawned_child.child,
                kill_on_drop: self.kill_on_drop,
            }),
            stdin: spawned_child.stdin.map(|inner| ChildStdin { inner }),
            stdout: spawned_child.stdout.map(|inner| ChildStdout { inner }),
            stderr: spawned_child.stderr.map(|inner| ChildStderr { inner }),
        })
    }

    /// 把命令作为子进程执行，等待它结束，并收集退出状态。
    ///
    /// 默认情况下，stdin、stdout 和 stderr 继承自父进程。如果任何输入/输出句柄被设置为 pipe，
    /// 子进程启动后这些句柄会立即关闭。
    ///
    /// 该子进程执行的所有 I/O 都会关联到当前默认事件循环。
    ///
    /// 如果 [`kill_on_drop`] 设置为 true，本函数返回的 future 被析构时会终止子进程。
    ///
    /// [`kill_on_drop`]: fn@Self::kill_on_drop
    ///
    /// # 错误
    ///
    /// 如果无法启动子进程，或等待其状态时发生错误，该 future 会返回错误。
    ///
    /// 在 Unix 平台上，如果达到系统进程数量限制（包括系统中运行的其它应用），本方法会以
    /// `std::io::ErrorKind::WouldBlock` 失败。
    ///
    /// # 示例
    ///
    /// 基本用法：
    ///
    /// ```no_run
    /// use tokio::process::Command;
    ///
    /// async fn run_ls() -> std::process::ExitStatus {
    ///     Command::new("ls")
    ///         .status()
    ///         .await
    ///         .expect("ls command failed to run")
    /// }
    /// ```
    pub fn status(&mut self) -> impl Future<Output = io::Result<ExitStatus>> {
        let child = self.spawn();

        async {
            let mut child = child?;

            // 关闭所有 stdio 句柄，避免父进程等待子进程退出时，子进程又在等待父进程读写我们仍持有的 pipe。
            child.stdin.take();
            child.stdout.take();
            child.stderr.take();

            child.wait().await
        }
    }

    /// 把命令作为子进程执行，等待它结束，并收集全部输出。
    ///
    /// > **注意**：不同于标准库，本方法会无条件把 stdout/stderr 句柄配置为 pipe，即使它们之前已经
    /// > 配置过。如果不希望这样，应组合使用 `spawn` 方法和 child 上的 `wait_with_output` 方法。
    ///
    /// 本方法返回一个 future，用于收集子进程的 stdout/stderr。它会解析为标准库的 `Output` 类型，
    /// 其中包含 `Vec<u8>` 形式的 `stdout` 和 `stderr`，以及表示进程如何退出的 `ExitStatus`。
    ///
    /// 该子进程执行的所有 I/O 都会关联到当前默认事件循环。
    ///
    /// 如果 [`kill_on_drop`] 设置为 true，本函数返回的 future 被析构时会终止子进程。
    ///
    /// [`kill_on_drop`]: fn@Self::kill_on_drop
    ///
    /// # 错误
    ///
    /// 如果无法启动子进程，或等待其状态时发生错误，该 future 会返回错误。
    ///
    /// 在 Unix 平台上，如果达到系统进程数量限制（包括系统中运行的其它应用），本方法会以
    /// `std::io::ErrorKind::WouldBlock` 失败。
    /// # 示例
    ///
    /// 基本用法：
    ///
    /// ```no_run
    /// use tokio::process::Command;
    ///
    /// async fn run_ls() {
    ///     let output: std::process::Output = Command::new("ls")
    ///         .output()
    ///         .await
    ///         .expect("ls command failed to run");
    ///     println!("stderr of ls: {:?}", output.stderr);
    /// }
    /// ```
    pub fn output(&mut self) -> impl Future<Output = io::Result<Output>> {
        self.std.stdout(Stdio::piped());
        self.std.stderr(Stdio::piped());

        let child = self.spawn();

        async { child?.wait_with_output().await }
    }

    /// 返回此前通过 [`Command::kill_on_drop`] 设置的布尔值。
    ///
    /// 注意，如果此前没有调用过 [`Command::kill_on_drop`]，这里会返回默认值 `false`。
    ///
    /// # 示例
    ///
    /// ```
    /// use tokio::process::Command;
    ///
    /// let mut cmd = Command::new("echo");
    /// assert!(!cmd.get_kill_on_drop());
    ///
    /// cmd.kill_on_drop(true);
    /// assert!(cmd.get_kill_on_drop());
    /// ```
    pub fn get_kill_on_drop(&self) -> bool {
        self.kill_on_drop
    }
}

impl From<StdCommand> for Command {
    fn from(std: StdCommand) -> Command {
        Command {
            std,
            kill_on_drop: false,
        }
    }
}

/// drop guard：在配置要求时确保子进程随句柄 drop 被终止。
#[derive(Debug)]
struct ChildDropGuard<T: Kill> {
    inner: T,
    kill_on_drop: bool,
}

impl<T: Kill> Kill for ChildDropGuard<T> {
    fn kill(&mut self) -> io::Result<()> {
        let ret = self.inner.kill();

        if ret.is_ok() {
            self.kill_on_drop = false;
        }

        ret
    }
}

impl<T: Kill> Drop for ChildDropGuard<T> {
    fn drop(&mut self) {
        if self.kill_on_drop {
            drop(self.kill());
        }
    }
}

impl<T, E, F> Future for ChildDropGuard<F>
where
    F: Future<Output = Result<T, E>> + Kill + Unpin,
{
    type Output = Result<T, E>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        ready!(crate::trace::trace_leaf(cx));
        // 记录协作式任务预算。
        let coop = ready!(crate::task::coop::poll_proceed(cx));

        let ret = Pin::new(&mut self.inner).poll(cx);

        if let Poll::Ready(Ok(_)) = ret {
            // 子进程已经被 reap，避免后续 drop 时再尝试 kill。
            self.kill_on_drop = false;
        }

        if ret.is_ready() {
            coop.made_progress();
        }

        ret
    }
}

/// 跟踪子进程退出状态，避免底层 future 完成后还被再次轮询。
#[derive(Debug)]
enum FusedChild {
    Child(ChildDropGuard<imp::Child>),
    Done(ExitStatus),
}

/// 已启动并挂接到事件循环上的子进程表示。
///
/// # 注意事项
///
/// 与标准库行为类似，且不同于“丢弃 future 即取消”的 future 惯例，默认情况下，即使 `Child` 句柄已被
/// 丢弃，已启动的进程仍会继续执行。
///
/// 可以使用 `Command::kill_on_drop` 修改该行为：如果 `Child` 包装器在子进程退出前被丢弃，
/// 则终止该子进程。
#[derive(Debug)]
pub struct Child {
    child: FusedChild,

    /// 写入子进程标准输入（stdin）的句柄，只有在创建命令时捕获了 stdin 才存在。
    ///
    /// 该字段是 `Option`，调用者通常应通过 `take` 取出句柄，避免对 `Child` 做部分移动后无法继续
    /// 调用 `wait`、`kill` 等需要整个 `Child` 的方法：
    ///
    /// ```no_run
    /// # let mut child = tokio::process::Command::new("echo").spawn().unwrap();
    /// let stdin = child.stdin.take().unwrap();
    /// ```
    pub stdin: Option<ChildStdin>,

    /// 读取子进程标准输出（stdout）的句柄，只有在创建命令时捕获了 stdout 才存在。
    ///
    /// 与 `stdin` 一样，推荐用 `take` 转移该异步读句柄的所有权：
    ///
    /// ```no_run
    /// # let mut child = tokio::process::Command::new("echo").spawn().unwrap();
    /// let stdout = child.stdout.take().unwrap();
    /// ```
    ///
    /// 这样可以在独立读取 stdout 的同时继续持有完整的 `Child`，用于等待退出或执行终止操作。
    pub stdout: Option<ChildStdout>,

    /// 读取子进程标准错误（stderr）的句柄，只有在创建命令时捕获了 stderr 才存在。
    ///
    /// 推荐用 `take` 转移该异步读句柄的所有权：
    ///
    /// ```no_run
    /// # let mut child = tokio::process::Command::new("echo").spawn().unwrap();
    /// let stderr = child.stderr.take().unwrap();
    /// ```
    ///
    /// 这样可以避免部分移动 `Child`，并允许调用者在消费 stderr 的同时继续管理子进程生命周期。
    pub stderr: Option<ChildStderr>,
}

impl Child {
    /// 返回操作系统分配给该子进程的进程标识符。
    ///
    /// 只有底层子进程仍由该 `Child` 管理时才返回 `Some`。一旦退出状态已经被轮询并缓存，
    /// 这里返回 `None`，避免在 Unix 等平台上把已经可复用的 OS 进程号误认为仍属于原子进程。
    pub fn id(&self) -> Option<u32> {
        match &self.child {
            FusedChild::Child(child) => Some(child.inner.id()),
            FusedChild::Done(_) => None,
        }
    }

    cfg_windows! {
        /// 在子进程仍运行时返回与该进程关联的 Windows 原始句柄。
        ///
        /// 如果退出状态已经被收集，则返回 `None`；调用者不应在此之后继续把旧句柄视为活跃进程句柄。
        pub fn raw_handle(&self) -> Option<RawHandle> {
            match &self.child {
                FusedChild::Child(c) => Some(c.inner.as_raw_handle()),
                FusedChild::Done(_) => None,
            }
        }
    }

    /// 请求强制终止子进程，但不等待终止请求实际生效。
    ///
    /// 在 Unix 平台上，这等价于发送 `SIGKILL`。发送 kill 后进程可能先进入 zombie 状态；
    /// 调用者仍需要让 `child.wait().await` 或 `child.try_wait()` 成功完成，以便 reap 进程并释放
    /// OS 维护的退出状态。
    pub fn start_kill(&mut self) -> io::Result<()> {
        match &mut self.child {
            FusedChild::Child(child) => child.kill(),
            FusedChild::Done(_) => Ok(()),
        }
    }

    /// 强制终止子进程并等待其退出状态被收集。
    ///
    /// 在 Unix 平台上，这等价于先发送 `SIGKILL`，再执行 [`wait`](Child::wait)。
    ///
    /// 注意：标准库的 [`Child::kill`](std::process::Child::kill) 不会等待退出。若需要与标准库
    /// `Child::kill` 等价的“只发送终止请求”语义，请使用 [`start_kill`](Child::start_kill)。
    ///
    /// # 示例
    ///
    /// 如果需要从其他任务触发终止，可以组合 `select!` 宏和 `oneshot` channel。下面的示例中，
    /// 子进程会正常运行到结束；一旦 `oneshot` 收到消息，就立即通过 `.kill()` 终止并等待它退出。
    ///
    /// ```no_run
    /// use tokio::process::Command;
    /// use tokio::sync::oneshot::channel;
    ///
    /// #[tokio::main]
    /// async fn main() {
    ///     let (send, recv) = channel::<()>();
    ///     let mut child = Command::new("sleep").arg("1").spawn().unwrap();
    ///     tokio::spawn(async move { send.send(()) });
    ///     tokio::select! {
    ///         _ = child.wait() => {}
    ///         _ = recv => child.kill().await.expect("kill failed"),
    ///     }
    /// }
    /// ```
    ///
    /// 也可以在等待退出的同时处理子进程标准 I/O。例如，可以把 stdout 取出交给另一个任务读取。
    ///
    /// ```no_run
    /// # use std::process::Stdio;
    /// #
    /// # use tokio::io::AsyncReadExt;
    /// # use tokio::process::Command;
    /// # use tokio::sync::oneshot::channel;
    ///
    /// #[tokio::main]
    /// async fn main() {
    ///     let (_tx, rx) = channel::<()>();
    ///
    ///     let mut child = Command::new("echo")
    ///         .arg("Hello World!")
    ///         .stdout(Stdio::piped())
    ///         .spawn()
    ///         .unwrap();
    ///
    ///     let mut stdout = child.stdout.take().expect("stdout is not captured");
    ///
    ///     let read_stdout = tokio::spawn(async move {
    ///         let mut buff = Vec::new();
    ///         let _ = stdout.read_to_end(&mut buff).await;
    ///
    ///         buff
    ///     });
    ///
    ///     tokio::select! {
    ///         _ = child.wait() => {}
    ///         _ = rx => { child.kill().await.expect("kill failed") },
    ///     }
    ///
    ///     let buff = read_stdout.await.unwrap();
    ///
    ///     assert_eq!(buff, b"Hello World!\n");
    /// }
    /// ```
    pub async fn kill(&mut self) -> io::Result<()> {
        self.start_kill()?;
        self.wait().await?;
        Ok(())
    }

    /// 等待子进程完全退出，并返回它的退出状态。
    ///
    /// 一旦成功收集退出状态，状态会被缓存，之后再次调用会返回同一个值，而不会再次访问 OS 进程句柄。
    ///
    /// 等待前会关闭子进程 stdin 句柄（如果存在）。这样可以避免父进程等待子进程退出，而子进程同时阻塞在
    /// 等待父进程输入上的死锁。
    ///
    /// 如果调用者需要精确控制 stdin 何时关闭，可以在调用 `.wait()` 前先用 `.take()` 取走该句柄：
    ///
    /// # 取消安全性
    ///
    /// 该函数是取消安全的；在等待退出期间被取消不会丢失退出状态，后续仍可再次调用 `wait` 继续等待。
    ///
    /// ```
    /// # #[cfg(not(unix))]fn main(){}
    /// # #[cfg(unix)]
    /// use tokio::io::AsyncWriteExt;
    /// # #[cfg(unix)]
    /// use tokio::process::Command;
    /// # #[cfg(unix)]
    /// use std::process::Stdio;
    ///
    /// # #[cfg(unix)]
    /// #[tokio::main]
    /// async fn main() {
    /// #   if cfg!(miri) { return; } // miri 中没有 `pidfd_spawnp`。
    ///     let mut child = Command::new("cat")
    ///         .stdin(Stdio::piped())
    ///         .spawn()
    ///         .unwrap();
    ///
    ///     let mut stdin = child.stdin.take().unwrap();
    ///     tokio::spawn(async move {
    ///         // 在这里写入 stdin。
    ///         stdin.write_all(b"hello world\n").await.unwrap();
    ///
    ///         // 写入完成后丢弃句柄以关闭管道。
    ///         drop(stdin);
    ///     });
    ///
    ///     // 等待子进程结束。
    ///     let _ = child.wait().await;
    /// }
    /// ```
    pub async fn wait(&mut self) -> io::Result<ExitStatus> {
        // 先关闭 stdin，避免父进程等待退出时，子进程还在等待父进程继续写入。
        drop(self.stdin.take());

        match &mut self.child {
            FusedChild::Done(exit) => Ok(*exit),
            FusedChild::Child(child) => {
                let ret = child.await;

                if let Ok(exit) = ret {
                    self.child = FusedChild::Done(exit);
                }

                ret
            }
        }
    }

    /// 如果子进程已经退出，尝试立即收集它的退出状态。
    ///
    /// 该函数不会阻塞当前线程，只检查子进程当前是否已经退出。如果已经退出，在 Unix 上会同步 reap
    /// 该进程号。只要退出状态已经成功收集，后续重复调用都会继续返回同一个成功状态。
    ///
    /// 如果子进程已经退出，返回 `Ok(Some(status))`；如果退出状态暂不可用，返回 `Ok(None)`；
    /// 如果 OS 查询或 reap 过程中出错，则返回该错误。
    ///
    /// 与 `wait` 不同，该函数不会主动关闭 stdin，也不会为当前任务登记 waker；因此它适合轮询式检查，
    /// 不适合作为等待子进程退出的异步通知机制。
    pub fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        match &mut self.child {
            FusedChild::Done(exit) => Ok(Some(*exit)),
            FusedChild::Child(guard) => {
                let ret = guard.inner.try_wait();

                if let Ok(Some(exit)) = ret {
                    // 进程已经被 reap，后续 drop 时无需再尝试 kill。
                    guard.kill_on_drop = false;
                    self.child = FusedChild::Done(exit);
                }

                ret
            }
        }
    }

    /// 返回一个 future，完成时产出包含退出状态、stdout 和 stderr 的 `Output`。
    ///
    /// 返回的 future 会同时等待子进程退出并读取 stdout/stderr 上剩余的所有输出，最后组合成一个
    /// `Output` 实例。
    ///
    /// 等待前会关闭子进程 stdin 句柄（如果存在）。这避免子进程等待父进程输入，而父进程等待子进程退出的
    /// 典型管道死锁。
    ///
    /// 默认情况下，stdin、stdout 和 stderr 会从父进程继承。若要把输出收集到该 `Output` 中，需要在
    /// 创建 `Command` 时分别使用 `stdout(Stdio::piped())` 或 `stderr(Stdio::piped())` 建立管道。
    pub async fn wait_with_output(mut self) -> io::Result<Output> {
        use crate::future::try_join3;

        async fn read_to_end<A: AsyncRead + Unpin>(io: &mut Option<A>) -> io::Result<Vec<u8>> {
            let mut vec = Vec::new();
            if let Some(io) = io.as_mut() {
                crate::io::util::read_to_end(io, &mut vec).await?;
            }
            Ok(vec)
        }

        let mut stdout_pipe = self.stdout.take();
        let mut stderr_pipe = self.stderr.take();

        let stdout_fut = read_to_end(&mut stdout_pipe);
        let stderr_fut = read_to_end(&mut stderr_pipe);

        let (status, stdout, stderr) = try_join3(self.wait(), stdout_fut, stderr_fut).await?;

        // 按 <https://github.com/tokio-rs/tokio/issues/4309> 的要求，在 `try_join` 之后再 drop 管道。
        drop(stdout_pipe);
        drop(stderr_pipe);

        Ok(Output {
            status,
            stdout,
            stderr,
        })
    }
}

/// 已启动子进程的标准输入流。
///
/// 该类型实现 `AsyncWrite`，用于通过 Tokio 的 I/O driver 异步写入子进程 stdin 句柄。
#[derive(Debug)]
pub struct ChildStdin {
    inner: imp::ChildStdio,
}

/// 已启动子进程的标准输出流。
///
/// 该类型实现 `AsyncRead`，用于通过 Tokio 的 I/O driver 异步读取子进程 stdout 句柄。
#[derive(Debug)]
pub struct ChildStdout {
    inner: imp::ChildStdio,
}

/// 已启动子进程的标准错误流。
///
/// 该类型实现 `AsyncRead`，用于通过 Tokio 的 I/O driver 异步读取子进程 stderr 句柄。
#[derive(Debug)]
pub struct ChildStderr {
    inner: imp::ChildStdio,
}

impl ChildStdin {
    /// 从标准库的同步 `ChildStdin` 构造 Tokio 异步 `ChildStdin`。
    ///
    /// # 错误
    ///
    /// 如果设置管道为非阻塞模式失败，或把管道注册到运行时 I/O driver 时失败，则返回错误。
    pub fn from_std(inner: std::process::ChildStdin) -> io::Result<Self> {
        Ok(Self {
            inner: imp::stdio(inner)?,
        })
    }
}

impl ChildStdout {
    /// 从标准库的同步 `ChildStdout` 构造 Tokio 异步 `ChildStdout`。
    ///
    /// # 错误
    ///
    /// 如果设置管道为非阻塞模式失败，或把管道注册到运行时 I/O driver 时失败，则返回错误。
    pub fn from_std(inner: std::process::ChildStdout) -> io::Result<Self> {
        Ok(Self {
            inner: imp::stdio(inner)?,
        })
    }
}

impl ChildStderr {
    /// 从标准库的同步 `ChildStderr` 构造 Tokio 异步 `ChildStderr`。
    ///
    /// # 错误
    ///
    /// 如果设置管道为非阻塞模式失败，或把管道注册到运行时 I/O driver 时失败，则返回错误。
    pub fn from_std(inner: std::process::ChildStderr) -> io::Result<Self> {
        Ok(Self {
            inner: imp::stdio(inner)?,
        })
    }
}

impl AsyncWrite for ChildStdin {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<Result<usize, io::Error>> {
        Pin::new(&mut self.inner).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }
}

impl AsyncRead for ChildStdout {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncRead for ChildStderr {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl TryInto<Stdio> for ChildStdin {
    type Error = io::Error;

    fn try_into(self) -> Result<Stdio, Self::Error> {
        imp::convert_to_stdio(self.inner)
    }
}

impl TryInto<Stdio> for ChildStdout {
    type Error = io::Error;

    fn try_into(self) -> Result<Stdio, Self::Error> {
        imp::convert_to_stdio(self.inner)
    }
}

impl TryInto<Stdio> for ChildStderr {
    type Error = io::Error;

    fn try_into(self) -> Result<Stdio, Self::Error> {
        imp::convert_to_stdio(self.inner)
    }
}

#[cfg(unix)]
#[cfg_attr(docsrs, doc(cfg(unix)))]
mod sys {
    use std::{
        io,
        os::unix::io::{AsFd, AsRawFd, BorrowedFd, OwnedFd, RawFd},
    };

    use super::{ChildStderr, ChildStdin, ChildStdout};

    macro_rules! impl_traits {
        ($type:ty) => {
            impl $type {
                /// 转换为拥有所有权的 Unix 文件描述符。
                ///
                /// 转换会消费当前异步 stdio 包装器，并把底层 fd 的关闭责任交给返回的 `OwnedFd`。
                pub fn into_owned_fd(self) -> io::Result<OwnedFd> {
                    self.inner.into_owned_fd()
                }
            }

            impl AsRawFd for $type {
                fn as_raw_fd(&self) -> RawFd {
                    self.inner.as_raw_fd()
                }
            }

            impl AsFd for $type {
                fn as_fd(&self) -> BorrowedFd<'_> {
                    // 安全性：`self.as_raw_fd()` 返回的 fd 由 `self` 持有，并且借用生命周期被限制在
                    // `&self` 内，不会越过 stdio 包装器的所有权边界。
                    unsafe { BorrowedFd::borrow_raw(self.as_raw_fd()) }
                }
            }
        };
    }

    impl_traits!(ChildStdin);
    impl_traits!(ChildStdout);
    impl_traits!(ChildStderr);
}

#[cfg(any(windows, docsrs))]
#[cfg_attr(docsrs, doc(cfg(windows)))]
mod windows {
    use super::*;
    use crate::os::windows::io::{AsHandle, AsRawHandle, BorrowedHandle, OwnedHandle, RawHandle};

    #[cfg(not(docsrs))]
    macro_rules! impl_traits {
        ($type:ty) => {
            impl $type {
                /// 转换为拥有所有权的 Windows 句柄。
                ///
                /// 转换会消费当前异步 stdio 包装器，并把底层 handle 的关闭责任交给返回的 `OwnedHandle`。
                pub fn into_owned_handle(self) -> io::Result<OwnedHandle> {
                    self.inner.into_owned_handle()
                }
            }

            impl AsRawHandle for $type {
                fn as_raw_handle(&self) -> RawHandle {
                    self.inner.as_raw_handle()
                }
            }

            impl AsHandle for $type {
                fn as_handle(&self) -> BorrowedHandle<'_> {
                    // 安全性：`self.as_raw_handle()` 返回的 handle 由 `self` 持有，并且借用生命周期被限制在
                    // `&self` 内，不会越过 stdio 包装器的所有权边界。
                    unsafe { BorrowedHandle::borrow_raw(self.as_raw_handle()) }
                }
            }
        };
    }

    #[cfg(docsrs)]
    macro_rules! impl_traits {
        ($type:ty) => {
            impl $type {
                /// 转换为拥有所有权的 Windows 句柄。
                ///
                /// 该分支只用于 docs.rs 生成文档，运行时实现位于非 `docsrs` 分支。
                pub fn into_owned_handle(self) -> io::Result<OwnedHandle> {
                    todo!("For doc generation only")
                }
            }

            impl AsRawHandle for $type {
                fn as_raw_handle(&self) -> RawHandle {
                    todo!("For doc generation only")
                }
            }

            impl AsHandle for $type {
                fn as_handle(&self) -> BorrowedHandle<'_> {
                    todo!("For doc generation only")
                }
            }
        };
    }

    impl_traits!(ChildStdin);
    impl_traits!(ChildStdout);
    impl_traits!(ChildStderr);
}

#[cfg(all(test, not(loom)))]
mod test {
    use super::kill::Kill;
    use super::ChildDropGuard;

    use futures::future::FutureExt;
    use std::future::Future;
    use std::io;
    use std::pin::Pin;
    use std::task::{Context, Poll};

    struct Mock {
        num_kills: usize,
        num_polls: usize,
        poll_result: Poll<Result<(), ()>>,
    }

    impl Mock {
        fn new() -> Self {
            Self::with_result(Poll::Pending)
        }

        fn with_result(result: Poll<Result<(), ()>>) -> Self {
            Self {
                num_kills: 0,
                num_polls: 0,
                poll_result: result,
            }
        }
    }

    impl Kill for Mock {
        fn kill(&mut self) -> io::Result<()> {
            self.num_kills += 1;
            Ok(())
        }
    }

    impl Future for Mock {
        type Output = Result<(), ()>;

        fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
            let inner = Pin::get_mut(self);
            inner.num_polls += 1;
            inner.poll_result
        }
    }

    #[test]
    fn kills_on_drop_if_specified() {
        let mut mock = Mock::new();

        {
            let guard = ChildDropGuard {
                inner: &mut mock,
                kill_on_drop: true,
            };
            drop(guard);
        }

        assert_eq!(1, mock.num_kills);
        assert_eq!(0, mock.num_polls);
    }

    #[test]
    fn no_kill_on_drop_by_default() {
        let mut mock = Mock::new();

        {
            let guard = ChildDropGuard {
                inner: &mut mock,
                kill_on_drop: false,
            };
            drop(guard);
        }

        assert_eq!(0, mock.num_kills);
        assert_eq!(0, mock.num_polls);
    }

    #[test]
    fn no_kill_if_already_killed() {
        let mut mock = Mock::new();

        {
            let mut guard = ChildDropGuard {
                inner: &mut mock,
                kill_on_drop: true,
            };
            let _ = guard.kill();
            drop(guard);
        }

        assert_eq!(1, mock.num_kills);
        assert_eq!(0, mock.num_polls);
    }

    #[test]
    fn no_kill_if_reaped() {
        let mut mock_pending = Mock::with_result(Poll::Pending);
        let mut mock_reaped = Mock::with_result(Poll::Ready(Ok(())));
        let mut mock_err = Mock::with_result(Poll::Ready(Err(())));

        let waker = futures::task::noop_waker();
        let mut context = Context::from_waker(&waker);
        {
            let mut guard = ChildDropGuard {
                inner: &mut mock_pending,
                kill_on_drop: true,
            };
            let _ = guard.poll_unpin(&mut context);

            let mut guard = ChildDropGuard {
                inner: &mut mock_reaped,
                kill_on_drop: true,
            };
            let _ = guard.poll_unpin(&mut context);

            let mut guard = ChildDropGuard {
                inner: &mut mock_err,
                kill_on_drop: true,
            };
            let _ = guard.poll_unpin(&mut context);
        }

        assert_eq!(1, mock_pending.num_kills);
        assert_eq!(1, mock_pending.num_polls);

        assert_eq!(0, mock_reaped.num_kills);
        assert_eq!(1, mock_reaped.num_polls);

        assert_eq!(1, mock_err.num_kills);
        assert_eq!(1, mock_err.num_polls);
    }
}
