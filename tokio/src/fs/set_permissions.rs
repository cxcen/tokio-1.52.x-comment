use crate::fs::asyncify;

use std::fs::Permissions;
use std::io;
use std::path::Path;

/// 修改文件或目录的权限。
///
/// 这是 [`std::fs::set_permissions`][std] 的异步版本。权限对象的具体含义由平台决定：
/// Unix 侧通常映射到权限位，Windows 侧则对应平台权限属性。
///
/// [std]: fn@std::fs::set_permissions
pub async fn set_permissions(path: impl AsRef<Path>, perm: Permissions) -> io::Result<()> {
    let path = path.as_ref().to_owned();
    asyncify(|| std::fs::set_permissions(path, perm)).await
}
