# 发布到 crates.io

- 包页面：https://crates.io/crates/mysql-cdc-all
- 文档页面：https://docs.rs/mysql-cdc-all

crates.io 上已发布的版本不可修改、不可覆盖，只能升版本号后重新发布。`yank` 只是让旧版本不再被新项目选中，已依赖它的项目仍可下载和构建。每次要发布新内容前，先改 `Cargo.toml` 里的 `version`。本仓库的 `0.0.4` 已经发布，下一次发布从 `0.0.5` 或更高版本开始。

## 前置条件

- crates.io 账号，邮箱已验证。
- API token 在 https://crates.io/settings/tokens 生成，权限勾选 `publish-new` 和 `publish-update`。
- 登录本机 cargo：

```bash
# 新版本 cargo 从 stdin 读 token，`cargo login <token>` 已废弃
cargo login
# 出现提示后粘贴 token 并回车，凭据保存在 ~/.cargo/credentials.toml
```

CI 等无交互环境用环境变量 `CARGO_REGISTRY_TOKEN`，不要把它写进仓库。共享机器上发布完可以 `cargo logout` 清掉本地凭据。

## 发布前准备

1. 升版本号。修改 `Cargo.toml` 的 `version`，再跑一次 `cargo check`，让 `Cargo.lock` 里的 `mysql-cdc-all` 版本同步：

```toml
[package]
name = "mysql-cdc-all"
version = "0.0.4"
```

2. 检查 manifest 元数据。至少要有 `name`、`version`、`edition`、`description`、`license`。建议补上公开仓库地址，否则 cargo 会警告 `manifest has no documentation, homepage or repository`：

```toml
repository = "https://github.com/<owner>/mysql-cdc-all"
```

`license = "MIT"` 依赖仓库根目录的 `LICENSE` 文件，cargo 会自动把它打进包。

3. 检查会打包哪些文件：

```bash
cargo package --list
```

`cargo package` 会在 `target/package/` 下生成打包好的目录和 `.crate` 文件，可以先打开核对内容。

4. 把全部改动提交到 git，保证 `git status` 干净。`cargo publish` 和 `cargo publish --dry-run` 在工作区有未提交改动时会拒绝，未跟踪的新文件也会被列出来。`--allow-dirty` 只用于临时预演，真正发布前不要用它。

## 发布前检查

按顺序执行，全部通过再发布：

```bash
cargo fmt
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps
cargo publish --dry-run
```

- `cargo fmt --check` 失败时先跑 `cargo fmt`，再把格式化改动提交。
- `cargo clippy` 把警告当错误，避免带着明显问题发布。
- `cargo doc` 提前检查文档能否构建和链接是否有效，docs.rs 页面构建失败时可以从这里开始排查。
- `cargo publish --dry-run` 会打包、编译验证、检查 manifest，但不上传。

检查版本号没有被占用：到包页面看已有版本，或

```bash
curl -s https://crates.io/api/v1/crates/mysql-cdc-all | grep -o '"num":"[^"]*"'
```

`--dry-run` 输出里出现 `warning: crate mysql-cdc-all@0.0.4 already exists on crates.io index`，说明该版本已存在，先升 `version` 再继续。

## 发布

```bash
cargo publish
```

上传后 cargo 会等待新版本在索引里可查，按提示可以 Ctrl-C 跳过等待，包已经发布成功。发布成功后建议给对应的提交打 tag：

```bash
git tag v0.0.4
git push origin v0.0.4
```

## 发布后验证

```bash
cargo search mysql-cdc-all
cargo info mysql-cdc-all
cargo install mysql-cdc-all --version 0.0.4 --force
mysql-cdc-all "hello" --faux
```

再验证作为库被依赖时能编译，可选：

```bash
cargo new /tmp/mysql-cdc-all-check --lib
cd /tmp/mysql-cdc-all-check
cargo add mysql-cdc-all@0.0.4
cargo check
```

再看两个网页：包页面 https://crates.io/crates/mysql-cdc-all ，文档 https://docs.rs/mysql-cdc-all 。docs.rs 构建需要几分钟，页面报错时查看它的 build log。

## 常见问题

- `crate name already taken`：名字已被占用，换名。
- `warning: crate mysql-cdc-all@0.0.4 already exists on crates.io index`：这个版本号已经存在，升 `version` 再发。
- `N files in the working directory contain changes that were not yet committed into git`：先提交改动；未跟踪的新文件也要 `git add`。临时预演可加 `--allow-dirty`，正式发布不要加。
- `failed to verify package tarball`：打包后的代码编译失败，看 `target/package/mysql-cdc-all-<version>/` 里的文件和报错，修好后重新检查。
- 401 / 403：token 不存在、过期或缺少 `publish-new` / `publish-update` 权限，重新生成并 `cargo login`。
- `manifest has no documentation, homepage or repository`：仓库地址还没公开，暂时无害；有公开仓库后补 `repository` 字段。
- `explicit package.readme can be inferred`：cargo 规范化 manifest 时自动补了 `readme = "README.md"`，无害。
- docs.rs 构建失败：先在本地跑 `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps` 复现，修好后再发新补丁版本；已发布版本不能改文档源码，只能重新发布。
- 想撤回版本：`cargo yank --version 0.0.4`，反悔用 `cargo yank --undo --version 0.0.4`。yank 不删除代码，只阻止新项目选中该版本。
