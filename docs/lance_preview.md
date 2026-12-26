# Lance 数据集与数据文件预览

## 范围

在 LocalFS 或 S3 存储中，点击 `.lance/` 目录进入文件列表，可以继续浏览 `_versions/`、`data/` 等子目录。目录工具栏的 **Browse as cards** 打开数据集预览；点击 `data/` 下的单个 Lance v2 数据文件则打开文件预览。两种入口默认打开 **Schema**，展示行数、列数、字段类型以及字段是否允许为空。目录摘要包含版本和分片数，文件摘要包含文件格式版本和大小。切换到 **Data** 时才读取记录。

| 入口 | 表格内容 | 如何读行数 |
| --- | --- | --- |
| `example.lance/` → **Browse as cards** | 所选快照中的有效记录，可跨多个分片。首次打开时读取最新版本，后续翻页使用同一版本。 | **Rows** 表示该快照的有效记录总数。 |
| `example.lance/data/part.lance` | 当前文件中的物理行。也可直接打开存储中独立的 Lance v2 数据文件。 | **Physical rows** 只统计当前文件，可能包含快照中已删除的行。 |

例如，版本 1 在同一个分片中写入 ID 1 和 2，版本 2 删除 ID 1。此时打开数据集会看到 ID 2；如果原分片仍在，打开它会看到 ID 1 和 2。

## 分页与字段显示

在 **Schema** 中勾选要查看的列，再切换到 **Data**。表头复选框可全选或清空，默认选中所有可预览列。未勾选的字段不参与行解码。单行超限时，可以回到 **Schema** 取消勾选长文本或向量列，再查看其余字段。

- 默认每页 10 行。一次读取超过预览限制时，从 10 行缩到 5 行，仍超限时缩到 1 行。表格按实际页长更新页码和总页数。单行仍超限时，界面显示行号及触发的限制，可通过分页控件返回或跳过该行。
- 表格保留字段名和类型。数字、字符串、布尔值、时间类型，以及长度不超过 2,048 的定长数值向量可直接查看。二进制和不定长嵌套字段等未读取的列显示 `(value omitted)`。
- 超出 JavaScript 安全整数范围的整数，以及 Arrow Decimal 列的值，以十进制字符串返回，保留原始精度。

## 接口与边界

源码构建需安装 protobuf 编译器（`protoc`），构建前端后执行 `cargo build --release --features lance`。可通过 `GET /api/server` 的 `lance_enabled` 字段确认服务是否启用了预览。

以下示例假设已配置名为 `local` 的存储，路径相对于该存储的根目录。

```http
GET /api/lance/example.lance?storage=local&offset=0&limit=10
GET /api/lance/example.lance/data/part.lance?storage=local&physical=true&offset=0&limit=10
```

- `schema_only=true` 只返回摘要与字段定义，`rows` 为空。
- `columns` 可传入经 URL 编码的 JSON 字符串数组，例如 `["id","caption"]`。列名按顶层字段的原名匹配，逗号、空格和反引号均作为名称的一部分。数据集和物理文件都按原字段顺序返回选中的列。省略参数时沿用默认预览，空数组、未知列或不可预览列返回 HTTP 400。`schema_only=true` 始终返回完整字段定义。
- `offset` 从 0 开始，`limit` 范围为 1–20。数据集响应包含 `version`，后续请求可传入该值以读取同一快照。物理文件响应包含 `file_format`，只接受无快照版本的请求。

## 大表与分片定位

没有独立索引时，每次翻页按 64 KiB 分块扫描所选版本的平铺式 Manifest。文件不超过 64 KiB 且读取预算足够时，一次读取整个文件。跨块字段按长度继续读取，解析时跳过不展示的表级和 Schema 级用户元数据，保留字段定义及其元数据。读取的字节仍计入预算。

服务按扣除删除记录后的可见行数定位当前页，通常只向 Lance 传入命中分片和公共元数据。如果某个分片缺少行数，服务会额外保留从该分片开始的后续分片，由 SDK 计算行数，避免重新读取 Manifest。

### LocalFS 独立稀疏索引

当整份 Manifest 和数据列合计超过请求预算时，可在服务所在机器上为指定的不可变快照离线建索引。先在所有本地存储根目录之外创建服务可读、仅管理员可写的目录，再把实际 Manifest 文件名传给命令。

```sh
mkdir -p /var/lib/omni-lance-indexes
omni-stream lance-index /srv/data/example.lance/_versions/1.manifest /var/lib/omni-lance-indexes
```

在对应的本地存储中配置同一目录的绝对路径。`config check` 和服务初始化都会检查目录是否存在、可读，并核对解析符号链接后的路径。

```toml
[storages.local]
root_path = "/srv/data"
lance_index_dir = "/var/lib/omni-lance-indexes"
```

- 建索引要求分片记录连续，且各分片的可见行数已知。命令顺序扫描一次 Manifest，每 256 个分片记录累计可见行数和字节位置。索引上限为 256 KiB。命令只发布独立的 `.idx` 文件，不写入表目录或 `_indices/`，不依赖标量、向量索引。
- 为快照建索引后，即使 Manifest 不超过 64 KiB，每次预览也会读取并校验索引，按需读取公共元数据、目标分片块和所选列。摘要只读取索引和公共元数据。所有读取共用同一请求预算，服务不生成索引、不缓存页面。
- 快照路径、文件身份或修改时间变化后需重新建索引。新版本、未建索引的版本和 S3 存储沿用分块扫描，超限仍返回 HTTP 413。校验失败时拒绝使用损坏的索引。可在服务运行时重新执行命令。

数据集预览仅支持平铺式 Manifest。Fragment Tree 快照无法预览或建立独立稀疏索引。压测对比、持续追加时的索引维护方案及后续扩展条件见 [ADR 0002](adr/0002-lance-fragment-lookup.md)。

## 资源限制

可在配置文件的 `[lance]` 中独立设置下列正整数，单位为字节。省略时使用以下默认值。

```toml
[lance]
max_read_bytes = 33554432
max_decode_bytes = 4194304
max_display_bytes = 4194304
```

环境变量 `OMNI_LANCE_MAX_READ_BYTES`、`OMNI_LANCE_MAX_DECODE_BYTES` 和 `OMNI_LANCE_MAX_DISPLAY_BYTES` 分别覆盖对应的文件配置，单位为字节。

- 默认每次请求的存储读取预算为 32 MiB，单个 Arrow 批次及整页 JSON 的展示上限均为 4 MiB。超限返回 HTTP 413，由前端缩小页长重试。服务按行消费解码结果，累计 JSON 到达展示上限时停止读取后续行。
- Data 请求在同一可执行文件的独立子进程中读取，最多 4 个请求并发。每个子进程在读取阶段同时存活的 Rust 堆分配上限默认为 4 MiB，包含 Arrow 解码缓冲区。下一次分配会超出预算时，子进程在分配前退出，服务返回 HTTP 413。读取同一压缩块也会占用预算，因此较短的行仍可能触发限制。JSON 展示缓冲区单独计量，进程基础开销和原生压缩库的内部工作内存另计。
- 预览沿用存储后端的只读权限和路径检查。引用外部数据路径的 Lance 数据集暂不支持。
