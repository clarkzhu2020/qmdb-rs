# QMDB

`QMDB` 是一个面向高吞吐区块链状态存储场景的 Rust 数据库原型。

它的目标不是做一个通用 LSM 替代品，而是做一个更贴近链节点执行器的数据后端：

- RocksDB 风格的基础 KV 接口
- append-only `value log`
- segmented `WAL`
- 内存索引
- `snapshot` / `checkpoint`
- block import pipeline
- `Merkle root`
- undo / rollback
- group commit
- flush / backpressure 策略

当前 crate 名称是 `qmdb`，仓库目录示例是 `qmdb-rs`。

## 状态

这份代码已经是一个可以运行、可以恢复、可以做 checkpoint、可以做区块导入和 benchmark 的工程化原型。

它已经适合：

- 本地区块链项目原型开发
- 状态执行器/数据库接口联调
- benchmark 和恢复策略实验
- 自定义链后端研究

它还不应该被轻率地宣称为“已经审计完成的生产数据库”。离真正生产承诺还差：

- 长时间 soak test
- 真正联网环境下的 RocksDB side-by-side 跑分
- 更完整的 crash matrix
- 更深的并发与故障注入验证

## 目录结构

```text
qmdb-rs/
├── Cargo.toml
├── README.md
├── examples/
└── src/
```

核心模块：

- [src/db.rs](./src/db.rs): 数据库核心、KV API、snapshot/checkpoint、group commit、sync stats
- [src/value_log.rs](./src/value_log.rs): segmented value log、checksum、恢复
- [src/wal.rs](./src/wal.rs): segmented WAL、applied 位点、恢复
- [src/blockchain.rs](./src/blockchain.rs): 区块应用、undo、rollback、tx index
- [src/pipeline.rs](./src/pipeline.rs): block import pipeline、flush/backpressure 策略、trace
- [src/node.rs](./src/node.rs): maintenance worker、flush worker
- [src/compare.rs](./src/compare.rs): benchmark 对比结果结构、CSV/Markdown 对比

## 快速开始

### 1. 运行测试

```bash
cargo test --offline
```

### 2. 运行最小示例

```bash
cargo run --offline
```

### 3. 运行区块链和 benchmark 示例

```bash
cargo run --offline --example production_node
cargo run --offline --example benchmark_harness
cargo run --offline --example rocksdb_compare
```

## 基础用法

`QMDB` 的基础接口刻意保持接近 RocksDB 使用习惯：

```rust
use qmdb::{Qmdb, QmdbOptions, Result, WriteBatch};

fn main() -> Result<()> {
    let db = Qmdb::open_with_options(
        "./data",
        QmdbOptions::for_high_throughput_blockchain(),
    )?;

    db.put(b"key1", b"value1")?;
    let value = db.get(b"key1")?;
    assert_eq!(value, b"value1");

    let mut batch = WriteBatch::new();
    batch.put(b"k2".to_vec(), b"v2".to_vec());
    batch.delete(b"key1".to_vec());
    db.write(batch)?;

    Ok(())
}
```

支持的常用接口：

- `put`
- `get`
- `delete`
- `write`
- `write_parallel`
- `scan`
- `prefix_scan`
- `range_scan`
- `iter` / `cursor`
- `lazy_cursor`
- `snapshot`
- `checkpoint`
- `compact`
- `flush`
- `health_check`
- `sync_stats`

## 配置预设

### 高吞吐预设

```rust
let options = qmdb::QmdbOptions::for_high_throughput_blockchain();
```

特点：

- 默认不对每次写做同步刷盘
- 更适合本地执行、压测、吞吐优先场景

### 强持久化预设

```rust
let options = qmdb::QmdbOptions::for_durable_blockchain();
```

特点：

- 每次写默认同步刷盘
- 吞吐最低，但语义最直白

### Group Commit 预设

```rust
let options = qmdb::QmdbOptions::for_group_commit_blockchain();
```

特点：

- 打开 `WAL` 和 `value log` 同步
- 但通过 `sync_batch_size` 做分组刷盘
- 更接近真实节点后端会用的“吞吐/持久性折中”

## 区块链后端用法

如果你不是把它当纯 KV 库，而是直接把它当链状态后端来用，核心入口是 `BlockchainStore`：

```rust
use qmdb::blockchain::{BlockchainStore, IndexedTransaction, StateUpdate};
use qmdb::{QmdbOptions, Result, WriteOptions};

fn main() -> Result<()> {
    let store = BlockchainStore::open(
        "./chain-data",
        QmdbOptions::for_group_commit_blockchain(),
    )?;

    let block = vec![
        IndexedTransaction {
            tx_id: b"tx-1".to_vec(),
            updates: vec![
                StateUpdate {
                    key: b"acct:alice".to_vec(),
                    value: Some(b"100".to_vec()),
                },
                StateUpdate {
                    key: b"acct:bob".to_vec(),
                    value: Some(b"50".to_vec()),
                },
            ],
        }
    ];

    let applied = store.apply_block(1, &block, WriteOptions::default())?;
    println!("height = {}", applied.height);
    println!("root = {}", qmdb::merkle::to_hex(applied.state_root));

    Ok(())
}
```

区块链能力包括：

- 区块应用
- tx index
- block root 持久化
- undo journal
- rollback 最近区块
- height checkpoint
- prune 历史 undo

## Pipeline / 执行器用法

如果你想更像真实节点那样，把“导入 block、maintenance、flush、背压”组合成标准流程，核心入口是 `BlockImportPipeline`。

```rust
use qmdb::node::{FlushConfig, MaintenanceConfig, NodeBackend};
use qmdb::pipeline::{
    BlockImportPipeline,
    PipelineBackpressurePolicy,
    PipelineFlushPolicy,
};
use qmdb::{QmdbOptions, Result, WriteOptions};
use std::time::Duration;

fn main() -> Result<()> {
    let backend = NodeBackend::open(
        "./node-data",
        QmdbOptions::for_group_commit_blockchain(),
    )?;

    let _flush_worker = backend.start_flush_worker(FlushConfig {
        interval: Duration::from_millis(50),
    });

    let pipeline = BlockImportPipeline::new(
        backend,
        WriteOptions::new()
            .sync_wal(true)
            .sync_value_log(true)
            .sync_batch_size(16),
        Some(MaintenanceConfig {
            interval: Duration::from_secs(30),
            auto_compact: true,
            checkpoint_dir: Some("./checkpoints".into()),
            prune_undo_keep_recent_blocks: Some(32),
        }),
    )
    .with_flush_policy(PipelineFlushPolicy::for_group_commit(16))
    .with_backpressure_policy(PipelineBackpressurePolicy::adaptive_for_group_commit(32));

    // pipeline.import_block(...)
    Ok(())
}
```

### Flush 策略

可选策略：

- `PipelineFlushPolicy::default()`
- `PipelineFlushPolicy::for_group_commit(threshold)`
- `PipelineFlushPolicy::for_durable_blocks()`

### 背压策略

可选策略：

- `PipelineBackpressurePolicy::default()`
- `PipelineBackpressurePolicy::adaptive_for_group_commit(max_pending_writes)`

背压触发时，pipeline 会根据策略：

- 主动 `flush`
- 或者短暂让导入线程退让

## 观测能力

### Health Check

```rust
let health = db.health_check()?;
println!("{health:?}");
```

包含：

- 当前 entry 数
- 当前 Merkle root
- active / archived segment 状态
- 当前实例是否持有写锁

### Sync Stats

```rust
let stats = db.sync_stats();
println!("{stats:?}");
```

包含：

- `pending_writes`
- `flush_count`
- `flushed_writes`
- `total_flush_time`
- `last_flush_time`

### Import Trace / PerfCounters

`BlockImportPipeline` 会记录：

- `backpressure_elapsed`
- `prepare_elapsed`
- `apply_elapsed`
- `maintenance_elapsed`
- `flush_elapsed`
- `backpressure_events`
- `flushes_requested`

这让 benchmark 不再只有总 TPS，而能更清楚地定位慢点。

## Benchmark

### 统一基准

```bash
cargo run --offline --example benchmark_harness
```

它会输出：

- `throughput`
- `durable`
- `group_commit`

三种配置在同一 workload 下的对比，并打印：

- `txs_per_sec`
- `reads_per_sec`
- `checkpoint_ms`
- `backpressure_ms`
- `prepare_ms`
- `apply_ms`
- `maintenance_ms`
- `flush_ms`
- `backpressure_events`
- `flushes`

### RocksDB 对比测试实例

```bash
cargo run --offline --example rocksdb_compare
```

当前离线 workspace 下，这个 example 会：

- 跑出 QMDB 基线
- 生成 `examples-data/rocksdb-compare-report/qmdb-baseline.csv`
- 生成 `examples-data/rocksdb-compare-report/rocksdb-manual.csv`

你把真实 RocksDB 跑分的一行结果填进 `rocksdb-manual.csv` 后，再跑一次，就会自动生成 `comparison.md`。

这让“QMDB vs RocksDB”的对比流程已经固定下来，即使当前环境还没把 RocksDB 依赖真正接进来。

## 示例列表

```bash
cargo run --offline --example blockchain_storage
cargo run --offline --example blockchain_rollback
cargo run --offline --example node_backend
cargo run --offline --example node_worker
cargo run --offline --example node_pipeline
cargo run --offline --example production_node
cargo run --offline --example benchmark_harness
cargo run --offline --example rocksdb_compare
```

## 工程能力清单

当前已经实现：

- RocksDB 风格基础 KV API
- append-only value log
- segmented WAL
- segmented value log
- checksum 校验
- crash recovery
- truncated tail 容错恢复
- manifest versioning
- snapshot / checkpoint
- atomic checkpoint directory replacement
- Merkle root
- group commit
- background flush worker
- block import pipeline
- flush policy
- backpressure policy
- tx index / undo / rollback
- benchmark report / compare report 数据结构

## 当前边界

这份仓库已经足够拿来做：

- 本地区块链项目后端开发
- 自定义执行器原型
- benchmark / 对比实验
- 恢复和 checkpoint 策略研究

但请不要把它未经验证地当成“已经审计完成的生产数据库”。

当前仍建议继续补：

- 真正联网环境下的 RocksDB side-by-side 跑分
- 更长时间 soak benchmark
- 更强的 crash fault injection
- 更深的并发和锁竞争分析
- 更细的 apply 热路径优化

## 提交面

仓库已经带有 [.gitignore](./.gitignore)，默认会忽略：

- `target/`
- 运行期 `data/`
- `examples-data/`
- checkpoint / snapshot 产物
- `.tmp/.bak/.staging` 等临时文件

这样 benchmark 数据和运行时数据库不会混进代码提交。
