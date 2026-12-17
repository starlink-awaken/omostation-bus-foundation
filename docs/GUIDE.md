# Bus Foundation 引导与使用手册

> Omni-Bus：Data / Event / Control 三类总线能力。

## 这是什么

Bus Foundation 提供统一的总线抽象：数据面（Data）、事件面（Event）、控制面（Control），
供各服务解耦通信，是 `bos://` 路由网格的底层通道之一。

## 安装

```bash
uv sync
```

## 快速开始

```bash
uv run pytest tests/ -q
```

## 命令参考

该仓以**库**形式被依赖（无独立 CLI）。上层入口：

| 用途 | 走 |
|---|---|---|
| 服务路由 | `agora` |
| 运行时消费 | `runtime`（`ecos-bus-consumer`） |

## 示例

- [`../examples/bus_demo.sh`](../examples/bus_demo.sh)

## 延伸阅读

- [README.md](../README.md) · [docs/ARCHITECTURE.md](ARCHITECTURE.md)
