# STRM高速同步（StrmFastCopy）

把小雅 alist 上某个目录里的 `.strm` 文件高速镜像到本机目录，用于替代「alist 本地存储 + 逐个 PUT 写盘」的同步工具。

## 为什么快

| 环节 | 做法 | 实测吞吐（32 并发） |
|---|---|---|
| 遍历目录 | alist 原生 `POST /api/fs/list` | 约 600 次/秒 |
| 取 strm 内容 | `GET /d/<path>` | 约 500 文件/秒 |
| 对比：WebDAV | `PROPFIND` | 并发会被限流到 ~30 次/秒，还常返回 401/503 |

写盘用「先写 `.tmp` 再 `os.replace`」的原子替换，避免半截文件被媒体服务器扫到。

## 配置项

| 字段 | 说明 |
|---|---|
| 启用插件 | 关闭后不会执行定时任务 |
| 保存后立即同步一次 | 保存配置时立刻跑一轮 |
| 跳过已存在文件 | 默认开；关掉会重写所有同名文件 |
| 预演 | 只统计数量，不落盘 |
| alist 地址 | 例如 `http://127.0.0.1:5678` |
| 源目录 | alist 内的路径，例如 `/strm-ailg` |
| alist 账号 / 密码 | 用于换取 Token |
| 或直接填 alist Token | 填了就不再登录，优先级高于账号密码 |
| 本地目标目录 | **容器内**路径，需与宿主机媒体目录对应 |
| 并发线程 | 默认 32，上限 128 |
| 单次最多文件数 | `0` 表示不限，可用于先小样本试跑 |
| 定时表达式 | 标准 5 段 crontab，默认 `0 */6 * * *` |
| 完成后发通知 | 走 MoviePilot 的消息渠道 |

## 目录映射

插件写的是容器内路径，要确保 MoviePilot 容器里能看到宿主机媒体目录。例如 docker-compose 里：

```yaml
services:
  moviepilot:
    volumes:
      - /vol2/1000/影视:/media
```

那么目标目录填 `/media/飞牛strm` 就对应宿主机的 `/vol2/1000/影视/飞牛strm`。

## 安全设计

- 代码中没有任何删除逻辑，最坏情况只会多写文件，不会丢文件。
- 每个目标路径都会做 `abspath` 校验，不允许越出目标根目录。
- 随时可以点「停止同步」或发 `/strmfastcopy_stop`，正在跑的任务会在当前批次后退出。

## 使用建议

1. 第一次先用「单次最多文件数」填 200 试跑，确认目标目录和内容正常。
2. 全量前把其它同步工具（例如 TaoSync）的同目标作业停掉，避免两边同时写同一批路径。
3. 小雅这类几十万文件的库，全量跑完后媒体服务器会重新扫描，扫描耗时会比较长。

## 命令

- `/strmfastcopy` 立即同步
- `/strmfastcopy_stop` 停止当前同步

## 接口

- `POST /api/v1/plugin/StrmFastCopy/start`
- `POST /api/v1/plugin/StrmFastCopy/stop`
- `GET /api/v1/plugin/StrmFastCopy/status`
