# MoviePilot-Plugins

个人维护的 [MoviePilot](https://github.com/jxxghp/MoviePilot) v3 插件仓库。

## 插件列表

| 插件 | 说明 | 版本 |
|---|---|---|
| **STRM高速同步**（`StrmFastCopy`） | 用 alist 原生接口多线程把远端 `.strm` 批量镜像到本地，只增不删 | 1.1.0 |

## 安装方法

MoviePilot v3 → 插件 → 右上角「添加仓库」→ 填下面的地址 → 保存后即可在列表里安装：

```
https://github.com/junboss1013/MoviePilot-Plugins-v3
```

也可以直接按插件 ID 安装：

```bash
curl -X POST "http://<MP地址>:3000/api/v1/plugin/install/StrmFastCopy?apikey=<你的 APIKEY>&repo_url=https://github.com/junboss1013/MoviePilot-Plugins-v3"
```

## 仓库结构

```
package.v3.json                     # 市场索引（版本、图标、说明）
icons/                              # 市场列表用图标
plugins.v3/
  └── strmfastcopy/                 # 插件目录名必须全小写，与插件 ID 对应
      ├── __init__.py               # 插件实现
      ├── strmfastcopy.png          # 插件图标
      └── README.md                 # 插件说明（MP 详情页可跳转）
```

## 更新方式

改 `plugins.v3/<插件>/__init__.py`，同时把插件里的 `plugin_version`、`package.v3.json` 里的 `version`
与 `history` 一起改掉，推送后 MoviePilot 下一次检查更新即可看到新版本。

## 许可

MIT
