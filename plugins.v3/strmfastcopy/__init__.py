# -*- coding: utf-8 -*-
"""
STRM 高速同步（MoviePilot v3 插件）

把小雅 alist 上某个目录（默认 /strm-ailg）里的 .strm 文件高速镜像到本机目录。

为什么比常规做法快：

  1. 遍历走 alist 原生 REST `/api/fs/list`。实测 32 并发 600 次/秒；
     而 WebDAV PROPFIND 并发会被 alist 限流到 ~30 次/秒并返回 401/503。
  2. 取内容直接 GET `/d/<path>`，实测 32 并发约 500 个文件/秒。
  3. 写盘为多线程原子写入（先写 .tmp 再 os.replace），只增不删。

安全约束：
  - 代码中没有任何删除逻辑；目标已存在默认跳过。
  - 目标路径强制校验，不允许越出目标根目录。
  - 支持 max_files 限额、dry_run 预演、随时手动停止。

仓库：https://github.com/junboss1013/MoviePilot-Plugins-v3
"""

import os
import threading
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, as_completed, wait
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import quote

from apscheduler.triggers.cron import CronTrigger

from app.sdk.config import settings
from app.sdk.events import Event, eventmanager
from app.sdk.logging import logger
from app.sdk.plugin import _PluginBase
from app.schemas.types import EventType, MessageType

try:
    import requests
except Exception:  # noqa: BLE001
    requests = None


# requests.Session 不能跨线程共享连接池语义，按线程各自持有
_local = threading.local()


class StrmFastCopy(_PluginBase):
    """STRM 高速同步：alist -> 本地目录，多线程镜像。"""

    plugin_name = "STRM高速同步"
    plugin_desc = "多线程把 alist 目录里的 .strm 高速镜像到本地，只增不删、支持定时增量，适合小雅等海量 strm 场景。"
    plugin_icon = "strmfastcopy.png"
    plugin_version = "1.1.0"
    plugin_label = "工具"
    plugin_author = "junboss1013"
    plugin_config_prefix = "strmfastcopy_"
    plugin_order = 21
    auth_level = 1

    # ---------------- 配置 ----------------
    _enabled: bool = False
    _onlyonce: bool = False
    _source_base: str = "http://127.0.0.1:5678"
    _source_path: str = "/strm-ailg"
    _username: str = ""
    _password: str = ""
    _token: str = ""
    _target_dir: str = "/media/strm"
    _workers: int = 32
    _skip_existing: bool = True
    _max_files: int = 0
    _dry_run: bool = False
    _notify: bool = False
    _cron: str = "0 */6 * * *"

    # ---------------- 运行时 ----------------
    def __init__(self):
        super().__init__()
        self._lock = threading.RLock()
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._status: Dict[str, Any] = {
            "running": False,
            "phase": "空闲",
            "dirs": 0,
            "found": 0,
            "written": 0,
            "skipped": 0,
            "failed": 0,
            "bytes": 0,
            "started_at": "",
            "finished_at": "",
            "message": "",
        }
        self._token_runtime: str = ""

    # ================= 生命周期 =================
    def init_plugin(self, config: dict = None) -> None:
        self.stop_service()
        config = config or {}
        self._enabled = bool(config.get("enabled"))
        self._onlyonce = bool(config.get("onlyonce"))
        self._source_base = (config.get("source_base") or "http://127.0.0.1:5678").rstrip("/")
        self._source_path = self._norm(config.get("source_path") or "/strm-ailg")
        self._username = config.get("username") or ""
        self._password = config.get("password") or ""
        self._token = config.get("token") or ""
        self._target_dir = (config.get("target_dir") or "/media/strm").rstrip("/")
        self._workers = self._safe_int(config.get("workers"), 32, 1, 128)
        self._skip_existing = config.get("skip_existing", True) is not False
        self._max_files = self._safe_int(config.get("max_files"), 0, 0, 10 ** 9)
        self._dry_run = bool(config.get("dry_run"))
        self._notify = bool(config.get("notify"))
        self._cron = (config.get("cron") or "0 */6 * * *").strip()

        if self._enabled:
            try:
                eventmanager.add_event_listener(EventType.PluginAction, self.on_plugin_action)
            except Exception as err:  # noqa: BLE001
                logger.warning(f"STRM高速同步：注册命令监听失败（{err}）")

        if self._enabled and self._onlyonce:
            self._onlyonce = False
            self.update_config(self._config_dict())
            threading.Timer(3.0, self.start_sync).start()

        if self._enabled:
            logger.info(
                f"STRM高速同步已启用：{self._source_base}{self._source_path} → {self._target_dir}，"
                f"并发={self._workers}，跳过已存在={self._skip_existing}，定时={self._cron}"
            )

    def stop_service(self) -> None:
        self._stop_event.set()
        t = self._thread
        if t and t.is_alive():
            t.join(timeout=5)
        self._thread = None

    def get_state(self) -> bool:
        return self._enabled

    # ================= 命令 / API =================
    @staticmethod
    def get_command() -> List[Dict[str, Any]]:
        return [
            {
                "cmd": "/strmfastcopy",
                "event": EventType.PluginAction,
                "desc": "立即同步 STRM",
                "category": "命令菜单",
                "data": {"action": "strmfastcopy_start"},
            },
            {
                "cmd": "/strmfastcopy_stop",
                "event": EventType.PluginAction,
                "desc": "停止 STRM 同步",
                "category": "命令菜单",
                "data": {"action": "strmfastcopy_stop"},
            },
        ]

    def get_api(self) -> List[Dict[str, Any]]:
        return [
            {"path": "/start", "endpoint": self.api_start, "methods": ["POST"], "summary": "开始同步"},
            {"path": "/stop", "endpoint": self.api_stop, "methods": ["POST"], "summary": "停止同步"},
            {"path": "/status", "endpoint": self.api_status, "methods": ["GET"], "summary": "同步状态"},
        ]

    def api_start(self) -> Dict[str, Any]:
        ok, msg = self.start_sync()
        return {"success": ok, "message": msg}

    def api_stop(self) -> Dict[str, Any]:
        self._stop_event.set()
        return {"success": True, "message": "已发送停止信号"}

    def api_status(self) -> Dict[str, Any]:
        with self._lock:
            return dict(self._status)

    def on_plugin_action(self, event: Event):
        try:
            data = event.event_data or {}
            action = data.get("action") or ""
            if action == "strmfastcopy_start":
                self.start_sync()
            elif action == "strmfastcopy_stop":
                self._stop_event.set()
        except Exception as err:  # noqa: BLE001
            logger.error(f"STRM高速同步：处理命令失败（{err}）")

    def get_service(self) -> List[Dict[str, Any]]:
        if not self._enabled:
            return []
        try:
            trigger = CronTrigger.from_crontab(self._cron, timezone=settings.TZ)
        except Exception as err:  # noqa: BLE001
            logger.error(f"STRM高速同步：定时表达式无效（{self._cron}），已跳过定时任务：{err}")
            return []
        return [
            {
                "id": "StrmFastCopy",
                "name": "STRM高速同步",
                "trigger": trigger,
                "func": self.start_sync,
                "kwargs": {},
            }
        ]

    # ================= 表单 / 页面 =================
    def get_form(self) -> Tuple[Optional[List[dict]], Dict[str, Any]]:
        return [
            {
                "component": "VForm",
                "content": [
                    {
                        "component": "VRow",
                        "content": [
                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [
                                {"component": "VSwitch", "props": {"model": "enabled", "label": "启用插件"}}]},
                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [
                                {"component": "VSwitch", "props": {"model": "onlyonce", "label": "保存后立即同步一次"}}]},
                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [
                                {"component": "VSwitch", "props": {"model": "skip_existing", "label": "跳过已存在文件"}}]},
                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [
                                {"component": "VSwitch", "props": {"model": "dry_run", "label": "预演（只统计不写盘）"}}]},
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {"component": "VCol", "props": {"cols": 12, "md": 6}, "content": [
                                {"component": "VTextField", "props": {
                                    "model": "source_base", "label": "alist 地址",
                                    "placeholder": "http://127.0.0.1:5678"}}]},
                            {"component": "VCol", "props": {"cols": 12, "md": 6}, "content": [
                                {"component": "VTextField", "props": {
                                    "model": "source_path", "label": "源目录（alist 内路径）",
                                    "placeholder": "/strm-ailg"}}]},
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [
                                {"component": "VTextField", "props": {
                                    "model": "username", "label": "alist 账号", "placeholder": "留空则不登录"}}]},
                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [
                                {"component": "VTextField", "props": {
                                    "model": "password", "label": "alist 密码", "type": "password"}}]},
                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [
                                {"component": "VTextField", "props": {
                                    "model": "token", "label": "或直接填 alist Token", "type": "password"}}]},
                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [
                                {"component": "VTextField", "props": {
                                    "model": "target_dir", "label": "本地目标目录（容器内路径）",
                                    "placeholder": "/media/strm"}}]},
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [
                                {"component": "VTextField", "props": {
                                    "model": "workers", "label": "并发线程", "type": "number"}}]},
                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [
                                {"component": "VTextField", "props": {
                                    "model": "max_files", "label": "单次最多文件数（0=不限）", "type": "number"}}]},
                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [
                                {"component": "VTextField", "props": {
                                    "model": "cron", "label": "定时表达式（5 段 crontab）",
                                    "placeholder": "0 */6 * * *"}}]},
                            {"component": "VCol", "props": {"cols": 12, "md": 3}, "content": [
                                {"component": "VSwitch", "props": {
                                    "model": "notify", "label": "完成后发通知"}}]},
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {"component": "VCol", "props": {"cols": 12}, "content": [
                                {"component": "VAlert", "props": {
                                    "type": "info", "variant": "tonal",
                                    "text": ("遍历走 alist 原生接口（/api/fs/list），取内容走 /d/，"
                                             "比 WebDAV 快约 20 倍。只增不删，已存在文件默认跳过；"
                                             "需要立刻跑就点插件页的“开始同步”。")}}]},
                        ],
                    },
                ],
            }
        ], {
            "enabled": False,
            "onlyonce": False,
            "source_base": "http://127.0.0.1:5678",
            "source_path": "/strm-ailg",
            "username": "",
            "password": "",
            "token": "",
            "target_dir": "/media/strm",
            "workers": 32,
            "skip_existing": True,
            "max_files": 0,
            "dry_run": False,
            "notify": False,
            "cron": "0 */6 * * *",
        }

    def get_page(self) -> Optional[List[dict]]:
        with self._lock:
            st = dict(self._status)
        last = self.get_data("last_run") or {}
        lines = [
            f"状态：{st.get('phase')}　{'运行中' if st.get('running') else '未运行'}",
            f"已遍历目录：{st.get('dirs', 0)}　发现 strm：{st.get('found', 0)}",
            f"已写入：{st.get('written', 0)}　跳过：{st.get('skipped', 0)}　失败：{st.get('failed', 0)}",
            f"开始：{st.get('started_at') or '-'}　结束：{st.get('finished_at') or '-'}",
        ]
        if st.get("message"):
            lines.append(f"说明：{st['message']}")
        if last:
            lines.append(
                f"上次运行：写入 {last.get('written', 0)} / 跳过 {last.get('skipped', 0)} / "
                f"失败 {last.get('failed', 0)}，用时 {last.get('elapsed', 0)} 秒"
            )
        return [
            {"component": "VCard", "props": {"variant": "tonal", "class": "mb-3"}, "content": [
                {"component": "VCardText", "props": {}, "content": [
                    {"component": "div", "props": {"class": "text-body-2"},
                     "text": "\n".join(lines)},
                ]},
            ]},
        ]

    # ================= 主流程 =================
    def start_sync(self) -> Tuple[bool, str]:
        with self._lock:
            if self._thread and self._thread.is_alive():
                return False, "同步任务正在运行"
            if requests is None:
                return False, "缺少 requests 依赖"
            if not os.path.isdir(self._target_dir):
                try:
                    os.makedirs(self._target_dir, exist_ok=True)
                except Exception as err:  # noqa: BLE001
                    return False, f"目标目录不可用：{err}"
            self._stop_event.clear()
            self._status.update({
                "running": True, "phase": "登录中", "dirs": 0, "found": 0,
                "written": 0, "skipped": 0, "failed": 0, "bytes": 0,
                "started_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "finished_at": "", "message": "",
            })
            self._thread = threading.Thread(target=self._run, name="strmfastcopy", daemon=True)
            self._thread.start()
        return True, "同步已启动"

    def _run(self):
        t0 = time.time()
        try:
            if not self._ensure_token():
                self._finish("登录 alist 失败，请检查账号密码或 Token", t0)
                return
            files = self._crawl()
            if self._stop_event.is_set():
                self._finish("已手动停止（遍历阶段）", t0)
                return
            self._set(phase="下载中", found=len(files))
            logger.info(f"STRM高速同步：遍历完成，待处理 {len(files)} 个文件，开始下载")
            self._download(files)
            self._finish("完成", t0)
        except Exception as err:  # noqa: BLE001
            logger.exception(f"STRM高速同步：任务异常 {err}")
            self._finish(f"异常：{err}", t0)

    def _finish(self, msg: str, t0: float):
        elapsed = round(time.time() - t0, 1)
        with self._lock:
            self._status.update({
                "running": False, "phase": "空闲",
                "finished_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "message": msg,
            })
            snap = dict(self._status)
        snap["elapsed"] = elapsed
        self.save_data("last_run", snap)
        logger.info(
            f"STRM高速同步结束（{msg}）：写入 {snap['written']}，跳过 {snap['skipped']}，"
            f"失败 {snap['failed']}，目录 {snap['dirs']}，用时 {elapsed}s"
        )
        if self._notify:
            try:
                self.post_message(
                    mtype=MessageType.Plugin,
                    title="【STRM高速同步】完成",
                    text=(f"{msg}\n写入 {snap['written']}，跳过 {snap['skipped']}，"
                          f"失败 {snap['failed']}，用时 {elapsed}s"),
                )
            except Exception:  # noqa: BLE001
                pass

    # ================= alist 交互 =================
    def _session(self):
        s = getattr(_local, "s", None)
        if s is None:
            s = requests.Session()
            # 容器内访问内网 alist 不应走系统代理
            s.trust_env = False
            s.headers.update({"User-Agent": "MoviePilot-StrmFastCopy/1.1"})
            _local.s = s
        return s

    def _ensure_token(self) -> bool:
        """填了 Token 直接用；否则用账号密码登录。"""
        if self._token:
            self._token_runtime = self._token
            return True
        if not self._username:
            logger.error("STRM高速同步：未配置 alist 账号或 Token")
            return False
        return self._login()

    def _login(self) -> bool:
        try:
            r = self._session().post(
                f"{self._source_base}/api/auth/login",
                json={"username": self._username, "password": self._password},
                timeout=20,
            )
            j = r.json()
            if j.get("code") == 200 and (j.get("data") or {}).get("token"):
                self._token_runtime = j["data"]["token"]
                logger.info("STRM高速同步：alist 登录成功")
                return True
            logger.error(f"STRM高速同步：alist 登录失败 {r.status_code} {r.text[:200]}")
        except Exception as err:  # noqa: BLE001
            logger.error(f"STRM高速同步：alist 登录异常 {err}")
        return False

    def _list_dir(self, path: str) -> List[Dict[str, Any]]:
        """列目录，401 时重登一次；短暂错误重试。"""
        for attempt in range(3):
            try:
                r = self._session().post(
                    f"{self._source_base}/api/fs/list",
                    json={"path": path, "password": "", "page": 1, "per_page": 0, "refresh": False},
                    headers={"Authorization": self._token_runtime, "Content-Type": "application/json"},
                    timeout=60,
                )
                if r.status_code == 401 and not self._token:
                    if self._login():
                        continue
                    return []
                if r.status_code in (429, 502, 503):
                    time.sleep(0.5 * (attempt + 1))
                    continue
                j = r.json()
                if j.get("code") != 200:
                    return []
                return (j.get("data") or {}).get("content") or []
            except Exception:  # noqa: BLE001
                time.sleep(0.3)
        return []

    def _fetch(self, path: str) -> Optional[str]:
        url = f"{self._source_base}/d/" + quote(path.lstrip("/"), safe="/")
        for attempt in range(3):
            try:
                r = self._session().get(url, timeout=60)
                if r.status_code == 200:
                    text = r.text.strip()
                    return text or None
                if r.status_code in (429, 502, 503):
                    time.sleep(0.5 * (attempt + 1))
                    continue
                return None
            except Exception:  # noqa: BLE001
                time.sleep(0.3)
        return None

    # ================= 遍历 =================
    def _crawl(self) -> List[str]:
        queue: List[str] = [self._source_path]
        seen = {self._source_path}
        files: List[str] = []
        workers = max(4, min(self._workers, 32))
        last_log = time.time()
        self._set(phase="遍历中")
        with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="sfc-list") as pool:
            while queue and not self._stop_event.is_set():
                batch = queue[: workers * 2]
                del queue[: workers * 2]
                futs = {pool.submit(self._list_dir, p): p for p in batch}
                for fut in as_completed(futs):
                    base = futs[fut]
                    for item in fut.result() or []:
                        name = item.get("name") or ""
                        if not name:
                            continue
                        child = f"{base.rstrip('/')}/{name}"
                        if item.get("is_dir"):
                            if child not in seen:
                                seen.add(child)
                                queue.append(child)
                        elif name.lower().endswith(".strm"):
                            files.append(child)
                with self._lock:
                    self._status["dirs"] = len(seen)
                    self._status["found"] = len(files)
                if time.time() - last_log > 20:
                    last_log = time.time()
                    logger.info(
                        f"STRM高速同步：遍历中 目录 {len(seen)}，待下载 {len(files)}，"
                        f"队列 {len(queue)}"
                    )
        return files

    # ================= 下载 =================
    def _download(self, files: List[str]) -> None:
        max_files = self._max_files or len(files)
        todo = files[:max_files]
        src_prefix = self._source_path.rstrip("/") + "/"
        target_root = os.path.abspath(self._target_dir)
        workers = max(1, min(self._workers, 128))
        last_log = time.time()
        done = 0

        def work(src_path: str):
            if self._stop_event.is_set():
                return
            rel = src_path[len(src_prefix):] if src_path.startswith(src_prefix) else src_path.lstrip("/")
            rel = rel.replace("\\", "/").lstrip("/")
            if not rel or ".." in rel.split("/"):
                self._bump("failed")
                return
            dst_abs = os.path.abspath(os.path.join(target_root, rel))
            if not dst_abs.startswith(target_root + os.sep):
                self._bump("failed")
                return
            if self._skip_existing and os.path.exists(dst_abs):
                self._bump("skipped")
                return
            if self._dry_run:
                self._bump("written")
                return
            text = self._fetch(src_path)
            if not text:
                self._bump("failed")
                return
            tmp = None
            try:
                os.makedirs(os.path.dirname(dst_abs), exist_ok=True)
                tmp = f"{dst_abs}.sfc-tmp-{os.getpid()}-{threading.get_ident()}"
                with open(tmp, "w", encoding="utf-8") as fh:
                    fh.write(text + "\n")
                os.replace(tmp, dst_abs)
                with self._lock:
                    self._status["bytes"] += len(text.encode("utf-8"))
                self._bump("written")
            except Exception as err:  # noqa: BLE001
                if tmp and os.path.exists(tmp):
                    try:
                        os.remove(tmp)
                    except Exception:  # noqa: BLE001
                        pass
                self._bump("failed")
                if self._status.get("failed", 0) <= 20:
                    logger.warning(f"STRM高速同步：写入失败 {rel}（{err}）")

        # 有界提交：始终保持约 workers*8 个在途任务，避免几十万个 future 堆积
        with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="sfc-get") as pool:
            pending = set()
            idx = 0
            limit = workers * 8
            while idx < len(todo) or pending:
                while idx < len(todo) and len(pending) < limit and not self._stop_event.is_set():
                    pending.add(pool.submit(work, todo[idx]))
                    idx += 1
                if not pending:
                    break
                done_now, pending = wait(pending, timeout=1, return_when=FIRST_COMPLETED)
                done += len(done_now)
                if self._stop_event.is_set() and not done_now:
                    break
                if time.time() - last_log > 15:
                    last_log = time.time()
                    with self._lock:
                        st = dict(self._status)
                    logger.info(
                        f"STRM高速同步：进度 {done}/{len(todo)}，写入 {st['written']}，"
                        f"跳过 {st['skipped']}，失败 {st['failed']}"
                    )

    def _bump(self, key: str):
        with self._lock:
            self._status[key] = self._status.get(key, 0) + 1

    # ================= 工具 =================
    @staticmethod
    def _norm(path: str) -> str:
        path = "/" + (path or "").strip().strip("/")
        return path if path != "/" else "/"

    @staticmethod
    def _safe_int(value: Any, default: int, lo: int = 0, hi: int = 10 ** 9) -> int:
        try:
            return max(lo, min(hi, int(value)))
        except Exception:  # noqa: BLE001
            return default

    def _set(self, **kwargs):
        with self._lock:
            self._status.update(kwargs)

    def _config_dict(self) -> dict:
        return {
            "enabled": self._enabled,
            "onlyonce": False,
            "source_base": self._source_base,
            "source_path": self._source_path,
            "username": self._username,
            "password": self._password,
            "token": self._token,
            "target_dir": self._target_dir,
            "workers": self._workers,
            "skip_existing": self._skip_existing,
            "max_files": self._max_files,
            "dry_run": self._dry_run,
            "notify": self._notify,
            "cron": self._cron,
        }
