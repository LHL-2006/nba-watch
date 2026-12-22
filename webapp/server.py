#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
NBA Watch 网页版服务端：后台 24 小时监控 NBA 比赛，通过网页看板和推送渠道通知关注球员的场上事件。

运行：  PORT=8000 python server.py
可选：设置访问码后，修改设置需要先输入访问码；不设置则所有人都可以直接修改。
      python server.py --set-pin 你的访问码     python server.py --clear-pin
"""
import base64
import datetime as dt
import hashlib
import json
import logging
import os
import queue
import re
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

import nba_watch as nw
import players_db as pdb

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, "data")
SETTINGS_PATH = os.path.join(DATA_DIR, "settings.json")
STATE_PATH = os.path.join(DATA_DIR, "state.json")
EVENTS_PATH = os.path.join(DATA_DIR, "events.json")
INDEX_PATH = os.path.join(BASE_DIR, "static", "index.html")
BG_DIR = os.path.join(BASE_DIR, "static", "bg")           # 内置背景图库
UPLOAD_DIR = os.path.join(DATA_DIR, "backgrounds")        # 用户上传的背景
MAX_EVENTS = 300
MAX_UPLOAD = 4 * 1024 * 1024
MASK = "********"
FILE_RE = re.compile(r"[A-Za-z0-9_-]+\.(jpg|jpeg|png|webp|gif)$")
SYNC_INTERVAL = 3600  # 每小时检查一次球员库是否过期（过期则后台同步）

log = logging.getLogger("nba_watch.web")


def setup_logging():
    h = logging.StreamHandler(sys.stdout)
    h.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s", "%m-%d %H:%M:%S"))
    logging.getLogger("nba_watch").addHandler(h)
    logging.getLogger("nba_watch").setLevel(logging.INFO)


def now_bj():
    return dt.datetime.now(dt.timezone(dt.timedelta(hours=8)))


def pin_hash(pin, salt):
    return hashlib.sha256((salt + ":" + pin).encode("utf-8")).hexdigest()


def valid_events():
    return set(nw.EVENT_CN)


SECRET_FIELDS = [("serverchan", "sendkey"), ("pushplus", "token"), ("bark", "key"),
                 ("webhook", "url"), ("email", "password")]


def mask_secrets(notify):
    out = json.loads(json.dumps(notify))
    for sec, field in SECRET_FIELDS:
        if (out.get(sec) or {}).get(field):
            out[sec][field] = MASK
    return out


def unmask_secrets(new_notify, old_notify):
    for sec, field in SECRET_FIELDS:
        if (new_notify.get(sec) or {}).get(field) == MASK:
            new_notify[sec][field] = (old_notify.get(sec) or {}).get(field, "")


def default_appearance():
    return {"type": "logo", "value": ""}  # 默认：NBA 标志水印


def clean_appearance(raw):
    """校验外观设置；不合法的值一律回到默认背景。"""
    t = (raw or {}).get("type")
    v = str((raw or {}).get("value") or "").strip()
    if t == "gallery" and FILE_RE.fullmatch(v) and os.path.isfile(os.path.join(BG_DIR, v)):
        return {"type": t, "value": v}
    if t == "upload" and FILE_RE.fullmatch(v) and os.path.isfile(os.path.join(UPLOAD_DIR, v)):
        return {"type": t, "value": v}
    if t == "color" and re.fullmatch(r"#[0-9a-fA-F]{6}", v):
        return {"type": t, "value": v.lower()}
    return default_appearance()


def default_settings():
    s = {k: json.loads(json.dumps(v)) for k, v in nw.DEFAULT_CONFIG.items() if not k.startswith("_")}
    s["notify"]["toast"] = sys.platform == "win32"  # 本机 Windows 弹窗；线上服务器没有桌面，运行时会自动忽略
    s["appearance"] = default_appearance()
    return s


def clean_settings(raw, base):
    """校验并整理外部提交的设置。"""
    s = json.loads(json.dumps(base))
    s["poll_interval"] = max(8, min(120, int(raw.get("poll_interval", s["poll_interval"]) or 20)))
    s["scoreboard_interval"] = max(30, min(600, int(raw.get("scoreboard_interval", s["scoreboard_interval"]))))
    s["teams"] = [str(t).strip().upper() for t in raw.get("teams", []) if str(t).strip()][:10]
    ok = valid_events()
    default_events = [e for e in raw.get("default_events", s["default_events"]) if e in ok] or ["sub_in", "points", "assist", "turnover"]
    s["default_events"] = default_events
    players = []
    for p in raw.get("players", [])[:30]:
        name = str(p.get("name", "")).strip()
        if not name or any(x["name"].lower() == name.lower() for x in players):
            continue
        players.append({
            "name": name,
            "id": str(p.get("id", "") or "") if str(p.get("id", "") or "").isdigit() else "",
            "aliases": [str(a).strip() for a in p.get("aliases", []) if str(a).strip()][:5],
            "events": [e for e in p.get("events", []) if e in ok] or list(default_events),
            "min_points": max(0, min(3, int(p.get("min_points", 0) or 0))),
        })
    s["players"] = players
    s["notify_game_start"] = bool(raw.get("notify_game_start", s["notify_game_start"]))
    s["notify_game_end"] = bool(raw.get("notify_game_end", s["notify_game_end"]))
    notify = json.loads(json.dumps(s["notify"]))
    new = raw.get("notify") or {}
    for key, ch in notify.items():
        src = new.get(key) or {}
        if key == "toast":  # 本机 Windows 弹窗；网页提交 {"enabled": true/false}，导出文件里是 true/false
            t = src if isinstance(src, dict) else {"enabled": src}
            notify["toast"] = bool(t.get("enabled", ch))
            continue
        if not isinstance(ch, dict):
            continue
        src = new.get(key) or {}
        ch["enabled"] = bool(src.get("enabled", False))
        for field in ch:
            if field == "enabled":
                continue
            if field in src and src[field] != MASK:
                ch[field] = src[field]
        if key == "webhook":
            ch["type"] = src.get("type", ch.get("type", "wecom"))
        if key == "email":
            ch["port"] = int(ch.get("port") or 465)
    unmask_secrets(notify, s["notify"])
    s["notify"] = notify
    s["appearance"] = clean_appearance(raw.get("appearance"))
    return s


def avatar_of(entry):
    """关注球员记录 -> 头像地址（NBA 官方头像，找不到时用 ESPN 头像）。"""
    p = (entry.get("id") and pdb.get_by_espn(entry["id"])) or pdb.get_by_name(entry.get("name", ""))
    if not p:
        return {"avatar_url": "", "avatar_fallback": ""}
    return {"avatar_url": p.get("avatar_url") or "", "avatar_fallback": p.get("avatar_fallback") or ""}


class Store:
    def __init__(self):
        os.makedirs(DATA_DIR, exist_ok=True)
        os.makedirs(UPLOAD_DIR, exist_ok=True)
        self.lock = threading.RLock()
        self.persistent = True
        self.settings = self._load(SETTINGS_PATH, default_settings())
        if "appearance" not in self.settings:
            self.settings["appearance"] = default_appearance()
        if "toast" not in self.settings["notify"]:
            self.settings["notify"]["toast"] = sys.platform == "win32"
        if os.environ.get("NBAWATCH_PIN"):
            self._set_pin(os.environ["NBAWATCH_PIN"])
        self._save(SETTINGS_PATH, self.settings)
        self.state = self._load(STATE_PATH, {})
        self.events = self._load(EVENTS_PATH, [])

    def _load(self, path, default):
        try:
            with open(path, "r", encoding="utf-8") as f:
                return json.load(f)
        except FileNotFoundError:
            return default
        except Exception as e:  # noqa: BLE001
            log.warning("读取 %s 失败: %s", os.path.basename(path), e)
            return default

    def _save(self, path, obj):
        try:
            tmp = path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(obj, f, ensure_ascii=False)
            os.replace(tmp, path)
            self.persistent = True
        except OSError as e:
            if self.persistent:
                log.error("无法写入 %s，设置将只保存在内存中: %s", os.path.basename(path), e)
            self.persistent = False

    def _set_pin(self, pin):
        salt = os.urandom(8).hex()
        self.settings["pin"] = {"salt": salt, "hash": pin_hash(pin, salt)}
        self._save(SETTINGS_PATH, self.settings)

    def pin_required(self):
        return bool((self.settings.get("pin") or {}).get("hash"))

    def pin_ok(self, pin):
        p = self.settings.get("pin") or {}
        return bool(pin) and p.get("hash") == pin_hash(pin, p.get("salt", ""))

    def update_settings(self, raw):
        with self.lock:
            pin = self.settings.get("pin")
            s = clean_settings(raw, self.settings)
            s["pin"] = pin
            self.settings = s
            self._save(SETTINGS_PATH, s)

    def change_pin(self, pin):
        """设置新访问码；传空字符串表示取消访问码。"""
        with self.lock:
            if pin:
                self._set_pin(pin)
            else:
                self.settings.pop("pin", None)
                self._save(SETTINGS_PATH, self.settings)

    def save_state(self, state):
        with self.lock:
            self._save(STATE_PATH, state)

    def add_event(self, item):
        with self.lock:
            self.events.append(item)
            self.events = self.events[-MAX_EVENTS:]
            self._save(EVENTS_PATH, self.events)


class Hub:
    """向所有打开的网页推送实时消息（SSE）。"""

    def __init__(self):
        self.clients = []
        self.lock = threading.Lock()

    def subscribe(self):
        q = queue.Queue(maxsize=200)
        with self.lock:
            self.clients.append(q)
        return q

    def unsubscribe(self, q):
        with self.lock:
            if q in self.clients:
                self.clients.remove(q)

    def publish(self, kind, data):
        msg = json.dumps({"kind": kind, "data": data}, ensure_ascii=False)
        with self.lock:
            targets = list(self.clients)
        for q in targets:
            try:
                q.put_nowait(msg)
            except queue.Full:
                pass


class Syncer:
    """球员数据库同步：手动触发或数据过期时在后台运行，同一时间只跑一个。"""

    def __init__(self):
        self.lock = threading.Lock()
        self.state = {"running": False, "last": None}

    def start(self, manual=False):
        with self.lock:
            if self.state["running"]:
                return False
            self.state["running"] = True
            self.state["manual"] = manual
        threading.Thread(target=self._run, daemon=True, name="players-sync").start()
        return True

    def _run(self):
        try:
            report = pdb.sync_now()
            log.info("球员数据库同步完成：%s", json.dumps(report, ensure_ascii=False))
        except Exception as e:  # noqa: BLE001
            report = {"time": now_bj().isoformat(timespec="seconds"), "errors": [f"同步异常：{e}"]}
            pdb.log_sync(report)
            log.warning("球员数据库同步失败: %s", e)
        with self.lock:
            self.state.update(running=False, last=report)

    def info(self):
        with self.lock:
            st = dict(self.state)
        return dict(pdb.sync_info(), running=st["running"], last=st["last"])


class Monitor(threading.Thread):
    def __init__(self, store, hub, syncer):
        super().__init__(daemon=True, name="monitor")
        self.store, self.hub, self.syncer = store, hub, syncer
        self.notifier = nw.Notifier(store.settings)
        self.watchers = nw.load_watchers(store.settings)
        self.games = {}
        self.started = time.time()
        self.last_tick = 0
        self.last_sb = 0
        self.last_sync_check = 0
        self.last_error = None
        self.espn_ok = None
        self.idle_log = 0
        self._stop = threading.Event()
        self.notifier.start()
        self.reload()

    def reload(self):
        s = self.store.settings
        notify = dict(s["notify"], toast=bool(s["notify"].get("toast")) and sys.platform == "win32")
        self.notifier.cfg = dict(s, notify=notify)
        nw.load_roster(fetch=False)  # 加载已缓存的名单，关注球员可据此补全 ESPN 球员 ID
        self.watchers = nw.load_watchers(s)
        for g in self.games.values():
            g.target_check, g.no_targets = 0, False

    def _wanted(self, g):
        teams = set(self.store.settings.get("teams") or [])
        return not teams or g.away_abbr in teams or g.home_abbr in teams \
            or nw.team_cn(g.away_abbr) in teams or nw.team_cn(g.home_abbr) in teams

    def _emit(self, item, push=True):
        self.store.add_event(item)
        self.hub.publish("event", item)
        if push:
            self.notifier.send(item["title"], item["body"])

    def _refresh_schedule(self):
        state = self.store.state
        ids = set()
        try:
            before = nw.load_roster(fetch=False)
            nw.load_roster()  # 名单缓存超过 6 小时则刷新；失败不影响赛程监控
            if nw.load_roster(fetch=False) is not before:
                self.reload()  # 名单有更新，重新解析关注球员的 ID
        except Exception as e:  # noqa: BLE001
            log.info("刷新球员名单失败: %s", e)
        for d in nw.us_dates():
            for info in nw.fetch_scoreboard(d):
                gid = info["id"]
                ids.add(gid)
                g = self.games.get(gid)
                if g is None:
                    g = self.games[gid] = nw.Game(info)
                    g.seen = set(state.get(gid, []))
                else:
                    old = g.state
                    g.__dict__.update(info)
                    if old != g.state:
                        self.hub.publish("games", None)
                        if self._wanted(g):
                            if g.state == "in" and self.store.settings.get("notify_game_start"):
                                self._emit({"id": f"start-{gid}", "ts": now_bj().isoformat(), "kind": "game",
                                            "title": "🏀 比赛开始", "body": f"{g.title}\n{g.away_name} @ {g.home_name}"})
                            elif g.state == "post" and old == "in" and self.store.settings.get("notify_game_end"):
                                self._emit({"id": f"end-{gid}", "ts": now_bj().isoformat(), "kind": "game",
                                            "title": "🏁 比赛结束", "body": f"{g.title}  {g.away_score}-{g.home_score}"})
        self.store.state = {k: v for k, v in state.items() if k in ids}
        self.store.save_state(self.store.state)
        self.last_sb = time.time()

    def _poll(self, g):
        s = nw.fetch_summary(g.id)
        names = nw.build_names(s)
        plays = nw.sorted_plays(s)
        g.target_check = time.time()
        g.targets = {aid: w for aid, n in names.items() for w in self.watchers if w.match(aid, n)}
        g.no_targets = not g.targets
        if g.first:
            g.first = False
            g.seen.update(p["id"] for p in plays)
            log.info("开始监控 %s（%s）关注: %s", g.title, g.detail,
                     "、".join(w.display() for w in set(g.targets.values())) or "无")
        elif not g.no_targets:
            for p in plays:
                if p["id"] in g.seen:
                    continue
                g.seen.add(p["id"])
                for aid, ev, label in nw.classify(p, names):
                    w = g.targets.get(aid)
                    if not w or ev not in w.events:
                        continue
                    if ev == "points" and int(p.get("scoreValue") or 0) < w.min_points:
                        continue
                    score, clk = nw.context_of(p, g)
                    rec = pdb.get_by_espn(aid)
                    self._emit({
                        "id": f"{p['id']}-{aid}-{ev}", "ts": now_bj().isoformat(), "kind": "event",
                        "player": w.display(names.get(aid)), "ev": ev, "label": label,
                        "game": g.title, "game_id": g.id, "score": score, "clock": clk,
                        "text": p.get("text", ""),
                        "avatar_url": rec.get("avatar_url", "") if rec else "",
                        "avatar_fallback": rec.get("avatar_fallback", "") if rec else "",
                        "title": f"🏀 {w.display(names.get(aid))} {label}",
                        "body": f"{score}　{clk}\n{p.get('text', '')}",
                    })
        self.store.state[g.id] = sorted(g.seen)
        self.store.save_state(self.store.state)

    def run(self):
        log.info("监控线程已启动，关注: %s", "、".join(w.display() for w in self.watchers) or "无")
        while not self._stop.is_set():
            now = time.time()
            try:
                if now - self.last_sb >= self.store.settings["scoreboard_interval"]:
                    self._refresh_schedule()
                self.espn_ok = True
            except Exception as e:  # noqa: BLE001
                self.espn_ok = False
                self.last_error = f"赛程获取失败: {e}"
                log.warning("%s", self.last_error)
            if now - self.last_sync_check >= SYNC_INTERVAL:
                self.last_sync_check = now
                if pdb.stale():
                    self.syncer.start()
            for g in list(self.games.values()):
                if g.state != "in" or not self._wanted(g):
                    continue
                if g.no_targets and now - g.target_check < 300:
                    continue
                if now - g.last_poll < self.store.settings["poll_interval"]:
                    continue
                g.last_poll = time.time()
                try:
                    self._poll(g)
                    self.espn_ok = True
                except Exception as e:  # noqa: BLE001
                    self.espn_ok = False
                    self.last_error = f"{g.title} 数据获取失败: {e}"
                    log.warning("%s", self.last_error)
            self.last_tick = time.time()
            self._stop.wait(2)

    def snapshot(self):
        upcoming = [g for g in self.games.values() if g.state == "pre" and self._wanted(g)]
        nxt = min(upcoming, key=lambda x: x.date) if upcoming else None
        games = []
        for g in sorted(self.games.values(), key=lambda x: x.date):
            games.append({
                "id": g.id, "date_bj": nw.fmt_bj(g.date), "state": g.state, "detail": g.detail,
                "away_abbr": g.away_abbr, "away_cn": nw.team_cn(g.away_abbr), "away_score": g.away_score,
                "home_abbr": g.home_abbr, "home_cn": nw.team_cn(g.home_abbr), "home_score": g.home_score,
                "watched": g.state != "pre" and not g.no_targets,
            })
        return games, ({"time": nw.fmt_bj(nxt.date), "title": nxt.title} if nxt else None)


LIST_FIELDS = ("player_id", "espn_id", "name_en", "name_cn", "team_abbreviation", "team_name_cn", "team_name_en",
               "jersey_number", "position", "is_active", "avatar_url", "avatar_fallback", "pending")


def brief(p):
    row = {k: p.get(k, "") for k in LIST_FIELDS}
    row["key"] = pdb.key_of(p)
    return row


def gallery():
    try:
        with open(os.path.join(BG_DIR, "gallery.json"), "r", encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return []


def uploads():
    try:
        return sorted(f for f in os.listdir(UPLOAD_DIR) if FILE_RE.fullmatch(f))
    except OSError:
        return []


class Handler(BaseHTTPRequestHandler):
    server_version = "NBAWatch/1.1"

    def log_message(self, fmt, *args):  # 访问日志太吵，只记录错误
        pass

    def handle(self):
        try:
            super().handle()
        except (ConnectionResetError, ConnectionAbortedError, BrokenPipeError):
            pass  # 浏览器/代理主动断开（如关闭实时推送流），属正常情况

    @property
    def store(self):
        return self.server.store

    @property
    def monitor(self):
        return self.server.monitor

    def _pin(self):
        return self.headers.get("X-PIN", "")

    def _send(self, code, body, ctype):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _json(self, code, obj):
        self._send(code, json.dumps(obj, ensure_ascii=False).encode("utf-8"), "application/json; charset=utf-8")

    def _file(self, path):
        ext = os.path.splitext(path)[1].lower()
        ctype = {".html": "text/html; charset=utf-8", ".jpg": "image/jpeg", ".jpeg": "image/jpeg",
                 ".png": "image/png", ".webp": "image/webp", ".gif": "image/gif", ".svg": "image/svg+xml"}[ext]
        with open(path, "rb") as f:
            body = f.read()
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "max-age=3600")
        self.end_headers()
        self.wfile.write(body)

    def _need_pin(self):
        """设置了访问码时才校验；没有设置则直接放行。"""
        if not self.store.pin_required() or self.store.pin_ok(self._pin()):
            return True
        time.sleep(0.4)
        self._json(401, {"error": "访问码不正确"})
        return False

    def _body(self):
        n = int(self.headers.get("Content-Length") or 0)
        if n > 8_000_000:
            raise ValueError("请求过大")
        return json.loads(self.rfile.read(n) or b"{}")

    def _public_settings(self):
        s = self.store.settings
        players = []
        for p in s["players"]:
            players.append(dict(p, **avatar_of(p)))
        return {"players": players, "teams": s["teams"], "default_events": s["default_events"],
                "poll_interval": s["poll_interval"], "scoreboard_interval": s["scoreboard_interval"],
                "notify_game_start": s["notify_game_start"], "notify_game_end": s["notify_game_end"],
                "notify": dict(mask_secrets(s["notify"]), toast={"enabled": bool(s["notify"].get("toast"))}),
                "appearance": s.get("appearance") or default_appearance(),
                "pin_set": self.store.pin_required()}

    def _state(self):
        games, nxt = self.monitor.snapshot()
        s = self.store.settings
        players = []
        for p, w in self._player_pairs(s):
            players.append({"name": p["name"], "display": w.display(), "events": sorted(w.events),
                            "min_points": w.min_points, **avatar_of(p)})
        return {
            "status": {"started_at": now_bj().strftime("%m-%d %H:%M"), "last_tick": self.monitor.last_tick,
                       "last_error": self.monitor.last_error, "espn_ok": self.monitor.espn_ok,
                       "persistent": self.store.persistent, "next_game": nxt},
            "games": games,
            "players": players,
            "events": list(reversed(self.store.events[-100:])),
            "events_cn": nw.EVENT_CN,
            "appearance": s.get("appearance") or default_appearance(),
            "pin_set": self.store.pin_required(),
        }

    def _player_pairs(self, settings):
        pairs = []
        for p in settings["players"]:
            try:
                pairs.append((p, nw.Watched(p, settings.get("default_events"))))
            except ValueError:
                continue
        return pairs

    def do_GET(self):
        url = urlparse(self.path)
        q = parse_qs(url.query)
        try:
            if url.path in ("/", "/index.html"):
                self._file(INDEX_PATH)
            elif url.path == "/avatar.svg":
                self._file(os.path.join(BASE_DIR, "static", "avatar.svg"))
            elif url.path.startswith("/bg/"):
                name = url.path[4:]
                if FILE_RE.fullmatch(name) and os.path.isfile(os.path.join(BG_DIR, name)):
                    self._file(os.path.join(BG_DIR, name))
                else:
                    self._json(404, {"error": "not found"})
            elif url.path.startswith("/uploads/"):
                name = url.path[9:]
                if FILE_RE.fullmatch(name) and os.path.isfile(os.path.join(UPLOAD_DIR, name)):
                    self._file(os.path.join(UPLOAD_DIR, name))
                else:
                    self._json(404, {"error": "not found"})
            elif url.path == "/healthz":
                self._json(200, {"ok": True})
            elif url.path == "/api/state":
                self._json(200, self._state())
            elif url.path == "/api/stream":
                self._stream()
            elif url.path == "/api/court":
                gid = (q.get("game") or [""])[0]
                s = nw.fetch_summary(gid)
                g = nw.game_from_summary(gid, s)
                names = nw.build_names(s)
                court = nw.on_court(nw.sorted_plays(s), nw.starters(s))
                watchers = nw.load_watchers(self.store.settings)
                sides = []
                for tid in court:
                    ids = sorted(court.get(tid, set()), key=lambda x: names.get(x, x))
                    sides.append({"team": nw.team_of(s, tid), "players": [
                        {"name": nw.cn_of(names.get(a, "")) or names.get(a, a), "espn_id": a,
                         "avatar_url": (pdb.get_by_espn(a) or {}).get("avatar_url", ""),
                         "avatar_fallback": (pdb.get_by_espn(a) or {}).get("avatar_fallback", ""),
                         "watched": any(w.match(a, names.get(a, "")) for w in watchers)} for a in ids]})
                self._json(200, {"game": g.title, "detail": g.detail, "score": f"{g.away_score}-{g.home_score}",
                                 "sides": sides})
            elif url.path == "/api/find":
                kw = (q.get("q") or [""])[0].strip()
                rows = []
                for r in nw.search_players(kw) if kw else []:
                    rec = pdb.get_by_espn(r.get("id") or "") or pdb.get_by_name(r.get("name", ""))
                    rows.append(dict(r, team=nw.team_cn(r.get("team", "")) or r.get("team", ""),
                                     avatar_url=(rec or {}).get("avatar_url", ""), avatar_fallback=(rec or {}).get("avatar_fallback", "")))
                self._json(200, {"rows": rows})
            elif url.path == "/api/players":
                data = pdb.search((q.get("q") or [""])[0], (q.get("team") or [""])[0],
                                  include_retired=(q.get("retired") or ["0"])[0] == "1",
                                  page=int((q.get("page") or ["1"])[0] or 1), size=int((q.get("size") or ["60"])[0] or 60))
                data["players"] = [brief(p) for p in data["players"]]
                self._json(200, data)
            elif url.path == "/api/players/status":
                self._json(200, self.server.syncer.info())
            elif url.path.startswith("/api/players/"):
                key = url.path.rsplit("/", 1)[1]
                p = pdb.get(key) or (pdb.get_by_espn(key[1:]) if key.startswith("e") else None)
                if not p:
                    self._json(404, {"error": "没有找到这名球员"})
                else:
                    watched = any(pp["id"] == p.get("espn_id") or pp["name"].lower() == p["name_en"].lower()
                                  for pp in self.store.settings["players"])
                    self._json(200, dict(brief(p), watched=watched, **{k: p.get(k, "") for k in (
                        "team_id", "is_active", "year_first", "year_last", "height", "weight", "birth_date",
                        "country", "avatar_url_hd", "updated_at")}))
            elif url.path == "/api/backgrounds":
                self._json(200, {"gallery": gallery(), "uploads": uploads()})
            elif url.path == "/api/settings":
                if self._need_pin():
                    self._json(200, self._public_settings())
            elif url.path == "/api/export":
                if self._need_pin():
                    out = json.loads(json.dumps(self.store.settings))
                    out.pop("pin", None)
                    self._json(200, out)
            else:
                self._json(404, {"error": "not found"})
        except BrokenPipeError:
            pass
        except Exception as e:  # noqa: BLE001
            log.warning("GET %s 失败: %s", url.path, e)
            self._json(500, {"error": str(e)})

    def _stream(self):
        q = self.server.hub.subscribe()
        try:
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("X-Accel-Buffering", "no")
            self.send_header("Connection", "keep-alive")
            self.end_headers()
            self.wfile.write(b": connected\n\n")
            while True:
                try:
                    msg = q.get(timeout=10)
                except queue.Empty:
                    msg = json.dumps({"kind": "ping", "data": int(time.time())})
                self.wfile.write(f"data: {msg}\n\n".encode("utf-8"))
                self.wfile.flush()
        except Exception:  # noqa: BLE001
            pass
        finally:
            self.server.hub.unsubscribe(q)

    def do_POST(self):
        url = urlparse(self.path)
        try:
            body = self._body()
            if not self._need_pin():
                return
            if url.path in ("/api/settings", "/api/import"):
                self.store.update_settings(body)
                self.monitor.reload()
                self.server.hub.publish("settings", None)
                self._json(200, {"ok": True, "settings": self._public_settings()})
            elif url.path == "/api/appearance":
                self.store.update_settings(dict(self.store.settings, appearance=body))
                self.server.hub.publish("appearance", self.store.settings.get("appearance"))
                self._json(200, {"ok": True, "appearance": self.store.settings.get("appearance")})
            elif url.path == "/api/pin":
                pin = str(body.get("pin", "")).strip()
                if pin and len(pin) < 4:
                    self._json(400, {"error": "访问码至少 4 位"})
                else:
                    self.store.change_pin(pin)
                    self._json(200, {"ok": True, "pin_set": bool(pin)})
            elif url.path == "/api/upload-bg":
                try:
                    self._upload_bg(body)
                except ValueError as e:
                    self._json(400, {"error": str(e)})
            elif url.path == "/api/players/sync":
                started = self.server.syncer.start(manual=True)
                self._json(200, {"ok": True, "started": started, "running": True})
            elif url.path == "/api/test-push":
                self.monitor.notifier._send("🏀 NBA Watch", "推送测试成功。关注的球员有动作时会这样通知你。")
                self._json(200, {"ok": True})
            else:
                self._json(404, {"error": "not found"})
        except BrokenPipeError:
            pass
        except Exception as e:  # noqa: BLE001
            log.warning("POST %s 失败: %s", url.path, e)
            self._json(500, {"error": str(e)})

    def _upload_bg(self, body):
        """保存自定义背景：{name, data(base64)}。只接受图片，最多 4MB。"""
        name = os.path.basename(str(body.get("name") or ""))
        if not re.search(r"\.(jpg|jpeg|png|webp|gif)$", name, re.I):
            raise ValueError("只支持 jpg / png / webp / gif 图片")
        try:
            raw = base64.b64decode(body.get("data") or "", validate=True)
        except Exception:  # noqa: BLE001
            raise ValueError("图片数据无法识别")
        if len(raw) > MAX_UPLOAD:
            raise ValueError("图片不能超过 4MB")
        kind = ("jpg" if raw[:3] == b"\xff\xd8\xff" else "png" if raw[:8] == b"\x89PNG\r\n\x1a\n"
                else "webp" if raw[:4] == b"RIFF" and raw[8:12] == b"WEBP" else "gif" if raw[:4] in (b"GIF8",)
                else "")
        if not kind:
            raise ValueError("文件内容不是图片")
        safe = re.sub(r"[^A-Za-z0-9_-]+", "-", os.path.splitext(name)[0]).strip("-")[:40] or "bg"
        fname = f"{safe}-{int(time.time())}.{kind}"
        with open(os.path.join(UPLOAD_DIR, fname), "wb") as f:
            f.write(raw)
        self._json(200, {"ok": True, "value": fname})


def main():
    setup_logging()
    port = int(os.environ.get("PORT", "8000"))
    if "--set-pin" in sys.argv or "--clear-pin" in sys.argv:
        store = Store()
        if "--set-pin" in sys.argv:
            store.change_pin(sys.argv[sys.argv.index("--set-pin") + 1])
            print("访问码已保存")
        else:
            store.change_pin("")
            print("访问码已取消")
        return
    store = Store()
    hub = Hub()
    server = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    server.store, server.hub = store, hub
    server.syncer = Syncer()
    server.monitor = Monitor(store, hub, server.syncer)
    server.monitor.start()
    if pdb.stale():
        server.syncer.start()
    log.info("NBA Watch 网页版已启动，端口 %s，设置%s持久化，访问码%s", port, "已" if store.persistent else "未",
             "已启用" if store.pin_required() else "未启用（全部功能开放）")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
