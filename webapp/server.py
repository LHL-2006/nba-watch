#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
NBA Watch 网页版服务端：后台 24 小时监控 NBA 比赛，通过网页看板和推送渠道通知关注球员的场上事件。

运行：  PORT=8000 python server.py
初始化设置访问码：  python server.py --set-pin 你的访问码
"""
import datetime as dt
import hashlib
import json
import logging
import os
import queue
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

import nba_watch as nw

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, "data")
SETTINGS_PATH = os.path.join(DATA_DIR, "settings.json")
STATE_PATH = os.path.join(DATA_DIR, "state.json")
EVENTS_PATH = os.path.join(DATA_DIR, "events.json")
INDEX_PATH = os.path.join(BASE_DIR, "static", "index.html")
MAX_EVENTS = 300
MASK = "********"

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


def default_settings():
    s = {k: json.loads(json.dumps(v)) for k, v in nw.DEFAULT_CONFIG.items() if not k.startswith("_")}
    s["notify"]["toast"] = False
    return s


def clean_settings(raw, base):
    """校验并整理外部提交的设置。"""
    s = json.loads(json.dumps(base))
    s["poll_interval"] = max(8, min(120, int(raw.get("poll_interval", s["poll_interval"]))))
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
        if key == "toast":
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
    notify["toast"] = False
    unmask_secrets(notify, s["notify"])
    s["notify"] = notify
    return s


class Store:
    def __init__(self):
        os.makedirs(DATA_DIR, exist_ok=True)
        self.lock = threading.RLock()
        self.persistent = True
        self.settings = self._load(SETTINGS_PATH, default_settings())
        if not (self.settings.get("pin") or {}).get("hash"):
            env = os.environ.get("NBAWATCH_PIN", "")
            if env:
                self._set_pin(env)
            else:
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
        with self.lock:
            self._set_pin(pin)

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


class Monitor(threading.Thread):
    def __init__(self, store, hub):
        super().__init__(daemon=True, name="monitor")
        self.store, self.hub = store, hub
        self.notifier = nw.Notifier(store.settings)
        self.watchers = nw.load_watchers(store.settings)
        self.games = {}
        self.started = time.time()
        self.last_tick = 0
        self.last_sb = 0
        self.last_error = None
        self.espn_ok = None
        self.idle_log = 0
        self._stop = threading.Event()
        self.notifier.start()
        self.reload()

    def reload(self):
        s = self.store.settings
        self.notifier.cfg = s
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
                    self._emit({
                        "id": f"{p['id']}-{aid}-{ev}", "ts": now_bj().isoformat(), "kind": "event",
                        "player": w.display(names.get(aid)), "ev": ev, "label": label,
                        "game": g.title, "game_id": g.id, "score": score, "clock": clk,
                        "text": p.get("text", ""),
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


class Handler(BaseHTTPRequestHandler):
    server_version = "NBAWatch/1.0"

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

    def _need_pin(self):
        if self.store.pin_ok(self._pin()):
            return True
        time.sleep(0.4)
        self._json(401, {"error": "访问码不正确"})
        return False

    def _body(self):
        n = int(self.headers.get("Content-Length") or 0)
        if n > 1_000_000:
            raise ValueError("请求过大")
        return json.loads(self.rfile.read(n) or b"{}")

    def _public_settings(self):
        s = self.store.settings
        return {"players": s["players"], "teams": s["teams"], "default_events": s["default_events"],
                "poll_interval": s["poll_interval"], "scoreboard_interval": s["scoreboard_interval"],
                "notify_game_start": s["notify_game_start"], "notify_game_end": s["notify_game_end"],
                "notify": mask_secrets(s["notify"])}

    def _state(self):
        games, nxt = self.monitor.snapshot()
        s = self.store.settings
        return {
            "status": {"started_at": now_bj().strftime("%m-%d %H:%M"), "last_tick": self.monitor.last_tick,
                       "last_error": self.monitor.last_error, "espn_ok": self.monitor.espn_ok,
                       "persistent": self.store.persistent, "next_game": nxt},
            "games": games,
            "players": [{"name": p["name"], "display": w.display(), "events": sorted(w.events),
                         "min_points": w.min_points} for p, w in self._player_pairs(s)],
            "events": list(reversed(self.store.events[-100:])),
            "events_cn": nw.EVENT_CN,
            "pin_set": bool((s.get("pin") or {}).get("hash")),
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
                with open(INDEX_PATH, "rb") as f:
                    self._send(200, f.read(), "text/html; charset=utf-8")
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
                        {"name": nw.cn_of(names.get(a, "")) or names.get(a, a),
                         "watched": any(w.match(a, names.get(a, "")) for w in watchers)} for a in ids]})
                self._json(200, {"game": g.title, "detail": g.detail, "score": f"{g.away_score}-{g.home_score}",
                                 "sides": sides})
            elif url.path == "/api/find":
                kw = (q.get("q") or [""])[0].strip()
                rows = []
                for r in nw.search_players(kw) if kw else []:
                    rows.append(dict(r, team=nw.team_cn(r.get("team", "")) or r.get("team", "")))
                self._json(200, {"rows": rows})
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
            if not self._need_pin():
                return
            body = self._body()
            if url.path in ("/api/settings", "/api/import"):
                self.store.update_settings(body)
                self.monitor.reload()
                self.server.hub.publish("settings", None)
                self._json(200, {"ok": True, "settings": self._public_settings()})
            elif url.path == "/api/pin":
                pin = str(body.get("pin", "")).strip()
                if len(pin) < 4:
                    self._json(400, {"error": "访问码至少 4 位"})
                else:
                    self.store.change_pin(pin)
                    self._json(200, {"ok": True})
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


def main():
    setup_logging()
    port = int(os.environ.get("PORT", "8000"))
    if "--set-pin" in sys.argv:
        store = Store()
        pin = sys.argv[sys.argv.index("--set-pin") + 1]
        store.change_pin(pin)
        print("访问码已保存")
        return
    store = Store()
    hub = Hub()
    server = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    server.store, server.hub = store, hub
    server.monitor = Monitor(store, hub)
    server.monitor.start()
    log.info("NBA Watch 网页版已启动，端口 %s，设置%s持久化", port, "已" if store.persistent else "未")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
