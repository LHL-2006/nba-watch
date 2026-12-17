#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
球员数据库：以 NBA 官方球员 ID 为主键，保存球员基本资料和头像地址。

数据来源（两处互相独立，更换供应商时只改本文件）：
  1. NBA 官网球员索引  stats.nba.com/js/data/ptsd/stats_ptsd.js
     提供：官方球员 ID、英文姓名、是否现役、所属球队、职业生涯起止年份（含退役球员）
  2. ESPN 阵容接口     site.api.espn.com/.../teams/{id}/roster
     提供：位置、球衣号码、身高、体重、出生日期、国籍、ESPN 球员 ID
中文姓名沿用 nba_watch 的 names_zh.json。两边按英文姓名对齐，并用球队交叉校验；
对不上的球员保留官方 ID，其余字段留空，不编造。

头像：按官方 ID 生成 NBA CDN 地址。该地址对不存在的 ID 也会返回一张占位图，
      所以用图片摘要识别占位图，而不是只看 HTTP 200。

命令行：
  python players_db.py build            建立并保存球员数据库
  python players_db.py check [数量]      检查头像地址（默认抽查 40 名现役球员）
  python players_db.py lookup <关键词>   按中文名、英文名或 ID 查询
"""
import datetime as dt
import hashlib
import json
import logging
import os
import re
import sys
import threading
import time
import unicodedata
import urllib.request
from concurrent.futures import ThreadPoolExecutor

import nba_watch as nw

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, "data")
DB_PATH = os.path.join(DATA_DIR, "players.json")
SEED_PATH = os.path.join(BASE_DIR, "players_seed.json")  # 随程序发布的初始数据

NBA_INDEX_URL = "https://stats.nba.com/js/data/ptsd/stats_ptsd.js"
NBA_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) "
                  "Chrome/131.0.0.0 Safari/537.36",
    "Referer": "https://stats.nba.com/",
}
AVATAR_SIZES = {"sd": "260x190", "hd": "1040x760"}
# 不存在的球员 ID 在 NBA CDN 上得到的占位图摘要（按尺寸），由 placeholder_md5() 实测得到
PLACEHOLDER_MD5 = {
    "260x190": "7475ba9619305909d7998dd9dba02481",
    "1040x760": "e7f284977a4931dedd1cb6ba4c32283e",
}
NBA_API = "https://site.api.espn.com/apis/site/v2/sports/basketball/nba"
SYNC_TTL = 6 * 3600
MIN_INDEX_PLAYERS = 400
MIN_ESPN_PLAYERS = 200

log = logging.getLogger("nba_watch.players")
_lock = threading.RLock()
_db = None       # {"updated_at": 时间戳, "source": {...}, "players": [记录...]}
_by_id = {}      # NBA 官方 ID -> 记录
_by_espn = {}    # ESPN ID -> 记录
_search = {}     # NBA 官方 ID -> 用于搜索的小写文本


# ---------------------------------------------------------------------------
# 基础工具
# ---------------------------------------------------------------------------
def norm_name(s):
    """英文姓名归一化：去变音符、转小写、去标点。"""
    s = unicodedata.normalize("NFKD", str(s or ""))
    s = "".join(c for c in s if not unicodedata.combining(c)).lower()
    return re.sub(r"[^a-z0-9 ]", "", s).strip()


def avatar_url(player_id, size="sd"):
    """NBA CDN 头像地址：size 为 "sd"（260x190，列表用）或 "hd"（1040x760，详情页用）。"""
    return f"https://cdn.nba.com/headshots/nba/latest/{AVATAR_SIZES[size]}/{player_id}.png"


def espn_avatar_url(espn_id):
    """ESPN 头像地址，作为 NBA CDN 不可用时的备用头像。"""
    return f"https://a.espncdn.com/i/headshots/nba/players/full/{espn_id}.png" if espn_id else ""


def _http_bytes(url, headers=None, timeout=15):
    last = None
    for i in range(3):
        try:
            req = urllib.request.Request(url, headers=headers or nw.HEADERS)
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read()
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(1 + i)
    raise last


# ---------------------------------------------------------------------------
# 数据源 1：NBA 官方球员索引
# ---------------------------------------------------------------------------
def fetch_nba_index():
    """返回 {"generated", "teams": {球队标识: {...}}, "players": [{...}]}。"""
    text = _http_bytes(NBA_INDEX_URL, NBA_HEADERS, timeout=30).decode("utf-8")
    data = json.loads(text[text.index("{"):text.rindex("}") + 1])
    src = data["data"]
    if len(src["players"]) < MIN_INDEX_PLAYERS:
        raise ValueError(f"NBA 球员索引不完整（只有 {len(src['players'])} 人）")
    teams = {}
    for t in src["teams"]:
        # [球队ID, 缩写, 标识, 城市, 队名, ...]
        teams[t[2]] = {"team_id": str(t[0]), "team_abbreviation": t[1],
                       "team_name_en": f"{t[3]} {t[4]}".strip()}
    players = []
    for p in src["players"]:
        # [球员ID, "姓, 名", 是否现役, 起始年, 结束年, 是否打过比赛, 球队标识]
        last, _, first = p[1].partition(",")
        players.append({
            "player_id": str(p[0]), "name_en": f"{first.strip()} {last.strip()}".strip(),
            "is_active": 1 if p[2] == 1 else 0, "year_first": p[3], "year_last": p[4],
            "slug": p[6] or "",
        })
    return {"generated": data.get("generated", ""), "teams": teams, "players": players}


# ---------------------------------------------------------------------------
# 数据源 2：ESPN 阵容（补充个人资料）
# ---------------------------------------------------------------------------
def fetch_espn_details():
    """返回 {ESPN球员ID: {name, team, position, ...}}，只含 30 支球队的现役球员。"""
    data = nw.http_get_json(f"{NBA_API}/teams")
    team_ids = []

    def walk(o):
        if isinstance(o, dict):
            if isinstance(o.get("team"), dict) and o["team"].get("id"):
                team_ids.append(o["team"]["id"])
            for v in o.values():
                walk(v)
        elif isinstance(o, list):
            for v in o:
                walk(v)

    walk(data)
    out = {}
    for tid in team_ids:
        try:
            r = nw.http_get_json(f"{NBA_API}/teams/{tid}/roster", timeout=10, retries=1)
        except Exception as e:  # noqa: BLE001
            log.warning("ESPN 阵容获取失败（球队 %s）: %s", tid, e)
            continue
        abbr = (r.get("team") or {}).get("abbreviation") or ""
        for a in r.get("athletes") or []:
            if not a.get("id") or not a.get("fullName"):
                continue
            pos, bp = a.get("position") or {}, a.get("birthPlace") or {}
            out[str(a["id"])] = {
                "name": a["fullName"], "team": abbr,
                "position": pos.get("abbreviation") or pos.get("displayName") or "",
                "jersey_number": str(a.get("jersey") or ""),
                "height": _format_height(a), "weight": _format_weight(a),
                "birth_date": (a.get("dateOfBirth") or "")[:10],
                "country": bp.get("country") or "",
            }
    if len(out) < MIN_ESPN_PLAYERS:
        raise ValueError(f"ESPN 阵容不完整（只有 {len(out)} 人）")
    return out


def _format_height(a):
    """身高：公制为主，括号内保留 ESPN 的英制写法。"""
    inches = a.get("height")
    if not isinstance(inches, (int, float)):
        return a.get("displayHeight") or ""
    return f"{int(round(inches * 2.54))} cm（{a.get('displayHeight') or ''}）".replace("（）", "")


def _format_weight(a):
    lbs = a.get("weight")
    if not isinstance(lbs, (int, float)):
        return a.get("displayWeight") or ""
    return f"{int(round(lbs * 0.45359237))} kg（{int(lbs)} lbs）"


# ---------------------------------------------------------------------------
# 同步：把两个来源合并进数据库
# ---------------------------------------------------------------------------
TEAM_ALIAS = {"GS": "GSW", "SA": "SAS", "NO": "NOP", "NY": "NYK", "WSH": "WAS", "UTAH": "UTA"}


def _match_espn(index_players, espn):
    """NBA 索引球员 -> ESPN 球员 ID。按姓名对齐（忽略 Jr./III 等后缀和姓名顺序），
    重名时用球队区分；仍分不清的不匹配。返回 (匹配结果, 未匹配的 NBA 球员, 未用到的 ESPN ID)。"""
    by_name, by_tokens = {}, {}
    for eid, e in espn.items():
        n = nw.norm_name(e["name"])
        by_name.setdefault(n, []).append(eid)
        by_tokens.setdefault(tuple(sorted(n.split())), []).append(eid)
    out, unmatched, used = {}, [], set()
    for p in index_players:
        n = nw.norm_name(p["name_en"])
        cands = by_name.get(n) or by_tokens.get(tuple(sorted(n.split()))) or []
        if len(cands) > 1:
            same = [c for c in cands if TEAM_ALIAS.get(espn[c]["team"], espn[c]["team"]) == p["team_abbreviation"]]
            cands = same or [c for c in cands if c not in used]
        if len(cands) == 1 and cands[0] not in used:
            out[p["player_id"]] = cands[0]
            used.add(cands[0])
        else:
            unmatched.append(p["name_en"])
    return out, unmatched, [eid for eid in espn if eid not in used]


def refresh(force=False, details=True):
    """同步球员数据库。只更新已有记录，不删除退役球员；任何一步失败都保留旧数据。

    返回报告：{"time", "nba_index", "espn", "total", "active", "matched", "unmatched_active", "errors"}"""
    with _lock:
        started = time.time()
        old = _raw_db()
        report = {"time": dt.datetime.now().astimezone().isoformat(timespec="seconds"),
                  "nba_index": "", "espn": "", "total": 0, "active": 0, "matched": 0,
                  "unmatched_active": [], "errors": []}
        try:
            index = fetch_nba_index()
            report["nba_index"] = f"ok（{len(index['players'])} 人，索引生成于 {index['generated'][:10]}）"
        except Exception as e:  # noqa: BLE001
            report["errors"].append(f"NBA 球员索引获取失败：{e}")
            log.warning("NBA 球员索引获取失败，保留原有数据: %s", e)
            report.update(total=len(old["players"]), active=sum(p["is_active"] for p in old["players"]))
            return report
        espn, matched, leftover = {}, {}, []
        if details:
            try:
                espn = fetch_espn_details()
                active = [dict(p, team_abbreviation=(index["teams"].get(p["slug"]) or {}).get("team_abbreviation", ""))
                          for p in index["players"] if p["is_active"]]
                matched, unmatched, leftover = _match_espn(active, espn)
                report["espn"] = f"ok（{len(espn)} 人）"
                report["unmatched_active"] = unmatched
                log.info("球员资料对齐：现役 %d 人，ESPN 匹配 %d 人，NBA 索引未匹配 %d 人，索引里还没有的 ESPN 球员 %d 人",
                         len(active), len(matched), len(unmatched), len(leftover))
            except Exception as e:  # noqa: BLE001
                espn, matched, leftover = {}, {}, []
                report["espn"] = "失败"
                report["errors"].append(f"ESPN 阵容获取失败：{e}")
                log.warning("ESPN 阵容获取失败，个人资料保持不变: %s", e)
        prev = {p["player_id"]: p for p in old["players"] if p["player_id"]}
        prev_espn = {p["espn_id"]: p for p in old["players"] if p.get("espn_id")}
        zh = nw.zh_table()["names"]
        now = report["time"]
        players = []
        for src in index["players"]:
            pid = src["player_id"]
            eid = matched.get(pid) or ""
            # 之前以 ESPN 记录存在的“待同步”球员，现在索引里有了，按 ESPN ID 接上原有资料
            rec = dict(prev.get(pid) or (eid and prev_espn.get(eid)) or {})
            rec.pop("pending", None)
            rec.update({k: src[k] for k in ("player_id", "name_en", "is_active", "year_first", "year_last")})
            team = index["teams"].get(src["slug"]) or {}
            rec["team_id"] = team.get("team_id", "")
            rec["team_abbreviation"] = team.get("team_abbreviation", "")
            rec["team_name_en"] = team.get("team_name_en", "")
            rec["team_name_cn"] = nw.team_cn(rec["team_abbreviation"])
            if eid:  # 只有在 ESPN 找到对应球员时才更新个人资料
                rec.update({k: espn[eid][k] for k in ("position", "jersey_number", "height", "weight", "birth_date", "country")})
                rec["espn_id"] = eid
            else:
                for k in ("position", "jersey_number", "height", "weight", "birth_date", "country", "espn_id"):
                    rec.setdefault(k, "")
            rec["name_cn"] = zh.get(norm_name(src["name_en"]), "")
            rec["avatar_url"] = avatar_url(pid, "sd")
            rec["avatar_url_hd"] = avatar_url(pid, "hd")
            rec["avatar_fallback"] = espn_avatar_url(rec.get("espn_id"))
            rec["updated_at"] = now
            players.append(rec)
        # ESPN 名单里有、NBA 索引里还没有的现役球员：保留记录但不给官方 ID（不猜测），头像用 ESPN 的
        for eid in leftover:
            e = espn[eid]
            rec = dict(prev_espn.get(eid) or {})
            rec.update({"player_id": "", "pending": 1, "is_active": 1, "espn_id": eid, "name_en": e["name"],
                        "name_cn": zh.get(norm_name(e["name"]), ""), "team_abbreviation": TEAM_ALIAS.get(e["team"], e["team"]),
                        "team_name_cn": nw.team_cn(e["team"]), "team_name_en": ""})
            rec.update({k: e[k] for k in ("position", "jersey_number", "height", "weight", "birth_date", "country")})
            rec.update({"avatar_url": espn_avatar_url(eid), "avatar_url_hd": espn_avatar_url(eid),
                        "avatar_fallback": "", "updated_at": now})
            for k in ("team_id", "year_first", "year_last"):
                rec.setdefault(k, "" if k == "team_id" else 0)
            players.append(rec)
        # 旧库里有、但这次索引里没有的球员（例如索引暂时缺少）不删除，只标记为非现役
        seen = {p["player_id"] for p in players if p["player_id"]}
        kept = {p["espn_id"] for p in players if p.get("pending")}
        for p in old["players"]:
            if p.get("pending"):
                # ESPN 阵容这次没取到时，原有“待同步”球员原样保留
                if not espn and p.get("espn_id") not in kept:
                    players.append(p)
                continue
            if p["player_id"] and p["player_id"] not in seen:
                p["is_active"] = 0
                players.append(p)
        db = {"updated_at": time.time(), "source": {"nba_generated": index["generated"], "espn": bool(espn)},
              "players": players}
        if _save(db):
            log.info("球员数据库已更新：%d 人（现役 %d 人）", len(players), sum(p["is_active"] for p in players))
        report["pending"] = sum(1 for p in players if p.get("pending"))
        report.update(total=len(players), active=sum(p["is_active"] for p in players), matched=len(matched),
                      seconds=round(time.time() - started, 1))
        return report


def _save(db):
    """写盘并替换内存中的数据库；写盘失败时仍更新内存。"""
    try:
        os.makedirs(DATA_DIR, exist_ok=True)
        tmp = DB_PATH + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(db, f, ensure_ascii=False)
        os.replace(tmp, DB_PATH)
    except OSError as e:
        log.error("球员数据库写入失败: %s", e)
        return False
    return _install(db)


def _install(db):
    """把数据库载入内存并建立索引。"""
    global _db, _by_id, _by_espn, _search
    _db = db
    _by_id = {p["player_id"]: p for p in db["players"] if p["player_id"]}
    _by_espn = {p["espn_id"]: p for p in db["players"] if p.get("espn_id")}
    nick = nw.zh_table()["nick"]
    _search = {}
    for p in db["players"]:
        names = [p["name_en"], p.get("name_cn", ""), norm_name(p["name_en"])]
        names += nick.get(norm_name(p["name_en"]), [])
        names += [p["team_abbreviation"], p["team_name_cn"], p["team_name_en"]]
        _search[key_of(p)] = " ".join(str(x) for x in names if x).lower()
    return True


def key_of(p):
    """记录的内部标识：有官方 ID 用官方 ID，否则用 ESPN ID。"""
    return p["player_id"] or f"e{p.get('espn_id', '')}"


def _raw_db():
    """读取当前数据库；首次运行时从随程序发布的初始数据加载。"""
    global _db
    if _db is not None:
        return _db
    for path in (DB_PATH, SEED_PATH):
        try:
            with open(path, "r", encoding="utf-8") as f:
                db = json.load(f)
            if len(db.get("players") or []) >= MIN_INDEX_PLAYERS:
                _install(db)
                return _db
        except (OSError, ValueError):
            continue
    _save({"updated_at": 0, "source": {}, "players": []})
    return _db


def stale():
    """数据库超过同步周期（6 小时）时返回 True。"""
    return time.time() - _raw_db().get("updated_at", 0) > SYNC_TTL


LOG_PATH = os.path.join(DATA_DIR, "sync_log.json")


def log_sync(report):
    """记录一次同步结果（成功或失败都记），只保留最近 30 次。"""
    try:
        with open(LOG_PATH, "r", encoding="utf-8") as f:
            hist = json.load(f)
        if not isinstance(hist, list):
            hist = []
    except (OSError, ValueError):
        hist = []
    hist.append(report)
    hist = hist[-30:]
    try:
        os.makedirs(DATA_DIR, exist_ok=True)
        with open(LOG_PATH, "w", encoding="utf-8") as f:
            json.dump(hist, f, ensure_ascii=False)
    except OSError as e:
        log.warning("同步日志写入失败: %s", e)
    return report


def sync_info():
    """数据库状态与最近的同步记录，供页面“数据更新”面板显示。"""
    db = _raw_db()
    try:
        with open(LOG_PATH, "r", encoding="utf-8") as f:
            hist = json.load(f)
    except (OSError, ValueError):
        hist = []
    players = db["players"]
    return {"updated_at": db.get("updated_at", 0), "stale": stale(), "source": db.get("source") or {},
            "total": len(players), "active": sum(p["is_active"] for p in players),
            "no_cn": sum(1 for p in players if p["is_active"] and not p.get("name_cn")),
            "no_espn": sum(1 for p in players if p["is_active"] and not p.get("espn_id")),
            "log": hist[-5:]}


def sync_now():
    """手动同步，并把结果写进同步日志。"""
    with _lock:
        report = refresh(force=True)
    log_sync(report)
    return report


def all_players():
    return list(_raw_db()["players"])


def get(player_id):
    _raw_db()
    return _by_id.get(str(player_id)) if player_id else None


def get_by_espn(espn_id):
    _raw_db()
    return _by_espn.get(str(espn_id)) if espn_id else None


def get_by_name(name):
    n = norm_name(name)
    return next((p for p in _raw_db()["players"] if norm_name(p["name_en"]) == n), None)


def search(q="", team="", include_retired=False, page=1, size=60):
    """按中文名、英文名、绰号或球队搜索，并按球队筛选。返回 (总条数, 当前页记录, 球队列表)。"""
    db = _raw_db()
    q = (q or "").strip().lower()
    qn = norm_name(q)
    flat = q.replace("·", "")
    players = []
    for p in db["players"]:
        if not include_retired and not p["is_active"]:
            continue
        if team and p["team_abbreviation"] != team.upper():
            continue
        if q:
            text = _search.get(key_of(p), "")
            hay = text.replace("·", "")
            if not (flat in hay or (qn and qn in norm_name(text))):
                continue
        players.append(p)
    players.sort(key=lambda p: (p["team_abbreviation"], p["name_en"]))
    teams = {}
    for p in db["players"]:
        if p["is_active"] and p["team_abbreviation"] and p["team_abbreviation"] not in teams:
            teams[p["team_abbreviation"]] = {"abbr": p["team_abbreviation"], "cn": p["team_name_cn"], "en": p["team_name_en"]}
    order = list(nw.TEAM_CN)
    team_list = [teams[a] for a in order if a in teams] + [v for k, v in teams.items() if k not in order]
    total = len(players)
    size = max(1, min(120, int(size or 60)))
    pages = max(1, -(-total // size))
    page = max(1, min(pages, int(page or 1)))
    return {"total": total, "page": page, "size": size, "pages": pages,
            "players": players[(page - 1) * size:page * size], "teams": team_list}


# ---------------------------------------------------------------------------
# 头像检查：NBA CDN 对不存在的 ID 也返回 200，需要按占位图识别
# ---------------------------------------------------------------------------
def check_avatars(player_ids=None, limit=40, workers=8):
    """检查头像地址。返回 {"checked", "ok", "missing", "unverified", "samples"}。
    missing = CDN 返回占位图（该球员没有头像）；unverified = 网络原因未能确认。"""
    ids = [str(x) for x in (player_ids or []) if x]
    if not ids:
        ids = [p["player_id"] for p in all_players() if p["is_active"] and p["player_id"]][:max(1, min(600, int(limit or 40)))]
    size = AVATAR_SIZES["sd"]
    placeholder = PLACEHOLDER_MD5[size]

    def one(pid):
        try:
            b = _http_bytes(avatar_url(pid), timeout=12)
        except Exception:  # noqa: BLE001
            return pid, None
        return pid, hashlib.md5(b).hexdigest() != placeholder

    out = {"checked": 0, "ok": 0, "missing": 0, "unverified": 0, "samples": []}
    with ThreadPoolExecutor(max_workers=workers) as ex:
        for pid, ok in ex.map(one, ids):
            out["checked"] += 1
            if ok is None:
                out["unverified"] += 1
            elif ok:
                out["ok"] += 1
            else:
                out["missing"] += 1
                if len(out["samples"]) < 10:
                    p = get(pid)
                    out["samples"].append({"player_id": pid, "name": p["name_en"] if p else ""})
    return out


def placeholder_md5():
    """实测占位图摘要。更新占位图识别规则时运行：python -c "import players_db as p; print(p.placeholder_md5())" """
    out = {}
    for k, size in AVATAR_SIZES.items():
        b = _http_bytes(f"https://cdn.nba.com/headshots/nba/latest/{size}/999999999.png", timeout=20)
        out[size] = hashlib.md5(b).hexdigest()
    return out


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    cmd = sys.argv[1] if len(sys.argv) > 1 else "build"
    if cmd == "build":
        rep = refresh(force=True)
        print(json.dumps(rep, ensure_ascii=False, indent=2))
    elif cmd == "check":
        print(json.dumps(check_avatars(limit=int(sys.argv[2]) if len(sys.argv) > 2 else 40), ensure_ascii=False, indent=2))
    elif cmd == "lookup":
        for p in search(sys.argv[2], include_retired=True, size=20)["players"]:
            print(p["player_id"], p["name_en"], p["name_cn"], p["team_abbreviation"], p["avatar_url"])
    elif cmd == "placeholder":
        print(placeholder_md5())
