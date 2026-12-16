#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
NBA Watch —— 监控指定 NBA 球员的上场/得分/助攻/失误等场上事件并推送通知。

数据来源：ESPN 公开数据接口（赛程比分、逐回合比赛实录 play-by-play、技术统计），无需密钥。
比“识别视频画面”更准确：球员姓名、事件类型、比分、时间全部是结构化数据，
延迟通常在事件发生后 10~40 秒。

常用命令：
  python nba_watch.py check            检查网络并弹一条 Windows 测试通知
  python nba_watch.py games            列出今天（北京时间）的比赛
  python nba_watch.py find <关键词>     全联盟搜索球员（中文名、英文名或姓氏）
  python nba_watch.py add <姓名>       把球员加入关注列表（config.json）
  python nba_watch.py test             发送一条示例通知
  python nba_watch.py court [比赛ID]   查看正在进行的比赛双方场上五人
  python nba_watch.py run              开始监控（保持运行，Ctrl+C 退出）
  python nba_watch.py replay <比赛ID> [--dry-run]   用已结束的比赛回放事件（测试用）
"""
import argparse
import datetime as dt
import html
import json
import logging
import os
import queue
import re
import smtplib
import sys
import threading
import time
import unicodedata
import urllib.parse
import urllib.request
from email.header import Header
from email.mime.text import MIMEText

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CONFIG_PATH = os.path.join(BASE_DIR, "config.json")
STATE_PATH = os.path.join(BASE_DIR, "state.json")
LOG_PATH = os.path.join(BASE_DIR, "nba_watch.log")

API = "https://site.api.espn.com/apis/site/v2/sports/basketball/nba"
SEARCH_API = "https://site.api.espn.com/apis/search/v2"
HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9,zh-CN;q=0.8",
}

# ---------------------------------------------------------------------------
# 基础数据
# ---------------------------------------------------------------------------
TEAM_CN = {
    "ATL": "老鹰", "BOS": "凯尔特人", "BKN": "篮网", "CHA": "黄蜂", "CHI": "公牛",
    "CLE": "骑士", "DAL": "独行侠", "DEN": "掘金", "DET": "活塞", "GSW": "勇士",
    "HOU": "火箭", "IND": "步行者", "LAC": "快船", "LAL": "湖人", "MEM": "灰熊",
    "MIA": "热火", "MIL": "雄鹿", "MIN": "森林狼", "NOP": "鹈鹕", "NYK": "尼克斯",
    "OKC": "雷霆", "ORL": "魔术", "PHI": "76人", "PHX": "太阳", "POR": "开拓者",
    "SAC": "国王", "SAS": "马刺", "TOR": "猛龙", "UTA": "爵士", "UTAH": "爵士", "WAS": "奇才",
    # ESPN 接口使用的缩写变体
    "GS": "勇士", "SA": "马刺", "NO": "鹈鹕", "NY": "尼克斯", "WSH": "奇才",
}

# 常见球星的中文别名 -> ESPN 登记的英文全名（匹配时不区分大小写，按子串匹配）
CN_ALIASES = {
    "库里": ["Stephen Curry"], "杜兰特": ["Kevin Durant"], "詹姆斯": ["LeBron James"],
    "东契奇": ["Luka Doncic"], "约基奇": ["Nikola Jokic"], "字母哥": ["Giannis Antetokounmpo"],
    "阿德托昆博": ["Giannis Antetokounmpo"], "爱德华兹": ["Anthony Edwards"],
    "亚历山大": ["Shai Gilgeous-Alexander"], "塔图姆": ["Jayson Tatum"],
    "杰伦布朗": ["Jaylen Brown"], "布克": ["Devin Booker"], "莫兰特": ["Ja Morant"],
    "哈利伯顿": ["Tyrese Haliburton"], "布伦森": ["Jalen Brunson"],
    "利拉德": ["Damian Lillard"], "欧文": ["Kyrie Irving"], "恩比德": ["Joel Embiid"],
    "米切尔": ["Donovan Mitchell"], "文班亚马": ["Victor Wembanyama"],
    "特雷杨": ["Trae Young"], "三球": ["LaMelo Ball"], "锡安": ["Zion Williamson"],
    "班凯罗": ["Paolo Banchero"], "马克西": ["Tyrese Maxey"],
    "伦纳德": ["Kawhi Leonard"], "莱昂纳德": ["Kawhi Leonard"], "哈登": ["James Harden"],
    "威少": ["Russell Westbrook"], "唐斯": ["Karl-Anthony Towns"],
    "克莱": ["Klay Thompson"], "克莱汤普森": ["Klay Thompson"],
    "小萨博尼斯": ["Domantas Sabonis"], "福克斯": ["De'Aaron Fox"],
    "加兰": ["Darius Garland"], "莫布利": ["Evan Mobley"], "坎宁安": ["Cade Cunningham"],
    "杨瀚森": ["Yang Hansen"], "阿德巴约": ["Bam Adebayo"],
    "杰伦格林": ["Jalen Green"], "申京": ["Alperen Sengun"],
    "霍姆格伦": ["Chet Holmgren"], "巴恩斯": ["Scottie Barnes"],
    "安东尼戴维斯": ["Anthony Davis"], "浓眉": ["Anthony Davis"],
    "巴特勒": ["Jimmy Butler"], "乔治": ["Paul George"],
    "追梦格林": ["Draymond Green"], "追梦": ["Draymond Green"],
    "米德尔顿": ["Khris Middleton"], "比尔": ["Bradley Beal"],
    "戈贝尔": ["Rudy Gobert"], "拉文": ["Zach LaVine"],
    "武切维奇": ["Nikola Vucevic"], "英格拉姆": ["Brandon Ingram"],
    "德罗赞": ["DeMar DeRozan"], "西亚卡姆": ["Pascal Siakam"],
    "范弗里特": ["Fred VanVleet"], "霍勒迪": ["Jrue Holiday"],
    "霍乐迪": ["Jrue Holiday"], "保罗": ["Chris Paul"],
    "兰德尔": ["Julius Randle"], "库明加": ["Jonathan Kuminga"],
    "亨德森": ["Scoot Henderson"], "阿夫迪亚": ["Deni Avdija"],
    "克林根": ["Donovan Clingan"], "巴雷特": ["RJ Barrett"],
    "普尔": ["Jordan Poole"], "艾顿": ["Deandre Ayton"], "瓦塞尔": ["Devin Vassell"],
    "希罗": ["Tyler Herro"], "贝恩": ["Desmond Bane"],
    "怀特": ["Derrick White"], "波尔津吉斯": ["Kristaps Porzingis"],
    "霍福德": ["Al Horford"], "里夫斯": ["Austin Reaves"], "八村塁": ["Rui Hachimura"],
    "凯斯勒": ["Walker Kessler"], "塞克斯顿": ["Collin Sexton"],
    "瓦格纳": ["Franz Wagner"], "班切罗": ["Paolo Banchero"], "萨格斯": ["Jalen Suggs"],
}
# ↑ 常用绰号/简称 -> 英文全名。全联盟球员的中文姓名在 names_zh.json 里，两者搜索时都会用到。


# ---------------------------------------------------------------------------
# 全联盟名单与中文姓名
#   names_zh.json  全联盟球员中文姓名：{"names": {"英文全名": "中文名"}, "nicknames": {"绰号": ["英文全名"]}}
#   roster.json    30 支球队阵容缓存（球员 ID、英文姓名、球队），由 ESPN 接口定时刷新
# ---------------------------------------------------------------------------
NAMES_ZH_PATH = os.path.join(BASE_DIR, "names_zh.json")
ROSTER_PATH = os.path.join(BASE_DIR, "roster.json")
ROSTER_TTL = 6 * 3600
_ROSTER_LOCK = threading.Lock()
_ZH = None


def norm_name(s):
    """英文姓名归一化：去变音符、转小写、去标点，便于比较。"""
    s = unicodedata.normalize("NFKD", html.unescape(str(s or "")))
    s = "".join(c for c in s if not unicodedata.combining(c)).lower().replace(".", "")
    s = re.sub(r"\s+(jr|sr|iii|ii|iv)$", "", s.strip())
    return re.sub(r"[^a-z0-9 ]", "", s).strip()


def zh_table():
    """返回 {"names": 英文归一化名 -> 中文名, "nick": 英文归一化名 -> [中文绰号]}。"""
    global _ZH
    if _ZH is None:
        try:
            with open(NAMES_ZH_PATH, "r", encoding="utf-8") as f:
                d = json.load(f)
        except Exception as e:  # noqa: BLE001
            log.debug("未加载 names_zh.json: %s", e)
            d = {}
        nick = {}
        src = dict(CN_ALIASES)
        src.update(d.get("nicknames") or {})
        for k, ens in src.items():
            for en in ens:
                nick.setdefault(norm_name(en), []).append(k)
        _ZH = {"names": {norm_name(k): v for k, v in (d.get("names") or {}).items()}, "nick": nick}
    return _ZH


def cn_name(name):
    """英文全名对应的中文名；没有则返回空串。"""
    return zh_table()["names"].get(norm_name(name), "")


def cn_of(name):
    """用于显示的中文名：优先中文名，其次绰号，都没有则返回空串。"""
    n = norm_name(name)
    zh = zh_table()
    return zh["names"].get(n) or (zh["nick"].get(n) or [""])[0]


def fetch_roster():
    """从 ESPN 拉取 30 支球队的阵容，返回 [{"id", "name", "team"}]。"""
    data = http_get_json(f"{API}/teams")
    teams = []

    def walk(o):
        if isinstance(o, dict):
            if isinstance(o.get("team"), dict) and o["team"].get("id"):
                teams.append(o["team"])
            for v in o.values():
                walk(v)
        elif isinstance(o, list):
            for v in o:
                walk(v)

    walk(data)
    out = {}
    for tm in teams:
        r = http_get_json(f"{API}/teams/{tm['id']}/roster", timeout=10, retries=1)
        t = r.get("team") or tm
        abbr = t.get("abbreviation") or t.get("displayName", "")
        for a in r.get("athletes") or []:
            if a.get("id") and a.get("displayName"):
                out[str(a["id"])] = {"id": str(a["id"]), "name": a["displayName"], "team": abbr}
    return list(out.values())


def load_roster(fetch=True):
    """返回缓存的球员名单。缓存超过 6 小时且 fetch=True 时重新拉取；拉取失败沿用旧缓存。"""
    with _ROSTER_LOCK:
        cache = None
        try:
            with open(ROSTER_PATH, "r", encoding="utf-8") as f:
                cache = json.load(f)
        except Exception:  # noqa: BLE001
            cache = None
        if cache and time.time() - cache.get("updated", 0) < ROSTER_TTL:
            return cache.get("players") or []
        if fetch:
            try:
                players = fetch_roster()
                if len(players) < 200:
                    raise ValueError(f"名单不完整（只有 {len(players)} 人）")
                cache = {"updated": time.time(), "players": players}
                with open(ROSTER_PATH, "w", encoding="utf-8") as f:
                    json.dump(cache, f, ensure_ascii=False)
                log.info("已刷新全联盟名单：%d 名球员", len(players))
            except Exception as e:  # noqa: BLE001
                log.info("刷新名单失败，%s: %s", "沿用旧缓存" if cache else "暂无名单", e)
        return cache.get("players") or [] if cache else []


def roster_lookup(name):
    """按英文全名在已缓存的名单里查球员（不联网），返回 {"id","name","team"} 或 None。"""
    n = norm_name(name)
    return next((p for p in load_roster(fetch=False) if norm_name(p["name"]) == n), None)


def search_roster(kw, limit=12):
    """在名单里按中文名、绰号、英文姓名或姓氏搜索球员。"""
    kw = (kw or "").strip()
    if not kw:
        return []
    zh, hanzi, rows = zh_table(), re.search(r"[\u4e00-\u9fff]", kw), []
    for p in load_roster():
        n = norm_name(p["name"])
        names = [c for c in [zh["names"].get(n, "")] + zh["nick"].get(n, []) if c]
        rank = 0
        if hanzi:
            for c in names:
                flat = c.replace("·", "")
                if kw == c or kw == flat:
                    rank = 1
                elif flat.startswith(kw):
                    rank = max(rank, 2)
                elif kw in flat:
                    rank = max(rank, 3)
        else:
            q = norm_name(kw)
            if q == n:
                rank = 1
            elif n.startswith(q) or f" {q}" in n:
                rank = 2
            elif q in n:
                rank = 3
        if rank:
            rows.append((rank, p["name"], dict(p, cn=names[0], al=names[1:])))
    rows.sort(key=lambda r: (r[0], r[1]))
    return [r[2] for r in rows[:limit]]


def search_players(kw):
    """搜索球员，返回 [{"name","team","id","cn","al"}]。先查全联盟名单，没有结果再退回 ESPN 搜索。"""
    rows = search_roster(kw)
    if rows:
        return rows
    for q in list(CN_ALIASES.get(kw, [kw])):
        data = http_get_json(f"{SEARCH_API}?query={urllib.parse.quote(q)}&limit=20")
        for r in data.get("results", []):
            if r.get("type") != "player":
                continue
            for it in r.get("contents", []):
                if it.get("defaultLeagueSlug", "nba") != "nba":
                    continue
                m = re.search(r"a:(\d+)", it.get("uid", ""))
                name = it.get("displayName", "")
                rows.append({"name": name, "team": it.get("subtitle", ""), "id": m.group(1) if m else "",
                             "cn": cn_name(name), "al": []})
        if rows:
            break
    return rows[:12]

EVENT_CN = {
    "sub_in": "上场", "sub_out": "下场", "points": "得分", "assist": "助攻",
    "rebound": "篮板", "steal": "抢断", "block": "盖帽", "turnover": "失误",
    "foul": "犯规", "miss": "投篮不中",
}
EVENTS_HELP = ", ".join(f"{k}({v})" for k, v in EVENT_CN.items())

DEFAULT_CONFIG = {
    "_说明": "以 _ 开头的键是说明文字，程序会忽略。players 每项: name=ESPN 英文全名, "
             "id=ESPN 球员 ID(可选，有则只按 ID 匹配；没有则按姓名从全联盟名单自动查), "
             "aliases=自定义别名(可写中文；全联盟球员的中文姓名已内置在 names_zh.json), events=要通知的事件(不写则用 default_events), "
             "min_points=只通知达到该分值的得分(可选)。teams 留空=监控所有比赛，可填球队缩写如 [\"LAL\", \"GSW\"] 或中文名。",
    "poll_interval": 20,
    "scoreboard_interval": 60,
    "teams": [],
    "default_events": ["sub_in", "points", "assist", "turnover"],
    "players": [
        {"name": "Luka Doncic", "aliases": ["东契奇"]},
        {"name": "Stephen Curry", "aliases": ["库里"]}
    ],
    "notify_game_start": True,
    "notify_game_end": True,
    "notify": {
        "toast": True,
        "serverchan": {"enabled": False, "sendkey": ""},
        "pushplus": {"enabled": False, "token": ""},
        "bark": {"enabled": False, "key": ""},
        "webhook": {"enabled": False, "type": "wecom", "url": ""},
        "email": {"enabled": False, "smtp_host": "smtp.qq.com", "port": 465,
                  "user": "", "password": "", "to": ""}
    }
}

log = logging.getLogger("nba_watch")


def setup_logging():
    log.setLevel(logging.DEBUG)
    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s", "%m-%d %H:%M:%S")
    sh = logging.StreamHandler(sys.stdout)
    sh.setLevel(logging.INFO)
    sh.setFormatter(fmt)
    log.addHandler(sh)
    try:
        fh = logging.FileHandler(LOG_PATH, encoding="utf-8")
        fh.setLevel(logging.DEBUG)
        fh.setFormatter(fmt)
        log.addHandler(fh)
    except OSError as e:
        print("无法写入日志文件:", e)


# ---------------------------------------------------------------------------
# HTTP
# ---------------------------------------------------------------------------
def http_get_json(url, timeout=15, retries=2):
    last = None
    for i in range(retries + 1):
        try:
            req = urllib.request.Request(url, headers=HEADERS)
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read().decode("utf-8"))
        except Exception as e:  # noqa: BLE001
            last = e
            if i < retries:
                time.sleep(1 + 2 * i)
    raise last


def http_post(url, data, headers, timeout=15):
    req = urllib.request.Request(url, data=data, headers=headers, method="POST")
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.status, r.read().decode("utf-8", "replace")[:200]


def http_get_text(url, timeout=15):
    req = urllib.request.Request(url, headers=HEADERS)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.status, r.read().decode("utf-8", "replace")[:200]


# ---------------------------------------------------------------------------
# 配置
# ---------------------------------------------------------------------------
def load_config():
    if not os.path.exists(CONFIG_PATH):
        save_config(DEFAULT_CONFIG)
    with open(CONFIG_PATH, "r", encoding="utf-8") as f:
        cfg = json.load(f)
    for k, v in DEFAULT_CONFIG.items():
        cfg.setdefault(k, v)
    return cfg


def save_config(cfg):
    with open(CONFIG_PATH, "w", encoding="utf-8") as f:
        json.dump(cfg, f, ensure_ascii=False, indent=2)


class Watched:
    """一位被关注的球员。"""

    def __init__(self, entry, default_events):
        self.name = str(entry.get("name", "")).strip()
        if not self.name:
            raise ValueError("player 缺少 name 字段: %r" % entry)
        self.aliases = [str(a).strip() for a in entry.get("aliases", []) if str(a).strip()]
        self.events = set(entry.get("events") or default_events or DEFAULT_CONFIG["default_events"])
        self.min_points = int(entry.get("min_points", 0) or 0)
        self.athlete_id = str(entry.get("id", "") or "")
        if self.athlete_id:
            hit = next((p for p in load_roster(fetch=False) if p["id"] == self.athlete_id), None)
            if hit and norm_name(hit["name"]) != norm_name(self.name):
                self.athlete_id = ""  # ID 与姓名对不上，忽略这个 ID
        if not self.athlete_id:
            hit = roster_lookup(self.name)
            if hit:
                self.athlete_id = hit["id"]
        self.cn = next((a for a in self.aliases if re.search(r"[\u4e00-\u9fff]", a)), "") or cn_of(self.name)
        self.keys = [k.lower() for k in [self.name] + self.aliases if k]

    def match(self, athlete_id, display_name):
        if self.athlete_id:  # 有 ESPN 球员 ID 时只按 ID 匹配，避免同名球员混淆
            return athlete_id == self.athlete_id
        low = (display_name or "").lower()
        return any(k in low for k in self.keys)

    def display(self, display_name=None):
        if self.cn:
            return self.cn
        return self.name if display_name is None else display_name


def load_watchers(cfg):
    return [Watched(e, cfg.get("default_events")) for e in cfg.get("players", [])]


def team_cn(abbr):
    return TEAM_CN.get(abbr, abbr)


# ---------------------------------------------------------------------------
# ESPN 数据
# ---------------------------------------------------------------------------
def us_dates(now_utc=None):
    """NBA 一个比赛日(美国东部时间)对应北京时间次日白天。返回需要查询的 2 个日期。"""
    now_utc = now_utc or dt.datetime.now(dt.timezone.utc)
    base = (now_utc - dt.timedelta(hours=5)).date()
    return [base, base + dt.timedelta(days=1)]


def fmt_bj(iso):
    try:
        t = dt.datetime.strptime(iso, "%Y-%m-%dT%H:%MZ").replace(tzinfo=dt.timezone.utc)
        return t.astimezone(dt.timezone(dt.timedelta(hours=8))).strftime("%m-%d %H:%M")
    except Exception:  # noqa: BLE001
        return iso or ""


def _fill(info, c):
    info[c["homeAway"] + "_id"] = c["id"]
    info[c["homeAway"] + "_abbr"] = c["team"]["abbreviation"]
    info[c["homeAway"] + "_name"] = c["team"].get("shortDisplayName", c["team"]["displayName"])
    info[c["homeAway"] + "_score"] = str(c.get("score", "0"))


def fetch_scoreboard(date):
    data = http_get_json(f"{API}/scoreboard?dates={date.strftime('%Y%m%d')}")
    games = []
    for ev in data.get("events", []):
        comp = ev["competitions"][0]
        st = comp["status"]["type"]
        info = {"id": ev["id"], "date": ev.get("date", ""), "state": st["state"],
                "detail": st.get("shortDetail", "")}
        for c in comp["competitors"]:
            _fill(info, c)
        games.append(info)
    return games


def fetch_summary(game_id):
    return http_get_json(f"{API}/summary?event={game_id}")


def game_from_summary(game_id, s):
    comp = s["header"]["competitions"][0]
    st = comp["status"]["type"]
    info = {"id": game_id, "date": s["header"].get("timeValid", ""), "state": st["state"],
            "detail": st.get("shortDetail", "")}
    for c in comp["competitors"]:
        _fill(info, c)
    return Game(info)


def build_names(summary):
    """athlete_id -> 英文姓名"""
    names = {}
    bs = summary.get("boxscore") or {}
    for t in bs.get("players") or []:
        for st in t.get("statistics") or []:
            for a in st.get("athletes") or []:
                aid = a.get("athlete", {}).get("id")
                if aid:
                    names[aid] = a["athlete"].get("displayName", "")
    for t in bs.get("teams") or []:
        for r in t.get("roster") or []:
            aid = r.get("athlete", {}).get("id")
            if aid:
                names.setdefault(aid, r["athlete"].get("displayName", ""))
    return names


def starters(summary):
    """球队id -> 首发球员 id 集合"""
    out = {}
    for t in (summary.get("boxscore") or {}).get("players") or []:
        s = set()
        for st in t.get("statistics") or []:
            for a in st.get("athletes") or []:
                if a.get("starter") and a.get("athlete", {}).get("id"):
                    s.add(a["athlete"]["id"])
        out[t["team"]["id"]] = s
    return out


def sorted_plays(summary):
    """按节次 + 官方记录时间排序（个别回合的 sequenceNumber 会乱序）。"""
    def key(p):
        return (int((p.get("period") or {}).get("number") or 0), p.get("wallclock") or "",
                int(p.get("sequenceNumber") or 0))
    return sorted(summary.get("plays") or [], key=key)


def team_of(summary, tid):
    for c in summary["header"]["competitions"][0]["competitors"]:
        if c["id"] == tid:
            return team_cn(c["team"]["abbreviation"])
    return tid


# ---- 事件识别 --------------------------------------------------------------
FOUL_CN = {"42": "进攻犯规", "43": "无球犯规", "44": "投篮犯规", "45": "个人犯规"}
TO_CN = {"62": "传球失误", "63": "丢球失误", "64": "走步违例", "70": "进攻时限违例",
         "84": "进攻犯规失误", "86": "出界失误", "87": "出界丢球失误", "90": "出界传球失误"}
FT_IDS = {"97", "98", "99", "100", "101", "102"}


def shot_label(p):
    low = p.get("text", "").lower()
    if p.get("scoreValue") == 3:
        return "三分命中"
    if p["type"]["id"] in FT_IDS or "free throw" in low:
        return "罚球命中"
    if "dunk" in low:
        return "扣篮"
    if "layup" in low:
        return "上篮得分"
    if "hook" in low:
        return "勾手命中"
    return "投篮命中"


def classify(p, names):
    """把一条比赛实录拆成若干 (球员id, 事件, 中文描述)"""
    out = []
    tid = p["type"]["id"]
    low = p.get("text", "").lower()
    type_low = p["type"].get("text", "").lower()
    parts = [x.get("athlete", {}).get("id") for x in p.get("participants", [])]

    def nm(i):
        return names.get(parts[i], "") if i < len(parts) else ""

    if tid == "584":  # 换人：[上场者, 下场者]
        if parts:
            out.append((parts[0], "sub_in", "上场"))
        if len(parts) > 1:
            out.append((parts[1], "sub_out", "下场"))
    elif p.get("scoringPlay"):
        if parts:
            pts = int(p.get("scoreValue") or 0)
            out.append((parts[0], "points", f"{shot_label(p)} +{pts}"))
        if len(parts) > 1 and "assists)" in low:
            out.append((parts[1], "assist", f"助攻（{nm(0)} 得分）"))
    else:
        if " steals)" in low and len(parts) > 1:
            out.append((parts[1], "steal", f"抢断（{nm(0)} 失误）"))
        if " blocks " in low and len(parts) > 1:
            out.append((parts[1], "block", f"盖帽（{nm(0)} 出手）"))
        if "turnover" in type_low and parts:
            out.append((parts[0], "turnover", "失误（%s）" % TO_CN.get(tid, "失误")))
        elif tid in ("155", "156") and parts:
            out.append((parts[0], "rebound", "防守篮板" if tid == "155" else "进攻篮板"))
        elif "foul" in low and parts:
            out.append((parts[0], "foul", "犯规（%s）" % FOUL_CN.get(tid, "犯规")))
        elif p.get("shootingPlay") and parts:
            out.append((parts[0], "miss", "投篮不中"))
    return out


def on_court(plays, start):
    """从首发开始回放所有换人，得到当前场上五人。返回 {球队id: set(球员id)}"""
    court = {tid: set(s) for tid, s in start.items()}
    for p in plays:
        if p["type"]["id"] == "584":
            parts = [x.get("athlete", {}).get("id") for x in p.get("participants", [])]
            team = (p.get("team") or {}).get("id")
            if not team:
                continue
            court.setdefault(team, set())
            if parts:
                court[team].add(parts[0])
            if len(parts) > 1:
                court[team].discard(parts[1])
    return court


def context_of(p, g):
    score = f"{team_cn(g.away_abbr)} {p.get('awayScore', g.away_score)}-{p.get('homeScore', g.home_score)} {team_cn(g.home_abbr)}"
    period = (p.get("period") or {}).get("displayValue", "")
    clock = (p.get("clock") or {}).get("displayValue", "")
    return score, f"{period} {clock}".strip()


class Game:
    def __init__(self, info):
        self.__dict__.update(info)
        self.seen = set()
        self.first = True
        self.last_poll = 0
        self.target_check = 0
        self.no_targets = False
        self.targets = {}       # 球员id -> Watched

    @property
    def title(self):
        return f"{team_cn(self.away_abbr)} vs {team_cn(self.home_abbr)}"


def load_state():
    if os.path.exists(STATE_PATH):
        try:
            with open(STATE_PATH, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:  # noqa: BLE001
            return {}
    return {}


def save_state(state):
    tmp = STATE_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(state, f)
    os.replace(tmp, STATE_PATH)


# ---------------------------------------------------------------------------
# 推送
# ---------------------------------------------------------------------------
def _check_push(channel, body):
    """这些推送服务即使失败也返回 HTTP 200，需要看响应体里的业务码。"""
    try:
        data = json.loads(body)
        code = data.get("code", data.get("errno", 0))
        if code not in (0, 200):
            raise RuntimeError(f"{channel} 返回错误: {data.get('message') or data.get('msg') or body}")
    except (ValueError, AttributeError):
        pass


class Notifier:
    def __init__(self, cfg):
        self.cfg = cfg.get("notify", {})
        self.q = queue.Queue()
        self.worker = None
        self.warned_toast = False

    def start(self):
        self.worker = threading.Thread(target=self._loop, daemon=True)
        self.worker.start()

    def _loop(self):
        while True:
            title, body = self.q.get()
            try:
                self._send(title, body)
            except Exception as e:  # noqa: BLE001
                log.warning("推送失败: %s", e)
            self.q.task_done()

    def send(self, title, body, wait=False):
        self.q.put((title, body))
        if wait:
            self.q.join()

    def _send(self, title, body):
        c = self.cfg
        sent = []
        if c.get("toast", True):
            ok = self._toast(title, body)
            sent.append("系统通知" + ("" if ok else "(失败)"))
        sc = c.get("serverchan") or {}
        if sc.get("enabled") and sc.get("sendkey"):
            data = urllib.parse.urlencode({"title": title, "desp": body}).encode()
            status, body = http_post(f"https://sctapi.ftqq.com/{sc['sendkey']}.send", data,
                                     {"Content-Type": "application/x-www-form-urlencoded"})
            _check_push("Server酱", body)
            sent.append("Server酱")
        pp = c.get("pushplus") or {}
        if pp.get("enabled") and pp.get("token"):
            data = json.dumps({"token": pp["token"], "title": title, "content": body}).encode()
            status, body = http_post("https://www.pushplus.plus/send", data, {"Content-Type": "application/json"})
            _check_push("PushPlus", body)
            sent.append("PushPlus")
        bark = c.get("bark") or {}
        if bark.get("enabled") and bark.get("key"):
            url = f"https://api.day.app/{bark['key']}/{urllib.parse.quote(title)}/{urllib.parse.quote(body)}"
            http_get_text(url)
            sent.append("Bark")
        wh = c.get("webhook") or {}
        if wh.get("enabled") and wh.get("url"):
            text = f"{title}\n{body}"
            kind = wh.get("type", "wecom")
            if kind == "feishu":
                payload = {"msg_type": "text", "content": {"text": text}}
            elif kind in ("wecom", "dingtalk"):
                payload = {"msgtype": "text", "text": {"content": text}}
            else:
                payload = {"title": title, "body": body}
            http_post(wh["url"], json.dumps(payload).encode("utf-8"),
                      {"Content-Type": "application/json"})
            sent.append("Webhook")
        em = c.get("email") or {}
        if em.get("enabled") and em.get("user") and em.get("to"):
            msg = MIMEText(body, "plain", "utf-8")
            msg["Subject"] = Header(title, "utf-8")
            msg["From"] = em["user"]
            msg["To"] = em["to"]
            with smtplib.SMTP_SSL(em.get("smtp_host", "smtp.qq.com"), int(em.get("port", 465)), timeout=15) as s:
                s.login(em["user"], em["password"])
                s.sendmail(em["user"], [em["to"]], msg.as_string())
            sent.append("邮件")
        log.info("已推送[%s] %s | %s", "/".join(sent) or "无渠道", title, body.replace("\n", " / "))

    def _toast(self, title, body):
        try:
            from winotify import Notification, audio  # 纯 Python 的 Windows 通知库
            n = Notification(app_id="NBA Watch", title=title, msg=body, duration="short")
            n.set_audio(audio.Default, loop=False)
            n.show()
            return True
        except ImportError:
            if not self.warned_toast:
                self.warned_toast = True
                log.warning("未安装 winotify，无法弹出系统通知。执行: python -m pip install winotify")
            return False
        except Exception as e:  # noqa: BLE001
            log.warning("系统通知失败: %s", e)
            return False


# ---------------------------------------------------------------------------
# 命令
# ---------------------------------------------------------------------------
def cmd_check(_args):
    ok = True
    try:
        games = fetch_scoreboard(us_dates()[0])
        print(f"✅ ESPN 数据接口连通，当前比赛日 {len(games)} 场比赛")
    except Exception as e:  # noqa: BLE001
        ok = False
        print(f"❌ ESPN 数据接口无法访问: {e}")
        print("   如本机需要代理才能访问，请先设置 HTTPS_PROXY 环境变量")
    try:
        import winotify  # noqa: F401
        Notifier(load_config())._toast("NBA Watch 测试", "🏀 通知功能正常，比赛事件会这样提醒你")
        print("✅ 已弹出 Windows 测试通知（屏幕右下角）")
    except ImportError:
        ok = False
        print("❌ 缺少 winotify，执行: python -m pip install winotify")
    return 0 if ok else 1


def cmd_games(args):
    dates = [dt.date.fromisoformat(args.date)] if args.date else us_dates()
    for d in dates:
        games = fetch_scoreboard(d)
        print(f"--- 比赛日 {d}（下列时间为北京时间）") if games else print(f"{d} 没有比赛")
        for g in games:
            st = {"pre": "未开始", "in": "进行中", "post": "已结束"}[g["state"]]
            print(f"  {g['id']}  {fmt_bj(g['date'])}  {team_cn(g['away_abbr'])} {g['away_score']}-{g['home_score']} "
                  f"{team_cn(g['home_abbr'])}  [{st} {g['detail']}]")
    return 0


def cmd_find(args):
    kw = args.keyword.strip()
    try:
        rows = search_players(kw)
    except Exception as e:  # noqa: BLE001
        print("搜索失败:", e)
        return 1
    if not rows:
        print(f"未找到与 “{kw}” 相关的球员（可尝试英文姓氏，如 Curry）")
        return 1
    print(f"与 “{kw}” 相关的球员：")
    for r in rows[:15]:
        print(f"  {(r['cn'] or r['name']):<14} {r['name']:<26} {team_cn(r['team']) or r['team']:<12} id {r['id']}")
    print(f"\n添加示例: python nba_watch.py add \"{rows[0]['name']}\"")
    return 0


def cmd_add(args):
    cfg = load_config()
    name, pid = args.name.strip(), args.id or ""
    rows = search_players(name)
    hit = next((r for r in rows if r["name"].lower() == name.lower()), None)
    if hit is None and re.search(r"[\u4e00-\u9fff]", name) and len(rows) == 1:
        hit = rows[0]  # 用中文名添加且只匹配到一人时，自动采用
    if hit:
        name = hit["name"]
        pid = pid or hit["id"]
    if any(p.get("name", "").lower() == name.lower() or (pid and p.get("id") == pid) for p in cfg["players"]):
        print("已在关注列表中:", name)
        return 0
    entry = {"name": name}
    if pid:
        entry["id"] = pid
    alias = args.alias or (hit and hit["cn"]) or ""
    if alias:
        entry["aliases"] = [alias]
    cfg["players"].append(entry)
    save_config(cfg)
    print(f"✅ 已添加 {alias or name}。当前关注: " + "、".join(p["name"] for p in cfg["players"]))
    return 0


def cmd_test(_args):
    n = Notifier(load_config())
    n.start()
    n.send("🏀 NBA Watch", "示例：东契奇 三分命中 +3\n独行侠 78-75 篮网　Q3 11:24", wait=True)
    return 0


def cmd_replay(args):
    cfg = load_config()
    watchers = load_watchers(cfg)
    if not watchers:
        print("config.json 的 players 为空，没有可回放的球员")
        return 1
    s = fetch_summary(args.game_id)
    g = game_from_summary(args.game_id, s)
    names = build_names(s)
    print(f"=== 回放 {g.title}（{g.detail}）{'—— 只打印不推送' if args.dry_run else '—— 真实推送'}")
    notifier = None if args.dry_run else Notifier(cfg)
    if notifier:
        notifier.start()
    count = 0
    for p in sorted_plays(s):
        if args.limit and count >= args.limit:
            break
        for aid, ev, label in classify(p, names):
            for w in watchers:
                if not w.match(aid, names.get(aid, "")) or ev not in w.events:
                    continue
                if ev == "points" and int(p.get("scoreValue") or 0) < w.min_points:
                    continue
                score, clk = context_of(p, g)
                title, body = f"🏀 {w.display(names.get(aid))} {label}", f"{score}　{clk}\n{p.get('text', '')}"
                count += 1
                print(f"{title} | {body.replace(chr(10), ' / ')}")
                if notifier:
                    notifier.send(title, body)
    print(f"\n共 {count} 条事件。可选事件类型: {EVENTS_HELP}")
    return 0


def cmd_court(args):
    cfg = load_config()
    watchers = load_watchers(cfg)
    if args.game_id:
        pairs = []
        for gid in args.game_id:
            s = fetch_summary(gid)
            pairs.append((game_from_summary(gid, s), s))
    else:
        pairs = []
        for info in fetch_scoreboard(us_dates()[0]):
            if info["state"] == "in":
                s = fetch_summary(info["id"])
                pairs.append((Game(info), s))
        if not pairs:
            print("当前没有正在进行的比赛。可用 games 查看赛程，或 court <比赛ID> 查看指定比赛。")
            return 0
    for g, s in pairs:
        names = build_names(s)
        court = on_court(sorted_plays(s), starters(s))
        print(f"=== {g.title}  {g.detail}  {g.away_score}-{g.home_score}")
        if not any(court.values()):
            print("  （比赛尚未开始或暂无出场数据）")
            continue
        for tid, ids in court.items():
            print(f"  {team_of(s, tid)}: " + "、".join(sorted(names.get(a, a) for a in ids)))
        for w in watchers:
            mine = [a for a in set().union(*court.values()) if w.match(a, names.get(a, ""))]
            print(f"  ⭐ {w.display()} 在场上" if mine else f"  ⏸ {w.display()} 不在场上 / 未上场")
    return 0


def _push_event(notifier, w, aid, ev, label, p, g, names):
    score, clk = context_of(p, g)
    title = f"🏀 {w.display(names.get(aid))} {label}"
    body = f"{score}　{clk}\n{p.get('text', '')}"
    notifier.send(title, body)
    log.info("%s %s | %s %s", w.display(), label, score, clk)


def poll_game(g, watchers, notifier, state):
    s = fetch_summary(g.id)
    names = build_names(s)
    plays = sorted_plays(s)
    g.target_check = time.time()
    g.targets = {aid: w for aid, n in names.items() for w in watchers if w.match(aid, n)}
    g.no_targets = not g.targets
    if g.first:
        g.first = False
        g.seen.update(p["id"] for p in plays)
        if g.no_targets:
            log.info("%s：没有关注球员出场，降低轮询频率", g.title)
        else:
            log.info("开始监控 %s（%s）关注: %s", g.title, g.detail,
                     "、".join(w.display() for w in set(g.targets.values())))
    elif not g.no_targets:
        for p in plays:
            if p["id"] in g.seen:
                continue
            g.seen.add(p["id"])
            for aid, ev, label in classify(p, names):
                w = g.targets.get(aid)
                if not w or ev not in w.events:
                    continue
                if ev == "points" and int(p.get("scoreValue") or 0) < w.min_points:
                    continue
                _push_event(notifier, w, aid, ev, label, p, g, names)
    state[g.id] = sorted(g.seen)
    save_state(state)


def cmd_run(args):
    cfg = load_config()
    load_roster()
    watchers = load_watchers(cfg)
    if not watchers:
        print("请先关注球员：python nba_watch.py add <英文姓名>  （或在 config.json 的 players 中填写）")
        return 1
    team_filter = {t.upper() for t in cfg.get("teams", [])}
    cn_filter = {t for t in cfg.get("teams", []) if not t.isascii()}

    def wanted(g):
        return (not team_filter or g.away_abbr in team_filter or g.home_abbr in team_filter
                or team_cn(g.away_abbr) in cn_filter or team_cn(g.home_abbr) in cn_filter)

    notifier = None if args.dry_run else Notifier(cfg)
    if notifier:
        notifier.start()
    state = load_state()
    games = {}
    last_sb, idle_log = 0, 0
    log.info("NBA Watch 已启动。关注: %s。按 Ctrl+C 退出。", "、".join(w.display() for w in watchers))
    if args.dry_run:
        log.info("（演练模式：只打印不推送）")
    try:
        while True:
            now = time.time()
            if now - last_sb >= cfg["scoreboard_interval"]:
                last_sb = now
                try:
                    load_roster()  # 名单缓存过期时刷新（每 6 小时一次），失败不影响监控
                    ids = set()
                    for d in us_dates():
                        for info in fetch_scoreboard(d):
                            gid = info["id"]
                            ids.add(gid)
                            g = games.get(gid)
                            if g is None:
                                g = games[gid] = Game(info)
                                g.seen = set(state.get(gid, []))
                                log.info("赛程: %s  %s %s-%s %s  [%s %s]", fmt_bj(g.date), team_cn(g.away_abbr),
                                         g.away_score, g.home_score, team_cn(g.home_abbr), g.state, g.detail)
                            old = g.state
                            g.__dict__.update(info)
                            if old != g.state and g.state == "in" and cfg.get("notify_game_start") and wanted(g) and notifier:
                                notifier.send("🏀 比赛开始", f"{g.title}\n{g.away_name} @ {g.home_name}")
                            if old == "in" and g.state == "post" and cfg.get("notify_game_end") and wanted(g) and notifier:
                                notifier.send("🏁 比赛结束", f"{g.title}  {g.away_score}-{g.home_score}")
                    state = {k: v for k, v in state.items() if k in ids}
                except Exception as e:  # noqa: BLE001
                    log.warning("赛程获取失败: %s", e)
            live = False
            for g in list(games.values()):
                if g.state != "in" or not wanted(g):
                    continue
                live = True
                if g.no_targets and now - g.target_check < 300:
                    continue
                if now - g.last_poll < cfg["poll_interval"]:
                    continue
                g.last_poll = now
                try:
                    poll_game(g, watchers, notifier, state)
                except Exception as e:  # noqa: BLE001
                    log.warning("%s 数据获取失败: %s", g.title, e)
            if not live and now - idle_log > 600:
                idle_log = now
                upcoming = [g for g in games.values() if g.state == "pre" and wanted(g)]
                if upcoming:
                    nxt = min(upcoming, key=lambda x: x.date)
                    log.info("暂无进行中的比赛，下一场: %s %s", fmt_bj(nxt.date), nxt.title)
                else:
                    log.info("暂无进行中的比赛")
            time.sleep(2)
    except KeyboardInterrupt:
        log.info("已停止监控")


def main():
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8", errors="replace")
        except Exception:  # noqa: BLE001
            pass
    parser = argparse.ArgumentParser(description="NBA 球员事件监控推送")
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("check", help="检查网络并弹出测试通知").set_defaults(func=cmd_check)
    p = sub.add_parser("games", help="列出比赛")
    p.add_argument("--date", help="美国比赛日 YYYY-MM-DD，默认今天")
    p.set_defaults(func=cmd_games)
    p = sub.add_parser("find", help="搜索球员")
    p.add_argument("keyword")
    p.set_defaults(func=cmd_find)
    p = sub.add_parser("add", help="添加关注球员")
    p.add_argument("name", help="ESPN 英文全名，如 \"Luka Doncic\"")
    p.add_argument("--alias", help="显示用的别名，如 东契奇（不填则自动用中文名）")
    p.add_argument("--id", help="ESPN 球员 ID（不填则按姓名自动查）")
    p.set_defaults(func=cmd_add)
    sub.add_parser("test", help="发送示例通知").set_defaults(func=cmd_test)
    p = sub.add_parser("court", help="查看场上球员")
    p.add_argument("game_id", nargs="*", help="比赛ID，省略则显示进行中的比赛")
    p.set_defaults(func=cmd_court)
    p = sub.add_parser("replay", help="回放一场比赛的球员事件")
    p.add_argument("game_id")
    p.add_argument("--dry-run", action="store_true", help="只打印不推送")
    p.add_argument("--limit", type=int, default=0, help="最多处理多少条事件（真实推送时建议限定）")
    p.set_defaults(func=cmd_replay)
    p = sub.add_parser("run", help="开始监控")
    p.add_argument("--dry-run", action="store_true", help="只打印不推送")
    p.set_defaults(func=cmd_run)
    args = parser.parse_args()
    setup_logging()
    try:
        return args.func(args)
    except KeyboardInterrupt:
        print()
        return 130


if __name__ == "__main__":
    sys.exit(main())
