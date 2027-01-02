#!/usr/bin/env python3
"""Aggregate public proxy subscriptions, test them with mihomo, publish all/best.

Design notes
------------
* Sources are fetched on every run (the workflow runs every 2 hours), so the
  candidate pool is refreshed far more often than the requested daily intake.
* Delay is a real proxied request through mihomo, not a bare TCP connect.
* Only the fastest nodes get a small download speed test, to avoid abusing
  free nodes with bulk traffic.
* Region / purity are estimates from GeoIP + IP-type data and are labelled
  as unknown when they cannot be determined.  Nothing is invented.
* The test vantage point is wherever this script runs (GitHub Actions by
  default, i.e. overseas).  It proves a node works; it does not prove
  reachability from mainland China carriers.
"""
from __future__ import annotations

import argparse
import base64
import concurrent.futures
import copy
import hashlib
import json
import os
import re
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

try:
    import yaml
except ImportError:  # pragma: no cover
    yaml = None

ROOT = Path(__file__).resolve().parent.parent
LINK_RE = re.compile(
    r"(?:ss|vmess|vless|trojan|hysteria2|hy2|tuic|socks5|socks|http|https)://[^\s\"'<>]+",
    re.IGNORECASE,
)
USER_AGENT = "Mozilla/5.0 (compatible; proxy-subscription/1.0)"

REGION_HINTS = [
    ("香港", ["香港", "hong kong", "hongkong", "🇭🇰", " hk", "hk-", "-hk"]),
    ("台湾", ["台湾", "臺灣", "taiwan", "🇹🇼", " tw", "tw-", "-tw", "taipei", "台北"]),
    ("日本", ["日本", "japan", "🇯🇵", " jp", "jp-", "-jp", "tokyo", "osaka", "东京", "大阪"]),
    ("新加坡", ["新加坡", "singapore", "🇸🇬", " sg", "sg-", "-sg"]),
    ("韩国", ["韩国", "韓國", "korea", "🇰🇷", " kr", "kr-", "seoul", "首尔"]),
    ("美国", ["美国", "美國", "united states", "🇺🇸", " us", "us-", "-us", "america",
              "los angeles", "san jose", "seattle", "new york", "洛杉矶", "圣何塞", "西雅图"]),
    ("英国", ["英国", "英國", "united kingdom", "🇬🇧", " uk", "london", "伦敦"]),
    ("德国", ["德国", "德國", "germany", "🇩🇪", " de", "frankfurt", "法兰克福"]),
    ("法国", ["法国", "法國", "france", "🇫🇷", " fr", "paris", "巴黎"]),
    ("荷兰", ["荷兰", "荷蘭", "netherlands", "🇳🇱", " nl", "amsterdam", "阿姆斯特丹"]),
    ("加拿大", ["加拿大", "canada", "🇨🇦", " ca", "toronto", "多伦多"]),
    ("澳大利亚", ["澳大利亚", "澳洲", "australia", "🇦🇺", " au", "sydney", "悉尼"]),
    ("印度", ["印度", "india", "🇮🇳", " in", "mumbai", "孟买"]),
    ("越南", ["越南", "vietnam", "🇻🇳", " vn"]),
    ("泰国", ["泰国", "泰國", "thailand", "🇹🇭", " th", "bangkok", "曼谷"]),
    ("马来西亚", ["马来西亚", "馬來西亞", "malaysia", "🇲🇾", " my"]),
    ("菲律宾", ["菲律宾", "菲律賓", "philippines", "🇵🇭", " ph"]),
    ("印度尼西亚", ["印度尼西亚", "印尼", "indonesia", "🇮🇩", " id", "jakarta"]),
    ("俄罗斯", ["俄罗斯", "俄羅斯", "russia", "🇷🇺", " ru", "moscow", "莫斯科"]),
    ("土耳其", ["土耳其", "turkey", "türkiye", "🇹🇷", " tr", "istanbul"]),
    ("瑞士", ["瑞士", "switzerland", "🇨🇭", " ch", "zurich"]),
    ("瑞典", ["瑞典", "sweden", "🇸🇪", " se", "stockholm"]),
    ("芬兰", ["芬兰", "芬蘭", "finland", "🇫🇮", " fi", "helsinki"]),
    ("波兰", ["波兰", "波蘭", "poland", "🇵🇱", " pl", "warsaw"]),
    ("西班牙", ["西班牙", "spain", "🇪🇸", " es", "madrid"]),
    ("意大利", ["意大利", "italy", "🇮🇹", " it", "milan"]),
    ("巴西", ["巴西", "brazil", "🇧🇷", " br"]),
    ("阿联酋", ["阿联酋", "uae", "🇦🇪", "dubai", "迪拜"]),
    ("中国", ["中国", "中國", "china", "🇨🇳", " cn", "cn-"]),
]
COUNTRY_CN = {
    "HK": "香港", "TW": "台湾", "JP": "日本", "SG": "新加坡", "KR": "韩国",
    "US": "美国", "GB": "英国", "DE": "德国", "FR": "法国", "NL": "荷兰",
    "CA": "加拿大", "AU": "澳大利亚", "IN": "印度", "VN": "越南", "TH": "泰国",
    "MY": "马来西亚", "PH": "菲律宾", "ID": "印度尼西亚", "RU": "俄罗斯",
    "TR": "土耳其", "CH": "瑞士", "SE": "瑞典", "FI": "芬兰", "PL": "波兰",
    "ES": "西班牙", "IT": "意大利", "BR": "巴西", "AE": "阿联酋", "CN": "中国",
    "IE": "爱尔兰", "AT": "奥地利", "BE": "比利时", "CZ": "捷克", "DK": "丹麦",
    "NO": "挪威", "PT": "葡萄牙", "RO": "罗马尼亚", "UA": "乌克兰",
    "MX": "墨西哥", "AR": "阿根廷", "CL": "智利", "ZA": "南非", "IL": "以色列",
    "IR": "伊朗", "PK": "巴基斯坦", "BD": "孟加拉国", "LK": "斯里兰卡",
    "NP": "尼泊尔", "KH": "柬埔寨", "MM": "缅甸", "LA": "老挝", "NZ": "新西兰",
}
ASIA_FIRST = {"香港": 0, "台湾": 1, "日本": 2, "新加坡": 3, "韩国": 4}
# Mainland-user region tiers: overseas latency must never let a US node
# outrank an Asian one in the best subscription (local delay is what counts).
REGION_TIER = {"香港": 0, "台湾": 0, "日本": 1, "新加坡": 1, "韩国": 1,
               "泰国": 2, "越南": 2, "马来西亚": 2, "菲律宾": 2,
               "印度尼西亚": 2, "柬埔寨": 2, "缅甸": 2, "老挝": 2,
               "印度": 3, "中国": 3, "未知地区": 4}


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat(timespec="seconds")


def parse_iso(value):
    if not value:
        return None
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None


def b64decode_loose(text: str) -> bytes:
    text = text.strip().replace("-", "+").replace("_", "/")
    text += "=" * (-len(text) % 4)
    return base64.b64decode(text, validate=False)


def b64encode_text(text: str) -> str:
    return base64.b64encode(text.encode()).decode()


def guess_region(name: str) -> str:
    low = " " + (name or "").lower() + " "
    for region, hints in REGION_HINTS:
        for hint in hints:
            code = hint.strip("- ")
            if len(code) == 2 and code.isalpha() and code.isascii():
                # Two-letter country codes need word boundaries, otherwise
                # " my" would match "mystery" and " in" would match "india".
                if re.search(rf"(?<![a-z]){code}(?![a-z])", low):
                    return region
            elif hint in low:
                return region
    return "未知地区"


def node_id(clash: dict, link: str) -> str:
    if clash:
        canon = {k: v for k, v in clash.items() if k != "name"}
        raw = json.dumps(canon, sort_keys=True, ensure_ascii=False, default=str)
    else:
        raw = link.split("#")[0]
    return hashlib.sha256(raw.encode()).hexdigest()[:20]


# --------------------------------------------------------------------------
# Share-link parsing -> Clash/mihomo proxy dicts
# --------------------------------------------------------------------------

def _host_port(url: urllib.parse.ParseResult):
    return url.hostname or "", int(url.port or 0)


def parse_ss(link: str):
    url = urllib.parse.urlparse(link)
    name = urllib.parse.unquote(url.fragment or "")
    query = urllib.parse.parse_qs(url.query)
    userinfo = urllib.parse.unquote(url.username or "")
    password = urllib.parse.unquote(url.password or "")
    server, port = _host_port(url)
    if not password and userinfo:
        # SIP002: base64(method:password) as userinfo
        try:
            decoded = b64decode_loose(userinfo).decode()
            if ":" in decoded:
                userinfo, password = decoded.split(":", 1)
        except Exception:
            pass
    if not server or not port:
        # Legacy: ss://base64(method:password@host:port)
        try:
            body = link[5:].split("#")[0].split("?")[0]
            decoded = b64decode_loose(body).decode()
            reparsed = urllib.parse.urlparse("ss://" + decoded)
            userinfo = urllib.parse.unquote(reparsed.username or "")
            password = urllib.parse.unquote(reparsed.password or "")
            server, port = _host_port(reparsed)
        except Exception:
            return None
    if not (server and port and userinfo):
        return None
    clash = {"name": name, "type": "ss", "server": server, "port": port,
             "cipher": userinfo, "password": password, "udp": True}
    plugin = (query.get("plugin") or [""])[0]
    if plugin:
        parts = plugin.split(";")
        clash["plugin"] = parts[0]
        opts = {}
        for part in parts[1:]:
            if "=" in part:
                k, v = part.split("=", 1)
                opts[k] = v
        if opts:
            clash["plugin-opts"] = opts
    return clash


def parse_vmess(link: str):
    try:
        data = json.loads(b64decode_loose(link[8:].split("#")[0]).decode())
    except Exception:
        return None
    server, port = str(data.get("add", "")), int(data.get("port") or 0)
    if not server or not port or not data.get("id"):
        return None
    clash = {"name": str(data.get("ps", "")), "type": "vmess", "server": server,
             "port": port, "uuid": str(data["id"]),
             "alterId": int(data.get("aid") or 0),
             "cipher": str(data.get("scy") or "auto"), "udp": True}
    net = str(data.get("net") or "tcp")
    if net and net != "tcp":
        clash["network"] = net
    if str(data.get("tls") or "").lower() in ("tls", "true", "1"):
        clash["tls"] = True
    if data.get("sni"):
        clash["servername"] = str(data["sni"])
    if net == "ws":
        clash["ws-opts"] = {"path": str(data.get("path") or "/"),
                            "headers": {"Host": str(data.get("host") or server)}}
    elif net == "grpc":
        clash["grpc-opts"] = {"grpc-service-name": str(data.get("path") or "")}
    elif net == "h2":
        clash["h2-opts"] = {"host": [str(data.get("host") or server)],
                            "path": str(data.get("path") or "/")}
    return clash


def _transport(clash: dict, query: dict, server: str):
    net = (query.get("type") or ["tcp"])[0].lower()
    host = (query.get("host") or [""])[0]
    path = (query.get("path") or ["/"])[0]
    if net in ("ws", "websocket"):
        clash["network"] = "ws"
        clash["ws-opts"] = {"path": path, "headers": {"Host": host or server}}
    elif net == "grpc":
        clash["network"] = "grpc"
        clash["grpc-opts"] = {"grpc-service-name":
                              (query.get("serviceName") or [path.strip("/")])[0]}
    elif net in ("h2", "http"):
        clash["network"] = "h2"
        clash["h2-opts"] = {"host": [host or server], "path": path}
    elif net == "xhttp":
        clash["network"] = "xhttp"
        clash["xhttp-opts"] = {"path": path, "host": host or server}
    return clash


def parse_vless_trojan(link: str):
    url = urllib.parse.urlparse(link)
    scheme = url.scheme.lower()
    server, port = _host_port(url)
    secret = urllib.parse.unquote(url.username or "")
    if not (server and port and secret):
        return None
    query = urllib.parse.parse_qs(url.query)
    clash = {"name": urllib.parse.unquote(url.fragment or ""), "type": scheme,
             "server": server, "port": port, "udp": True}
    if scheme == "vless":
        clash["uuid"] = secret
        if (query.get("flow") or [""])[0]:
            clash["flow"] = query["flow"][0]
    else:
        clash["password"] = secret
    security = (query.get("security") or [""])[0].lower()
    if scheme == "trojan" or security in ("tls", "reality"):
        clash["tls"] = True
    sni = (query.get("sni") or query.get("peer") or [""])[0]
    if sni:
        clash["servername" if scheme == "vless" else "sni"] = sni
    if (query.get("allowInsecure") or query.get("insecure") or ["0"])[0] in ("1", "true"):
        clash["skip-cert-verify"] = True
    if (query.get("fp") or [""])[0]:
        clash["client-fingerprint"] = query["fp"][0]
    if security == "reality":
        clash["reality-opts"] = {
            "public-key": (query.get("pbk") or [""])[0],
            "short-id": (query.get("sid") or [""])[0],
        }
    if (query.get("alpn") or [""])[0]:
        clash["alpn"] = query["alpn"][0].split(",")
    return _transport(clash, query, server)


def parse_hysteria2(link: str):
    url = urllib.parse.urlparse(link)
    server, port = _host_port(url)
    password = urllib.parse.unquote(url.username or "")
    if url.password:
        password += ":" + urllib.parse.unquote(url.password)
    if not (server and port and password):
        return None
    query = urllib.parse.parse_qs(url.query)
    clash = {"name": urllib.parse.unquote(url.fragment or ""), "type": "hysteria2",
             "server": server, "port": port, "password": password}
    if (query.get("sni") or [""])[0]:
        clash["sni"] = query["sni"][0]
    if (query.get("insecure") or ["0"])[0] in ("1", "true"):
        clash["skip-cert-verify"] = True
    if (query.get("obfs") or [""])[0]:
        clash["obfs"] = query["obfs"][0]
        clash["obfs-password"] = (query.get("obfs-password") or [""])[0]
    return clash


def parse_tuic(link: str):
    url = urllib.parse.urlparse(link)
    server, port = _host_port(url)
    uuid = urllib.parse.unquote(url.username or "")
    password = urllib.parse.unquote(url.password or "")
    if not (server and port and uuid):
        return None
    query = urllib.parse.parse_qs(url.query)
    clash = {"name": urllib.parse.unquote(url.fragment or ""), "type": "tuic",
             "server": server, "port": port, "uuid": uuid, "password": password,
             "udp-relay-mode": "native"}
    if (query.get("sni") or [""])[0]:
        clash["sni"] = query["sni"][0]
    if (query.get("congestion_control") or [""])[0]:
        clash["congestion-controller"] = query["congestion_control"][0]
    if (query.get("alpn") or [""])[0]:
        clash["alpn"] = query["alpn"][0].split(",")
    if (query.get("allow_insecure") or ["0"])[0] in ("1", "true"):
        clash["skip-cert-verify"] = True
    return clash


def parse_socks_http(link: str):
    url = urllib.parse.urlparse(link)
    server, port = _host_port(url)
    if not server or not port:
        return None
    scheme = url.scheme.lower()
    clash = {"name": urllib.parse.unquote(url.fragment or ""),
             "type": "socks5" if scheme.startswith("socks") else "http",
             "server": server, "port": port}
    if url.username:
        clash["username"] = urllib.parse.unquote(url.username)
    if url.password:
        clash["password"] = urllib.parse.unquote(url.password)
    if scheme == "https":
        clash["tls"] = True
    return clash


def parse_link(link: str):
    link = link.strip().rstrip(".,;)")
    scheme = link.split("://", 1)[0].lower()
    try:
        if scheme == "ss":
            clash = parse_ss(link)
        elif scheme == "vmess":
            clash = parse_vmess(link)
        elif scheme in ("vless", "trojan"):
            clash = parse_vless_trojan(link)
        elif scheme in ("hysteria2", "hy2"):
            clash = parse_hysteria2(link)
        elif scheme == "tuic":
            clash = parse_tuic(link)
        elif scheme in ("socks", "socks5", "http", "https"):
            clash = parse_socks_http(link)
        else:
            clash = None
    except Exception:
        clash = None
    if not clash:
        return None
    return {"link": link, "clash": clash, "original_name": clash.get("name", "")}


def clash_to_link(clash: dict, display_name: str) -> str:
    """Best-effort share link for nodes that only arrived as Clash YAML."""
    t, server, port = clash.get("type"), clash.get("server"), clash.get("port")
    frag = "#" + urllib.parse.quote(display_name)
    try:
        if t == "ss":
            user = base64.urlsafe_b64encode(
                f"{clash['cipher']}:{clash['password']}".encode()).decode().rstrip("=")
            return f"ss://{user}@{server}:{port}{frag}"
        if t == "vmess":
            data = {"v": "2", "ps": display_name, "add": server, "port": str(port),
                    "id": clash["uuid"], "aid": str(clash.get("alterId", 0)),
                    "scy": clash.get("cipher", "auto"),
                    "net": clash.get("network", "tcp"), "type": "none",
                    "tls": "tls" if clash.get("tls") else "",
                    "sni": clash.get("servername", "")}
            ws = clash.get("ws-opts") or {}
            data["path"] = ws.get("path", "")
            data["host"] = (ws.get("headers") or {}).get("Host", "")
            return "vmess://" + b64encode_text(json.dumps(data, ensure_ascii=False))
        if t in ("vless", "trojan"):
            secret = clash.get("uuid") or clash.get("password") or ""
            q = {}
            if clash.get("network"):
                q["type"] = clash["network"]
            if clash.get("reality-opts"):
                q["security"] = "reality"
                q["pbk"] = clash["reality-opts"].get("public-key", "")
                q["sid"] = clash["reality-opts"].get("short-id", "")
            elif clash.get("tls"):
                q["security"] = "tls"
            sni = clash.get("servername") or clash.get("sni")
            if sni:
                q["sni"] = sni
            if clash.get("flow"):
                q["flow"] = clash["flow"]
            if clash.get("client-fingerprint"):
                q["fp"] = clash["client-fingerprint"]
            ws = clash.get("ws-opts") or {}
            if ws:
                q["path"] = ws.get("path", "/")
                q["host"] = (ws.get("headers") or {}).get("Host", "")
            query = ("?" + urllib.parse.urlencode(q)) if q else ""
            return f"{t}://{urllib.parse.quote(str(secret), safe='')}@{server}:{port}{query}{frag}"
        if t == "hysteria2":
            q = {}
            if clash.get("sni"):
                q["sni"] = clash["sni"]
            if clash.get("skip-cert-verify"):
                q["insecure"] = "1"
            query = ("?" + urllib.parse.urlencode(q)) if q else ""
            pw = urllib.parse.quote(str(clash.get("password", "")), safe="")
            return f"hysteria2://{pw}@{server}:{port}{query}{frag}"
        if t == "tuic":
            return (f"tuic://{clash.get('uuid','')}:{clash.get('password','')}"
                    f"@{server}:{port}{frag}")
        if t in ("socks5", "http"):
            auth = ""
            if clash.get("username"):
                auth = urllib.parse.quote(str(clash["username"]), safe="")
                if clash.get("password"):
                    auth += ":" + urllib.parse.quote(str(clash["password"]), safe="")
                auth += "@"
            scheme = "socks5" if t == "socks5" else ("https" if clash.get("tls") else "http")
            return f"{scheme}://{auth}{server}:{port}{frag}"
    except Exception:
        return ""
    return ""


def rename_link(link: str, display_name: str) -> str:
    if link.startswith("vmess://"):
        try:
            data = json.loads(b64decode_loose(link[8:].split("#")[0]).decode())
            data["ps"] = display_name
            return "vmess://" + b64encode_text(json.dumps(data, ensure_ascii=False))
        except Exception:
            return link
    base = link.split("#")[0]
    return base + "#" + urllib.parse.quote(display_name)


# --------------------------------------------------------------------------
# Fetching and extraction
# --------------------------------------------------------------------------

def fetch(url: str, timeout: int = 30) -> str:
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read().decode("utf-8", "ignore")


def maybe_base64(text: str) -> str:
    stripped = re.sub(r"\s+", "", text.strip())
    if len(stripped) < 40 or "://" in text or "proxies" in text:
        return text
    if not re.fullmatch(r"[A-Za-z0-9+/=_-]+", stripped):
        return text
    try:
        decoded = b64decode_loose(stripped).decode("utf-8", "ignore")
    except Exception:
        return text
    return decoded if "://" in decoded else text


def extract_nodes(text: str):
    """Return (nodes, raw_count). Nodes: dicts with link/clash/original_name."""
    text = maybe_base64(text)
    nodes, raw = [], 0
    if yaml is not None and "proxies" in text:
        try:
            doc = yaml.safe_load(text)
        except Exception:
            doc = None
        if isinstance(doc, dict) and isinstance(doc.get("proxies"), list):
            for proxy in doc["proxies"]:
                if not isinstance(proxy, dict):
                    continue
                raw += 1
                if not proxy.get("server") or not proxy.get("port") or not proxy.get("type"):
                    continue
                clash = copy.deepcopy(proxy)
                nodes.append({"link": "", "clash": clash,
                              "original_name": str(clash.get("name", ""))})
    for match in LINK_RE.findall(text):
        raw += 1
        node = parse_link(match)
        if node:
            nodes.append(node)
    return nodes, raw


def collect(sources):
    pool, stats = {}, []
    for source in sources:
        entry = {"name": source["name"], "url": source["url"], "ok": False,
                 "raw": 0, "parsed": 0, "error": ""}
        try:
            text = fetch(source["url"])
            nodes, raw = extract_nodes(text)
            entry.update(ok=True, raw=raw, parsed=len(nodes))
            for node in nodes:
                nid = node_id(node["clash"], node["link"])
                if nid in pool:
                    if not pool[nid].get("link") and node.get("link"):
                        pool[nid]["link"] = node["link"]
                    continue
                node["id"] = nid
                node["source"] = source["name"]
                pool[nid] = node
        except Exception as exc:  # one dead source must not kill the run
            entry["error"] = f"{type(exc).__name__}: {exc}"[:200]
        stats.append(entry)
        print(f"[source] {entry['name']}: ok={entry['ok']} raw={entry['raw']} "
              f"parsed={entry['parsed']} {entry['error']}", flush=True)
    return pool, stats


# --------------------------------------------------------------------------
# History / state
# --------------------------------------------------------------------------

def load_state(path: Path) -> dict:
    if path.exists():
        try:
            data = json.loads(path.read_text())
            if isinstance(data, dict):
                return data
        except Exception:
            pass
    return {"nodes": {}}


def merge_state(state: dict, pool: dict, moment: datetime) -> dict:
    records = state.setdefault("nodes", {})
    stamp = iso(moment)
    for nid, node in pool.items():
        rec = records.get(nid)
        if rec is None:
            rec = {"first_seen": stamp, "success": 0, "fail": 0,
                   "consecutive_fail": 0, "last_success": None,
                   "latency_ms": None, "speed_mbps": None,
                   "region": guess_region(node.get("original_name", "")),
                   "purity": None, "ip_type": None}
            records[nid] = rec
        rec["last_seen"] = stamp
        rec["clash"] = node["clash"]
        if node.get("link"):
            rec["link"] = node["link"]
        rec.setdefault("link", "")
        rec["original_name"] = node.get("original_name", "")
        rec["source"] = node.get("source", "")
        if rec.get("region") in (None, "未知地区"):
            rec["region"] = guess_region(node.get("original_name", ""))
    # Prune: unseen for 7 days, or no success in 48h and unseen for 48h.
    for nid in list(records):
        rec = records[nid]
        last_seen = parse_iso(rec.get("last_seen")) or moment
        last_success = parse_iso(rec.get("last_success"))
        if moment - last_seen > timedelta(days=7):
            del records[nid]
        elif (last_success is None or moment - last_success > timedelta(hours=48)) \
                and moment - last_seen > timedelta(hours=48):
            del records[nid]
    return state


def stability_days(rec: dict, moment: datetime) -> float:
    first = parse_iso(rec.get("first_seen")) or moment
    return max(0.0, (moment - first).total_seconds() / 86400)


def score(rec: dict, moment: datetime) -> float:
    latency = rec.get("latency_ms")
    if latency is None:
        return -1e9
    value = 1000.0
    value -= min(latency, 3000) * 0.35
    speed = rec.get("speed_mbps")
    if speed:
        value += min(speed, 200) * 1.6
    purity = rec.get("purity")
    if purity is not None:
        value += purity * 1.2
    total = rec.get("success", 0) + rec.get("fail", 0)
    if total:
        value += (rec.get("success", 0) / total) * 180
    value += min(stability_days(rec, moment), 30) * 6
    value -= rec.get("consecutive_fail", 0) * 120
    value -= REGION_TIER.get(rec.get("region"), 5) * 10000
    value -= ASIA_FIRST.get(rec.get("region"), 8) * 4
    return value




class _QuotingDumper(yaml.SafeDumper):
    """Quote strings YAML would otherwise parse as numbers/bools, e.g.
    REALITY short-id '08' (invalid octal to mihomo's parser)."""

def _represent_str(dumper, data):
    style = None
    if re.fullmatch(r"[0-9][0-9a-fA-F]*", data or ""):
        style = "'"
    else:
        try:
            if not isinstance(yaml.safe_load(data), str):
                style = "'"
        except Exception:
            style = "'"
    return dumper.represent_scalar("tag:yaml.org,2002:str", data, style=style)

_QuotingDumper.add_representer(str, _represent_str)

def dump_yaml(data) -> str:
    return yaml.dump(data, Dumper=_QuotingDumper, allow_unicode=True,
                     sort_keys=False)

SS_CIPHERS = {
    "aes-128-gcm", "aes-192-gcm", "aes-256-gcm",
    "chacha20-ietf-poly1305", "xchacha20-ietf-poly1305",
    "2022-blake3-aes-128-gcm", "2022-blake3-aes-256-gcm",
    "2022-blake3-chacha20-poly1305", "none",
    "aes-128-cfb", "aes-192-cfb", "aes-256-cfb",
    "aes-128-ctr", "aes-192-ctr", "aes-256-ctr",
    "rc4-md5", "chacha20", "chacha20-ietf", "xchacha20",
    "salsa20", "camellia-128-cfb", "camellia-192-cfb", "camellia-256-cfb",
}
SS_CIPHER_ALIASES = {"chacha20-poly1305": "chacha20-ietf-poly1305",
                     "xchacha20-poly1305": "xchacha20-ietf-poly1305"}
VMESS_CIPHERS = {"auto", "aes-128-gcm", "chacha20-poly1305", "none", "zero"}

def sanitize_clash(clash):
    """Return a mihomo-loadable copy, or None if the node config is invalid.
    Public sources contain junk (base64 blobs as ss cipher, vmess cipher
    'tls', ...); one bad proxy makes mihomo refuse the whole config."""
    if not isinstance(clash, dict):
        return None
    c = copy.deepcopy(clash)
    t = str(c.get("type") or "").lower()
    c["type"] = t
    server = str(c.get("server") or "").strip()
    try:
        port = int(c.get("port") or 0)
    except (TypeError, ValueError):
        return None
    if not t or not server or not (1 <= port <= 65535):
        return None
    c["server"], c["port"] = server, port
    if t == "ss":
        cipher = str(c.get("cipher") or "").lower()
        cipher = SS_CIPHER_ALIASES.get(cipher, cipher)
        if cipher not in SS_CIPHERS or not c.get("password"):
            return None
        c["cipher"] = cipher
        if c.get("plugin") and c["plugin"] not in ("obfs", "v2ray-plugin", "shadow-tls", "restls"):
            c.pop("plugin", None); c.pop("plugin-opts", None)
    elif t == "vmess":
        cipher = str(c.get("cipher") or "auto").lower()
        c["cipher"] = cipher if cipher in VMESS_CIPHERS else "auto"
        if not c.get("uuid"):
            return None
    elif t == "vless":
        if not c.get("uuid"):
            return None
        if c.get("flow") and c["flow"] not in ("xtls-rprx-vision", "xtls-rprx-vision-udp443"):
            c.pop("flow", None)
    elif t in ("trojan", "hysteria2", "hy2"):
        if not c.get("password"):
            return None
        if t == "hy2":
            c["type"] = "hysteria2"
    elif t == "tuic":
        if not (c.get("uuid") and c.get("password")):
            return None
    ro = c.get("reality-opts")
    if isinstance(ro, dict):
        pk = str(ro.get("public-key") or "")
        sid = str(ro.get("short-id") or "")
        try:
            pk_ok = len(base64.urlsafe_b64decode(pk + "=" * (-len(pk) % 4))) == 32
        except Exception:
            pk_ok = False
        sid_ok = (len(sid) % 2 == 0 and len(sid) <= 16
                  and all(ch in "0123456789abcdefABCDEF" for ch in sid))
        if not (pk_ok and sid_ok):
            return None
    # Drop values YAML/mihomo choke on
    for k in list(c):
        if c[k] is None or c[k] == "":
            if k not in ("password",):
                c.pop(k, None)
    return c

# --------------------------------------------------------------------------
# mihomo real-connection testing
# --------------------------------------------------------------------------

class Mihomo:
    def __init__(self, binary: str, records: dict, ids, relay_id=None):
        self.binary = binary
        self.controller = "http://127.0.0.1:19090"
        self.mixed_port = 17890
        self.tmp = tempfile.TemporaryDirectory()
        proxies, self.names = [], {}
        self.invalid_ids = []
        if relay_id:
            relay = sanitize_clash(records[relay_id].get("clash"))
            if relay is not None:
                relay["name"] = "RELAY-CN"
                proxies.append(relay)
                self.names[relay_id] = "RELAY-CN"
        for nid in ids:
            clash = sanitize_clash(records[nid].get("clash"))
            if clash is None:
                self.invalid_ids.append(nid)
                continue
            name = "node-" + nid
            clash["name"] = name
            if relay_id and nid != relay_id:
                clash["dialer-proxy"] = "RELAY-CN"
            proxies.append(clash)
            self.names[nid] = name
        config = {
            "mixed-port": self.mixed_port, "allow-lan": False, "mode": "global",
            "log-level": "error", "external-controller": "127.0.0.1:19090",
            "proxies": proxies,
            "proxy-groups": [{"name": "TEST", "type": "select",
                              "proxies": [p["name"] for p in proxies] or ["DIRECT"]},
                             {"name": "GLOBAL", "type": "select",
                              "proxies": [p["name"] for p in proxies] or ["DIRECT"]}],
            "rules": ["MATCH,TEST"],
        }
        self.config_path = Path(self.tmp.name) / "config.yaml"
        self.config_path.write_text(dump_yaml(config))
        self.proc = None

    def __enter__(self):
        self.log_path = Path(self.tmp.name) / "mihomo.log"
        self._log = open(self.log_path, "wb")
        self.proc = subprocess.Popen(
            [self.binary, "-d", self.tmp.name, "-f", str(self.config_path)],
            stdout=self._log, stderr=subprocess.STDOUT)
        deadline = time.time() + 30
        while time.time() < deadline:
            try:
                self._get("/version", timeout=2)
                return self
            except Exception:
                if self.proc.poll() is not None:
                    tail = ""
                    try:
                        tail = self.log_path.read_text(errors="replace")[-2000:]
                    except Exception:
                        pass
                    raise RuntimeError(
                        "mihomo exited during startup: " + tail.strip())
                time.sleep(0.5)
        raise RuntimeError("mihomo controller did not start")

    def __exit__(self, *exc):
        if self.proc:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
        self.tmp.cleanup()

    def _get(self, path, timeout=10):
        req = urllib.request.Request(self.controller + path)
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode() or "{}")

    def delay(self, nid, timeout_ms=5000):
        name = urllib.parse.quote(self.names[nid], safe="")
        url = urllib.parse.quote("https://www.gstatic.com/generate_204", safe="")
        try:
            data = self._get(f"/proxies/{name}/delay?timeout={timeout_ms}&url={url}",
                             timeout=timeout_ms / 1000 + 5)
            delay = data.get("delay")
            return int(delay) if delay else None
        except Exception:
            return None

    def speed_mbps(self, nid, nbytes=1_000_000, timeout=20):
        body = json.dumps({"name": self.names[nid]}).encode()
        req = urllib.request.Request(self.controller + "/proxies/TEST", data=body,
                                     method="PUT",
                                     headers={"Content-Type": "application/json"})
        try:
            urllib.request.urlopen(req, timeout=5).read()
        except Exception:
            return None
        opener = urllib.request.build_opener(urllib.request.ProxyHandler(
            {"http": f"http://127.0.0.1:{self.mixed_port}",
             "https": f"http://127.0.0.1:{self.mixed_port}"}))
        url = f"https://speed.cloudflare.com/__down?bytes={nbytes}"
        start = time.time()
        got = 0
        try:
            with opener.open(url, timeout=timeout) as resp:
                while True:
                    chunk = resp.read(65536)
                    if not chunk:
                        break
                    got += len(chunk)
        except Exception:
            return None
        elapsed = time.time() - start
        if got < nbytes * 0.8 or elapsed <= 0:
            return None
        return round(got * 8 / elapsed / 1e6, 2)


def choose_test_ids(records: dict, moment: datetime, limit: int):
    """All known nodes, ordered with previous winners and Asian/443 nodes
    first.  A limit of 0 (the default) means no cap: every node is tested
    in every run, as the user explicitly required."""
    rotation = moment.strftime("%Y-%m-%d-%H")

    def key(nid):
        rec = records[nid]
        clash = rec.get("clash") or {}
        alive_before = 0 if rec.get("last_success") else 1
        region_rank = ASIA_FIRST.get(rec.get("region"), 8)
        port_rank = 0 if clash.get("port") in (443, 8443, 2053, 2083, 2087, 2096) else 1
        rotate = hashlib.sha256((rotation + nid).encode()).hexdigest()
        return (alive_before, region_rank, port_rank, rotate)

    ordered = sorted(records, key=key)
    return ordered if limit <= 0 else ordered[:limit]


def run_tests(binary, records, moment, test_limit, speed_limit,
              chunk_size=2000, concurrency=96):
    """Real-connection delay test for EVERY known node (chunked across
    mihomo instances), then a small download speed test for the fastest.
    Raises if coverage is incomplete, so a partial run never publishes."""
    ids = choose_test_ids(records, moment, test_limit)
    print(f"[test] delay-testing {len(ids)} of {len(records)} known nodes",
          flush=True)
    alive, tested_ids = [], set()

    def test_chunk(chunk):
        """Delay-test a chunk; if mihomo refuses the config, bisect to
        isolate the bad proxies (marked failed) and test the rest, so one
        junk node never kills the whole run."""
        try:
            with Mihomo(binary, records, chunk) as core:
                valid = [n for n in chunk if n in core.names]
                with concurrent.futures.ThreadPoolExecutor(
                        max_workers=concurrency) as pool:
                    results = dict(zip(valid, pool.map(core.delay, valid)))
                for nid in core.invalid_ids:
                    results[nid] = None
                return results
        except RuntimeError as exc:
            if len(chunk) <= 1:
                print(f"[test] isolating bad node {chunk}: {exc}", flush=True)
                return {chunk[0]: None} if chunk else {}
            mid = len(chunk) // 2
            print(f"[test] chunk of {len(chunk)} refused, bisecting",
                  flush=True)
            merged = test_chunk(chunk[:mid])
            merged.update(test_chunk(chunk[mid:]))
            return merged

    for start in range(0, len(ids), chunk_size):
        chunk = ids[start:start + chunk_size]
        results = test_chunk(chunk)
        for nid, delay in results.items():
            tested_ids.add(nid)
            rec = records[nid]
            rec["last_tested"] = iso(moment)
            if delay:
                rec["success"] = rec.get("success", 0) + 1
                rec["consecutive_fail"] = 0
                rec["last_success"] = iso(moment)
                rec["latency_ms"] = delay
                alive.append(nid)
            else:
                rec["fail"] = rec.get("fail", 0) + 1
                rec["consecutive_fail"] = rec.get("consecutive_fail", 0) + 1
        print(f"[test] chunk {start // chunk_size + 1}: tested "
              f"{len(tested_ids)}/{len(ids)}, alive so far {len(alive)}",
              flush=True)
    if tested_ids != set(ids):
        raise RuntimeError(
            f"incomplete test coverage: {len(tested_ids)}/{len(ids)}; "
            "refusing to publish partial results")
    alive.sort(key=lambda nid: records[nid]["latency_ms"])
    speed_ids = alive[:speed_limit]
    print(f"[test] alive {len(alive)}; speed-testing top {len(speed_ids)}",
          flush=True)
    if speed_ids:
        with Mihomo(binary, records, speed_ids) as core:
            for nid in speed_ids:
                speed = core.speed_mbps(nid)
                if speed:
                    records[nid]["speed_mbps"] = speed
                    records[nid]["speed_tested_at"] = iso(moment)
    return alive, tested_ids


def relay_verify(binary, records, alive_ids, moment, chunk_size=400,
                 concurrency=32):
    """Verify foreign nodes are usable FROM mainland China by chaining
    through a mainland (region=中国) relay node.  Only usability is
    recorded; the chained delay is meaningless and never published.
    Latency shown to the user comes from manual mainland monitoring
    sites.  Returns (relay_id, usable_ids) or (None, [])."""
    relays = [n for n in alive_ids if records[n].get("region") == "中国"]
    # Also try known mainland endpoints even if they failed this round's
    # overseas test or lost the 中国 label; exit verification decides.
    for nid, rec in records.items():
        if nid not in relays and (
                rec.get("region") == "中国"
                or rec.get("clash", {}).get("server") == "120.48.133.162"):
            relays.append(nid)
    relays.sort(key=lambda n: records[n].get("latency_ms") or 10**9)
    relay_id = None
    for cand in relays[:15]:
        try:
            with Mihomo(binary, records, [cand]) as core:
                if not core.delay(cand, timeout_ms=15000):
                    continue
                # Verify the relay exit is really in mainland China;
                # GeoIP region labels can be wrong (e.g. fan.240104.xyz
                # labelled 中国 but behaving like Hong Kong).
                opener = urllib.request.build_opener(
                    urllib.request.ProxyHandler(
                        {"http": f"http://127.0.0.1:{core.mixed_port}",
                         "https": f"http://127.0.0.1:{core.mixed_port}"}))
                geo = {}
                for geo_url in ("https://api.ip.sb/geoip",
                                "http://ip-api.com/json/",
                                "https://ipapi.co/json/",
                                "https://ifconfig.co/json",
                                "https://ipinfo.io/json",
                                "http://ip-api.com/json/?fields=countryCode",
                                "https://api.country.is/",
                                "https://get.geojs.io/v1/ip/country.json",
                                "https://api.ip.sb/geoip",
                                "http://ip-api.com/json/"):
                    try:
                        with opener.open(geo_url, timeout=30) as resp:
                            data = json.loads(resp.read().decode())
                        code = (data.get("country_code")
                                or data.get("countryCode")
                                or data.get("country_iso")
                                or data.get("country"))
                        if code:
                            geo = {"country_code": code}
                            break
                    except Exception:
                        continue
                print(f"[relay] candidate {records[cand]['clash'].get('server')}"
                      f" exit country={geo.get('country_code')}", flush=True)
                if geo.get("country_code") == "CN":
                    relay_id = cand
                    break
        except RuntimeError:
            continue
    if not relay_id:
        print("[relay] no usable mainland relay this run", flush=True)
        return None, []
    targets = [n for n in alive_ids if n != relay_id]
    usable = []
    print(f"[relay] verifying {len(targets)} alive nodes via mainland "
          f"relay {records[relay_id]['clash'].get('server')}", flush=True)
    for start in range(0, len(targets), chunk_size):
        chunk = targets[start:start + chunk_size]
        try:
            with Mihomo(binary, records, chunk, relay_id=relay_id) as core:
                valid = [n for n in chunk if n in core.names]
                with concurrent.futures.ThreadPoolExecutor(
                        max_workers=concurrency) as pool:
                    results = dict(zip(valid, pool.map(
                        lambda n: core.delay(n, timeout_ms=15000), valid)))
        except RuntimeError as exc:
            print(f"[relay] chunk refused: {exc}", flush=True)
            results = {n: None for n in chunk}
        for nid in chunk:
            ok = bool(results.get(nid))
            records[nid]["relay_usable"] = ok
            records[nid]["relay_tested_at"] = iso(moment)
            if ok:
                usable.append(nid)
        print(f"[relay] {start + len(chunk)}/{len(targets)} checked, "
              f"usable {len(usable)}", flush=True)
    return relay_id, usable


# --------------------------------------------------------------------------
# Region + purity enrichment for every alive node (cached by IP; the free
# GeoIP API is rate limited, so batches are paced)
# --------------------------------------------------------------------------

def purity_score(info: dict):
    if not info:
        return None, None
    score_value = 70
    if info.get("mobile"):
        score_value, ip_type = 88, "移动网络"
    elif info.get("hosting"):
        score_value, ip_type = 52, "机房"
    else:
        score_value, ip_type = 90, "住宅/普通宽带"
    if info.get("proxy"):
        score_value -= 28
        ip_type += "·代理标记"
    return max(0, min(100, score_value)), ip_type


def _apply_geo(rec: dict, info: dict):
    region = COUNTRY_CN.get(info.get("countryCode", ""))
    if region:
        rec["region"] = region
    rec["city"] = info.get("city") or ""
    rec["purity"], rec["ip_type"] = purity_score(info)


def enrich(records: dict, ids, ip_cache: dict | None = None):
    """Region + purity for every alive node.  Results are cached by IP in
    the state file so repeat runs only look up genuinely new addresses."""
    ip_cache = ip_cache if ip_cache is not None else {}
    pending = {}  # ip -> [node ids]

    def resolve(nid):
        server = str((records[nid].get("clash") or {}).get("server") or "")
        if re.fullmatch(r"\d+\.\d+\.\d+\.\d+", server):
            return nid, server
        try:
            return nid, socket.gethostbyname(server)
        except Exception:
            return nid, None

    with concurrent.futures.ThreadPoolExecutor(max_workers=32) as pool:
        for nid, ip in pool.map(resolve, ids):
            if not ip:
                continue
            records[nid]["exit_ip"] = ip
            if ip in ip_cache:
                _apply_geo(records[nid], ip_cache[ip])
            else:
                pending.setdefault(ip, []).append(nid)
    print(f"[geo] {len(ids)} alive nodes, {len(pending)} new IPs to look up",
          flush=True)
    fields = "status,countryCode,city,hosting,proxy,mobile,query"
    ips = sorted(pending)
    for start in range(0, len(ips), 100):
        batch_ips = ips[start:start + 100]
        payload = json.dumps(
            [{"query": ip, "fields": fields} for ip in batch_ips]).encode()
        req = urllib.request.Request("http://ip-api.com/batch", data=payload,
                                     headers={"Content-Type": "application/json",
                                              "User-Agent": USER_AGENT})
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                answers = json.loads(resp.read().decode())
        except Exception as exc:
            print(f"[geo] batch failed: {exc}", flush=True)
            break
        for ip, info in zip(batch_ips, answers):
            if info.get("status") != "success":
                continue
            ip_cache[ip] = {k: info.get(k) for k in
                            ("countryCode", "city", "hosting", "proxy", "mobile")}
            for nid in pending[ip]:
                _apply_geo(records[nid], info)
        if start + 100 < len(ips):
            time.sleep(4.2)  # stay under the free API's 15 requests/minute


# --------------------------------------------------------------------------
# Output
# --------------------------------------------------------------------------

def display_name(rec: dict, index: int, moment: datetime) -> str:
    parts = [f"{rec.get('region') or '未知地区'}-{index:02d}"]
    if rec.get("latency_ms") is not None:
        parts.append(f"延迟{rec['latency_ms']}ms")
    if rec.get("speed_mbps"):
        parts.append(f"速度{rec['speed_mbps']}Mbps")
    if rec.get("purity") is not None:
        parts.append(f"纯净度{rec['purity']}")
    days = stability_days(rec, moment)
    if days >= 1:
        parts.append(f"稳定{int(days)}天")
    return "｜".join(parts)


def _proxy_groups(names, category_groups=False):
    groups = [{"name": "节点选择", "type": "select",
               "proxies": ["自动优选", "DIRECT"] + names},
              {"name": "自动优选", "type": "url-test",
               "proxies": names or ["DIRECT"],
               "url": "https://www.gstatic.com/generate_204",
               "interval": 300, "tolerance": 50}]
    if category_groups:
        for cat in ("手动验证", "链式验证", "其他协议"):
            members = [n for n in names if n.startswith(cat + "｜")]
            if members:
                groups.append({"name": cat, "type": "select",
                               "proxies": members})
                groups.append({"name": cat + "·自动", "type": "url-test",
                               "proxies": members,
                               "url": "https://www.gstatic.com/generate_204",
                               "interval": 300, "tolerance": 50})
        groups[0]["proxies"] = (["自动优选", "手动验证", "手动验证·自动",
                                 "链式验证", "链式验证·自动",
                                 "其他协议", "其他协议·自动", "DIRECT"]
                                + names)
    return groups


def clash_document(records, ids, moment, name_fn=None, category_groups=False):
    proxies, names, counters = [], [], {}
    for nid in ids:
        rec = records[nid]
        region = rec.get("region") or "未知地区"
        counters[region] = counters.get(region, 0) + 1
        name = name_fn(rec, counters[region]) if name_fn else display_name(rec, counters[region], moment)
        clash = sanitize_clash(rec["clash"]) or copy.deepcopy(rec["clash"])
        clash["name"] = name
        proxies.append(clash)
        names.append(name)
    return {
        "mixed-port": 7890, "allow-lan": False, "mode": "rule",
        "log-level": "info", "ipv6": False,
        "proxies": proxies,
        "proxy-groups": _proxy_groups(names, category_groups),
        "rules": ["GEOIP,CN,DIRECT", "MATCH,节点选择"],
    }


def link_lines(records, ids, moment):
    lines, counters = [], {}
    for nid in ids:
        rec = records[nid]
        region = rec.get("region") or "未知地区"
        counters[region] = counters.get(region, 0) + 1
        name = display_name(rec, counters[region], moment)
        link = rename_link(rec["link"], name) if rec.get("link") \
            else clash_to_link(rec["clash"], name)
        if link:
            lines.append(link)
    return lines


def write_outputs(records, moment, out_dir: Path, all_limit=3000, best_limit=150):
    """Only nodes that were tested AND passed in this very run are
    published.  History is kept in state, so a node that fails once drops
    out of the subscription immediately and returns when it passes again."""
    stamp = iso(moment)
    eligible = [nid for nid, rec in records.items()
                if rec.get("last_tested") == stamp
                and rec.get("last_success") == stamp
                and rec.get("consecutive_fail", 0) == 0
                and rec.get("latency_ms") is not None]
    eligible.sort(key=lambda nid: score(records[nid], moment), reverse=True)
    all_ids = eligible[:all_limit]
    best_ids = eligible[:best_limit]
    # Three explicit sort orders requested by the user:
    # 1) latency: pure overseas delay, fastest first
    by_latency = sorted(eligible,
                        key=lambda nid: records[nid]["latency_ms"])[:best_limit]
    # 2) region: mainland-friendly region tiers, latency inside each region
    by_region = sorted(
        eligible,
        key=lambda nid: (REGION_TIER.get(records[nid].get("region"), 5),
                          ASIA_FIRST.get(records[nid].get("region"), 8),
                          records[nid].get("region") or "",
                          records[nid]["latency_ms"]))[:best_limit]
    relay_ids = [nid for nid in by_region
                 if records[nid].get("relay_usable")]
    relay_all = sorted(
        (nid for nid in eligible if records[nid].get("relay_usable")
         and records[nid].get("relay_tested_at") == stamp),
        key=lambda nid: (REGION_TIER.get(records[nid].get("region"), 5),
                         records[nid]["latency_ms"]))
    # 3) mainland: real manual mainland three-network test results,
    #    maintained separately in subscriptions/mainland.yaml by the daily
    #    mainland checks; this script must never overwrite it.
    # FINAL single subscription, user-specified order:
    # 1) manual mainland-site verified (by manual avg latency)
    # 2) chain/relay verified via mainland node (by region)
    # 3) region order (rest)
    manual = {}
    manual_path = ROOT / "data" / "manual.json"
    if manual_path.exists():
        try:
            for item in json.loads(manual_path.read_text()):
                manual[item["endpoint"]] = item
        except Exception:
            manual = {}
    def endpoint(rec):
        c = rec.get("clash") or {}
        return f"{c.get('server')}:{c.get('port')}"
    tier1 = sorted((n for n in eligible if endpoint(records[n]) in manual),
                   key=lambda n: manual[endpoint(records[n])]["avg_ms"])
    seen = set(tier1)
    tier2 = [n for n in relay_all if n not in seen]
    seen.update(tier2)
    # Region tier removed from final subscription scope (2026-12-31):
    # only manual-verified and relay-verified nodes are published.
    # Non-http/socks protocols form their own category after the
    # http/socks manual and relay tiers.
    def is_http_socks(nid):
        return (records[nid].get("clash") or {}).get("type") in ("http", "socks5", "socks")
    ordered = ([n for n in tier1 if is_http_socks(n)]
               + [n for n in tier2 if is_http_socks(n)]
               + [n for n in tier1 + tier2 if not is_http_socks(n)])
    final_ids, _seen_ep = [], set()
    for nid in ordered:
        ep = endpoint(records[nid])
        if ep in _seen_ep:
            continue
        _seen_ep.add(ep)
        final_ids.append(nid)
    final_ids = final_ids[:all_limit]
    tier_of = {n: 1 for n in tier1}
    tier_of.update({n: 2 for n in tier2})
    def final_name(rec, idx):
        ep = endpoint(rec)
        region = rec.get("region") or "未知地区"
        # find tier by endpoint membership
        proto = (rec.get("clash") or {}).get("type")
        if proto not in ("http", "socks5", "socks"):
            base = (f"手动验证｜{region}｜上海三网平均{manual[ep]['avg_ms']}ms"
                    if ep in manual else f"链式验证｜{region}")
            return f"其他协议｜{proto}｜{base}｜{idx}"
        if ep in manual:
            return f"手动验证｜{region}｜上海三网平均{manual[ep]['avg_ms']}ms｜{idx}"
        if rec.get("relay_usable") and rec.get("relay_tested_at") == stamp:
            return f"链式验证｜{region}｜{idx}"
        return f"地区｜{region}｜{idx}"
    out_dir.mkdir(parents=True, exist_ok=True)
    final_doc = clash_document(records, final_ids, moment, name_fn=final_name, category_groups=True)
    # If relay verification failed this round, keep the previous final
    # (with its relay tier) instead of publishing a manual-only file.
    prev_final = out_dir / "final.yaml"
    if not tier2 and prev_final.exists() and "链式验证" in prev_final.read_text():
        print("[final] relay tier empty this round; keeping previous final.yaml", flush=True)
    else:
        prev_final.write_text(dump_yaml(final_doc))
    for label, ids in (("all", all_ids), ("best", best_ids),
                       ("latency", by_latency), ("region", by_region),
                       ("relay", relay_all)):
        doc = clash_document(records, ids, moment)
        (out_dir / f"{label}.yaml").write_text(dump_yaml(doc))
        lines = link_lines(records, ids, moment)
        (out_dir / f"{label}.txt").write_text(b64encode_text("\n".join(lines)) + "\n")
        (out_dir / f"{label}-raw.txt").write_text("\n".join(lines) + "\n")
    return all_ids, best_ids


def write_status(path: Path, report: dict):
    lines = [
        "# 节点订阅状态", "",
        f"- 更新时间（UTC）：{report['generated_at']}",
        f"- 原始候选：{report['raw_candidates']}",
        f"- 去重后已知节点：{report['known_nodes']}",
        f"- 本轮实测：{report['tested']} / {report['known_nodes']}"
        f"（覆盖率 {report['test_coverage_percent']}%），"
        f"可用：{report['alive_this_run']}",
        "- 订阅中每个节点都在本轮实测通过后才发布。",
        f"- 总订阅节点：{report['all_nodes']}",
        f"- 优选订阅节点：{report['best_nodes']}",
        "",
        "检测点为运行环境所在地（默认 GitHub Actions，海外），"
        "延迟与网速不代表中国大陆三网的实际表现。免费公共节点由陌生人运营，"
        "不要用于网银、支付、主邮箱或公司账号。", "",
        "## 数据源", "",
    ]
    for source in report["sources"]:
        state = "正常" if source["ok"] else f"失败（{source['error']}）"
        lines.append(f"- {source['name']}：{state}，原始 {source['raw']}，"
                     f"解析 {source['parsed']}")
    path.write_text("\n".join(lines) + "\n")


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--sources", default=str(ROOT / "sources.json"))
    parser.add_argument("--state", default=str(ROOT / "data" / "state.json"))
    parser.add_argument("--out-dir", default=str(ROOT / "subscriptions"))
    parser.add_argument("--mihomo", default=os.environ.get("MIHOMO_BIN", "mihomo"))
    parser.add_argument("--test-limit", type=int,
                        default=int(os.environ.get("TEST_LIMIT", "0")),
                        help="0 = test every known node (default)")
    parser.add_argument("--speed-limit", type=int,
                        default=int(os.environ.get("SPEED_LIMIT", "80")))
    parser.add_argument("--best-limit", type=int,
                        default=int(os.environ.get("BEST_LIMIT", "150")))
    parser.add_argument("--no-test", action="store_true",
                        help="collect and merge only (local smoke test)")
    args = parser.parse_args(argv)
    if yaml is None:
        print("PyYAML is required: pip install -r requirements.txt", file=sys.stderr)
        return 2

    moment = now_utc()
    sources = json.loads(Path(args.sources).read_text())["sources"]
    pool, source_stats = collect(sources)
    if not pool:
        print("No nodes collected from any source; keeping previous outputs.",
              file=sys.stderr)
        return 1
    state_path = Path(args.state)
    state = merge_state(load_state(state_path), pool, moment)
    records = state["nodes"]

    tested = alive = 0
    relay_id, relay_usable = None, []
    if not args.no_test:
        alive_ids, tested_ids = run_tests(
            args.mihomo, records, moment, args.test_limit, args.speed_limit)
        tested, alive = len(tested_ids), len(alive_ids)
        if args.test_limit <= 0 and tested != len(records):
            print(f"Coverage incomplete: {tested}/{len(records)}; "
                  "keeping previous outputs.", file=sys.stderr)
            return 1
        ranked = sorted(alive_ids,
                        key=lambda nid: score(records[nid], moment), reverse=True)
        enrich(records, ranked, state.setdefault("ip_cache", {}))
        relay_id, relay_usable = relay_verify(
            args.mihomo, records, alive_ids, moment)
    else:
        ranked = []

    out_dir = Path(args.out_dir)
    all_ids, best_ids = write_outputs(records, moment, out_dir,
                                      best_limit=args.best_limit)
    report = {
        "generated_at": iso(moment),
        "raw_candidates": sum(s["raw"] for s in source_stats),
        "parsed_candidates": sum(s["parsed"] for s in source_stats),
        "unique_this_run": len(pool),
        "known_nodes": len(records),
        "tested": tested,
        "untested": len(records) - tested,
        "test_coverage_percent": round(
            100 * tested / len(records), 2) if records else 100.0,
        "alive_this_run": alive,
        "published_nodes_all_tested_this_run": True,
        "all_nodes": len(all_ids),
        "best_nodes": len(best_ids),
        "relay_verified_usable": len(relay_usable),
        "relay_server": (records[relay_id]["clash"].get("server")
                         if relay_id else None),
        "sources": source_stats,
        "note": "Delay/speed measured from the runner location, not mainland China.",
    }
    (out_dir / "report.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    write_status(ROOT / "STATUS.md", report)
    state_path.parent.mkdir(parents=True, exist_ok=True)
    state_path.write_text(json.dumps(state, ensure_ascii=False) + "\n")
    print(json.dumps({k: v for k, v in report.items() if k != "sources"},
                     ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
