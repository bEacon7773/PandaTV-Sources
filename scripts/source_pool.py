#!/usr/bin/env python3
"""Discover, verify, and publish the Panda TV playable-source manifest.

The manifest is only a delivery mechanism. A source is admitted to it after
real catalogue searches and real media reads, not after a TCP/DNS check.
"""

import argparse
import contextlib
import gzip
import hashlib
import html
import http.client
import io
import ipaddress
import json
import os
import re
import socket
import ssl
import statistics
import sys
import tempfile
import threading
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FuturesTimeout, as_completed
from datetime import date, datetime, timezone
from pathlib import Path


try:
    import fcntl
except ImportError:  # pragma: no cover - Windows fallback
    fcntl = None


ROOT = Path(__file__).resolve().parent
PROJECT = ROOT.parent
WORK = PROJECT / "work"
BASELINE = PROJECT / "pandatv-family/resources/play-sources.json"
JUHE_CONFIG = WORK / "juhe-subhub/docs/tvbox.json"
HUB_CURATED = WORK / "tvbox-hub/dist/curated.json"
HUB_SOURCES = WORK / "tvbox-hub/dist/sources.json"
STATE = ROOT / "source-pool-state.json"
REPORT = ROOT / "source-pool-report.json"
DEFAULT_PUBLISH = ROOT / "publish/play-sources.json"

PUBLIC_JUHE_CONFIG = (
    "https://cdn.jsdelivr.net/gh/zhuzhuyule/juhe-subhub@main/docs/tvbox.json"
)
PUBLIC_HUB_CURATED = (
    "https://cdn.jsdelivr.net/gh/guxia66898/tvbox-hub@main/dist/curated.json"
)
PUBLIC_HUB_SOURCES = (
    "https://cdn.jsdelivr.net/gh/guxia66898/tvbox-hub@main/dist/sources.json"
)
DEFAULT_SAMPLES = ("西游记", "庆余年", "开端", "狂飙", "甄嬛传", "流浪地球2")
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36"
)
BAD_NAME = re.compile(
    r"直播|听书|音乐|MV|网盘|应用|工具|配置|豆瓣|哔哩|bili|kugou|douban|"
    r"porn|adult|福利",
    re.IGNORECASE,
)
BAD_API = re.compile(
    r"(?:^|[/_.-])(?:live|iptv|music|book|audio)(?:[/_.?-]|$)", re.IGNORECASE
)
ADULT_NAME = re.compile(
    r"(?<![A-Za-z])av(?![A-Za-z])|"
    r"麻豆|老色逼|色猫|色窝|色鸭|色花|色欲|成人|情色|三级|里番|无码|有码|"
    r"自拍|探花|约炮|福利姬|黑料|偷拍|激情|午夜|伦理|写真|主播|丝袜|"
    r"美少女|小湿妹|大奶|处女|性爱|淫|嫖|鸡婆|青楼|草榴|黄瓜|香奶儿|"
    r"白嫖|羞涩|小姐姐|大MM",
    re.IGNORECASE,
)
NAME_KEEP = re.compile(r"[\u3400-\u9fffA-Za-z0-9]+")
API_TRIM = re.compile(r"([?&])ac=list(&|$)", re.IGNORECASE)
MEDIA_URL = re.compile(r"https?://[^\s$#]+", re.IGNORECASE)
NOISE_TITLE = re.compile(
    r"外传|前传|后传|解说|预告|花絮|片段|合集|盘点|速看|剪辑|幕后|特辑|"
    r"彩蛋|混剪|衍生|动画版|电影版|舞台剧"
)
SEASON_SUFFIX = re.compile(
    r"(?:第?[0-9一二三四五六七八九十]+季|第[0-9一二三四五六七八九十]+部|"
    r"全?[0-9]+集|[0-9]{1,4}|4K|高清|蓝光|HD|TV版|电视剧|动漫|国语|粤语|"
    r"普通话|完整版|未删减|更新至[0-9]+集?)*",
    re.IGNORECASE,
)
FAKE_IP = ipaddress.ip_network("198.18.0.0/15")
REDIRECTS = {301, 302, 303, 307, 308}
TLS_CONTEXT = ssl.create_default_context()


def read_json(path, default, strict=False):
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except FileNotFoundError:
        return default
    except Exception as error:
        if strict:
            raise RuntimeError(f"cannot read {path}: {error}") from error
        return default


def _json_text(data):
    return json.dumps(data, ensure_ascii=False, indent=2) + "\n"


def _fsync_dir(path):
    try:
        descriptor = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(descriptor)
    except OSError:
        pass
    finally:
        os.close(descriptor)


def _write_temp_bytes(target, payload):
    target.parent.mkdir(parents=True, exist_ok=True)
    descriptor, name = tempfile.mkstemp(
        prefix=target.name + ".", suffix=".tmp", dir=str(target.parent)
    )
    try:
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        return Path(name)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(name)
        raise


def _write_temp(target, text):
    return _write_temp_bytes(target, text.encode("utf-8"))


def write_json(path, data):
    target = Path(path)
    temporary = _write_temp(target, _json_text(data))
    try:
        os.replace(temporary, target)
        _fsync_dir(target.parent)
    finally:
        with contextlib.suppress(OSError):
            temporary.unlink()


def write_json_many(items):
    """Stage every JSON document, then replace files with rollback on failure."""
    staged = []
    backups = {}
    seen = set()
    try:
        for path, data in items:
            target = Path(path)
            identity = target.resolve()
            if identity in seen:
                continue
            seen.add(identity)
            staged.append((target, _write_temp(target, _json_text(data))))
        for target, _ in staged:
            backups[target] = target.read_bytes() if target.exists() else None
        for target, temporary in staged:
            os.replace(temporary, target)
        for parent in {target.parent for target, _ in staged}:
            _fsync_dir(parent)
    except BaseException:
        for target, previous in backups.items():
            try:
                if previous is None:
                    target.unlink(missing_ok=True)
                else:
                    rollback = _write_temp_bytes(target, previous)
                    try:
                        os.replace(rollback, target)
                    finally:
                        with contextlib.suppress(OSError):
                            rollback.unlink()
            except OSError:
                pass
        raise
    finally:
        for _, temporary in staged:
            with contextlib.suppress(OSError):
                temporary.unlink()


def acquire_run_lock(path):
    if fcntl is None:
        return None
    lock_path = Path(str(path) + ".lock")
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    handle = lock_path.open("a+")
    try:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError as error:
        handle.close()
        raise RuntimeError("another source_pool run is already active") from error
    return handle


def normalized_api(raw):
    value = str(raw or "").strip()
    value = API_TRIM.sub(r"\1", value).rstrip("?&")
    return value


def api_identity(raw):
    try:
        parts = urllib.parse.urlsplit(normalized_api(raw))
    except ValueError:
        return ""
    host = (parts.hostname or "").lower().rstrip(".")
    if not host:
        return ""
    try:
        port = parts.port or (443 if parts.scheme == "https" else 80)
    except ValueError:
        return ""
    path = re.sub(r"/+", "/", parts.path or "/").rstrip("/") or "/"
    return f"{host}:{port}{path}"


class FetchError(RuntimeError):
    pass


class Deadline:
    def __init__(self, seconds):
        self.expires = time.monotonic() + max(0.05, float(seconds))

    def remaining(self):
        return self.expires - time.monotonic()

    def timeout(self, cap=None):
        remaining = self.remaining()
        if remaining <= 0:
            raise TimeoutError("run deadline exceeded")
        return min(remaining, cap) if cap else remaining


DNS_CACHE = {}
DNS_LOCK = threading.Lock()


def _resolve_with_timeout(host, deadline):
    key = host.casefold()
    now = time.monotonic()
    with DNS_LOCK:
        cached = DNS_CACHE.get(key)
        if cached and cached[1] > now:
            if cached[2]:
                return list(cached[0])
            raise OSError(f"dns failed recently: {cached[2]}")

    outcome = {}

    def resolve():
        try:
            outcome["value"] = socket.getaddrinfo(
                host, None, type=socket.SOCK_STREAM
            )
        except BaseException as error:  # noqa: BLE001 - reported to caller
            outcome["error"] = error

    worker = threading.Thread(target=resolve, name="source-dns", daemon=True)
    worker.start()
    worker.join(max(0.05, deadline.remaining()))
    if worker.is_alive():
        raise TimeoutError("dns timeout")
    if "error" in outcome:
        with DNS_LOCK:
            DNS_CACHE[key] = ([], now + 30, "error")
        raise OSError(f"dns failed: {type(outcome['error']).__name__}")
    rows = outcome.get("value") or []
    if not rows:
        with DNS_LOCK:
            DNS_CACHE[key] = ([], now + 30, "empty")
        raise OSError("dns returned no addresses")
    with DNS_LOCK:
        DNS_CACHE[key] = (list(rows), now + 300, "")
    return rows


def resolve_public(host, deadline):
    host = str(host or "").strip().strip("[]").lower().rstrip(".")
    if not host or host in {"localhost", "local", "internal"} or host.endswith(
        (".local", ".internal", ".localhost", ".home.arpa")
    ):
        raise ValueError("host is not public")
    try:
        literal = ipaddress.ip_address(host)
    except ValueError:
        literal = None
    if literal is not None:
        if not literal.is_global:
            raise ValueError("literal address is not public")
        family = socket.AF_INET6 if literal.version == 6 else socket.AF_INET
        return [(family, str(literal))]
    if "." not in host and ":" not in host:
        raise ValueError("single-label host is not public")

    rows = _resolve_with_timeout(host, deadline)
    addresses = []
    seen = set()
    for family, _, _, _, sockaddr in rows:
        address = str(sockaddr[0])
        try:
            parsed = ipaddress.ip_address(address)
        except ValueError as error:
            raise ValueError("dns returned an invalid address") from error
        if not parsed.is_global and parsed not in FAKE_IP:
            raise ValueError("dns resolved to a non-public address")
        identity = (family, address)
        if identity not in seen:
            seen.add(identity)
            addresses.append(identity)
    if not addresses:
        raise ValueError("dns returned no usable address")
    addresses.sort(key=lambda item: item[0] != socket.AF_INET)
    return addresses


def public_host(host):
    try:
        resolve_public(host, Deadline(3))
        return True
    except Exception:
        return False


def public_url(raw):
    try:
        parts = urllib.parse.urlsplit(str(raw or "").strip())
        if parts.scheme not in {"http", "https"} or parts.username or parts.password:
            return False
        if not parts.hostname:
            return False
        return public_host(parts.hostname)
    except (ValueError, UnicodeError):
        return False


def wire_url(raw):
    parts = urllib.parse.urlsplit(str(raw or "").strip())
    path = urllib.parse.quote(parts.path, safe="/%:@!$&'()*+,;=-._~")
    query = urllib.parse.quote(parts.query, safe="=&?/:;+,%@!$'()*[]")
    return urllib.parse.urlunsplit((parts.scheme, parts.netloc, path, query, ""))


def _ascii_host(host):
    if all(ord(character) < 128 for character in host):
        return host
    try:
        return host.encode("idna").decode("ascii")
    except UnicodeError as error:
        raise ValueError("invalid hostname") from error


def _target_parts(url, deadline):
    parts = urllib.parse.urlsplit(wire_url(url))
    if parts.scheme not in {"http", "https"} or parts.username or parts.password:
        raise ValueError("url is not an http(s) target")
    host = (parts.hostname or "").rstrip(".")
    if not host:
        raise ValueError("url has no host")
    try:
        port = parts.port or (443 if parts.scheme == "https" else 80)
    except ValueError as error:
        raise ValueError("url has an invalid port") from error
    if not 1 <= port <= 65535:
        raise ValueError("url has an invalid port")
    addresses = resolve_public(host, deadline)
    return parts, host, port, addresses


class PinnedConnection(http.client.HTTPConnection):
    def __init__(
        self,
        host,
        port,
        family,
        address,
        deadline,
        context=None,
        server_hostname=None,
    ):
        super().__init__(host, port, timeout=max(0.05, deadline.remaining()))
        self.family = family
        self.address = address
        self.deadline = deadline
        self.context = context
        self.server_hostname = server_hostname
        self.allowed = {str(ipaddress.ip_address(address))}

    def connect(self):
        raw = socket.socket(self.family, socket.SOCK_STREAM)
        raw.settimeout(self.deadline.timeout())
        try:
            target = (
                (self.address, self.port, 0, 0)
                if self.family == socket.AF_INET6
                else (self.address, self.port)
            )
            raw.connect(target)
            if self.context is not None:
                raw = self.context.wrap_socket(
                    raw, server_hostname=self.server_hostname
                )
                peer = raw.getpeername()[0]
                if str(ipaddress.ip_address(peer)) not in self.allowed:
                    raise ValueError("connected peer does not match dns result")
            self.sock = raw
        except BaseException:
            raw.close()
            raise


def _request_headers(parts, port, sample, limit):
    host = _ascii_host(parts.hostname.rstrip("."))
    default = 443 if parts.scheme == "https" else 80
    host_header = host if port == default else f"{host}:{port}"
    if ":" in host and not host.startswith("["):
        host_header = f"[{host}]" if port == default else f"[{host}]:{port}"
    headers = {
        "Host": host_header,
        "User-Agent": USER_AGENT,
        "Accept": "*/*",
        "Accept-Encoding": "identity" if sample else "gzip",
        "Referer": f"{parts.scheme}://{host_header}/",
    }
    if sample:
        headers["Range"] = f"bytes=0-{max(0, limit - 1)}"
    return headers


def _decode_body(body, encoding, limit, sample):
    if "gzip" not in (encoding or "").lower():
        return body
    try:
        with gzip.GzipFile(fileobj=io.BytesIO(body)) as stream:
            decoded = stream.read(limit + 1)
    except (OSError, EOFError) as error:
        raise FetchError("invalid gzip response") from error
    if len(decoded) > limit:
        if sample:
            return decoded[:limit]
        raise FetchError("response too large")
    return decoded


def fetch(url, timeout=8, limit=2 * 1024 * 1024, sample=False, deadline=None):
    deadline = deadline or Deadline(timeout)
    current = wire_url(url)
    started = time.monotonic()
    for _ in range(6):
        parts, host, port, addresses = _target_parts(current, deadline)
        family, address = addresses[0]
        context = TLS_CONTEXT if parts.scheme == "https" else None
        connection = PinnedConnection(
            host,
            port,
            family,
            address,
            deadline,
            context=context,
            server_hostname=host,
        )
        response = None
        try:
            path = parts.path or "/"
            if parts.query:
                path += "?" + parts.query
            headers = _request_headers(parts, port, sample, limit)
            connection.timeout = deadline.timeout()
            connection.request("GET", path, headers=headers)
            if connection.sock is not None:
                connection.sock.settimeout(deadline.timeout())
            response = connection.getresponse()
            status = response.status
            if status in REDIRECTS:
                location = response.getheader("Location")
                if not location:
                    raise FetchError(f"redirect {status} without location")
                current = wire_url(urllib.parse.urljoin(current, location))
                continue
            if status not in (200, 206):
                raise FetchError(f"http status {status}")
            length = response.getheader("Content-Length")
            if length and not sample:
                with contextlib.suppress(ValueError):
                    if int(length) > limit:
                        raise FetchError("response too large")
            if connection.sock is not None:
                connection.sock.settimeout(deadline.timeout())
            body = response.read(limit if sample else limit + 1)
            if not sample and len(body) > limit:
                raise FetchError("response too large")
            body = _decode_body(
                body, response.getheader("Content-Encoding"), limit, sample
            )
            return {
                "status": status,
                "body": body,
                "content_type": (
                    response.getheader("Content-Type") or ""
                ).lower(),
                "url": current,
                "ms": int((time.monotonic() - started) * 1000),
            }
        finally:
            if response is not None:
                with contextlib.suppress(Exception):
                    response.close()
            with contextlib.suppress(Exception):
                connection.close()
    raise FetchError("too many redirects")


def load_document(source, timeout, prefer_local=True, deadline=None):
    raw = str(source or "").strip()
    if not raw:
        return None
    if raw.startswith(("http://", "https://")):
        try:
            response = fetch(
                raw,
                timeout=timeout,
                limit=4 * 1024 * 1024,
                deadline=deadline,
            )
            return json.loads(response["body"].decode("utf-8-sig", "ignore"))
        except Exception:
            return None
    if prefer_local:
        data = read_json(raw, None)
        if data is not None:
            return data
    if raw.startswith(("http://", "https://")):
        return load_document(raw, timeout, prefer_local=False, deadline=deadline)
    return None


def clean_name(raw, api):
    words = NAME_KEEP.findall(str(raw or ""))
    name = "".join(words)
    for suffix in ("官源", "资源", "采集", "影音", "高清", "4K", "蓝光"):
        if name.endswith(suffix) and len(name) > len(suffix) + 1:
            name = name[: -len(suffix)]
    name = name.strip()[:40]
    if not name:
        name = urllib.parse.urlsplit(api).hostname or "自动片源"
    return name


def provider_key(name, api):
    return clean_name(name, api).casefold()


def stable_key(api, used):
    full = hashlib.sha1(api_identity(api).encode("utf-8")).hexdigest()
    for length in (12, 20, 40):
        key = f"auto-{full[:length]}"
        if key not in used:
            return key
    return f"auto-{full}"


def append_query(api, params):
    return api + ("&" if "?" in api else "?") + urllib.parse.urlencode(params)


def json_rows(response):
    text = response["body"].decode("utf-8-sig", "ignore")
    data = json.loads(text)
    if not isinstance(data, dict):
        raise ValueError("not a catalogue object")
    rows = data.get("list")
    if not isinstance(rows, list):
        raise ValueError("catalogue has no list")
    return rows


def title_matches(wanted, actual):
    wanted = re.sub(r"\s+", "", str(wanted or ""))
    actual = re.sub(r"\s+", "", str(actual or ""))
    if not wanted or not actual:
        return False
    if wanted == actual:
        return True
    if wanted not in actual:
        return False
    extra = actual.replace(wanted, "", 1)
    if NOISE_TITLE.search(extra):
        return False
    if "之" in extra and not re.search(
        r"之(?:第?[0-9一二三四五六七八九十]+季?|[0-9]+)", actual
    ):
        return False
    return bool(SEASON_SUFFIX.fullmatch(extra))


def media_urls(play):
    text = html.unescape(str(play or ""))
    output = []
    for candidate in MEDIA_URL.findall(text):
        candidate = candidate.rstrip(".,;:)]}\"'")
        try:
            suffix = urllib.parse.urlsplit(candidate).path.lower()
        except ValueError:
            continue
        if not suffix.endswith((".m3u8", ".mp4", ".flv", ".mkv", ".ts")):
            continue
        if candidate not in output:
            output.append(candidate)
    return output


def media_groups(play):
    text = html.unescape(str(play or ""))
    groups = []
    seen = set()
    for raw_group in text.split("$$$"):
        urls = []
        for candidate in MEDIA_URL.findall(raw_group):
            candidate = candidate.rstrip(".,;:)]}\"'")
            try:
                suffix = urllib.parse.urlsplit(candidate).path.lower()
            except ValueError:
                continue
            if suffix.endswith((".m3u8", ".mp4", ".flv", ".mkv", ".ts")):
                if candidate not in urls:
                    urls.append(candidate)
        if urls:
            signature = tuple(urls)
            if signature not in seen:
                seen.add(signature)
                groups.append(urls)
    return groups


def sample_urls(urls, count=3):
    if len(urls) <= count:
        return list(urls)
    indexes = (0, len(urls) // 2, len(urls) - 1)
    output = []
    for index in indexes[:count]:
        if urls[index] not in output:
            output.append(urls[index])
    return output


def first_media_url(play):
    urls = media_urls(play)
    return urls[0] if urls else None


def _ts_signature(body):
    if len(body) < 189:
        return False
    if body[0] != 0x47 or body[188] != 0x47:
        return False
    return len(body) < 377 or body[376] == 0x47


def _mp4_signature(body):
    return len(body) >= 12 and body[4:8] in {b"ftyp", b"moof", b"styp"}


def _looks_like_media(body, content_type):
    if not body:
        return False
    if "text/html" in content_type or b"<html" in body[:512].lower():
        return False
    if _ts_signature(body) or _mp4_signature(body):
        return True
    if any(token in content_type for token in ("video/", "audio/")):
        return True
    return False


def _hls_targets(text, base_url):
    targets = []
    for line in text.splitlines():
        value = line.strip()
        if not value or value.startswith("#"):
            continue
        target = urllib.parse.urljoin(base_url, value)
        if target not in targets:
            targets.append(target)
    return targets


def _segment_ok(url, timeout, deadline, depth, allow_binary=False):
    try:
        response = fetch(
            url,
            timeout=timeout,
            limit=65536,
            sample=True,
            deadline=deadline,
        )
    except Exception as error:
        return False, f"media {type(error).__name__}"
    body = response["body"]
    content_type = response["content_type"]
    if not body:
        return False, "empty media"
    if "text/html" in content_type or b"<html" in body[:512].lower():
        return False, "html instead of media"
    if body.lstrip().startswith(b"#EXTM3U"):
        targets = _hls_targets(
            body.decode("utf-8-sig", "ignore"), response["url"]
        )
        encrypted = b"#EXT-X-KEY" in body
        if not targets:
            return False, "empty playlist"
        details = []
        for target in sample_urls(targets, 3):
            ok, detail = media_ok(
                target,
                timeout,
                depth=depth + 1,
                deadline=deadline,
                allow_binary=encrypted,
            )
            if ok:
                return True, detail
            details.append(detail)
        return False, details[0] if details else "playlist has no playable segment"
    if _looks_like_media(body, content_type):
        return True, f"media {content_type or 'binary'}"
    if allow_binary and any(
        token in content_type
        for token in ("octet-stream", "mp2t", "mpegurl")
    ):
        return True, f"media {content_type}"
    return False, f"unexpected {content_type or 'binary'}"


def media_ok(url, timeout, depth=0, deadline=None, allow_binary=False):
    deadline = deadline or Deadline(timeout)
    if depth > 3:
        return False, "playlist nested too deep"
    try:
        response = fetch(
            url,
            timeout=timeout,
            limit=256 * 1024,
            sample=True,
            deadline=deadline,
        )
    except Exception as error:
        return False, f"media {type(error).__name__}"
    body = response["body"]
    content_type = response["content_type"]
    if not body:
        return False, "empty media"
    if "text/html" in content_type or b"<html" in body[:512].lower():
        return False, "html instead of media"
    if "image/" in content_type:
        return False, "image instead of media"
    if body.lstrip().startswith(b"#EXTM3U"):
        text = body.decode("utf-8-sig", "ignore")
        targets = _hls_targets(text, response["url"])
        encrypted = "#EXT-X-KEY" in text
        if not targets:
            return False, "empty playlist"
        details = []
        for target in sample_urls(targets, 3):
            ok, detail = _segment_ok(
                target,
                timeout,
                deadline,
                depth + 1,
                allow_binary=encrypted or allow_binary,
            )
            if ok:
                return True, detail
            details.append(detail)
        return False, details[0] if details else "playlist has no playable segment"
    if _looks_like_media(body, content_type):
        return True, f"media {content_type or 'binary'}"
    if allow_binary and any(
        token in content_type
        for token in ("octet-stream", "mp2t", "mpegurl")
    ):
        return True, f"media {content_type}"
    return False, f"unexpected {content_type or 'binary'}"


def search_candidate(api, titles, timeout, deadline=None):
    result = {
        "search_hits": 0,
        "play_hits": 0,
        "catalogue_ok": 0,
        "responded": 0,
        "latencies": [],
        "playable_titles": [],
        "errors": [],
    }
    for title in titles:
        query = append_query(api, {"ac": "videolist", "wd": title, "pg": "1"})
        try:
            response = fetch(
                query,
                timeout=timeout,
                limit=3 * 1024 * 1024,
                deadline=deadline,
            )
            result["responded"] += 1
            result["latencies"].append(response["ms"])
            rows = json_rows(response)
            result["catalogue_ok"] += 1
            groups = []
            matched = False
            for row in rows[:120]:
                if not isinstance(row, dict) or not title_matches(title, row.get("vod_name")):
                    continue
                matched = True
                for group in media_groups(row.get("vod_play_url")):
                    if group not in groups:
                        groups.append(group)
                if len(groups) >= 4:
                    break
            if not matched:
                continue
            result["search_hits"] += 1
            candidates = []
            for group in groups[:4]:
                for play_url in sample_urls(group, 3):
                    if play_url not in candidates:
                        candidates.append(play_url)
            for play_url in candidates[:8]:
                ok, detail = media_ok(
                    play_url, timeout, deadline=deadline
                )
                if ok:
                    result["play_hits"] += 1
                    result["playable_titles"].append(title)
                    break
                result["errors"].append(detail)
        except Exception as error:
            result["errors"].append(f"{title}: {type(error).__name__}")
    result["errors"] = result["errors"][:12]
    return result


CONFIG_CACHE = {}


def extract_config_sites(
    source, timeout, max_nested=20, depth=0, deadline=None
):
    if depth > 2:
        return []
    key = (str(source), timeout, max_nested, depth)
    if key in CONFIG_CACHE:
        return list(CONFIG_CACHE[key])
    data = load_document(source, timeout, deadline=deadline)
    if not isinstance(data, dict):
        CONFIG_CACHE[key] = ()
        return []

    output = []
    sites = data.get("sites")
    if isinstance(sites, list):
        for site in sites:
            if not isinstance(site, dict):
                continue
            if str(site.get("type", "")).strip() not in {"0", "1"}:
                continue
            if site.get("searchable") in (0, "0", False):
                continue
            api = normalized_api(site.get("api"))
            if not api.startswith(("http://", "https://")) or "csp_" in api:
                continue
            output.append((str(site.get("name") or ""), api))

    nested = data.get("urls")
    if isinstance(nested, list):
        for row in nested[:max_nested]:
            child = (
                row
                if isinstance(row, str)
                else row.get("url") if isinstance(row, dict) else None
            )
            if child:
                output.extend(
                    extract_config_sites(
                        child,
                        timeout,
                        max_nested,
                        depth + 1,
                        deadline=deadline,
                    )
                )

    unique = []
    seen = set()
    for name, api in output:
        identity = api_identity(api)
        if identity and identity not in seen:
            seen.add(identity)
            unique.append((name, api))
    CONFIG_CACHE[key] = tuple(unique)
    return unique


def candidate_map(cli, baseline, deadline=None):
    candidates = {}

    def remember(name, api, origin, baseline=None):
        api = normalized_api(api)
        identity = api_identity(api)
        if not identity or not api.startswith(("http://", "https://")):
            return
        if baseline is None and not cli.allow_http and not api.startswith("https://"):
            return
        if (
            BAD_NAME.search(str(name or ""))
            or ADULT_NAME.search(str(name or ""))
            or BAD_API.search(api)
            or "csp_" in api
        ):
            return
        previous = candidates.get(identity)
        if previous is None or (
            previous["api"].startswith("http://") and api.startswith("https://")
        ):
            candidates[identity] = {
                "api": api,
                "name": str(name or clean_name("", api)),
                "baseline": baseline,
                "origin": origin,
            }

    for source in baseline.get("sources", []):
        if not isinstance(source, dict):
            continue
        remember(source.get("name"), source.get("api"), "bundled", source)

    juhe_source = cli.juhe_config or (
        str(JUHE_CONFIG) if JUHE_CONFIG.exists() else PUBLIC_JUHE_CONFIG
    )
    juhe = load_document(juhe_source, cli.timeout, deadline=deadline)
    if not isinstance(juhe, dict) and juhe_source != PUBLIC_JUHE_CONFIG:
        juhe = load_document(
            PUBLIC_JUHE_CONFIG, cli.timeout, deadline=deadline
        )
    for site in juhe.get("sites", []) if isinstance(juhe, dict) else []:
        if not isinstance(site, dict):
            continue
        if str(site.get("type", "")).strip() not in {"0", "1"}:
            continue
        if site.get("searchable") in (0, "0", False):
            continue
        remember(site.get("name"), site.get("api"), origin="juhe-subhub")

    extra_sites = []
    if cli.discover_configs:
        curated_source = cli.curated_sources or (
            str(HUB_CURATED) if HUB_CURATED.exists() else PUBLIC_HUB_CURATED
        )
        extra_sites.extend(
            extract_config_sites(
                curated_source,
                cli.timeout,
                max_nested=cli.discover_limit,
                deadline=deadline,
            )
        )
        if not extra_sites:
            hub_source = cli.hub_sources or (
                str(HUB_SOURCES) if HUB_SOURCES.exists() else PUBLIC_HUB_SOURCES
            )
            hub = load_document(
                hub_source, cli.timeout, deadline=deadline
            )
            if not isinstance(hub, dict) and hub_source != PUBLIC_HUB_SOURCES:
                hub = load_document(
                    PUBLIC_HUB_SOURCES, cli.timeout, deadline=deadline
                )
            rows = hub.get("sources", []) if isinstance(hub, dict) else []
            rows = [row for row in rows if isinstance(row, dict) and row.get("url")]
            rows.sort(
                key=lambda row: (
                    int(row.get("type3") or 0) - int(row.get("sites") or 0),
                    str(row.get("name") or ""),
                )
            )
            for row in rows[: cli.discover_limit]:
                extra_sites.extend(
                    extract_config_sites(
                        row["url"], cli.timeout, deadline=deadline
                    )
                )
    for source in cli.config:
        extra_sites.extend(
            extract_config_sites(source, cli.timeout, deadline=deadline)
        )
    for raw_name, api in extra_sites:
        remember(raw_name, api, origin="tvbox-hub")

    return sorted(
        candidates.values(),
        key=lambda item: (
            item["baseline"] is None,
            item["name"],
            item["api"],
        ),
    )


def evaluate(candidate, cli):
    try:
        candidate.update(
            search_candidate(
                candidate["api"],
                cli.sample_titles,
                cli.timeout,
                deadline=getattr(cli, "deadline", None),
            )
        )
    except Exception as error:
        candidate.update(
            {
                "search_hits": 0,
                "play_hits": 0,
                "catalogue_ok": 0,
                "responded": 0,
                "latencies": [],
                "playable_titles": [],
                "errors": [type(error).__name__],
            }
        )
    return candidate


def load_state(path=STATE):
    data = read_json(path, {}, strict=True)
    if not data:
        return {"version": 2, "sources": {}}
    if not isinstance(data, dict):
        raise RuntimeError(f"state file is not an object: {path}")
    if not isinstance(data.get("sources"), dict):
        raise RuntimeError(f"state file has no sources map: {path}")
    data["version"] = 2
    return data


def load_manifest(path, label):
    data = read_json(path, {}, strict=True)
    if not data:
        return {}
    if not isinstance(data, dict):
        raise RuntimeError(f"{label} is not an object: {path}")
    if not isinstance(data.get("sources"), list):
        raise RuntimeError(f"{label} has no sources list: {path}")
    return data


def verified(candidate, cli):
    return (
        int(candidate.get("search_hits", 0)) >= cli.min_search_hits
        and int(candidate.get("play_hits", 0)) >= cli.min_play_hits
    )


def update_state(state, candidates, now, cli):
    entries = state.setdefault("sources", {})
    for candidate in candidates:
        identity = api_identity(candidate["api"])
        entry = entries.get(identity, {})
        ok_now = verified(candidate, cli)
        search_hits = int(candidate.get("search_hits", 0))
        catalogue_ok = int(
            candidate.get("catalogue_ok", 1 if search_hits > 0 else 0)
        )
        play_hits = int(candidate.get("play_hits", 0))
        entry["runs"] = int(entry.get("runs", 0)) + 1
        entry["last_evaluated"] = now
        entry["catalogue_ok"] = catalogue_ok
        if catalogue_ok > 0:
            entry["catalogue_fail_streak"] = 0
        else:
            entry["catalogue_fail_streak"] = (
                int(entry.get("catalogue_fail_streak", 0)) + 1
            )
        if (
            catalogue_ok > 0
            and search_hits < cli.min_search_hits
        ):
            entry["search_miss_streak"] = (
                int(entry.get("search_miss_streak", 0)) + 1
            )
        else:
            entry["search_miss_streak"] = 0
        if play_hits > 0:
            entry["media_fail_streak"] = 0
        else:
            entry["media_fail_streak"] = int(entry.get("media_fail_streak", 0)) + 1
        if ok_now:
            entry["verify_streak"] = int(entry.get("verify_streak", 0)) + 1
            entry["fail_streak"] = 0
            entry["last_ok"] = now
            if int(entry.get("verify_streak", 0)) >= cli.verify_runs:
                entry["admitted"] = True
        else:
            entry["verify_streak"] = 0
            entry["fail_streak"] = int(entry.get("fail_streak", 0)) + 1
            entry["last_fail"] = now
        entry.update(
            {
                "api": candidate["api"],
                "name": clean_name(candidate["name"], candidate["api"]),
                "last_seen": now,
                "search_hits": search_hits,
                "play_hits": play_hits,
                "responded": candidate.get("responded", 0),
                "playable_titles": candidate.get("playable_titles", []),
            }
        )
        if is_dead(entry, cli):
            entry["admitted"] = False
        entries[identity] = entry
    state["updatedAt"] = now
    return state


def is_dead(state_row, cli):
    catalogue_fail = int(state_row.get("catalogue_fail_streak", 0))
    media_fail = int(state_row.get("media_fail_streak", 0))
    play_hits = state_row.get("play_hits")
    return catalogue_fail >= cli.retire_after or (
        (play_hits is None or int(play_hits) == 0)
        and media_fail >= cli.retire_after * 2
    )


def outage_decision(valid, previous_valid, run_incomplete=False):
    drop_guard = previous_valid >= 4 and valid < max(
        1, previous_valid * 0.25
    )
    return bool(run_incomplete or valid == 0 or drop_guard), drop_guard


def entry_for(state, api):
    return state.get("sources", {}).get(api_identity(api), {})


def admitted(state_row, cli):
    return bool(
        state_row.get(
            "admitted",
            int(state_row.get("verify_streak", 0)) >= cli.verify_runs,
        )
    )


def auto_score(candidate, state_row):
    latency = (
        statistics.median(candidate["latencies"])
        if candidate.get("latencies")
        else 60_000
    )
    return (
        int(candidate.get("play_hits", 0)) * 8
        + int(candidate.get("search_hits", 0)) * 3
        + min(10, int(state_row.get("verify_streak", 0)))
        - min(12, latency // 500)
    )


def build_pool(candidates, state, cli):
    baseline_rows = []
    managed_rows = []
    baseline_providers = {}
    used_keys = set()

    for candidate in candidates:
        state_row = entry_for(state, candidate["api"])
        baseline = candidate["baseline"]
        if baseline is not None:
            row = dict(baseline)
            row["api"] = candidate["api"]
            key = str(row.get("key") or "")
            used_keys.add(key)
            provider = provider_key(row.get("name"), row.get("api"))
            auto_managed = key.startswith("auto-")
            dead = is_dead(state_row, cli)
            if auto_managed and cli.evaluated and not cli.offline:
                row["enabled"] = admitted(state_row, cli) and not dead
            elif row.get("enabled") is True and cli.evaluated and not cli.offline:
                row["enabled"] = not dead
            row["_dead"] = dead
            row["_provider"] = provider
            row["_auto"] = auto_managed
            row["_baseline"] = True
            row["_score"] = int(row.get("priority") or 0)
            info = baseline_providers.setdefault(
                provider, {"healthy": False, "enabled": False}
            )
            if not dead:
                info["healthy"] = True
            if row["enabled"]:
                info["enabled"] = True
            baseline_rows.append(row)
            continue

        provider = provider_key(candidate["name"], candidate["api"])
        verify_streak = int(state_row.get("verify_streak", 0))
        if verify_streak < 1 and not admitted(state_row, cli) and not verified(candidate, cli):
            continue
        score = auto_score(candidate, state_row)
        row = {
            "key": "",
            "name": clean_name(candidate["name"], candidate["api"]),
            "api": candidate["api"],
            "enabled": False,
            "priority": max(20, min(39, 28 + score // 3)),
            "adPaths": [],
            "fingerprints": [],
            "_score": score,
            "_origin": candidate["origin"],
            "_provider": provider,
            "_dead": is_dead(state_row, cli),
            "_baseline": False,
            "_auto": True,
        }
        managed_rows.append(row)

    grouped = {}
    for row in managed_rows:
        grouped.setdefault(row["_provider"], []).append(row)
    selected = []
    for provider, options in grouped.items():
        info = baseline_providers.get(
            provider, {"healthy": False, "enabled": False}
        )
        options.sort(key=lambda row: (-row["_score"], row["name"]))
        limit = 1 if info["healthy"] else 2
        for row in options[:limit]:
            row["_baseline_enabled"] = info["enabled"]
            selected.append(row)
    managed_rows = selected
    for row in managed_rows:
        state_row = entry_for(state, row["api"])
        row["enabled"] = (
            admitted(state_row, cli)
            and not row["_dead"]
            and not row["_baseline_enabled"]
        )
        row["key"] = stable_key(row["api"], used_keys)
        used_keys.add(row["key"])

    baseline_rows.sort(
        key=lambda row: (
            not row.get("enabled", False),
            row["_dead"],
            -int(row.get("priority") or 0),
            row["name"],
        )
    )
    managed_rows.sort(
        key=lambda row: (
            not row.get("enabled", False),
            row["_dead"],
            -row["_score"],
            row["name"],
        )
    )
    rows = baseline_rows + managed_rows
    rows.sort(
        key=lambda row: (
            not row.get("enabled", False),
            row["_dead"],
            not row["_baseline"],
            -int(row.get("_score") or 0),
            row["name"],
        )
    )
    if len(rows) > cli.max_sources:
        rows = rows[: cli.max_sources]

    def enabled_rows():
        return [row for row in rows if row.get("enabled")]

    auto_enabled = 0
    for row in rows:
        if row.get("enabled") and str(row.get("key") or "").startswith("auto-"):
            auto_enabled += 1
            if auto_enabled > cli.max_auto_enabled:
                row["enabled"] = False

    if len(enabled_rows()) > cli.max_enabled:
        allowed = set(id(row) for row in enabled_rows()[: cli.max_enabled])
        for row in rows:
            if row.get("enabled") and id(row) not in allowed:
                row["enabled"] = False

    if len(enabled_rows()) < cli.min_enabled:
        for row in rows:
            if len(enabled_rows()) >= cli.min_enabled:
                break
            if (
                row.get("enabled")
                or row["_dead"]
                or not row["_baseline"]
                or row["_auto"]
            ):
                continue
            state_row = entry_for(state, row["api"])
            if not (
                int(state_row.get("verify_streak", 0)) > 0
                or state_row.get("last_ok")
            ):
                continue
            row["enabled"] = True

    for row in rows:
        for key in (
            "_score",
            "_origin",
            "_provider",
            "_dead",
            "_baseline",
            "_auto",
            "_baseline_enabled",
        ):
            row.pop(key, None)

    return {
        "maxDropRatio": 0.15,
        "foreignBlockMaxSeconds": 60,
        "sources": rows,
    }


def same_manifest(previous, body):
    if not isinstance(previous, dict):
        return False
    return (
        previous.get("maxDropRatio") == body["maxDropRatio"]
        and previous.get("foreignBlockMaxSeconds") == body["foreignBlockMaxSeconds"]
        and previous.get("sources") == body["sources"]
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--samples", default=",".join(DEFAULT_SAMPLES))
    parser.add_argument("--timeout", type=float, default=8)
    parser.add_argument("--run-timeout", type=float, default=1500)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--max-sources", type=int, default=26)
    parser.add_argument("--max-enabled", type=int, default=14)
    parser.add_argument("--max-auto-enabled", type=int, default=5)
    parser.add_argument("--min-enabled", type=int, default=4)
    parser.add_argument("--verify-runs", type=int, default=2)
    parser.add_argument("--retire-after", type=int, default=6)
    parser.add_argument("--min-search-hits", type=int, default=2)
    parser.add_argument("--min-play-hits", type=int, default=2)
    parser.add_argument("--discover-configs", action="store_true")
    parser.add_argument("--discover-limit", type=int, default=60)
    parser.add_argument("--juhe-config")
    parser.add_argument("--curated-sources")
    parser.add_argument("--hub-sources")
    parser.add_argument("--config", action="append", default=[])
    parser.add_argument("--allow-http", action="store_true")
    parser.add_argument("--update-bundled", action="store_true")
    parser.add_argument("--baseline")
    parser.add_argument("--publish-dir", default=str(DEFAULT_PUBLISH.parent))
    parser.add_argument("--state-file", default=str(STATE))
    parser.add_argument("--report-file", default=str(REPORT))
    parser.add_argument("--offline", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--fail-on-outage", action="store_true")
    cli = parser.parse_args()
    cli.sample_titles = [item.strip() for item in cli.samples.split(",") if item.strip()]
    if not cli.sample_titles:
        parser.error("--samples must not be empty")
    if not 1 <= cli.min_enabled <= cli.max_auto_enabled <= cli.max_enabled <= cli.max_sources <= 30:
        parser.error(
            "limits must satisfy 1 <= min-enabled <= max-auto-enabled "
            "<= max-enabled <= max-sources <= 30"
        )
    if cli.verify_runs < 1 or cli.retire_after < cli.verify_runs:
        parser.error(
            "--verify-runs must be positive and --retire-after must be >= verify-runs"
        )
    if cli.min_search_hits < 1 or cli.min_play_hits < 1:
        parser.error("verification thresholds must be positive")
    if cli.min_search_hits > len(cli.sample_titles):
        parser.error("--min-search-hits cannot exceed the sample count")
    if cli.min_play_hits > len(cli.sample_titles):
        parser.error("--min-play-hits cannot exceed the sample count")
    if cli.timeout <= 0 or cli.run_timeout <= 0:
        parser.error("timeouts must be positive")
    if cli.workers < 1:
        parser.error("--workers must be positive")

    global BASELINE
    if cli.baseline:
        BASELINE = Path(cli.baseline)
    state_path = Path(cli.state_file)
    report_path = Path(cli.report_file)
    publish_dir = Path(cli.publish_dir)
    publish_path = publish_dir / "play-sources.json"
    with contextlib.ExitStack() as stack:
        lock = acquire_run_lock(state_path)
        if lock is not None:
            stack.callback(lock.close)

        state = load_state(state_path)
        baseline = load_manifest(BASELINE, "baseline")
        previous_publish = load_manifest(publish_path, "previous manifest")
        previous_version = max(
            int(baseline.get("version", 0) or 0),
            int(previous_publish.get("version", 0) or 0),
        )
        run_deadline = Deadline(cli.run_timeout)
        cli.deadline = run_deadline
        candidates = candidate_map(cli, baseline, deadline=run_deadline)

        run_incomplete = False
        cli.evaluated = False
        if cli.offline:
            if not previous_publish.get("sources"):
                print(
                    "offline mode needs an existing play-sources.json",
                    file=sys.stderr,
                )
                return 2
            compiled = candidates
            for candidate in compiled:
                state_row = entry_for(state, candidate["api"])
                candidate.update(
                    {
                        "search_hits": int(state_row.get("search_hits", 0)),
                        "play_hits": int(state_row.get("play_hits", 0)),
                        "catalogue_ok": int(state_row.get("catalogue_ok", 0)),
                        "responded": int(state_row.get("responded", 0)),
                        "latencies": [],
                        "playable_titles": state_row.get("playable_titles", []),
                        "errors": [],
                    }
                )
        else:
            executor = ThreadPoolExecutor(max_workers=cli.workers)
            futures = {
                executor.submit(evaluate, candidate, cli): candidate
                for candidate in candidates
            }
            compiled = []
            completed = set()
            finished = 0
            try:
                for future in as_completed(
                    futures, timeout=max(30, cli.run_timeout + 60)
                ):
                    item = future.result()
                    compiled.append(item)
                    completed.add(id(futures[future]))
                    finished += 1
                    print(
                        f"verified {finished}/{len(futures)}: "
                        f"{clean_name(item.get('name'), item.get('api'))}",
                        flush=True,
                    )
            except FuturesTimeout:
                run_incomplete = True
            finally:
                for future in futures:
                    future.cancel()
                executor.shutdown(wait=False, cancel_futures=True)
            for future, candidate in futures.items():
                if id(candidate) in completed or future.cancelled():
                    continue
                if future.done():
                    with contextlib.suppress(Exception):
                        compiled.append(future.result())
                        completed.add(id(candidate))
            if run_incomplete:
                print("run deadline exceeded; refusing to publish", file=sys.stderr)
            compiled.sort(
                key=lambda item: (
                    item["baseline"] is None,
                    item["name"],
                    item["api"],
                )
            )
            cli.evaluated = True

        now = int(time.time())
        responded = sum(
            int(candidate.get("responded", 0)) for candidate in compiled
        )
        valid = sum(
            1
            for candidate in compiled
            if int(candidate.get("catalogue_ok", 0)) > 0
        )
        previous_valid = int(state.get("last_run", {}).get("valid", 0) or 0)
        outage_guard, drop_guard = outage_decision(
            valid, previous_valid, run_incomplete
        )
        outage_guard = bool(cli.evaluated and outage_guard)

        changed = False
        reused_previous = False
        if outage_guard:
            reused_previous = bool(previous_publish.get("sources"))
            pool = previous_publish if reused_previous else {"sources": []}
        elif cli.offline:
            pool = previous_publish
        else:
            state = update_state(state, compiled, now, cli)
            state["last_run"] = {
                "at": now,
                "valid": valid,
                "responded": responded,
                "runComplete": not run_incomplete,
            }
            body = build_pool(compiled, state, cli)
            changed = not same_manifest(previous_publish, body) or previous_version < int(
                baseline.get("version", 0) or 0
            )
            if changed:
                pool = {
                    "version": max(1, previous_version + 1),
                    "verifiedAt": date.today().isoformat(),
                    **body,
                }
            else:
                pool = previous_publish

        enabled = [
            row for row in pool.get("sources", []) if row.get("enabled")
        ]
        compiled_by_id = {id(item): item for item in compiled}
        report_candidates = []
        for candidate in candidates:
            item = compiled_by_id.get(id(candidate))
            if item is None:
                report_candidates.append(
                    {
                        "name": clean_name(candidate["name"], candidate["api"]),
                        "api": candidate["api"],
                        "origin": candidate["origin"],
                        "baseline": candidate["baseline"] is not None,
                        "searchHits": 0,
                        "playHits": 0,
                        "catalogueOk": 0,
                        "responded": 0,
                        "latencyMs": [],
                        "errors": ["not evaluated: run deadline exceeded"],
                    }
                )
                continue
            report_candidates.append(
                {
                    "name": clean_name(item["name"], item["api"]),
                    "api": item["api"],
                    "origin": item["origin"],
                    "baseline": item["baseline"] is not None,
                    "searchHits": item.get("search_hits", 0),
                    "playHits": item.get("play_hits", 0),
                    "catalogueOk": item.get("catalogue_ok", 0),
                    "responded": item.get("responded", 0),
                    "latencyMs": item.get("latencies", []),
                    "errors": item.get("errors", [])[:3],
                }
            )
        report = {
            "generatedAt": datetime.now(timezone.utc).isoformat(),
            "samples": cli.sample_titles,
            "thresholds": {
                "searchHits": cli.min_search_hits,
                "playHits": cli.min_play_hits,
                "verifyRuns": cli.verify_runs,
                "retireAfter": cli.retire_after,
            },
            "outageGuard": outage_guard,
            "guardReason": (
                "run incomplete"
                if run_incomplete
                else "no catalogue responses"
                if valid == 0
                else "catalogue response drop"
                if drop_guard
                else None
            ),
            "reusedPrevious": reused_previous,
            "changed": changed,
            "candidates": report_candidates,
        }
        report["summary"] = {
            "sources": len(pool.get("sources", [])),
            "enabled": len(enabled),
            "automatic": sum(
                1
                for row in pool.get("sources", [])
                if str(row.get("key") or "").startswith("auto-")
            ),
            "automaticEnabled": sum(
                1
                for row in enabled
                if str(row.get("key") or "").startswith("auto-")
            ),
            "verifiedNow": sum(
                1 for item in compiled if verified(item, cli)
            ),
            "responded": responded,
            "valid": valid,
            "runIncomplete": run_incomplete,
        }

        if cli.dry_run:
            print(json.dumps(report["summary"], ensure_ascii=False))
            return 0

        writes = [
            (publish_dir / "report.json", report),
            (report_path, report),
        ]
        if not cli.offline and not outage_guard:
            if changed:
                writes.append((publish_path, pool))
            writes.append((state_path, state))
            if cli.update_bundled and baseline != pool:
                writes.append((BASELINE, pool))
        elif cli.offline and cli.update_bundled and baseline != pool:
            writes.append((BASELINE, pool))
        write_json_many(writes)

        print(
            f"{report['summary']['sources']} sources, "
            f"{report['summary']['enabled']} enabled, "
            f"{report['summary']['automatic']} automatic, "
            f"changed={changed}, outage={outage_guard}"
        )
        print(publish_path)
        if outage_guard and not reused_previous:
            return 2
        if outage_guard and cli.fail_on_outage:
            return 2
        return 0


if __name__ == "__main__":
    sys.exit(main())
