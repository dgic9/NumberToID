#!/usr/bin/env python3
"""
HITECK PAID SRC — SQLite Lookup API (Railway Edition)
Usage: python api.py  |  uvicorn api:app --host 0.0.0.0 --port $PORT
"""
import os, sys, time, struct, re, threading, logging, socket
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
from contextlib import asynccontextmanager
from datetime import datetime, timezone

# ---------- configuration (env-driven for Railway) ----------
HF_S3_ENDPOINT = os.environ.get("HF_S3_ENDPOINT", "https://shahidxyz1.s3.hf.co")
HF_BUCKET_NAME = os.environ.get("HF_BUCKET_NAME", "HITECK-ROOTXAKSHIT-PAID-T77xyz")
HF_OBJECT_KEY  = os.environ.get("HF_OBJECT_KEY", "")

AWS_ACCESS_KEY_ID     = os.environ.get("AWS_ACCESS_KEY_ID", "")
AWS_SECRET_ACCESS_KEY = os.environ.get("AWS_SECRET_ACCESS_KEY", "")

API_KEY          = os.environ.get("API_KEY", "ROOTXAKSHIT-PAID-SRC")
HOST             = os.environ.get("HOST", "0.0.0.0")
PORT             = int(os.environ.get("PORT", "8000"))
FETCH_WORKERS    = int(os.environ.get("FETCH_WORKERS", "32"))
PAGE_CACHE_LIMIT = int(os.environ.get("PAGE_CACHE_LIMIT", "50000"))
WARMUP_ON_START  = os.environ.get("WARMUP_ON_START", "true").lower() == "true"
LOOKUP_DEADLINE  = int(os.environ.get("LOOKUP_DEADLINE", "240"))

BRAND      = os.environ.get("BRAND", "HITECK PAID SRC")
TG_SUPPORT = os.environ.get("TG_SUPPORT", "https://t.me/mrmohitmod")
TG_CONTACT = os.environ.get("TG_CONTACT", "https://t.me/mrmohitmod")
TG_SUPPORT_NAME = TG_SUPPORT.rstrip("/").split("/")[-1]
TG_CONTACT_NAME = TG_CONTACT.rstrip("/").split("/")[-1]

# ---------- dependency bootstrap (safety net) ----------
def _ensure(pkg, imp=None):
    try: __import__(imp or pkg)
    except ImportError:
        print(f"[setup] installing {pkg} ...")
        import subprocess
        subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", pkg])

_ensure("fastapi")
_ensure("uvicorn")
_ensure("boto3")

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import HTMLResponse

logger = logging.getLogger("hiteck")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

PAGE = 4096

# ---------- s3 client ----------
_CLIENT = None
_CLIENT_LOCK = threading.Lock()

def s3_client():
    global _CLIENT
    with _CLIENT_LOCK:
        if _CLIENT: return _CLIENT
        _CLIENT = boto3.client(
            "s3",
            endpoint_url=HF_S3_ENDPOINT,
            aws_access_key_id=AWS_ACCESS_KEY_ID,
            aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
            config=Config(
                region_name="us-east-1",
                s3={"addressing_style": "path"},
                request_checksum_calculation="when_required",
                response_checksum_validation="when_required",
                connect_timeout=6, read_timeout=12,
                max_pool_connections=128,
                retries={"max_attempts": 3, "mode": "adaptive"},
            ),
        )
    return _CLIENT

# ---------- object key resolution ----------
OBJECT_KEY = HF_OBJECT_KEY
_KEY_LOCK = threading.Lock()

def get_object_key():
    global OBJECT_KEY
    if OBJECT_KEY: return OBJECT_KEY
    with _KEY_LOCK:
        if OBJECT_KEY: return OBJECT_KEY
        # 1. Try known default names
        for c in ("users_data.db", "users_data.sqlite", "data.db"):
            try:
                s3_client().head_object(Bucket=HF_BUCKET_NAME, Key=c)
                OBJECT_KEY = c
                logger.info("object resolved: %s", c)
                return c
            except ClientError as e:
                logger.warning(f"head_object failed for {c}: {e.response['Error']['Code']}")
            except Exception as e:
                logger.warning(f"head_object failed for {c}: {e}")
                
        # 2. Try listing all objects and finding .db
        try:
            resp = s3_client().list_objects_v2(Bucket=HF_BUCKET_NAME)
            dbs = [o["Key"] for o in resp.get("Contents", [])
                   if o["Key"].lower().endswith((".db", ".sqlite", ".sqlite3"))]
            if dbs:
                OBJECT_KEY = dbs[0]
                logger.info("object resolved via listing: %s", OBJECT_KEY)
                return OBJECT_KEY
            else:
                logger.error("list_objects_v2 succeeded but no .db/.sqlite files found in bucket.")
        except ClientError as e:
            logger.error(f"list_objects_v2 failed: {e.response['Error']['Code']} - {e.response['Error']['Message']}")
        except Exception as e:
            logger.error(f"list_objects_v2 failed: {e}")
            
        raise HTTPException(503, "no SQLite object found in bucket. Check HF_OBJECT_KEY or credentials.")

def require_key(value):
    if not API_KEY: return
    if not value or value != API_KEY:
        raise HTTPException(401, "invalid or missing X-API-Key")

# ---------- page cache ----------
CACHE = OrderedDict(); CACHE_LOCK = threading.Lock()
STATS = {"remote": 0, "cache": 0, "bytes": 0}; STATS_LOCK = threading.Lock()

def _read_range(start, length):
    key = get_object_key()
    r = s3_client().get_object(Bucket=HF_BUCKET_NAME, Key=key,
                               Range=f"bytes={start}-{start+length-1}")
    body = r["Body"]
    try: data = body.read()
    finally: body.close()
    with STATS_LOCK: STATS["bytes"] += len(data)
    if len(data) != length:
        raise ValueError(f"short read {len(data)}/{length}")
    return data

def page(n):
    with CACHE_LOCK:
        if n in CACHE:
            CACHE.move_to_end(n)
            with STATS_LOCK: STATS["cache"] += 1
            return CACHE[n]
    d = _read_range((n - 1) * PAGE, PAGE)
    with CACHE_LOCK:
        CACHE[n] = d
        CACHE.move_to_end(n)
        while len(CACHE) > PAGE_CACHE_LIMIT:
            CACHE.popitem(last=False)
    with STATS_LOCK: STATS["remote"] += 1
    return d

# ---------- sqlite primitives ----------
def varint(b, off):
    v = 0
    for i in range(9):
        x = b[off + i]
        if i == 8: return (v << 8) | x, off + 9
        v = (v << 7) | (x & 0x7F)
        if not (x & 0x80): return v, off + i + 1
    raise ValueError("bad varint")

def record(payload):
    hsize, pos = varint(payload, 0)
    serials = []
    while pos < hsize:
        s, pos = varint(payload, pos)
        serials.append(s)
    body = hsize; out = []
    for s in serials:
        if s == 0: out.append(None); n = 0
        elif s in (8, 9): out.append(0 if s == 8 else 1); n = 0
        elif s in (10, 11): raise ValueError("reserved serial")
        elif s >= 12:
            n = (s - 12) // 2 if s % 2 == 0 else (s - 13) // 2
            raw = payload[body:body + n]
            out.append(raw.decode("utf-8", "replace") if s % 2 else raw.hex())
        else:
            n = {1:1, 2:2, 3:3, 4:4, 5:6, 6:8, 7:8}[s]
            raw = payload[body:body + n]
            out.append(struct.unpack(">d", raw)[0] if s == 7
                       else int.from_bytes(raw, "big", signed=True))
        body += n
    return out

def kcmp(v, target):
    if isinstance(v, str): return (v > target) - (v < target)
    if isinstance(v, int) and target.isdigit():
        n = int(target); return (v > n) - (v < n)
    return 1

def schema_objects():
    p = page(1)
    if p[100] != 0x0D: raise ValueError(f"page 1 type 0x{p[100]:02x}")
    count = int.from_bytes(p[103:105], "big")
    usable = PAGE - p[20]; objs = []
    for i in range(count):
        ptr = int.from_bytes(p[108 + 2*i:110 + 2*i], "big")
        psize, pos = varint(p, ptr)
        _, pos = varint(p, pos)
        if psize > usable - 35 or pos + psize > PAGE: continue
        vals = record(p[pos:pos + psize])
        if len(vals) >= 5:
            objs.append(dict(type=vals[0], name=vals[1], table=vals[2],
                             root=vals[3], sql=vals[4]))
    return objs

def column_names(sql):
    m = re.search(r"\((.*)\)\s*$", sql or "", re.DOTALL)
    if not m: return []
    parts, depth, tok = [], 0, ""
    for ch in m.group(1):
        if ch == "(": depth += 1
        elif ch == ")": depth -= 1
        if ch == "," and depth == 0: parts.append(tok); tok = ""
        else: tok += ch
    if tok.strip(): parts.append(tok)
    cols = []
    for part in parts:
        tk = part.split()
        if not tk: continue
        ident = tk[0].strip('"[]`')
        if ident.upper() in {"PRIMARY","UNIQUE","CHECK","FOREIGN","CONSTRAINT"}: continue
        cols.append(ident)
    return cols

def find_rowids_fast(index_root, target, max_pages=256):
    rowids, walked, seen = [], 0, set()
    stack = [(index_root, None, None)]
    while stack and walked < max_pages:
        n, lo, hi = stack.pop()
        if n in seen: continue
        seen.add(n); walked += 1
        p = page(n); t = p[0]
        if t == 0x0A:
            count = int.from_bytes(p[3:5], "big")
            for i in range(count):
                off = int.from_bytes(p[8 + 2*i:10 + 2*i], "big")
                psize, pos = varint(p, off)
                if psize > PAGE or pos + psize > PAGE: continue
                vals = record(p[pos:pos + psize])
                if not vals: continue
                k = vals[0]
                if lo is not None and kcmp(k, lo) <= 0: continue
                if hi is not None and kcmp(k, hi) > 0: continue
                if kcmp(k, target) == 0 and isinstance(vals[-1], int):
                    rowids.append(vals[-1])
            continue
        if t != 0x02: raise ValueError(f"bad index page 0x{t:02x}")
        count = int.from_bytes(p[3:5], "big")
        right = int.from_bytes(p[8:12], "big")
        children = []
        for i in range(count):
            off = int.from_bytes(p[12 + 2*i:14 + 2*i], "big")
            child = int.from_bytes(p[off:off + 4], "big")
            psize, pos = varint(p, off + 4)
            sep = None
            if psize <= PAGE and pos + psize <= PAGE:
                v = record(p[pos:pos + psize])
                if v: sep = v[0]
            children.append((child, sep))
        children.append((right, None))
        for i, (child, sep) in enumerate(children):
            cl = lo if i == 0 else children[i - 1][1]
            ch = hi if sep is None else sep
            if cl is not None and kcmp(target, cl) <= 0 and i > 0: continue
            if ch is not None and kcmp(target, ch) > 0: continue
            stack.append((child, cl, ch))
    uniq, seen2 = [], set()
    for r in rowids:
        if r not in seen2:
            seen2.add(r); uniq.append(r)
    return uniq, walked

def find_rowids_exhaustive(index_root, target, limit=200000, deadline_s=LOOKUP_DEADLINE):
    t0 = time.time()
    rowids = []; visited = {index_root}
    pages_done = 0; deadline_hit = limit_hit = False
    ex = ThreadPoolExecutor(max_workers=FETCH_WORKERS)
    try:
        pending = {ex.submit(page, index_root)}
        while pending:
            if pages_done >= limit: limit_hit = True; break
            if time.time() - t0 > deadline_s: deadline_hit = True; break
            done, pending = wait(pending, timeout=2.0, return_when=FIRST_COMPLETED)
            new_children = []
            for fut in done:
                try: p = fut.result()
                except Exception: continue
                pages_done += 1
                if not p or len(p) != PAGE: continue
                t = p[0]
                if t == 0x0A:
                    count = int.from_bytes(p[3:5], "big")
                    for i in range(count):
                        off = int.from_bytes(p[8 + 2*i:10 + 2*i], "big")
                        if off + 2 > PAGE: continue
                        try: psize, pos = varint(p, off)
                        except Exception: continue
                        if psize > PAGE or pos + psize > PAGE: continue
                        try: vals = record(p[pos:pos + psize])
                        except Exception: continue
                        if vals and kcmp(vals[0], target) == 0 and isinstance(vals[-1], int):
                            rowids.append(vals[-1])
                elif t == 0x02:
                    count = int.from_bytes(p[3:5], "big")
                    right = int.from_bytes(p[8:12], "big")
                    if right not in visited:
                        visited.add(right); new_children.append(right)
                    for i in range(count):
                        off = int.from_bytes(p[12 + 2*i:14 + 2*i], "big")
                        if off + 4 > PAGE: continue
                        child = int.from_bytes(p[off:off + 4], "big")
                        if child not in visited:
                            visited.add(child); new_children.append(child)
            for c in new_children:
                if pages_done + len(pending) >= limit: limit_hit = True; break
                pending.add(ex.submit(page, c))
    finally:
        ex.shutdown(wait=False, cancel_futures=True)
    uniq, seen2 = [], set()
    for r in rowids:
        if r not in seen2:
            seen2.add(r); uniq.append(r)
    return uniq, pages_done, (not limit_hit and not deadline_hit)

def read_overflow(p, pos, psize, usable):
    max_local = usable - 35
    local = max_local - ((max_local - 12) % (usable - 4))
    first = p[pos:pos + local]; rest = psize - local
    nxt = int.from_bytes(p[pos + local:pos + local + 4], "big")
    chunks = [first]; guard = 0
    while rest > 0 and nxt:
        if guard > 10000: raise ValueError("overflow chain too long")
        guard += 1
        ov = page(nxt)
        chunk = ov[4:4 + min(rest, usable - 4)]
        chunks.append(chunk); rest -= len(chunk)
        nxt = int.from_bytes(ov[0:4], "big")
    return record(b"".join(chunks))

def lookup_rowid(table_root, rid, max_pages=64):
    n, seen = table_root, set()
    for _ in range(max_pages):
        if n in seen: raise ValueError("b-tree cycle")
        seen.add(n)
        p = page(n); t = p[0]
        if t == 0x0D:
            count = int.from_bytes(p[3:5], "big")
            lo, hi = 0, count - 1
            while lo <= hi:
                mid = (lo + hi) // 2
                off = int.from_bytes(p[8 + 2*mid:10 + 2*mid], "big")
                psize, pos = varint(p, off)
                rowid, pos = varint(p, pos)
                if rowid == rid:
                    usable = PAGE - p[20]; max_local = usable - 35
                    if psize <= max_local and pos + psize <= PAGE:
                        return record(p[pos:pos + psize])
                    return read_overflow(p, pos, psize, usable)
                if rowid < rid: lo = mid + 1
                else: hi = mid - 1
            return None
        if t == 0x05:
            count = int.from_bytes(p[3:5], "big")
            right = int.from_bytes(p[8:12], "big")
            lo, hi = 0, count - 1; chosen = right
            while lo <= hi:
                mid = (lo + hi) // 2
                off = int.from_bytes(p[12 + 2*mid:14 + 2*mid], "big")
                child = int.from_bytes(p[off:off + 4], "big")
                k, _ = varint(p, off + 4)
                if rid <= k: chosen = child; hi = mid - 1
                else: lo = mid + 1
            n = chosen; continue
        raise ValueError(f"bad table page 0x{t:02x}")
    raise ValueError("traversal limit exceeded")

def lookup_rows_parallel(table_root, rowids):
    if not rowids: return {}
    if len(rowids) == 1:
        return {rowids[0]: lookup_rowid(table_root, rowids[0])}
    with ThreadPoolExecutor(max_workers=min(FETCH_WORKERS, len(rowids))) as ex:
        fs = {rid: ex.submit(lookup_rowid, table_root, rid) for rid in rowids}
        return {rid: f.result() for rid, f in fs.items()}

def _warmup():
    try:
        get_object_key()
        objs = schema_objects()
        for o in objs:
            if o["type"] in ("table", "index") and isinstance(o.get("root"), int) and o["root"] >= 2:
                try: page(o["root"])
                except Exception: pass
        logger.info("warmup complete: %d pages cached", len(CACHE))
    except Exception as e:
        logger.warning("warmup failed: %s", e)

# ---------- app ----------
@asynccontextmanager
async def _lifespan(app):
    if WARMUP_ON_START:
        threading.Thread(target=_warmup, daemon=True).start()
    yield

app = FastAPI(title="HITECK PAID SRC — Lookup API", version="1.4.0", lifespan=_lifespan)

@app.get("/")
def root():
    try: obj = get_object_key()
    except Exception: obj = "(not resolved)"
    
    return {
        "brand": BRAND, "paid_src": True,
        "api_key": API_KEY,
        "support": TG_SUPPORT, "contact": TG_CONTACT,
        "endpoint": HF_S3_ENDPOINT,
        "bucket": HF_BUCKET_NAME,
        "object": obj,
        "endpoints": ["/health", "/dashboard", "/db/inspect",
                      "/db/schema-check", "/db/lookup?number=X"],
    }

@app.get("/health")
def health():
    return {"status": "ok", "brand": BRAND, "paid_src": True,
            "cached_pages": len(CACHE),
            "time": datetime.now(timezone.utc).isoformat()}

@app.get("/db/inspect")
def db_inspect(x_api_key: str | None = Header(default=None)):
    require_key(x_api_key)
    try:
        key = get_object_key()
        head = s3_client().head_object(Bucket=HF_BUCKET_NAME, Key=key)
        size = head["ContentLength"]
        t0 = time.perf_counter()
        hdr = _read_range(0, 100)
        dt = round((time.perf_counter() - t0) * 1000, 2)
        ok = hdr.startswith(b"SQLite format 3\x00")
        ps = int.from_bytes(hdr[16:18], "big") or 65536
        if ps == 1: ps = 65536
        enc = {1:"UTF-8", 2:"UTF-16le", 3:"UTF-16be"}.get(int.from_bytes(hdr[56:60], "big"), "?")
        return {"brand": BRAND, "paid_src": True,
                "bucket": HF_BUCKET_NAME, "object": key,
                "size_bytes": size, "size_gb": round(size / 1e9, 3),
                "last_modified": head.get("LastModified").isoformat() if head.get("LastModified") else None,
                "is_sqlite": ok, "page_size": ps, "encoding": enc,
                "read_latency_ms": dt}
    except (ClientError, BotoCoreError) as e:
        raise HTTPException(502, f"storage error: {e}")

@app.get("/db/schema-check")
def db_schema_check(x_api_key: str | None = Header(default=None)):
    require_key(x_api_key)
    try:
        objs = schema_objects()
        return {"brand": BRAND, "paid_src": True,
                "tables": [{"name": o["name"], "root": o["root"]} for o in objs if o["type"] == "table"],
                "indexes": [{"name": o["name"], "table": o["table"], "root": o["root"]}
                            for o in objs if o["type"] == "index"]}
    except Exception as e:
        raise HTTPException(422, f"schema parse failed: {e}")

@app.get("/db/lookup")
def db_lookup(number: str, full: bool = False, limit: int = 200000,
              deadline: int = LOOKUP_DEADLINE,
              x_api_key: str | None = Header(default=None)):
    require_key(x_api_key)
    t_start = time.perf_counter()
    target = number.strip()
    if not target or len(target) > 32 or not target.isdigit():
        raise HTTPException(400, "number must be digits, max 32")
    try:
        objs = schema_objects()
        idx = next((o for o in objs if o["type"] == "index"
                    and o["name"] == "idx_mobile" and o["table"] == "users"), None)
        tbl = next((o for o in objs if o["type"] == "table" and o["name"] == "users"), None)
        if not idx or not tbl:
            raise HTTPException(422, "schema mismatch: users or idx_mobile missing")
        cols = column_names(tbl.get("sql") or "")

        t1 = time.perf_counter()
        rowids, walked = find_rowids_fast(idx["root"], target)
        fast_ms = round((time.perf_counter() - t1) * 1000, 2)

        definitive = bool(rowids)
        exhaust_ms = 0
        pages_scanned = walked

        if not rowids and full:
            t2 = time.perf_counter()
            rowids, pages_done, definitive = find_rowids_exhaustive(
                idx["root"], target, limit=limit, deadline_s=deadline)
            pages_scanned = pages_done
            exhaust_ms = round((time.perf_counter() - t2) * 1000, 2)

        if not rowids:
            return {"status": "not_found", "success": False, "definitive": definitive,
                    "brand": BRAND, "paid_src": True,
                    "number": target, "count": 0, "data": [],
                    "pages": {"fast_walked": walked,
                              "exhaustive_scanned": pages_scanned if full else 0,
                              "remote": STATS["remote"], "cache_hits": STATS["cache"],
                              "bytes": STATS["bytes"]},
                    "timings": {"fast_ms": fast_ms, "exhaustive_ms": exhaust_ms,
                                "total_ms": round((time.perf_counter() - t_start) * 1000, 2)},
                    "note": ("not found (definitive)" if definitive
                             else "not found (fast path only — may exist)")}

        t3 = time.perf_counter()
        records = lookup_rows_parallel(tbl["root"], rowids)
        rows = []
        for rid in rowids:
            rec = records.get(rid)
            if rec is None: continue
            row = {c: (rec[i] if i < len(rec) else None) for i, c in enumerate(cols)}
            addr = row.get("address")
            if isinstance(addr, str):
                row["formatted_address"] = ", ".join(p.strip() for p in addr.split("!") if p.strip())
            rows.append(row)
        fetch_ms = round((time.perf_counter() - t3) * 1000, 2)

        return {"status": "success", "success": True, "definitive": True,
                "brand": BRAND, "paid_src": True,
                "number": target, "count": len(rows), "data": rows,
                "pages": {"fast_walked": walked,
                          "remote": STATS["remote"], "cache_hits": STATS["cache"],
                          "bytes": STATS["bytes"]},
                "timings": {"fast_ms": fast_ms, "exhaustive_ms": exhaust_ms,
                            "fetch_ms": fetch_ms,
                            "total_ms": round((time.perf_counter() - t_start) * 1000, 2)}}
    except HTTPException:
        raise
    except (ClientError, BotoCoreError) as e:
        raise HTTPException(502, f"storage error: {e}")
    except (ValueError, IndexError, UnicodeError) as e:
        raise HTTPException(422, f"parse error: {e}")

# ---------- dashboard ----------
_DASH = """<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>__BRAND__ — Lookup</title>
<style>
:root{--bg:#060a14;--card:#0f1d31;--line:#1c3452;--text:#eaf2ff;--muted:#8aa0bd;--brand:#2d8cff;--brand2:#7a5cff;--ok:#22d18d;--bad:#ff5a5f}
*{box-sizing:border-box}
body{margin:0;background:radial-gradient(1200px 600px at 20% -10%,#12203a 0%,var(--bg) 55%) no-repeat,var(--bg);color:var(--text);font:15px system-ui,-apple-system,"Segoe UI",Roboto,sans-serif;min-height:100vh}
main{max-width:980px;margin:0 auto;padding:22px 16px 40px}
.brand{display:flex;align-items:center;gap:12px;flex-wrap:wrap}
.logo{width:44px;height:44px;border-radius:12px;background:linear-gradient(135deg,var(--brand),var(--brand2));display:grid;place-items:center;font-weight:800;letter-spacing:-1px}
h1{margin:0;font-size:22px;letter-spacing:-.3px}
.sub{color:var(--muted);font-size:13px;margin-top:2px}
.pill{display:inline-flex;align-items:center;gap:6px;padding:6px 10px;border-radius:999px;background:linear-gradient(90deg,#ffb020,#ff5a5f);color:#0a1220;font-weight:800;font-size:12px;letter-spacing:.5px}
.card{background:var(--card);border:1px solid var(--line);border-radius:16px;padding:16px;margin:14px 0;box-shadow:0 10px 30px rgba(0,0,0,.25)}
.row{display:flex;gap:8px;flex-wrap:wrap}
input{flex:1;min-width:180px;background:#060d18;color:#fff;border:1px solid var(--line);border-radius:10px;padding:12px;font-size:15px}
input:focus{outline:2px solid var(--brand);border-color:transparent}
button{background:linear-gradient(135deg,var(--brand),var(--brand2));color:#fff;border:0;border-radius:10px;padding:11px 16px;font-weight:700;cursor:pointer;font-size:14px}
button.ghost{background:transparent;border:1px solid var(--line);color:var(--text)}
button.bad{background:linear-gradient(135deg,#ff5a5f,#ff2d6f)}
.lbl{color:var(--muted);font-size:12px;margin-bottom:6px;letter-spacing:.3px;text-transform:uppercase}
.meta{display:grid;grid-template-columns:repeat(auto-fit,minmax(180px,1fr));gap:10px}
.m{background:#0a1626;border:1px solid var(--line);border-radius:12px;padding:12px}
.m .v{font-family:ui-monospace,monospace;font-size:12px;color:#cfe2ff;word-break:break-all;margin-top:4px}
.m .k{color:var(--muted);font-size:11px;text-transform:uppercase;letter-spacing:.4px}
pre{white-space:pre-wrap;word-break:break-word;font:12px ui-monospace,monospace;background:#040a13;border:1px solid var(--line);border-radius:12px;padding:14px;max-height:540px;overflow:auto;margin:0;color:#dbe8ff}
.msg{margin-top:10px;font-size:13px;color:var(--muted)}
.msg.ok{color:var(--ok)}.msg.bad{color:var(--bad)}
.tg{display:inline-flex;align-items:center;gap:8px;padding:9px 14px;border-radius:10px;background:#1c8ef9;color:#fff;font-weight:700;text-decoration:none;font-size:13px}
.tg.alt{background:#7a5cff}
.foot{color:var(--muted);font-size:12px;text-align:center;margin-top:20px;line-height:1.6}
.h2{font-size:15px;margin:0 0 8px;letter-spacing:.3px}
.grid{display:grid;grid-template-columns:1fr 1fr;gap:12px}
@media(max-width:640px){.grid{grid-template-columns:1fr}}
.status{display:inline-flex;align-items:center;gap:6px;padding:4px 10px;border-radius:999px;font-size:12px;font-weight:600;border:1px solid var(--line);color:var(--muted)}
.status .dot{width:8px;height:8px;border-radius:50%;background:#555}
.status.ok .dot{background:var(--ok);box-shadow:0 0 8px var(--ok)}
.status.bad .dot{background:var(--bad);box-shadow:0 0 8px var(--bad)}
</style></head>
<body><main>

<header class="brand">
  <div class="logo">HT</div>
  <div>
    <h1>__BRAND__</h1>
    <div class="sub">Fast read-only SQLite lookup</div>
  </div>
  <span class="pill">PAID SRC · PURCHASED</span>
</header>

<section class="card">
  <div class="grid">
    <div class="m"><div class="k">Endpoint</div><div class="v">__ENDPOINT__</div></div>
    <div class="m"><div class="k">Bucket / Object</div><div class="v">__BUCKET__ / __OBJECT__</div></div>
  </div>
</section>

<section class="card">
  <div class="row" style="justify-content:space-between;align-items:center">
    <div class="h2" style="margin:0">Access</div>
    <span class="status" id="st"><span class="dot"></span><span id="stText">checking…</span></span>
  </div>
  <div class="lbl" style="margin-top:10px">License key (API key)</div>
  <div class="row">
    <input id="k" placeholder="X-API-Key" value="__API_KEY__">
    <button class="ghost" onclick="saveKey()">Save</button>
  </div>
  <div class="msg" id="khint">Pre-filled from server. Use as X-API-Key header.</div>
</section>

<section class="card">
  <div class="h2">Lookup number</div>
  <div class="row" style="margin-top:8px">
    <input id="n" placeholder="e.g. 9876543210" inputmode="numeric">
    <button onclick="doLookup(false)">Fast lookup</button>
    <button class="bad" onclick="doLookup(true)">Full scan</button>
  </div>
  <div class="msg" id="msg">Ready.</div>
</section>

<section class="card">
  <div class="row" style="justify-content:space-between;align-items:center;margin-bottom:10px">
    <div class="h2" style="margin:0">Result</div>
    <button class="ghost" onclick="copyOut()">Copy JSON</button>
  </div>
  <pre id="out">// result appears here</pre>
</section>

<section class="card">
  <div class="h2">Support &amp; Contact</div>
  <div class="row" style="margin-top:8px">
    <a class="tg" href="__TG1__" target="_blank" rel="noopener">Support · @__TG1_NAME__</a>
    <a class="tg alt" href="__TG2__" target="_blank" rel="noopener">Contact · @__TG2_NAME__</a>
  </div>
</section>

<div class="foot">
  <b>__BRAND__</b> · Licensed to a paid customer.<br>
  Bucket: <b>__BUCKET__</b> · Object: <b>__OBJECT__</b>
</div>

</main>
<script>
const $=id=>document.getElementById(id);
$('k').value = sessionStorage.getItem('hk') || '__API_KEY__';
$('n').addEventListener('keydown', e=>{ if(e.key==='Enter') doLookup(false); });
function saveKey(){ sessionStorage.setItem('hk', $('k').value.trim()); msg('Key saved', 'ok'); }
function msg(t, cls){ const e=$('msg'); e.textContent=t; e.className='msg '+(cls||''); }
async function ping(){
  const t0=performance.now();
  try{
    await fetch('/health').then(r=>r.json());
    const ms = Math.round(performance.now()-t0);
    $('st').className='status ok'; $('stText').textContent='online · '+ms+' ms';
  }catch(e){ $('st').className='status bad'; $('stText').textContent='offline'; }
}
async function doLookup(full){
  const k=$('k').value.trim(), n=$('n').value.trim();
  if(!n){ msg('Enter a number', 'bad'); return; }
  if(!/^\\d+$/.test(n)){ msg('Digits only', 'bad'); return; }
  msg('Querying…'); $('out').textContent='// running…';
  const t0=performance.now();
  const url=`/db/lookup?number=${encodeURIComponent(n)}${full?'&full=true':''}`;
  try{
    const r = await fetch(url, {headers:k?{'X-API-Key':k}:{}});
    const j = await r.json();
    const dt = Math.round(performance.now()-t0);
    $('out').textContent = JSON.stringify(j, null, 2);
    if(r.ok){
      const st = j.status || 'unknown';
      const cnt = (j.count!=null)?j.count:0;
      msg(`${st} · ${cnt} row(s) · ${dt} ms` + (j.definitive===false?' · non-definitive':''),
          st==='success'?'ok':'');
    } else {
      msg('error: ' + (typeof j.detail==='string'?j.detail:JSON.stringify(j.detail)), 'bad');
    }
  }catch(e){ msg('network error: '+e.message, 'bad'); }
}
function copyOut(){
  navigator.clipboard?.writeText($('out').textContent)
    .then(()=>msg('Copied','ok')).catch(()=>msg('Copy failed','bad'));
}
ping(); setInterval(ping, 15000);
</script>
</body></html>"""

@app.get("/dashboard", response_class=HTMLResponse)
def dashboard():
    try: obj = get_object_key()
    except Exception: obj = "(resolved on first query)"
    return HTMLResponse(
        _DASH
        .replace("__BRAND__", BRAND)
        .replace("__API_KEY__", API_KEY)
        .replace("__ENDPOINT__", HF_S3_ENDPOINT)
        .replace("__BUCKET__", HF_BUCKET_NAME)
        .replace("__OBJECT__", obj)
        .replace("__TG1__", TG_SUPPORT)
        .replace("__TG2__", TG_CONTACT)
        .replace("__TG1_NAME__", TG_SUPPORT_NAME)
        .replace("__TG2_NAME__", TG_CONTACT_NAME)
    )

# ---------- port selection (local-dev fallback only) ----------
def _pick_port(preferred):
    for p in [preferred] + list(range(preferred + 1, preferred + 20)):
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            s.bind((HOST, p))
            s.close()
            return p
        except OSError:
            s.close()
            continue
    raise RuntimeError(f"no free port between {preferred} and {preferred + 20}")

# ---------- entry ----------
if __name__ == "__main__":
    line = "─" * 60

    if os.environ.get("PORT"):
        chosen_port = int(os.environ["PORT"])
    else:
        try:
            chosen_port = _pick_port(PORT)
        except RuntimeError as e:
            print(f"  ERROR: {e}")
            sys.exit(1)

    print(f"\n{line}")
    print(f"  {BRAND}")
    print(f"{line}")
    print(f"  Endpoint    : {HF_S3_ENDPOINT}")
    print(f"  Bucket      : {HF_BUCKET_NAME}")
    print(f"  Object      : {HF_OBJECT_KEY or '(auto)'}")
    print(f"  API key     : {API_KEY or '(disabled)'}")
    print(f"  Workers     : {FETCH_WORKERS}   Cache: {PAGE_CACHE_LIMIT} pages")
    print(f"  Host / Port : {HOST}:{chosen_port}")
    print(f"{line}")
    print(f"  Dashboard   : http://{HOST}:{chosen_port}/dashboard")
    print(f"  Health      : http://{HOST}:{chosen_port}/health")
    print(f"{line}")
    print(f"  Telegram    : {TG_SUPPORT}")
    print(f"              : {TG_CONTACT}")
    print(f"{line}\n")

    import uvicorn
    uvicorn.run(app, host=HOST, port=chosen_port, log_level="info")
