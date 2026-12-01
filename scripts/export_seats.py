#!/usr/bin/env python3
"""可选增强：用东方财富 datacenter-web 重建龙虎榜席位统计 seats.json。

原上游 zentaox/signal 账号注销后 data/seats.json 冻结在 2026-11-23。
本脚本不依赖任何第三方库，直接读东财公开数据接口，按原文件结构输出：
  {"_source", "updated", "days", "seats":[{name,type,n,buy_yi,net_yi,d1,d5,d10,win5,n_perf,recent}]}

口径说明（与原上游不同，已写进 _source）：
  - 原生接口 RPT_BILLBOARD_DAILYDETAILSBUY 逐条席位买入明细（180 日）；
  - 后验收益取 RPT_DAILYBILLBOARD_DETAILSNEW 的 D1/D5/D10_CLOSE_ADJCHRATE（前复权），
    按 (代码, 交易日) 关联到席位；原上游的具体去重/窗口细节不可考，数值会有差异。
  - win5 = 买后 5 日收益 > 0 的比例（%），d1/d5/d10 为对应均值（%）。

用法：python3 scripts/export_seats.py --out out/seats.json --days 180
失败时对主管线无影响：调用方 continue-on-error。
"""
from __future__ import annotations

import argparse
import json
import ssl
import sys
import time
import urllib.parse
import urllib.request
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta, timezone

API = "https://datacenter-web.eastmoney.com/api/data/v1/get"
REPORT_BUY = "RPT_BILLBOARD_DAILYDETAILSBUY"
REPORT_DETAIL = "RPT_DAILYBILLBOARD_DETAILSNEW"
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
      "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120 Safari/537.36")


def log(m: str) -> None:
    print(m, flush=True)


def make_ctx() -> ssl.SSLContext:
    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    return ctx


def fetch_page(report: str, filt: str, page: int, size: int, ctx, retry: int = 3) -> list:
    params = {
        "reportName": report, "columns": "ALL", "filter": filt,
        "pageNumber": str(page), "pageSize": str(size),
        "sortColumns": "TRADE_DATE", "sortTypes": "-1",
        "source": "WEB", "client": "WEB",
    }
    url = API + "?" + urllib.parse.urlencode(params)
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Referer": "https://data.eastmoney.com/"})
    for attempt in range(retry):
        try:
            with urllib.request.urlopen(req, timeout=30, context=ctx) as resp:
                obj = json.loads(resp.read().decode("utf-8", "ignore"))
            return (obj.get("result") or {}).get("data", []) or []
        except Exception as e:
            if attempt == retry - 1:
                log(f"  ! {report} p{page} 失败：{str(e)[:80]}")
                return []
            time.sleep(1 + attempt)
    return []


def pull_all(report: str, filt: str, ctx, size: int = 500, workers: int = 4) -> list:
    params = {
        "reportName": report, "columns": "ALL", "filter": filt,
        "pageNumber": "1", "pageSize": str(size),
        "sortColumns": "TRADE_DATE", "sortTypes": "-1",
        "source": "WEB", "client": "WEB",
    }
    req = urllib.request.Request(API + "?" + urllib.parse.urlencode(params),
                                 headers={"User-Agent": UA, "Referer": "https://data.eastmoney.com/"})
    with urllib.request.urlopen(req, timeout=30, context=ctx) as resp:
        obj = json.loads(resp.read().decode("utf-8", "ignore"))
    result = obj.get("result") or {}
    pages = int(result.get("pages") or 1)
    rows = list(result.get("data") or [])
    log(f"  {report}: {result.get('count')} 条 / {pages} 页")
    if pages > 1:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = {pool.submit(fetch_page, report, filt, p, size, ctx): p
                       for p in range(2, pages + 1)}
            for fut in as_completed(futures):
                rows.extend(fut.result())
    return rows


def seat_type(name: str) -> str:
    if "机构专用" in name:
        return "机构专用"
    if "股通专用" in name:
        return "北向"
    return "营业部"


def mean(xs: list) -> float | None:
    return round(sum(xs) / len(xs), 2) if xs else None


def build(days: int, min_n: int) -> dict:
    ctx = make_ctx()
    today = datetime.now(timezone(timedelta(hours=8))).date()
    start = today - timedelta(days=days)
    filt = f"(TRADE_DATE>='{start.isoformat()}')(TRADE_DATE<='{today.isoformat()}')"
    log(f"[*] 回溯 {days} 天：{start} → {today}")

    buys = pull_all(REPORT_BUY, filt, ctx)
    details = pull_all(REPORT_DETAIL, filt, ctx)
    if len(buys) < 100 or len(details) < 20:
        raise RuntimeError(f"东财返回数据异常：buys={len(buys)} details={len(details)}")

    # 个股后验收益：同代码同日可能因不同上榜原因出现多条，取非空均值
    fwd_raw: dict[tuple, list] = defaultdict(list)
    names: dict[str, str] = {}
    for x in details:
        code = str(x.get("SECURITY_CODE") or "")
        d = str(x.get("TRADE_DATE") or "")[:10]
        if not code or not d:
            continue
        nm = x.get("SECURITY_NAME_ABBR")
        if nm:
            names[code] = str(nm)
        vals = (x.get("D1_CLOSE_ADJCHRATE"), x.get("D5_CLOSE_ADJCHRATE"), x.get("D10_CLOSE_ADJCHRATE"))
        fwd_raw[(code, d)].append(vals)
    fwd = {}
    for key, rows in fwd_raw.items():
        fwd[key] = tuple(mean([r[i] for r in rows if r[i] is not None]) for i in range(3))

    agg = defaultdict(lambda: {
        "n": 0, "buy": 0.0, "net": 0.0,
        "d1": [], "d5": [], "d10": [], "recent": [],
    })
    for x in buys:
        name = str(x.get("OPERATEDEPT_NAME") or "").strip()
        code = str(x.get("SECURITY_CODE") or "")
        d = str(x.get("TRADE_DATE") or "")[:10]
        if not name or not code or not d:
            continue
        a = agg[name]
        a["n"] += 1
        a["buy"] += float(x.get("BUY") or 0)
        a["net"] += float(x.get("NET") or 0)
        d1, d5, d10 = fwd.get((code, d), (None, None, None))
        if d1 is not None:
            a["d1"].append(d1)
        if d5 is not None:
            a["d5"].append(d5)
        if d10 is not None:
            a["d10"].append(d10)
        a["recent"].append({
            "date": d, "code": code, "name": names.get(code, code),
            "net": round(float(x.get("NET") or 0) / 1e4, 1), "d5": d5,
        })

    seats = []
    for name, a in agg.items():
        if a["n"] < min_n:
            continue
        d5s = a["d5"]
        seats.append({
            "name": name,
            "type": seat_type(name),
            "n": a["n"],
            "buy_yi": round(a["buy"] / 1e8, 2),
            "net_yi": round(a["net"] / 1e8, 2),
            "d1": mean(a["d1"]),
            "d5": mean(d5s),
            "d10": mean(a["d10"]),
            "win5": round(sum(1 for v in d5s if v > 0) / len(d5s) * 100) if d5s else None,
            "n_perf": len(d5s),
            "recent": sorted(a["recent"], key=lambda r: (r["date"], abs(r["net"])), reverse=True)[:8],
        })
    seats.sort(key=lambda s: s["n"], reverse=True)
    log(f"[*] 聚合席位 {len(agg)} 个，保留 n≥{min_n} 的 {len(seats)} 个")
    return {
        "_source": "来源：东方财富 datacenter-web 公开龙虎榜接口（自建重算，非原 Signal 数据）；"
                   "后验收益取 D1/D5/D10 前复权涨跌，与原站去重口径可能不同，仅供统计参考，不构成投资建议。",
        "updated": today.isoformat(),
        "days": days,
        "seats": seats,
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="out/seats.json")
    ap.add_argument("--days", type=int, default=180)
    ap.add_argument("--min-n", type=int, default=5)
    args = ap.parse_args()
    try:
        data = build(args.days, args.min_n)
    except Exception as e:
        log(f"[x] 重建失败：{e}")
        return 1
    path = args.out
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, separators=(",", ":"))
    log(f"[+] 写出 {path}（{len(data['seats'])} 席位）")
    return 0


if __name__ == "__main__":
    sys.exit(main())
