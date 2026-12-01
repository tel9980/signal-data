#!/usr/bin/env python3
"""可选增强：用东方财富公告接口重建个股事件时间线 ev.json。

原上游 zentaox/signal 账号注销后，s0–s9.json 里的 ev（近 3 个月公告事件）
冻结在 2026-11-24。本脚本直连东财公告接口 np-anotice-stock，按公告标题关键词
做**客观分类**（原站 kind 的值），按股票代码分组输出，结构与原 ev 一致：
  {"_source","updated","from","to","total","kinds":{...},"ev":{"000001":[{date,kind,grade,stop,title}]}}

分类只是标题关键词匹配，不推断"在途/走到哪一步"；与上游人工标注可能在口径上
不同，绝不构成投资建议。前端把 ev 按日期合并进个股时间线，并明确标数据源。

接口：https://np-anotice-stock.eastmoney.com/api/security/ann
  sr=-1&page_size=100&page_index=N&ann_type=A&client_source=web
  &begin_time=YYYY-MM-DD&end_time=YYYY-MM-DD
字段：art_code/codes[].stock_code/short_name/title/notice_date/columns[].column_name
"""
from __future__ import annotations

import argparse
import json
import os
import re
import ssl
import sys
import time
import urllib.parse
import urllib.request
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone

API = "https://np-anotice-stock.eastmoney.com/api/security/ann"
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
      "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120 Safari/537.36")

# 原站的 kind 值：只在标题命中关键词时标，不推断状态，不补"在途"含义
KIND_RULES = [
    ("重整在途", re.compile(r"预重整|重整")),
    ("重组在途", re.compile(r"筹划|停牌|重大资产重组|发行股份购买|购买资产|重组报告书|草案|预案.{0,12}重组")),
    ("定增在途", re.compile(r"向特定对象发行|非公开发行|摊薄即期回报|发行情况报告|发行过程和认购|认购对象|竞价结果|发行股份及支付现金")),
    ("减持在途", re.compile(r"减持|预披露")),
    ("摘帽在途", re.compile(r"撤销.{0,8}风险警示|申请撤销.{0,8}警示")),
    ("大厂定点", re.compile(r"定点|送样|验厂|量产")),
]
STOP_RE = re.compile(r"终止|撤回|不予注册|未通过|中止")
SOURCE_NOTE = ("东方财富公开公告接口 np-anotice-stock 重建；按公告标题关键词分类，"
               "不推断事件进度；与原上游人工标注口径不同，仅作客观事实展示，不构成投资建议。")


def log(m: str) -> None:
    print(m, flush=True)


def make_opener():
    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    return urllib.request.build_opener(
        urllib.request.ProxyHandler({}), urllib.request.HTTPSHandler(context=ctx))


def fetch_page(day: str, page: int, opener, retry: int = 3):
    q = urllib.parse.urlencode({
        "sr": "-1", "page_size": "100", "page_index": str(page),
        "ann_type": "A", "client_source": "web", "begin_time": day, "end_time": day,
    })
    req = urllib.request.Request(API + "?" + q, headers={"User-Agent": UA, "Referer": "https://data.eastmoney.com/"})
    for attempt in range(retry):
        try:
            with opener.open(req, timeout=25) as resp:
                obj = json.loads(resp.read().decode("utf-8", "ignore"))
            data = obj.get("data") or {}
            return (data.get("list") or [], data.get("total_hits") or 0)
        except Exception as e:
            if attempt == retry - 1:
                log(f"[!] {day}/{page} 拉取失败：{e}")
                return ([], 0)
            time.sleep(0.4 * (attempt + 1))
    return ([], 0)


def classification(title: str):
    for kind, rule in KIND_RULES:
        if rule.search(title):
            return kind
    return None


def trading_days(start: date, end: date) -> list:
    d = start
    out = []
    while d <= end:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d += timedelta(days=1)
    return out


def build(days: list, opener, reused=None) -> dict:
    reused = reused or {}       # {code: [entry]}，上一版 events.json 里落在窗口内的条目，直接复用不重拉
    tasks = []
    for day in days:
        first, total = fetch_page(day, 1, opener)
        tasks.append((day, first, (total + 99) // 100))
        log(f"[*] {day}：{total} 条，{(total + 99) // 100} 页")
    jobs = [(day, p) for day, first, pages in tasks for p in range(2, pages + 1)]
    if jobs:
        with ThreadPoolExecutor(max_workers=12) as ex:
            rest = list(ex.map(lambda t: fetch_page(t[0], t[1], opener)[0], jobs))
    else:
        rest = []
    rest_by_day = defaultdict(list)
    for (day, p), rows in zip(jobs, rest):
        rest_by_day[day].extend(rows)

    ev = defaultdict(list)
    for code, items in reused.items():
        ev[code].extend(items)
    kinds = Counter()
    total = 0
    for day, first, pages in tasks:
        for row in first + rest_by_day[day]:
            total += 1
            title = str(row.get("title") or "")
            kind = classification(title)
            if not kind:
                continue
            d = str(row.get("notice_date") or day)[:10]
            for c in row.get("codes") or []:
                code = str(c.get("stock_code") or "")
                if not code:
                    continue
                ev[code].append({
                    "date": d, "kind": kind,
                    "grade": "✅" if kind != "重整在途" else "",
                    "stop": bool(STOP_RE.search(title)),
                    "title": title,
                })
                kinds[kind] += 1
    for items in ev.values():
        for e in items:
            kinds[e.get("kind") or "其他"] += 1
    span = sorted({e["date"] for items in ev.values() for e in items})
    out = {
        "_source": SOURCE_NOTE,
        "updated": datetime.now(timezone(timedelta(hours=8))).strftime("%Y-%m-%d"),
        "from": span[0] if span else "", "to": span[-1] if span else "",
        "total": sum(len(v) for v in ev.values()),
        "raw_rows": total,
        "fetched_days": len(days),
        "kinds": dict(kinds),
        "ev": {k: sorted(v, key=lambda x: x["date"], reverse=True) for k, v in ev.items() if v},
    }
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="out/events.json")
    ap.add_argument("--days", type=int, default=90)
    ap.add_argument("--end", default="")
    ap.add_argument("--reuse", default="")
    args = ap.parse_args()
    now = datetime.now(timezone(timedelta(hours=8))).date()
    end = date.fromisoformat(args.end) if args.end else now
    start = end - timedelta(days=args.days - 1)
    days = trading_days(start, end)
    if not days:
        log("[!] 没有可拉取的交易日")
        return 1
    window = set(days)

    # 增量：上一版已经有了的交易日直接复用，只拉真正缺的（避免每天重扫 90 天把 CI 拖爆）
    reused, have_days = {}, set()
    if args.reuse and os.path.exists(args.reuse):
        try:
            prev = json.load(open(args.reuse, encoding="utf-8"))
            for code, items in (prev.get("ev") or {}).items():
                keep = [e for e in items if str(e.get("date") or "")[:10] in window]
                if keep:
                    reused[code] = keep
                    have_days.update(str(e["date"])[:10] for e in keep)
        except Exception as exc:
            log(f"[!] 读上一版失败，改为全量重拉：{type(exc).__name__}: {exc}")
            reused, have_days = {}, set()
    todo = [d for d in days if d not in have_days]
    log(f"[*] 窗口 {days[0]} ~ {days[-1]} 共 {len(days)} 个交易日；已覆盖 {len(have_days)} 天，"
        f"本次只拉 {len(todo)} 天")
    if not todo and reused:
        log("[*] 没有新交易日，直接沿用上一版（不重写文件）")
        return 0
    out = build(todo, make_opener(), reused)
    if not out["ev"]:
        log("[!] 没有命中任何事件公告，拒绝覆盖输出")
        return 1
    with open(args.out, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, separators=(",", ":"))
    log(f"[+] 已写出 {args.out}：{len(out['ev'])} 只 / {out['total']} 条事件 / "
        f"本次扫描公告 {out['raw_rows']} 条 / 分类 {out['kinds']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
