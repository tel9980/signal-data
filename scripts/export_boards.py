#!/usr/bin/env python3
"""可选增强：导出东方财富板块成分（boards.json），供「东财板块」页与个股所属板块用。

原上游 zentaox/signal 的题材页（人形机器人 / AI 基建）是人工逐家读公告写的，
每条都带「在链上做什么、涨潮还是退潮」的判断，无法自动复原；
这里只做可核查的那一半：一只票属于东财的哪些板块、每个板块当天成分股涨跌如何。

数据源：datacenter-web `RPT_F10_CORETHEME_BOARDTYPE`（全市场约 10.8 万行，
每只票约 19 个板块）。该接口一页最多 500 行、pageNumber 最多到 100，
单次排序最多覆盖 5 万行，所以按三个字段（代码/板块/简称）各升序+降序翻页取并集，
实测覆盖 99.7%（缺失部分在中间段，_source 里写明，不假装全覆盖）。

输出的板块不做行业/概念/地域分类 —— 接口没有可靠的类型字段，
强行猜会给出错标签，所以只按成分股数量与当日涨跌呈现。

用法：python3 scripts/export_boards.py --out out/boards.json
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.parse
import urllib.request
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from export_seats import API, UA, log, make_ctx  # noqa: E402

TZ = timezone(timedelta(hours=8))
REPORT = "RPT_F10_CORETHEME_BOARDTYPE"
COLS = "SECURITY_CODE,SECURITY_NAME_ABBR,BOARD_CODE,BOARD_NAME"
SORTS = ("SECURITY_CODE", "BOARD_CODE", "SECURITY_NAME_ABBR")
MAX_PAGE = 100        # 服务端上限
PAGE_SIZE = 500
MIN_MEMBERS = 3       # 成分股少于 3 只的板块没有统计意义，丢掉

OPENER = None
SRC = ("板块成分来自东方财富 F10 板块数据（每只票所属的行业/概念/地域板块，接口不区分类型，"
       "这里也不猜）。涨跌由本仓库自己的行情算，不是东财给的板块指数。"
       "只列客观数字，不代表题材强弱，也不构成投资建议。")

CACHE = {}


def opener():
    global OPENER
    if OPENER is None:
        import urllib.request as _u
        OPENER = _u.build_opener(_u.ProxyHandler({}), _u.HTTPSHandler(context=make_ctx()))
    return OPENER


def fetch_page(args, retry: int = 3) -> list:
    pn, sort, st = args
    params = {"reportName": REPORT, "columns": COLS, "pageNumber": str(pn),
              "pageSize": str(PAGE_SIZE), "sortColumns": sort, "sortTypes": st,
              "source": "WEB", "client": "WEB"}
    url = API + "?" + urllib.parse.urlencode(params)
    if url in CACHE:
        return CACHE[url]
    for attempt in range(retry):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA,
                                                       "Referer": "https://data.eastmoney.com/"})
            with opener().open(req, timeout=30) as resp:
                obj = json.loads(resp.read().decode("utf-8", "ignore"))
            rows = (obj.get("result") or {}).get("data") or []
            CACHE[url] = rows
            return rows
        except Exception:
            if attempt == retry - 1:
                return []
    return []


def pull_all() -> tuple[list, list]:
    tasks = [(pn, sort, st) for sort in SORTS for st in ("1", "-1")
             for pn in range(1, MAX_PAGE + 1)]
    rows = []
    with ThreadPoolExecutor(max_workers=10) as ex:
        for batch in ex.map(fetch_page, tasks):
            rows.extend(batch)
    return rows, tasks


def count_total() -> int:
    params = {"reportName": REPORT, "columns": COLS, "pageNumber": "1", "pageSize": "1",
              "source": "WEB", "client": "WEB"}
    try:
        req = urllib.request.Request(API + "?" + urllib.parse.urlencode(params),
                                     headers={"User-Agent": UA,
                                              "Referer": "https://data.eastmoney.com/"})
        with opener().open(req, timeout=30) as resp:
            obj = json.loads(resp.read().decode("utf-8", "ignore"))
        return int((obj.get("result") or {}).get("count") or 0)
    except Exception:
        return 0


def build() -> dict:
    expected = count_total()
    log(f"[*] 板块成分报表 {expected} 行（服务端计数）")
    rows, tasks = pull_all()
    log(f"  翻页 {len(tasks)} 次，取回 {len(rows)} 行，去重中…")

    pairs = {}
    for x in rows:
        c = str(x.get("SECURITY_CODE") or "")
        bc = str(x.get("BOARD_CODE") or "")
        bn = str(x.get("BOARD_NAME") or "").strip()
        if c and bc and bn:
            pairs[(c, bc)] = bn
    log(f"  唯一（股票,板块）= {len(pairs)} 行，覆盖 {round(len(pairs) / expected * 100, 1) if expected else 0}%")

    board_codes = defaultdict(list)
    board_name = {}
    for (c, bc), bn in pairs.items():
        board_codes[bc].append(c)
        board_name[bc] = bn

    boards = []
    for bc, codes in board_codes.items():
        if len(codes) < MIN_MEMBERS:
            continue
        codes.sort()
        boards.append({"code": bc, "name": board_name[bc], "n": len(codes), "codes": codes})
    boards.sort(key=lambda b: -b["n"])
    log(f"  板块 {len(board_codes)} 个，其中成分 >= {MIN_MEMBERS} 只的 {len(boards)} 个")

    return {
        "_source": SRC,
        "updated": datetime.now(TZ).date().isoformat(),
        "coverage": {"rows": len(pairs), "expected": expected,
                     "stocks": len({c for c, _ in pairs}), "boards": len(boards)},
        "boards": boards,
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="out/boards.json")
    args = ap.parse_args()
    try:
        data = build()
    except Exception as e:
        log(f"[x] 导出失败：{e}")
        return 1
    with open(args.out, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, separators=(",", ":"))
    kb = os.path.getsize(args.out) / 1024
    log(f"[+] 写出 {args.out}（{len(data['boards'])} 个板块，{kb:.0f}KB）")
    return 0


if __name__ == "__main__":
    sys.exit(main())
