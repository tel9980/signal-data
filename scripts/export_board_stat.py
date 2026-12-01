#!/usr/bin/env python3
"""可选增强：板块每日快照与多日涨跌（board-hist.json）。

题材页除去「今天哪些板块在动」，还需要「这几天是在涨潮还是退潮」。
东财的板块K线接口（push2his）在本机网络下被断连，也没有全市场历史收盘价，
所以这里不假装有历史：**从今天起每天存一份板块快照，自己攒**。

每份快照 = 该板块成分股当日的等权平均涨跌幅 + 上涨/下跌家数 + 涨停家数
（成分股行情取本仓库 out/px.json，涨停取 out/limits.json）。
攒够 N 天后，r5 / r10 / r20 就是这几日的等权日涨跌幅连乘，hi20 是距近 20 日高点的幅度。

口径写清在 _source 里：等权平均、非板块指数、历史只有本站上线之后的天数。
只陈述客观数字，不构成投资建议。

用法：python3 scripts/export_board_stat.py \
        --boards out/boards.json --px out/px.json --limits out/limits.json \
        --hist out/board-hist.json --out out/board-hist.json
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timedelta, timezone

TZ = timezone(timedelta(hours=8))
MIN_MEMBERS = 10   # 成分太少的板块平均涨跌没有统计意义，也不攒历史
KEEP_DAYS = 30     # 保留 30 个交易日，够算 r20

SRC = ("板块每日快照由本站自己攒：成分股当日等权平均涨跌幅（不加权）、上涨/下跌家数、"
       "涨停家数（涨停名单取东财涨停池）。r5/r10/r20 是这几日等权日涨跌幅连乘，"
       "hi20 是距近 20 日高点的幅度。不是东财板块指数，也不是成交额加权。"
       "只陈列客观数字，不代表题材强弱，也不构成投资建议。")


def load(path: str, default=None):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def day_of(px: dict, limits: dict) -> str:
    """行情日：优先 px.at 的日期（算涨跌用的就是它），退一步用涨停池日期。"""
    at = str(px.get("at") or "")
    if len(at) >= 10:
        return at[:10]
    return str(limits.get("date") or datetime.now(TZ).date().isoformat())


def today_stats(boards: list, px_map: dict, zt_codes: set) -> dict:
    """code -> {n, avg, up, dn, lim, covered}"""
    out = {}
    for b in boards:
        if b["n"] < MIN_MEMBERS:
            continue
        chgs, up, dn, lim, cov = [], 0, 0, 0, 0
        for c in b["codes"]:
            v = px_map.get(c)
            if not v:
                continue
            cov += 1
            try:
                chg = float(v[1])
            except Exception:
                continue
            chgs.append(chg)
            if chg > 0:
                up += 1
            elif chg < 0:
                dn += 1
        for c in b["codes"]:
            if c in zt_codes:
                lim += 1
        if not chgs:
            continue
        out[b["code"]] = {
            "n": b["n"], "cov": cov, "lim": (lim if zt_codes else None), "up": up, "dn": dn,
            "avg": round(sum(chgs) / len(chgs), 2),
        }
    return out


def cum(series: list, n: int):
    """最近 n 个交易日等权日涨跌幅连乘（百分数）。样本不足返回 None。"""
    tail = [x for x in series[-n:] if isinstance(x, (int, float))]
    if len(tail) < n:
        return None
    acc = 1.0
    for x in tail:
        acc *= 1.0 + x / 100.0
    return round((acc - 1) * 100, 2)


def from_high(series: list, n: int):
    """距近 n 日高点的幅度（百分数，负数=在高点下方）。"""
    tail = [x for x in series[-n:] if isinstance(x, (int, float))]
    if len(tail) < n:
        return None
    idx, cur, hi = 1.0, 1.0, 1.0
    for x in tail:
        idx *= 1.0 + x / 100.0
        hi = max(hi, idx)
    cur = idx
    return round((cur / hi - 1) * 100, 2)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--boards", default="out/boards.json")
    ap.add_argument("--px", default="out/px.json")
    ap.add_argument("--limits", default="out/limits.json")
    ap.add_argument("--hist", default="out/board-hist.json")
    ap.add_argument("--out", default="out/board-hist.json")
    args = ap.parse_args()

    boards_doc = load(args.boards)
    px = load(args.px) or {}
    limits = load(args.limits) or {}
    prev = load(args.hist) or {}
    if not boards_doc or not boards_doc.get("boards"):
        print("[x] 缺 boards.json，跳过", flush=True)
        return 1

    px_map = px.get("px") or {}
    day = day_of(px, limits)
    # 涨停名单的日期必须和行情日一致：东财偶发握手超时会退到上一个交易日，
    # 那种情况下宁可不写「今日涨停家数」，也不能把昨天的涨停算到今天头上。
    lim_day = str(limits.get("date") or "")
    zt_codes = ({r["code"] for r in (limits.get("zt") or []) if r.get("code")}
                if lim_day == day else set())
    lim_note = "" if lim_day == day else (f"（涨停池日期 {lim_day or '缺失'}，与行情日 {day} 不一致，本次不统计涨停家数）")

    dates = list(prev.get("dates") or [])
    series = {k: list(v.get("series") or []) for k, v in (prev.get("boards") or {}).items()}

    today = today_stats(boards_doc["boards"], px_map, zt_codes)
    if not today:
        print("[x] 今日板块统计为空，跳过", flush=True)
        return 1

    # 与 dates 对齐：同一天重跑就覆盖最后一位，否则追加
    if dates and dates[-1] == day:
        pass
    else:
        dates.append(day)
        for k in series:
            series[k].append(None)
    for code, st in today.items():
        s = series.setdefault(code, [None] * (len(dates) - 1))
        if len(s) < len(dates):
            s.extend([None] * (len(dates) - len(s)))
        s[len(dates) - 1] = st["avg"]

    # 只保留最近 KEEP_DAYS 天
    if len(dates) > KEEP_DAYS:
        cut = len(dates) - KEEP_DAYS
        dates = dates[cut:]
        series = {k: v[cut:] for k, v in series.items()}

    live_codes = {b["code"] for b in boards_doc["boards"] if b["n"] >= MIN_MEMBERS}
    out_boards = {}
    for code in live_codes:
        s = series.get(code) or []
        st = today.get(code)
        if not st:
            if not s:
                continue
            st = {"n": 0, "cov": 0, "lim": 0, "up": 0, "dn": 0, "avg": None}
        out_boards[code] = {
            "n": st["n"], "cov": st["cov"], "avg": st["avg"],
            "up": st["up"], "dn": st["dn"], "lim": st["lim"],
            "r5": cum(s, 5), "r10": cum(s, 10), "r20": cum(s, 20),
            "hi20": from_high(s, 20),
            "series": s[-KEEP_DAYS:],
        }

    doc = {
        "_source": SRC + lim_note,
        "updated": day,
        "limits_date": lim_day,
        "at": datetime.now(TZ).strftime("%Y-%m-%d %H:%M"),
        "days_n": len(dates),
        "min_members": MIN_MEMBERS,
        "dates": dates,
        "boards": out_boards,
    }
    with open(args.out, "w", encoding="utf-8") as f:
        json.dump(doc, f, ensure_ascii=False, separators=(",", ":"))
    kb = os.path.getsize(args.out) / 1024
    ready5 = sum(1 for v in out_boards.values() if v["r5"] is not None)
    print(f"[+] 写出 {args.out}（{day}，{len(out_boards)} 个板块，历史 {len(dates)} 天，"
          f"可算 5 日 {ready5} 个，{kb:.0f}KB）", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
