#!/usr/bin/env python3
"""题材页的「行情指标」层：把人工名单上的票，每天用自建数据重算一遍客观数字。

为什么要单独一层：`themes.json` 里的分段、角色（整只手/零件/丝杠）、进度（量产/验证）、
以及每条公告引文，都是人读公告后写下的判断，脚本复原不了，也不该假装能复原。
但那三列「潮水」——量能、离高点、近 5 日涨停——是纯客观量价，每天都能算。

所以这里只做三件事：
  1. 从 themes.json 取出所有代码（名单本身不动）；
  2. 用自建 signals.json 的 vr / hi 补 量比 与 距 250 日高点；
  3. 用近 5 个交易日涨停池数出每只票涨停了几次。
另外给题材配一个同名东财板块（人工指定，因为板块名和题材名不完全一样），
把板块当日涨跌、涨跌家数、涨停家数一起带上，让「这个题材今天整体什么样」有据可查。

输出只含数字，不含任何判断。名单冻结日期原样从 themes.json 带出来，前端分两行显示。
用法：
  python3 scripts/export_theme_tide.py --out out/theme-tide.json \
      --signals out/signals.json --boards out/boards.json --board-hist out/board-hist.json
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from export_seats import log  # noqa: E402
from export_research import limit_up_stats, recent_trading_days  # noqa: E402

THEMES_URL = "https://raw.githubusercontent.com/tel9980/signal/main/data/themes.json"

# 人工指定：题材名 → 东财板块代码。东财板块名与本项目题材名不完全一致（如「人形机器人」
# 正好同名，AI 基建就没有对应板块），所以这里只写确定对得上的，没写的题材不显示板块统计。
THEME_BOARD = {"人形机器人": "1184"}

SRC = ("行情指标（量能、距 250 日高点、近 5 日涨停、当日涨跌）来自本站自建管线，每日重算；"
       "板块统计取东方财富同名板块，涨跌为成分股等权简单平均。"
       "分段、角色、进度与公告引文仍是原上游人工整理，冻结于下方 frozen 日期，不随本文件更新。"
       "只陈述客观数字，不构成投资建议。")


def load_json(path: str) -> dict:
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def fetch_themes(url: str, local: str | None) -> dict:
    if local:
        return load_json(local)
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    opener = urllib.request.build_opener(
        urllib.request.ProxyHandler({}),
        urllib.request.HTTPSHandler(context=__import__("ssl").create_default_context()))
    with opener.open(req, timeout=30) as resp:
        return json.loads(resp.read().decode("utf-8", "ignore"))


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="out/theme-tide.json")
    ap.add_argument("--themes", default=None, help="本地 themes.json（默认从 signal 仓库 raw 拉）")
    ap.add_argument("--themes-url", default=THEMES_URL)
    ap.add_argument("--signals", default="out/signals.json")
    ap.add_argument("--boards", default="out/boards.json")
    ap.add_argument("--board-hist", default="out/board-hist.json")
    ap.add_argument("--auto", default="out/themes-auto.json", help="程序扫公告自动重建的名单（有就一起算）")
    args = ap.parse_args()

    try:
        themes = fetch_themes(args.themes_url, args.themes)
    except Exception as exc:  # noqa: BLE001
        log(f"[x] 取不到 themes.json：{type(exc).__name__}: {str(exc)[:60]}")
        return 1

    def collect(src: dict) -> dict[str, str]:
        out: dict[str, str] = {}
        for th in src.get("themes") or []:
            for g in th.get("segments") or []:
                for x in g.get("items") or []:
                    if x.get("code"):
                        out[x["code"]] = x.get("name") or ""
        return out

    codes = collect(themes)
    n_manual = len(codes)
    # 自动重建的名单（themes-auto.json）如果存在，一并算行情指标——前端优先显示它
    try:
        auto = load_json(args.auto)
    except Exception:                                          # noqa: BLE001
        auto = {}
    auto_codes = collect(auto) if auto else {}
    codes.update(auto_codes)
    if not codes:
        log("[x] themes.json 里没有代码，拒绝生成")
        return 1
    log(f"[*] 名单 {len(codes)} 只（人工留档 {n_manual} 只 · 公告扫描 {len(auto_codes)} 只）")

    try:
        sig = load_json(args.signals)
    except Exception as exc:  # noqa: BLE001
        log(f"[x] 读 signals.json 失败：{exc}")
        return 1
    stocks = sig.get("stocks") or {}
    at = sig.get("updated") or ""

    days = recent_trading_days(5)
    # 只用不晚于行情日的交易日：涨停池是「现在」的，行情可能是上一次收盘的，
    # 两边日期不一致时把更晚的那天剔掉，免得「近 5 日涨停」里混进尚未发生的交易日。
    at_day = (at or "")[:10]
    if at_day:
        days = [(d, p) for d, p in days if d.isoformat() <= at_day]
    zt = limit_up_stats(days) if days else {}
    log(f"  涨停池 {len(days)} 个交易日：{[d.isoformat() for d, _ in days]}")

    tide = {}
    miss = 0
    for code in codes:
        s = stocks.get(code)
        if not s:
            miss += 1
            continue
        z = zt.get(code) or {}
        tide[code] = {
            "vol_ratio": s.get("vr"),
            "from_high": s.get("hi"),
            "limit_ups": z.get("days", 0),
            "max_lbc": z.get("max_lbc", 0),
            "p": s.get("p"),
            "d5": s.get("d5"),
            "d20": s.get("d20"),
        }
    log(f"  补到 {len(tide)} 只行情（缺 {miss} 只，多为停牌）")

    # 板块统计：只认人工指定且确实存在的板块
    boards_meta = {}
    try:
        bd = {x["code"]: x for x in (load_json(args.boards).get("boards") or [])}
    except Exception:  # noqa: BLE001
        bd = {}
    try:
        hist = load_json(args.board_hist)
    except Exception:  # noqa: BLE001
        hist = {}
    for name, bcode in THEME_BOARD.items():
        b = bd.get(bcode)
        row = (hist.get("boards") or {}).get(bcode) if hist else None
        if not b or not row:
            continue
        boards_meta[name] = {
            "code": bcode, "name": b["name"], "n": b["n"],
            "avg": row.get("avg"), "up": row.get("up"), "dn": row.get("dn"),
            "lim": row.get("lim"), "r5": row.get("r5"), "r20": row.get("r20"),
            "hist_days": hist.get("days_n"),
        }

    doc = {
        "_source": SRC,
        "updated": at[:10] if at else "",
        "frozen": themes.get("updated") or "",
        "auto_updated": auto.get("updated") or "",
        "zt_days": [d.isoformat() for d, _ in days],
        "boards": boards_meta,
        "tide": tide,
    }
    with open(args.out, "w", encoding="utf-8") as f:
        json.dump(doc, f, ensure_ascii=False, separators=(",", ":"))
    kb = os.path.getsize(args.out) / 1024
    log(f"[+] 写出 {args.out}（{len(tide)} 只 / {len(boards_meta)} 个板块，{kb:.0f}KB）")
    return 0


if __name__ == "__main__":
    sys.exit(main())
