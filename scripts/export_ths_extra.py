#!/usr/bin/env python3
"""可选增强：导出同花顺金融数据 API 的涨停统计 / 炸板池 / 连板天梯（ths-extra.json）。

只补本站没有的三项：封板率与晋级档位、炸板池（带开板次数）、近 30 日连板天梯。
涨停/跌停池本身已有东财口径（limits.json），这里不替换、不混算。

认证：环境变量 HITHINK_FINANCE_API_KEY（GitHub Actions Secrets 注入）。
脚本不读取、不写出、不打印 key；CI 里 continue-on-error，失败即保留上一版文件。

交易日选择：以连板天梯返回的最新交易日为准（它一定是近期有数据的交易日）。
盘前/非交易日直接请求"今天"会得到全 0，不能拿 0 覆盖昨天真实数据。

只陈列客观数据，不预测次日、不构成投资建议。
用法：HITHINK_FINANCE_API_KEY=xxx python3 scripts/export_ths_extra.py --out out/ths-extra.json
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from export_seats import UA, log  # noqa: E402

BASE = "https://fuyao.aicubes.cn"
TZ8 = timezone(timedelta(hours=8))

SRC = ("涨停统计、炸板池、连板天梯来自同花顺金融数据 API（公开接口）。"
       "date 为数据所属交易日；封板率=涨停家数/触板家数，晋级率为页面档位口径，"
       "五板以上合并为一档。涨停/跌停家数与本站 limits.json 的东方财富口径不同，"
       "两者不可相加或混用。只陈列客观数据，不预测次日，也不构成投资建议。")


def day_ms(day: str) -> int:
    """交易日上海时区零点 -> Unix 毫秒戳。"""
    return int(datetime.strptime(day, "%Y-%m-%d").replace(tzinfo=TZ8).timestamp() * 1000)


def fetch(path: str, params: dict, key: str, retry: int = 4) -> dict:
    url = BASE + path
    if params:
        url += "?" + urllib.parse.urlencode(params)
    err = ""
    for attempt in range(retry):
        try:
            req = urllib.request.Request(url, headers={
                "User-Agent": UA, "X-api-key": key})
            with urllib.request.urlopen(req, timeout=30) as resp:
                obj = json.loads(resp.read().decode("utf-8", "ignore"))
            if obj.get("code") != 0:
                # 业务错误不重试（参数或权限问题，重试不会变好）
                raise RuntimeError(f"API code={obj.get('code')} msg={obj.get('message')}")
            return obj.get("data") or {}
        except Exception as e:
            err = f"{type(e).__name__}: {str(e)[:80]}"
            if attempt < retry - 1:
                time.sleep(1.5 * (attempt + 1))
    raise RuntimeError(f"{path} 试 {retry} 次仍失败（{err}）")


def slim_ladder(data: dict) -> dict:
    """天梯 30 日矩阵瘦身：只留代码/名称/板数/次日是否续封。"""
    days = []
    for row in data.get("item") or []:
        boards = {}
        for level, items in (row.get("boards") or {}).items():
            boards[level] = [
                {"code": x.get("ticker"), "name": x.get("name"),
                 "n": x.get("board_num"), "next": x.get("seal_nextday")}
                for x in (items or [])
            ]
        days.append({"date": row.get("date"), "boards": boards})
    return {"updated": (days[0]["date"] if days else None), "days": days}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="out/ths-extra.json")
    args = ap.parse_args()

    key = os.environ.get("HITHINK_FINANCE_API_KEY", "").strip()
    if not key:
        raise SystemExit("缺少 HITHINK_FINANCE_API_KEY 环境变量（不要在命令行或脚本里写 key）")

    # 1) 天梯自带近期有数据的交易日列表，用它对齐其余三项。
    #    盘中天梯会先切到当天，但涨停统计/炸板池当天数据要到收盘后才生成，
    #    所以不能只认 date_list[0]：逐个往前试，取第一个统计已就绪的交易日。
    ladder = fetch("/api/a-share/special-data/limit-up-ladder", {}, key)
    cands = ((ladder.get("window") or {}).get("date_list") or [])
    if not cands:
        raise RuntimeError("连板天梯未返回任何交易日，放弃本次更新")
    log(f"  天梯候选交易日 {cands[:5]}")

    # 2) 逐个候选日尝试涨停统计（当天可能尚未就绪，回退到前一完整交易日）
    stats = None
    day = None
    for cand in cands[:5]:
        try:
            s = fetch("/api/a-share/special-data/limit-up-statistics", {"date": cand}, key, retry=2)
            if s.get("trade_date") == cand and s.get("seal_rate") is not None:
                stats, day = s, cand
                break
        except Exception as e:
            log(f"  {cand} 涨停统计暂不可用（{str(e)[:60]}），回退前一交易日")
    if not stats:
        raise RuntimeError("最近 5 个候选交易日的涨停统计都取不到，放弃本次更新")
    log(f"  数据交易日 {day}")

    # 3) 炸板池用同一交易日（size 上限 200，实测单日约 20 只）
    ms = str(day_ms(day))
    brk = fetch("/api/a-share/special-data/limit-break-pool",
                {"date_ms": ms, "size": 200, "sort_field": "open_times", "sort_dir": "desc"}, key)
    items = []
    for x in brk.get("item") or []:
        items.append({
            "code": x.get("ticker"), "name": x.get("name"),
            "chg": x.get("price_change_ratio_pct"),
            "open_times": x.get("open_times"),
            "turnover": x.get("turnover"),
            "turnover_ratio": x.get("turnover_ratio_pct"),
            "first": x.get("first_seal_time"), "last": x.get("last_seal_time"),
        })

    out = {
        "_source": SRC,
        "updated": day,
        "at": datetime.now(TZ8).strftime("%Y-%m-%d %H:%M"),
        "seal_rate": stats.get("seal_rate"),
        "limit_up": stats.get("limit_up_stock_count"),
        "open_count": stats.get("open_stock_count"),
        "touched": stats.get("touched_limit_up_stock_count"),
        "page_boards": stats.get("page_boards") or [],
        "exact_boards": stats.get("exact_boards") or [],
        "break_total": (brk.get("pagination") or {}).get("total", len(items)),
        "break_pool": items,
        "ladder": slim_ladder(ladder),
    }
    path = args.out
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, separators=(",", ":"))
    log(f"  写出 {path}：涨停 {out['limit_up']} / 炸板 {out['break_total']} / "
        f"天梯 {len(out['ladder']['days'])} 日 / {os.path.getsize(path)}B")


if __name__ == "__main__":
    main()
