#!/usr/bin/env python3
"""可选增强：导出当日涨停/跌停池（limits.json），供题材页算「板块今日涨停家数」与连板梯队用。

数据源：东方财富行情中心涨停池 / 跌停池（push2ex，公开网页接口）。
字段原样保留：代码、名称、涨跌幅、连板数（lbc）、首次封板时间（fbt）、
所属行业板块（hybk，东财自己的行业口径，不等于本仓库的概念板块）、
近 10 日涨停统计（zttj.days 天数 / zttj.ct 板数）。

只做客观陈列：不判断能不能追、不预测次日，也不构成投资建议。
用法：python3 scripts/export_limits.py --out out/limits.json
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.request
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from export_seats import UA, log, make_ctx  # noqa: E402

TZ = timezone(timedelta(hours=8))
ZT_API = "https://push2ex.eastmoney.com/getTopicZTPool"
DT_API = "https://push2ex.eastmoney.com/getTopicDTPool"
ZT_UT = "7eea3edcaed734bea9cbfc24409ed989"

SRC = ("涨停/跌停池来自东方财富行情中心公开接口，字段原样保留（连板数、首封时间、"
       "近 10 日涨停统计、东财行业板块）。hybk 是东财自己的行业分类，与本站概念板块不是一套。"
       "只陈列客观数据，不代表能否买入，也不构成投资建议。")

OPENER = None


def opener():
    global OPENER
    if OPENER is None:
        OPENER = urllib.request.build_opener(
            urllib.request.ProxyHandler({}), urllib.request.HTTPSHandler(context=make_ctx()))
    return OPENER


def fetch_pool(api: str, day: str, retry: int = 4) -> list:
    """同一天多试几次：东财偶发 SSL 握手超时，单次失败不代表当天没有数据。"""
    url = (f"{api}?ut={ZT_UT}&dpt=wz.ztzt&Pageindex=0&pagesize=600"
           f"&sort=fbt%3Aasc&date={day}")
    err = ""
    for attempt in range(retry):
        try:
            req = urllib.request.Request(url, headers={
                "User-Agent": UA, "Referer": "https://quote.eastmoney.com/"})
            with opener().open(req, timeout=25) as resp:
                obj = json.loads(resp.read().decode("utf-8", "ignore"))
            return ((obj.get("data") or {}).get("pool") or [])
        except Exception as e:
            err = f"{type(e).__name__}: {str(e)[:50]}"
            if attempt < retry - 1:
                time.sleep(2 + 2 * attempt)
    log(f"  ! {api.split('/')[-1]} {day} 试 {retry} 次仍失败（{err}）")
    return []


def pick_day(n_back: int = 6) -> tuple[str, list, list, str]:
    """从今天往前找第一个有涨停数据的交易日（非交易日/开盘前会返回空）。

    返回 (日期, 涨停池, 跌停池, 请求日)；日期 != 请求日 说明今天没取到、退到了更早的交易日，
    调用方必须把这件事标出来，不能拿旧数据当今天用。
    """
    want = datetime.now(TZ).date()
    d = want
    for _ in range(n_back):
        if d.weekday() < 5:
            zt = fetch_pool(ZT_API, f"{d:%Y%m%d}")
            if zt:
                dt = fetch_pool(DT_API, f"{d:%Y%m%d}")
                return d.isoformat(), zt, dt, want.isoformat()
        d -= timedelta(days=1)
    return "", [], [], want.isoformat()


def slim(x: dict) -> dict:
    z = x.get("zttj") or {}
    return {
        "code": str(x.get("c") or ""),
        "name": str(x.get("n") or ""),
        "chg": round(float(x.get("zdp") or 0), 2),
        "lbc": int(x.get("lbc") or 1),
        "fbt": str(x.get("fbt") or ""),
        "hybk": str(x.get("hybk") or ""),
        "days": int(z.get("days") or 0),
        "ct": int(z.get("ct") or 0),
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="out/limits.json")
    args = ap.parse_args()

    day, zt, dt, want = pick_day()
    if not day:
        log("[x] 近 6 个工作日的涨停池都为空，不覆盖旧文件")
        return 1
    rows_zt = [slim(x) for x in zt if x.get("c")]
    rows_dt = [slim(x) for x in dt if x.get("c")]
    rows_zt.sort(key=lambda r: (-r["lbc"], r["fbt"]))
    rows_dt.sort(key=lambda r: r["fbt"])

    data = {
        "_source": SRC,
        "date": day,
        "requested": want,
        "stale": day != want,
        "at": datetime.now(TZ).strftime("%Y-%m-%d %H:%M"),
        "zt_total": len(rows_zt),
        "dt_total": len(rows_dt),
        "max_lbc": max((r["lbc"] for r in rows_zt), default=0),
        "zt": rows_zt,
        "dt": rows_dt,
    }
    with open(args.out, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, separators=(",", ":"))
    kb = os.path.getsize(args.out) / 1024
    log(f"[+] 写出 {args.out}（{day} 涨停 {len(rows_zt)} 家 / 最高 {data['max_lbc']} 连板 / "
        f"跌停 {len(rows_dt)} 家，{kb:.0f}KB）")
    return 0


if __name__ == "__main__":
    sys.exit(main())
