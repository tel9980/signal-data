#!/usr/bin/env python3
"""可选增强：导出券商研报客观汇总（reports.json），替代冻结的「Signal 分析」。

原上游 zentaox/signal 的 analysis.json 是人工/AI 写的解读，每条都带
「🟡 间接迹象」「下一步」「别误读」这类判断，上游注销后永远停在 2026-11-24。
这里不写解读，只汇总可核查的东西：近 N 天有几家券商出了研报、评级怎么分布、
评级有没有被上调/下调/首次覆盖、预测 EPS 多少、目标价几何、最新几篇标题原文。

数据源：东方财富研报中心公开接口 reportapi.eastmoney.com/report/list（qType=0 个股研报）。
评级变动不采信接口的 ratingChange 数字码（实测 0/2/3 语义不一致），
改为自己比对「上次评级 lastEmRatingName」与「本次评级 emRatingName」：
上次为空=首次覆盖，相同=维持，不同=上调/下调（同时把两端的评级名字写出来）。

口径写进 _source：研报是别人的判断，这里只是汇总，不代表本站观点，也不构成投资建议。
用法：python3 scripts/export_reports.py --out out/reports.json --days 120
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.parse
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from export_seats import UA, log, make_ctx  # noqa: E402

TZ = timezone(timedelta(hours=8))
API = "https://reportapi.eastmoney.com/report/list"
PAGE_SIZE = 100
MAX_PAGE = 80          # 安全阀：120 天全市场约 4000 篇，40 页足够
KEEP_TITLES = 5

RATING_ORDER = ("买入", "增持", "中性", "减持", "卖出")
BULL = ("买入", "增持", "强烈推荐", "推荐")

SRC = ("研报汇总来自东方财富研报中心公开接口。评级、EPS 预测、目标价都是券商自己的判断，"
       "本站只做计数与陈列，不代表本站观点。评级变动由本站比对同一家券商上次评级得出，"
       "未采信接口的变动数字码。目标价只有少数研报给出，缺就是缺，不做补全。"
       "不构成投资建议。")

OPENER = None


def opener():
    global OPENER
    if OPENER is None:
        OPENER = urllib.request.build_opener(
            urllib.request.ProxyHandler({}), urllib.request.HTTPSHandler(context=make_ctx()))
    return OPENER


def fetch_page(page: int, begin: str, end: str, retry: int = 3) -> list:
    params = {"cb": "", "industryCode": "*", "pageSize": str(PAGE_SIZE), "industry": "*",
              "rating": "*", "ratingChange": "*", "beginTime": begin, "endTime": end,
              "pageNo": str(page), "fields": "", "qType": "0"}
    url = API + "?" + urllib.parse.urlencode(params)
    for attempt in range(retry):
        try:
            req = urllib.request.Request(url, headers={
                "User-Agent": UA, "Referer": "https://data.eastmoney.com/report/"})
            with opener().open(req, timeout=30) as resp:
                obj = json.loads(resp.read().decode("utf-8", "ignore"))
            return obj.get("data") or []
        except Exception as e:
            if attempt == retry - 1:
                log(f"  ! 第 {page} 页失败：{str(e)[:50]}")
                return []
    return []


def fnum(v):
    try:
        x = float(v)
        return x if x == x else None      # 过滤 NaN
    except Exception:
        return None


def rating_of(r: dict) -> str:
    return str(r.get("emRatingName") or "").strip()


def change_of(r: dict) -> str:
    """自己比对上次评级与本次评级，不采信 ratingChange 数字码。"""
    cur = rating_of(r)
    prev = str(r.get("lastEmRatingName") or "").strip()
    if not cur:
        return ""
    if not prev:
        return "首次覆盖"
    if prev == cur:
        return "维持"
    rank = {k: i for i, k in enumerate(RATING_ORDER)}
    if cur in rank and prev in rank:
        return "上调" if rank[cur] < rank[prev] else "下调"
    return prev + "→" + cur


def build(days: int) -> dict:
    today = datetime.now(TZ).date()
    begin = (today - timedelta(days=days)).isoformat()
    end = today.isoformat()

    first = fetch_page(1, begin, end)
    if not first:
        raise RuntimeError("研报接口首页为空")
    pages = min(MAX_PAGE, max(1, (len(first) and PAGE_SIZE and 1) or 1))
    # 先探总页数：接口返回 size/hits 不稳定，这里按「首页满 100 条就继续翻到不满为止」
    rows = list(first)
    page = 2
    while len(first) >= PAGE_SIZE and page <= MAX_PAGE:
        batch = fetch_page(page, begin, end)
        if not batch:
            break
        rows.extend(batch)
        if len(batch) < PAGE_SIZE:
            break
        page += 1
    log(f"[*] 研报 {begin}~{end}：{len(rows)} 篇（{page} 页）")

    stocks = {}
    for r in rows:
        code = str(r.get("stockCode") or "").strip()
        if not code or not code.isdigit() or len(code) != 6:
            continue
        cur = stocks.setdefault(code, {
            "name": str(r.get("stockName") or ""),
            "n": 0, "orgs": set(), "ratings": Counter(), "chg": Counter(),
            "eps_ty": None, "eps_ny": None, "eps_ty_date": "",
            "target": None, "target_date": "", "target_org": "",
            "last": "", "titles": [],
        })
        cur["n"] += 1
        org = str(r.get("orgSName") or r.get("orgName") or "").strip()
        if org:
            cur["orgs"].add(org)
        rt = rating_of(r)
        cur["ratings"][rt or "未评级"] += 1
        cg = change_of(r)
        if cg:
            cur["chg"][cg] += 1
        d = str(r.get("publishDate") or "")[:10]
        if d > cur["last"]:
            cur["last"] = d
        ety, eny = fnum(r.get("predictThisYearEps")), fnum(r.get("predictNextYearEps"))
        if ety is not None and d >= cur["eps_ty_date"]:
            cur["eps_ty"], cur["eps_ty_date"] = round(ety, 3), d
        if eny is not None:
            cur["eps_ny"] = round(eny, 3)
        tp = fnum(r.get("indvAimPriceT")) or fnum(r.get("indvAimPriceL"))
        if tp and d >= cur["target_date"]:
            cur["target"], cur["target_date"], cur["target_org"] = round(tp, 2), d, org
        if len(cur["titles"]) < KEEP_TITLES:
            cur["titles"].append({"d": d, "org": org, "rating": rt,
                                  "title": str(r.get("title") or "")[:80]})

    out = {}
    for code, s in stocks.items():
        ratings = {k: v for k, v in s["ratings"].items() if v}
        bull = sum(v for k, v in ratings.items() if k in BULL)
        out[code] = {
            "name": s["name"], "n": s["n"], "orgs": len(s["orgs"]),
            "ratings": ratings, "bull": bull,
            "chg": {k: v for k, v in s["chg"].items() if v},
            "eps_ty": s["eps_ty"], "eps_ny": s["eps_ny"], "eps_date": s["eps_ty_date"],
            "target": s["target"], "target_date": s["target_date"], "target_org": s["target_org"],
            "last": s["last"],
            "titles": sorted(s["titles"], key=lambda x: x["d"], reverse=True),
        }
    log(f"  覆盖 {len(out)} 只票，最多一家 {max((v['n'] for v in out.values()), default=0)} 篇")
    return {"_source": SRC, "updated": today.isoformat(), "from": begin, "to": end,
            "total": len(rows), "stocks": out}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="out/reports.json")
    ap.add_argument("--days", type=int, default=120)
    args = ap.parse_args()
    try:
        data = build(args.days)
    except Exception as e:
        log(f"[x] 导出失败：{e}")
        return 1
    with open(args.out, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, separators=(",", ":"))
    kb = os.path.getsize(args.out) / 1024
    log(f"[+] 写出 {args.out}（{data['total']} 篇 / {len(data['stocks'])} 只票，{kb:.0f}KB）")
    return 0


if __name__ == "__main__":
    sys.exit(main())
