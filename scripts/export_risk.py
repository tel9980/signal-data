#!/usr/bin/env python3
"""可选增强：用东方财富 datacenter-web 重建排雷底稿 risk0..risk9.json。

原上游 zentaox/signal 账号注销后 data/risk?.json 冻结在 2026-11-22。
本脚本零第三方依赖，按原文件结构输出（每只票一个 dict，10 个分片按代码末位）：
  {"_source","updated","period","pledge_d","stocks":{code:{
     name,period,notice,equity,debt,cf[3],cf_d[3],rev,np,rev_y,np_y,y,pledge,pledge_d,flags[]}}}

字段口径（与原文一致，已逐只对数核对）：
  - equity  净资产（亿元）        = RPT_DMSK_FN_BALANCE.TOTAL_EQUITY / 1e8
  - debt    资产负债率（%）       = RPT_DMSK_FN_BALANCE.DEBT_ASSET_RATIO
  - rev/np  今年累计营收/归母净利 = RPT_DMSK_FN_INCOME.TOTAL_OPERATE_INCOME / PARENT_NETPROFIT / 1e8
  - rev_y/np_y 上一完整会计年度    同上，取 REPORT_DATE=<上一年>-12-31
  - cf      经营现金流（亿元）     = RPT_DMSK_FN_CASHFLOW.NETCASH_OPERATE / 1e8，
            [本期累计, 上一完整年度, 上上年]，cf_d 为对应报告期
  - pledge  股权质押比例（%）      = RPT_CSDC_LIST_NEWEST.PLEDGE_RATIO（中登，逐票最新交易日）
  - flags   雷标（只看事实，不判断好坏）：
              经营现金流连续为负（近三期均负）/ 负债率超 80%（金融业除外，天然高杠杆）/
              亏损且营收不足 3 亿（按上一完整会计年度口径）/
              质押比例超 30% / 净资产为负

用法：python3 scripts/export_risk.py --out-dir out
失败时对主管线无影响：调用方 continue-on-error。
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from export_seats import API, UA, log, make_ctx  # noqa: E402

R_BAL = "RPT_DMSK_FN_BALANCE"
R_CF = "RPT_DMSK_FN_CASHFLOW"
R_INC = "RPT_DMSK_FN_INCOME"
R_PLEDGE = "RPT_CSDC_LIST_NEWEST"
REFERER = "https://data.eastmoney.com/"

SRC = ("来源：东方财富公开财报接口（业绩报表/资产负债表/现金流量表）+ 中国结算股权质押数据，"
       "按原 Signal 排雷结构重建。财务口径为披露值原样换算（亿元），质押比例为中登逐票最新交易日。"
       "只列事实与阈值标记，不判断公司好坏，不构成投资建议。")


def _get(params: dict, retry: int = 3):
    url = API + "?" + urllib.parse.urlencode(params)
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Referer": REFERER})
    for attempt in range(retry):
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                return json.loads(resp.read().decode("utf-8", "ignore"))
        except Exception as e:
            if attempt == retry - 1:
                log(f"  ! {params.get('reportName')} p{params.get('pageNumber')} 失败：{str(e)[:70]}")
                return {}
    return {}


def pull(report: str, filt: str = "", size: int = 500, workers: int = 6,
         sort: str = "", st: str = "") -> list:
    base = {"reportName": report, "columns": "ALL", "filter": filt,
            "pageNumber": "1", "pageSize": str(size),
            "sortColumns": sort, "sortTypes": st, "source": "WEB", "client": "WEB"}
    obj = _get(base)
    result = obj.get("result") or {}
    pages = int(result.get("pages") or 1)
    rows = list(result.get("data") or [])
    log(f"  {report}{' ' + filt if filt else ''}: {result.get('count')} 条 / {pages} 页")
    if pages > 1:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futs = {pool.submit(_get, dict(base, pageNumber=str(p))): p for p in range(2, pages + 1)}
            for fut in as_completed(futs):
                rows.extend((fut.result().get("result") or {}).get("data") or [])
    return rows


def yi(v, nd=2):
    if v is None:
        return None
    try:
        return round(float(v) / 1e8, nd)
    except (TypeError, ValueError):
        return None


def num(v, nd=1):
    if v is None:
        return None
    try:
        return round(float(v), nd)
    except (TypeError, ValueError):
        return None


FIN_INDUSTRY = ("银行", "证券", "保险", "多元金融", "租赁", "期货")


def flags(equity, debt, cf, rev_y, np_y, pledge, industry="") -> list:
    out = []
    cfv = [x for x in (cf or []) if x is not None]
    if cfv and all(x < 0 for x in cfv) and len(cfv) >= 2:
        out.append("经营现金流连续为负")
    if debt is not None and debt > 80 and not any(w in (industry or "") for w in FIN_INDUSTRY):
        out.append("负债率超 80%")
    if np_y is not None and rev_y is not None and np_y < 0 and rev_y < 3:
        out.append("亏损且营收不足 3 亿")
    if pledge is not None and pledge > 30:
        out.append("质押比例超 30%")
    if equity is not None and equity < 0:
        out.append("净资产为负")
    return out


def build() -> dict:
    log("[*] 探测最新报告期")
    probe = (_get({"reportName": R_BAL, "columns": "ALL", "pageNumber": "1", "pageSize": "1",
                   "sortColumns": "REPORT_DATE", "sortTypes": "-1",
                   "source": "WEB", "client": "WEB"}).get("result") or {}).get("data") or []
    if not probe:
        raise RuntimeError("业绩报表无返回")
    period = str(probe[0].get("REPORT_DATE") or "")[:10]
    if not period:
        raise RuntimeError("无法确定报告期")
    year = int(period[:4])
    fy1 = f"{year - 1}-12-31"
    fy2 = f"{year - 2}-12-31"
    log(f"[*] 报告期 {period}，对照年度 {fy1} / {fy2}")

    bal = pull(R_BAL, f"(REPORT_DATE='{period}')")
    inc = pull(R_INC, f"(REPORT_DATE='{period}')")
    cf0 = pull(R_CF, f"(REPORT_DATE='{period}')")
    cf1 = pull(R_CF, f"(REPORT_DATE='{fy1}')")
    cf2 = pull(R_CF, f"(REPORT_DATE='{fy2}')")
    inc1 = pull(R_INC, f"(REPORT_DATE='{fy1}')")
    pledge_rows = pull(R_PLEDGE)

    if len(bal) < 3000 or len(inc) < 3000 or len(cf0) < 3000:
        raise RuntimeError(f"东财数据异常 bal={len(bal)} inc={len(inc)} cf={len(cf0)}")

    def idx(rows):
        d = {}
        for r in rows:
            c = str(r.get("SECURITY_CODE") or "")
            if c:
                d[c] = r
        return d

    B, I, C0, C1, C2, I1 = idx(bal), idx(inc), idx(cf0), idx(cf1), idx(cf2), idx(inc1)
    P = {}
    pdays = []
    for r in pledge_rows:
        c = str(r.get("SECURITY_CODE") or "")
        if not c:
            continue
        P[c] = r
        d = str(r.get("TRADE_DATE") or "")[:10]
        if d:
            pdays.append(d)
    pledge_d = max(pdays) if pdays else ""

    today = datetime.now(timezone(timedelta(hours=8))).date().isoformat()
    shards = {str(i): {} for i in range(10)}
    for code, b in B.items():
        inc = I.get(code) or {}
        c0, c1, c2 = C0.get(code) or {}, C1.get(code) or {}, C2.get(code) or {}
        i1 = I1.get(code) or {}
        industry = str(b.get("INDUSTRY_NAME") or "")
        equity = yi(b.get("TOTAL_EQUITY"))
        debt = num(b.get("DEBT_ASSET_RATIO"))
        rev = yi(inc.get("TOTAL_OPERATE_INCOME"))
        np_ = yi(inc.get("PARENT_NETPROFIT"))
        rev_y = yi(i1.get("TOTAL_OPERATE_INCOME"))
        np_y = yi(i1.get("PARENT_NETPROFIT"))
        cf_raw = [yi(c0.get("NETCASH_OPERATE"), 6), yi(c1.get("NETCASH_OPERATE"), 6),
                  yi(c2.get("NETCASH_OPERATE"), 6)]
        cf = [yi(c0.get("NETCASH_OPERATE")), yi(c1.get("NETCASH_OPERATE")), yi(c2.get("NETCASH_OPERATE"))]
        p = P.get(code) or {}
        pledge = num(p.get("PLEDGE_RATIO"), 2) if p else None
        if pledge == 0:
            pledge = None
        pdate = str(p.get("TRADE_DATE") or "")[:10] if p else ""
        item = {
            "name": str(b.get("SECURITY_NAME_ABBR") or inc.get("SECURITY_NAME_ABBR") or ""),
            "period": period,
            "notice": str(b.get("NOTICE_DATE") or "")[:10],
            "equity": equity,
            "debt": debt,
            "cf": cf,
            "cf_d": [period, fy1, fy2],
            "rev": rev,
            "np": np_,
            "rev_y": rev_y,
            "np_y": np_y,
            "y": str(year - 1),
            "pledge": pledge,
            "pledge_d": pdate or None,
            "flags": flags(equity, debt, cf_raw, rev_y, np_y, pledge, industry),
        }
        shards[code[-1]][code] = item

    return {"_source": SRC, "updated": today, "period": period,
            "pledge_d": pledge_d, "stocks": shards}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out-dir", default="out")
    args = ap.parse_args()
    try:
        data = build()
    except Exception as e:
        log(f"[x] 重建失败：{e}")
        return 1
    total = 0
    for d, stocks in data["stocks"].items():
        total += len(stocks)
        path = os.path.join(args.out_dir, f"risk{d}.json")
        with open(path, "w", encoding="utf-8") as f:
            json.dump({"_source": data["_source"], "updated": data["updated"],
                       "period": data["period"], "pledge_d": data["pledge_d"],
                       "stocks": stocks}, f, ensure_ascii=False, separators=(",", ":"))
    log(f"[+] 写出 risk0..9.json（{total} 只，报告期 {data['period']}，质押日 {data['pledge_d']}）")
    return 0


if __name__ == "__main__":
    sys.exit(main())
