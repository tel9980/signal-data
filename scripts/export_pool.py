#!/usr/bin/env python3
"""可选增强：用东方财富 datacenter-web 重建外资持仓池 pool.json。

原上游 zentaox/signal 账号注销后 data/pool.json 冻结在 2026-11-24。
本脚本不依赖任何第三方库，直接读东财公开接口，按原文件结构输出：
  {"_source", "updated", "price_date", "rows":[{code,name,q,kind,holder,raw,
    rank,ratio,chg,notice,cost,price,dev,susp}]}

口径说明（与原上游不同，已写进 _source）：
  - 数据源 RPT_F10_EH_FREEHOLDERS（十大流通股东），按最近若干个已披露季末过滤；
  - 外资席位按股东名称关键词归类（高盛/瑞银/大摩/小摩/巴克莱/美林/法兴）；
  - 估算成本 cost = 季末持仓市值 / 持股数 = 季末参考价，不是真实建仓成本；
  - ratio 为占流通股比例（%），notice 为披露日，chg 由持股变动归一化；
  - price/dev 用自建 px.json 现价计算，取不到则留空；
  - 原上游的具体去重/快照口径不可考，数值会有差异，仅作客观事实展示，不构成投资建议。

用法：python3 scripts/export_pool.py --out out/pool.json --quarters 2 [--px out/px.json]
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
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone

API = "https://datacenter-web.eastmoney.com/api/data/v1/get"
REPORT = "RPT_F10_EH_FREEHOLDERS"
COLS = ("SECURITY_CODE,SECURITY_NAME_ABBR,END_DATE,HOLDER_NAME,HOLD_NUM,"
        "FREE_HOLDNUM_RATIO,HOLD_NUM_CHANGE,HOLDER_STATE,HOLDER_RANK,"
        "UPDATE_DATE,HOLDER_MARKET_CAP")
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
      "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120 Safari/537.36")

# 原站外资池只有这 7 家；关键词匹配与原站一致（宽泛匹配，含个别同名国内公司）
FOREIGN = {
    "高盛": ("GOLDMAN", "高盛"),
    "瑞银": ("UBS", "瑞银"),
    "大摩": ("MORGAN STANLEY", "MORGANSTANLEY", "摩根士丹利"),
    "小摩": ("J.P.MORGAN", "JPMORGAN", "JP.MORGAN", "摩根大通"),
    "巴克莱": ("BARCLAYS", "巴克莱"),
    "美林": ("MERRILL", "美林"),
    "法兴": ("法国兴业", "SOCIETE GENERALE"),
}
STATE_KW = ("国有资产监督管理", "国资委", "国资运营", "国资投资", "国资控股",
            "国有资本", "国有资产投资", "国有资产经营", "国资集团", "国资经营")
SOURCE_NOTE = ("东方财富公开数据 RPT_F10_EH_FREEHOLDERS 重建；外资席位按股东名称关键词归类；"
               "估算成本=季末持仓市值/持股数（季末参考价，非真实建仓成本）；"
               "现价来自自建行情；口径与原上游 zentaox 不同，仅作客观事实展示，不构成投资建议。")


def log(m: str) -> None:
    print(m, flush=True)


def make_ctx() -> ssl.SSLContext:
    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    return ctx


def make_opener(ctx):
    # 显式禁用系统代理：本机测试与 CI 行为一致（CI 本就无代理）
    return urllib.request.build_opener(
        urllib.request.ProxyHandler({}),
        urllib.request.HTTPSHandler(context=ctx),
    )


def fetch_page(end_date: str, page: int, size: int, opener, retry: int = 3,
               sort_dir: str = "1") -> tuple:
    params = {
        "reportName": REPORT, "columns": COLS,
        "filter": f"(END_DATE='{end_date}')",
        "pageNumber": str(page), "pageSize": str(size),
        "sortColumns": "SECURITY_CODE,HOLDER_RANK", "sortTypes": f"{sort_dir},{sort_dir}",
        "source": "WEB", "client": "WEB",
    }
    url = API + "?" + urllib.parse.urlencode(params)
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Referer": "https://data.eastmoney.com/"})
    for attempt in range(retry):
        try:
            with opener.open(req, timeout=30) as resp:
                obj = json.loads(resp.read().decode("utf-8", "ignore"))
            result = obj.get("result") or {}
            return (result.get("data") or [], result.get("pages") or 0)
        except Exception as e:
            if attempt == retry - 1:
                log(f"[!] 页 {end_date}/{page} 拉取失败：{e}")
                return ([], 0)
            time.sleep(0.5 * (attempt + 1))
    return ([], 0)


def classify(name: str):
    u = str(name or "").upper()
    for holder, kws in FOREIGN.items():
        if any(k.upper() in u for k in kws):
            return holder
    return None


def norm_chg(v, state=""):
    s = str(v or "").strip()
    if "新进" in s:
        return "新进"
    if "不变" in s:
        return "不变"
    if "增加" in s or "增仓" in s or "加仓" in s:
        return "增加"
    if "减少" in s or "减仓" in s:
        return "减少"
    try:
        x = float(s)
        if x > 0:
            return "增加"
        if x < 0:
            return "减少"
    except (ValueError, TypeError):
        pass
    st = str(state or "")
    if "加仓" in st:
        return "增加"
    if "减仓" in st:
        return "减少"
    return "不变"


def recent_quarters(n: int) -> list:
    """最近 n 个已披露的季末（留出 20 天披露滞后）。"""
    today = datetime.now(timezone(timedelta(hours=8))).date()
    ends = []
    for y in (today.year, today.year - 1, today.year - 2):
        for mm, dd in ((3, 31), (6, 30), (9, 30), (12, 31)):
            d = date(y, mm, dd)
            if d <= today - timedelta(days=20):
                ends.append(d.isoformat())
    ends.sort(reverse=True)
    return ends[:n]


def load_px(path: str):
    try:
        with open(path, encoding="utf-8") as f:
            d = json.load(f)
        px = {k: v[0] for k, v in (d.get("px") or {}).items()
              if isinstance(v, list) and len(v) >= 1 and isinstance(v[0], (int, float))}
        return px, str(d.get("at") or "")
    except Exception:
        return {}, ""


def build(quarters: list, px: dict, px_at: str, min_ratio: float) -> tuple:
    ctx = make_ctx()
    opener = make_opener(ctx)
    rows = []
    state_rows = []
    for q in quarters:
        # 该报表单次查询最多只能翻到第 100 页（50000 行），而全市场约 56500 行；
        # 分别按代码升序和降序各翻 100 页，取并集才能覆盖全部股票。
        merged = {}
        for sort_dir in ("1", "-1"):
            first, pages = fetch_page(q, 1, 500, opener, sort_dir=sort_dir)
            if not pages:
                log(f"[!] {q} 排序 {sort_dir} 无法取到页数，跳过")
                continue
            log(f"[*] {q} 排序 {sort_dir}：{pages} 页（上限 100），并发拉取…")
            got = list(first)
            if pages > 1:
                with ThreadPoolExecutor(max_workers=8) as ex:
                    for part, _ in ex.map(
                            lambda p: fetch_page(q, p, 500, opener, sort_dir=sort_dir),
                            range(2, pages + 1)):
                        got.extend(part)
            for r in got:
                merged[(str(r.get("SECURITY_CODE") or ""), str(r.get("HOLDER_NAME") or ""),
                        int(r.get("HOLDER_RANK") or 0))] = r
        all_rows = list(merged.values())
        log(f"    去重后 {len(all_rows)} 行")
        hit = 0
        for r in all_rows:
            holder = classify(r.get("HOLDER_NAME"))
            if not holder:
                raw_name = str(r.get("HOLDER_NAME") or "")
                if any(k in raw_name for k in STATE_KW):
                    scode = str(r.get("SECURITY_CODE") or "")
                    try:
                        sratio = round(float(r.get("FREE_HOLDNUM_RATIO") or 0), 2)
                    except (ValueError, TypeError):
                        sratio = 0.0
                    state_rows.append({
                        "code": scode,
                        "name": str(r.get("SECURITY_NAME_ABBR") or ""),
                        "q": str(r.get("END_DATE") or q)[:10],
                        "holder": raw_name,
                        "rank": int(r.get("HOLDER_RANK") or 0),
                        "ratio": sratio,
                        "chg": norm_chg(r.get("HOLD_NUM_CHANGE"), r.get("HOLDER_STATE")),
                    })
                continue
            code = str(r.get("SECURITY_CODE") or "")
            try:
                ratio = round(float(r.get("FREE_HOLDNUM_RATIO") or 0), 2)
            except (ValueError, TypeError):
                ratio = 0.0
            if ratio < min_ratio:
                continue
            mc, hn = r.get("HOLDER_MARKET_CAP"), r.get("HOLD_NUM")
            try:
                cost = round(float(mc) / float(hn), 2) if mc and hn and float(hn) > 0 else None
            except (ValueError, TypeError):
                cost = None
            price = px.get(code)
            dev = round((price - cost) / cost * 100, 1) if (price and cost) else None
            rows.append({
                "code": code,
                "name": str(r.get("SECURITY_NAME_ABBR") or ""),
                "q": str(r.get("END_DATE") or q)[:10],
                "kind": "季报",
                "holder": holder,
                "raw": str(r.get("HOLDER_NAME") or ""),
                "rank": int(r.get("HOLDER_RANK") or 0),
                "ratio": ratio,
                "chg": norm_chg(r.get("HOLD_NUM_CHANGE"), r.get("HOLDER_STATE")),
                "notice": str(r.get("UPDATE_DATE") or "")[:10],
                "cost": cost,
                "price": price,
                "dev": dev,
                "susp": False,
            })
            hit += 1
        log(f"    {q}：全市场 {len(all_rows)} 条，外资命中 {hit} 条")
    rows.sort(key=lambda x: (x["code"], x["q"], x["rank"]))
    state_rows.sort(key=lambda x: (x["code"], x["q"], x["rank"]))
    log(f"    地方国资席位命中 {len(state_rows)} 条")
    today = datetime.now(timezone(timedelta(hours=8))).strftime("%Y-%m-%d")
    return {
        "_source": SOURCE_NOTE,
        "updated": today,
        "price_date": px_at,
        "rows": rows,
    }, {
        "_source": ("东方财富公开数据 RPT_F10_EH_FREEHOLDERS 重建；按股东名称关键词识别国资类股东"
                    "（国有资产监督管理/国资委/国资运营等），口径与人工判断不同，仅作客观事实展示，"
                    "不构成投资建议。"),
        "updated": today,
        "rows": state_rows,
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="out/pool.json")
    ap.add_argument("--out-state", default="out/state-holders.json")
    ap.add_argument("--quarters", type=int, default=2)
    ap.add_argument("--px", default="out/px.json")
    ap.add_argument("--min-ratio", type=float, default=0.1)
    args = ap.parse_args()
    quarters = recent_quarters(args.quarters)
    if not quarters:
        log("[!] 没有可用的季末报告期")
        return 1
    px, px_at = load_px(args.px)
    log(f"[*] 报告期 {quarters}；现价 {len(px)} 只（{px_at or '无'}）")
    out, state = build(quarters, px, px_at, args.min_ratio)
    if not out["rows"]:
        log("[!] 没有命中任何外资持仓，拒绝覆盖输出")
        return 1
    with open(args.out, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, separators=(",", ":"))
    log(f"[+] 已写出 {args.out}：{len(out['rows'])} 条，updated {out['updated']}")
    with open(args.out_state, "w", encoding="utf-8") as f:
        json.dump(state, f, ensure_ascii=False, separators=(",", ":"))
    log(f"[+] 已写出 {args.out_state}：{len(state['rows'])} 条")
    return 0


if __name__ == "__main__":
    sys.exit(main())
