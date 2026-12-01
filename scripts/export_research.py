#!/usr/bin/env python3
"""可选增强：重建研究榜 research.json（原上游 zentaox/signal 注销后冻结）。

候选 = 有线索标签的票（外资同季新进 / 地方国资新进 / 定增重组在途 / 未来 12 个月解禁 /
减持计划）+ 近 5 个交易日涨停的票；排序 = 11 条规则加权求和；每天留前 30 名。

数据全部来自自建管线与本仓库已有产出：
  out/pool.json            外资持仓（东方财富 RPT_F10_EH_FREEHOLDERS 重建）
  out/state-holders.json   国资类股东（同上，按股东名称关键词识别）
  out/events.json          公告事件（东方财富公告接口，标题关键词分类）
  out/seats.json           龙虎榜席位（东方财富，机构专用席位买入）
  out/px.json / live.json  自建行情（现价、量比、离近一年高点）
  push2ex 涨停池           近 5 个交易日涨停与连板数
  RPT_LIFT_STAGE           未来 12 个月限售解禁（FREE_RATIO 即占流通股比例）

口径说明（与原上游不同，已写进 _source）：
  - 「定增/重组在途」按公告标题关键词判定，推进与否看标题里有没有问询/回复/过会/注册生效；
  - 外资估算成本 = 季末持仓市值/持股数（季末参考价，不是真实建仓成本）；
  - 国资股东按名称关键词识别，会漏掉名称里不带「国资/国有资产」字样的地方平台；
  - 只做线索排序，不是预测，也不是买卖建议。

用法：python3 scripts/export_research.py --out out/research.json --top 30
失败时对主管线无影响：调用方 continue-on-error。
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
from datetime import date, datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from export_seats import API, UA, log, make_ctx  # noqa: E402

TZ = timezone(timedelta(hours=8))
ZT_API = "https://push2ex.eastmoney.com/getTopicZTPool"
ZT_UT = "7eea3edcaed734bea9cbfc24409ed989"
PUSH2 = "https://push2.eastmoney.com/api/qt/stock/get"
R_LIFT = "RPT_LIFT_STAGE"

# 审核推进：按「信息量」排序，越靠前越说明推进到了哪一步
PROGRESS_KW = (("过会", "审核通过", "上会"), ("注册生效", "同意注册", "批复"),
               ("问询", "已回复", "回复", "已反馈"), ("受理",), ("中止",))
TERMINATE_KW = ("终止", "中止审查")
REDUCE_PLAN_KW = ("减持计划", "减持股份计划", "预减持")

RULES = [
    {"fact": "最新一期名册里同季 2 家及以上外资通道新进（每多一家 +1）", "score": 3},
    {"fact": "国资类股东新进十大流通股东（按股东名称关键词识别）", "score": 3},
    {"fact": "定增/重组在途，近 30 天公告标题里有审核推进（问询/回复/过会/注册生效）", "score": 3},
    {"fact": "定增/重组在途，近 30 天没有推进迹象", "score": 1},
    {"fact": "现价低于外资估算成本 15% 以上（同一期名册，估算值）", "score": 2},
    {"fact": "近 5 个交易日涨停：首板 +2，连板 +3", "score": 2},
    {"fact": "近 5 个交易日龙虎榜有机构专用席位买入", "score": 1},
    {"fact": "未来 12 个月解禁超流通股 20%", "score": -3},
    {"fact": "有股东减持计划在途", "score": -3},
    {"fact": "ST / 退市风险", "score": -5},
    {"fact": "近 90 天重组或定增终止", "score": -3},
]
SRC = ("研究榜由自建管线重算：外资名册/国资股东取东方财富十大流通股东，事件取公司公告标题关键词分类，"
       "涨停取东财涨停池，机构买入取东财龙虎榜席位，解禁取东财限售解禁表。"
       "所有分项都是可核查的公开事实，但「口径」与原上游 zentaox/signal 不同（成本估算、"
       "推进判定、国资识别均有近似），只作线索排序，不是预测，不构成投资建议。")

OPENER = None


def op_get(url: str, retry: int = 3, referer: str = "https://data.eastmoney.com/"):
    global OPENER
    if OPENER is None:
        import urllib.request as _u
        OPENER = _u.build_opener(_u.ProxyHandler({}), _u.HTTPSHandler(context=make_ctx()))
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Referer": referer})
    for attempt in range(retry):
        try:
            with OPENER.open(req, timeout=25) as resp:
                return json.loads(resp.read().decode("utf-8", "ignore"))
        except Exception as e:
            if attempt == retry - 1:
                log(f"  ! {url[:70]} 失败：{str(e)[:60]}")
                return {}
    return {}


def load_json(path: str, default=None):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def recent_trading_days(n: int) -> list:
    """最近 n 个有涨停池数据的工作日（从今天往前数，跳过返回空的日期）。"""
    out = []
    d = datetime.now(TZ).date()
    for _ in range(n * 3 + 8):
        if len(out) >= n:
            break
        if d.weekday() < 5:
            obj = op_get(f"{ZT_API}?ut={ZT_UT}&dpt=wz.ztzt&Pageindex=0&pagesize=600"
                         f"&sort=fbt%3Aasc&date={d:%Y%m%d}", referer="https://quote.eastmoney.com/")
            data = (obj or {}).get("data") or {}
            pool = data.get("pool") or []
            if pool:
                out.append((d, pool))
        d -= timedelta(days=1)
    return out


def limit_up_stats(days: list) -> dict:
    """code → {"days": 出现天数, "max_lbc": 最大连板数, "last": 最后涨停日}"""
    st = {}
    for d, pool in days:
        for x in pool:
            c = str(x.get("c") or "")
            if not c:
                continue
            lbc = int(x.get("lbc") or 1)
            cur = st.setdefault(c, {"days": 0, "max_lbc": 0, "last": ""})
            cur["days"] += 1
            cur["max_lbc"] = max(cur["max_lbc"], lbc)
            cur["last"] = max(cur["last"], d.isoformat())
    return st


def lift_map(today: date) -> dict:
    """code → 未来 12 个月解禁股数（万股）"""
    end = today + timedelta(days=365)
    filt = f"(FREE_DATE>='{today.isoformat()}')(FREE_DATE<='{end.isoformat()}')"
    rows, page = [], 1
    while page <= 6:
        params = {"reportName": R_LIFT, "columns": "ALL", "pageNumber": str(page),
                  "pageSize": "500", "filter": filt, "sortColumns": "FREE_DATE",
                  "sortTypes": "1", "source": "WEB", "client": "WEB"}
        obj = op_get(API + "?" + urllib.parse.urlencode(params))
        result = obj.get("result") or {}
        batch = result.get("data") or []
        rows.extend(batch)
        if len(batch) < 500 or page >= int(result.get("pages") or 1):
            break
        page += 1
    log(f"  限售解禁 12 个月：{len(rows)} 条")
    # 每行的 FREE_RATIO 就是「本批解禁 / 该批次流通股」（已核对 300026：827.5/268098=0.00309）
    out = {}
    for r in rows:
        c = str(r.get("SECURITY_CODE") or "")
        if not c:
            continue
        cur = out.setdefault(c, {"ratio": 0.0, "shares": 0.0})
        try:
            cur["ratio"] += float(r.get("FREE_RATIO") or 0)
            cur["shares"] += float(r.get("CURRENT_FREE_SHARES") or 0)  # 万股
        except (TypeError, ValueError):
            pass
    return out


def day_diff(a: str, b: str) -> int:
    try:
        return (date.fromisoformat(b) - date.fromisoformat(a)).days
    except Exception:
        return 9999


def build(top: int, prev_path: str) -> dict:
    today = datetime.now(TZ).date()
    today_s = today.isoformat()
    pool = load_json("out/pool.json", {}) or {}
    state = load_json("out/state-holders.json", {}) or {}
    events = load_json("out/events.json", {}) or {}
    seats = load_json("out/seats.json", {}) or {}
    px_raw = load_json("out/px.json", {}) or {}
    live = load_json("out/live.json", {}) or {}
    px = px_raw.get("px") or {}
    stocks = live.get("stocks") or {}
    if not pool.get("rows"):
        raise RuntimeError("out/pool.json 为空，先跑 export_pool.py")

    rows = pool["rows"]
    q0 = max(r["q"] for r in rows) if rows else ""
    log(f"[*] 名册最新一期 {q0}，仓库 {len(rows)} 条")

    foreign_new = defaultdict(list)     # code → [(holder, ratio, cost)]
    for r in rows:
        if r.get("q") == q0 and r.get("chg") == "新进":
            foreign_new[r["code"]].append((r.get("holder"), r.get("ratio") or 0, r.get("cost")))
    state_new = defaultdict(list)
    for r in (state.get("rows") or []):
        if r.get("q") == q0 and r.get("chg") == "新进":
            state_new[r["code"]].append(r)

    # 事件索引
    ev = events.get("ev") or {}
    reorg = defaultdict(list)      # code → [(date, kind, title)] 近 90 天定增/重组
    reduce_plan = defaultdict(list)
    terminated = defaultdict(list)
    for code, lst in ev.items():
        for e in lst:
            d = str(e.get("date") or "")[:10]
            if day_diff(d, today_s) > 90:
                continue
            kind = str(e.get("kind") or "")
            title = str(e.get("title") or "")
            if kind in ("定增在途", "重组在途", "重整在途"):
                reorg[code].append((d, kind, title))
                if any(k in title for k in TERMINATE_KW):
                    terminated[code].append((d, title))
            if kind == "减持在途" and any(k in title for k in REDUCE_PLAN_KW):
                reduce_plan[code].append((d, title))

    log("[*] 拉近 5 个交易日涨停池")
    days = recent_trading_days(5)
    log(f"  取到 {len(days)} 个交易日：{[d.isoformat() for d, _ in days]}")
    if not days:
        raise RuntimeError("涨停池全空，拒绝生成")
    zt = limit_up_stats(days)
    last5 = [d.isoformat() for d, _ in days]

    # 机构专用席位近 5 日买入
    inst_buy = set()
    for s in seats.get("seats") or []:
        if s.get("type") != "机构专用":
            continue
        for rec in (s.get("recent") or []):
            if str(rec.get("date") or "") in last5:
                inst_buy.add(str(rec.get("code") or ""))

    log("[*] 拉未来 12 个月解禁表")
    lifts = lift_map(today)

    # 候选集合
    cand = set(foreign_new) | set(state_new) | set(reorg) | set(reduce_plan) \
        | set(terminated) | set(zt) | set(inst_buy) | set(lifts)
    log(f"[*] 候选 {len(cand)} 只")

    items, scored = [], []
    for code in cand:
        name = ""
        for src in (stocks.get(code), ):
            if src:
                name = str(src.get("n") or "")
        if not name:
            for r in rows:
                if r["code"] == code:
                    name = str(r.get("name") or "")
                    break
        if not name:
            srows = state.get("rows") or []
            for r in srows:
                if r["code"] == code:
                    name = str(r.get("name") or "")
                    break
        p = px.get(code) or [None, None]
        price, chg = p[0], p[1]
        reasons = []

        # 1 外资同季新进
        fnew = foreign_new.get(code) or []
        if len(fnew) >= 2:
            fnew_sorted = sorted(fnew, key=lambda x: -(x[1] or 0))
            names = "、".join(h for h, _, _ in fnew_sorted)
            sc = 3 + (len(fnew) - 2)
            reasons.append({"text": f"{q0} 同季 {len(fnew)} 家外资新进：{names}", "score": sc})

        # 2 地方国资新进
        if state_new.get(code):
            hold = "、".join(str(x.get("holder")) for x in state_new[code][:3])
            reasons.append({"text": f"{q0} 国资类股东新进十大流通股东：{hold}", "score": 3})

        # 3/4 定增重组在途
        rg = reorg.get(code) or []
        if rg:
            kind_txt = "重组" if any(k == "重组在途" for _, k, _ in rg) else (
                "重整" if any(k == "重整在途" for _, k, _ in rg) else "定增")
            prog = None   # (优先级, 日期, 阶段词)
            for d, _k, t in rg:
                if day_diff(d, today_s) > 30:
                    continue
                for pri, kws in enumerate(PROGRESS_KW):
                    hit = next((k for k in kws if k in t), None)
                    if hit:
                        cur = (pri, d, hit)
                        if prog is None or cur < prog:
                            prog = cur
                        break
            if prog:
                _pri, d, stage = prog
                reasons.append({"text": f"{kind_txt}在途，{d} 公告显示「{stage}」", "score": 3})
            else:
                reasons.append({"text": f"{kind_txt}在途，近 30 天公告无推进迹象", "score": 1})

        # 5 现价低于估算成本
        costs = [(h, rt, c) for h, rt, c in (foreign_new.get(code) or []) if c]
        if not costs:
            costs = [(r.get("holder"), r.get("ratio") or 0, r.get("cost"))
                     for r in rows if r["code"] == code and r.get("q") == q0 and r.get("cost")]
        if costs and price:
            h, rt, c = max(costs, key=lambda x: x[1] or 0)
            dev = (price - c) / c * 100
            if dev <= -15:
                reasons.append({"text": f"现价 {price} 比 {h} 的估算成本 {c} 低 {-dev:.1f}%"
                                         f"（{q0} 名册，估算值，该机构此后是否仍持有未知）", "score": 2})

        # 6 近 5 日涨停
        z = zt.get(code)
        if z:
            if z["max_lbc"] >= 2:
                reasons.append({"text": f"近 5 个交易日涨停，最高 {z['max_lbc']} 连板", "score": 3})
            else:
                reasons.append({"text": "近 5 个交易日涨停，首板", "score": 2})

        # 7 龙虎榜机构买入
        if code in inst_buy:
            reasons.append({"text": "近 5 个交易日龙虎榜有机构专用席位买入", "score": 1})

        # 8 解禁占比（FREE_RATIO 累加 = 未来 12 个月解禁 / 流通股）
        lf = lifts.get(code) or {}
        lr = float(lf.get("ratio") or 0)
        if lr > 0.2:
            reasons.append({"text": f"未来 12 个月解禁 {float(lf.get('shares') or 0) / 1e4:.2f} 亿股，"
                                     f"约占流通股 {lr * 100:.0f}%", "score": -3})

        # 9 减持计划
        if reduce_plan.get(code):
            d, t = max(reduce_plan[code])
            reasons.append({"text": f"减持计划在途（{d} 公告：{t[:22]}）", "score": -3})

        # 10 ST
        if "ST" in name:
            reasons.append({"text": f"证券简称含 ST（{name}）", "score": -5})

        # 11 终止
        if terminated.get(code):
            d, t = max(terminated[code])
            reasons.append({"text": f"近 90 天公告涉及终止（{d}：{t[:22]}）", "score": -3})

        if not reasons:
            continue
        score = sum(r["score"] for r in reasons)
        st = stocks.get(code) or {}
        scored.append({
            "code": code,
            "name": name,
            "price": price,
            "chg": chg,
            "score": score,
            "reasons": reasons,
            "tide": {
                "vol_ratio": st.get("vr"),
                "from_high": st.get("hi"),
                "limit_ups": (z["days"] if z else 0),
            },
        })

    scored.sort(key=lambda x: (-x["score"], -(x.get("chg") or -99)))
    prev = load_json(prev_path, {}) or {}
    prev_first = {x["code"]: x.get("first_date") for x in (prev.get("items") or [])}
    prev_codes = set(prev_first)

    items = []
    for i, x in enumerate(scored[:top], 1):
        first = prev_first.get(x["code"]) or today_s
        items.append({
            "rank": i, "code": x["code"], "name": x["name"],
            "price": x["price"], "chg": x["chg"], "score": x["score"],
            "first_date": first,
            "is_new": x["code"] not in prev_codes,
            "reasons": x["reasons"],
            "tide": x["tide"],
            "report": None, "verdict": None,
        })
    log(f"[*] 上榜 {len(items)} 只（候选 {len(scored)} 只有分）")
    return {"_source": SRC, "updated": today_s, "quarter": q0, "rules": RULES, "items": items}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="out/research.json")
    ap.add_argument("--top", type=int, default=30)
    args = ap.parse_args()
    try:
        data = build(args.top, args.out)
    except Exception as e:
        log(f"[x] 重建失败：{e}")
        return 1
    with open(args.out, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, separators=(",", ":"))
    log(f"[+] 写出 {args.out}（{len(data['items'])} 条，名册 {data['quarter']}）")
    return 0


if __name__ == "__main__":
    sys.exit(main())
