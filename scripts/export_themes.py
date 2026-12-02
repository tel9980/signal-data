#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""题材页名单自动重建：巨潮公告全文检索，凡正文出现产业链关键词就收进名单。

为什么这么做：原 themes.json 的名单与角色是人工读公告后整理的，冻结在 2026-11-23。
按用户要求（2026-12-02）改成全自动：
  · 名单  = 近 N 天公告正文里出现过产业链关键词的公司（同原口径「名单来自公告原文」，只是自动化）
  · 角色  = 命中的关键词本身（客观：公告里写的就是这个词）
  · 进度  = 不做（「量产/验证」是人读出来的判断，机器给不了，这一列直接删掉）
  · 原文  = 巨潮全文检索命中的那句原文片段 + 公告日期 + 公告 PDF 链接
不推断、不补全、不给买卖建议。

数据源：巨潮资讯网全文检索（一次查询返回 PDF 命中片段，不用自己解析 PDF）
  POST http://www.cninfo.com.cn/new/fulltextSearch/full
       searchkey=关键词&isfulltext=true&sdate=&edate=&pageNum=1&pageSize=50&sortName=pubdate&sortType=desc
  返回 announcements[].announcementContent = 命中处原文片段（带 <em> 高亮）
       announcements[].adjunctUrl          = finalpage/YYYY-MM-DD/ID.PDF
"""
import argparse
import json
import os
import re
import ssl
import sys
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

UA = ('Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
      '(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36')
SEARCH_API = 'http://www.cninfo.com.cn/new/fulltextSearch/full'
PDF_BASE = 'https://static.cninfo.com.cn/'

# 产业链关键词：命中即归到该环节。词要够具体，宁可少收也不要「电机」「传感器」这种泛词。
SEGMENTS = {
    '人形机器人': [
        ('灵巧手', ['灵巧手', '多指灵巧手', '仿生灵巧手', '电子皮肤', '触觉传感器', '腱绳']),
        ('丝杠与执行器', ['行星滚柱丝杠', '滚柱丝杠', '反向式行星滚柱丝杠', '梯形丝杠',
                          '线性执行器', '电动缸', '关节模组', '微型丝杠', '机电执行器', '执行器总成']),
        ('减速器与关节', ['谐波减速器', 'RV减速器', '行星减速器', '精密减速器', '摆线针轮']),
        ('电机与传感', ['无框力矩电机', '空心杯电机', '力矩电机', '六维力传感器', '编码器']),
    ],
    'AI 基建': [
        ('光模块与 CPO', ['光模块', 'CPO', '硅光模块', '800G光模块', '1.6T光模块', '光引擎']),
        ('AI 服务器', ['AI服务器', '人工智能服务器', '算力服务器', '服务器整机']),
        ('液冷', ['液冷', '冷板式液冷', '浸没式液冷', '数据中心温控']),
        ('服务器电源', ['服务器电源', '巴拿马电源', '高压直流电源', 'HVDC电源']),
        ('高速铜缆', ['高速铜缆', '高速铜连接', '有源电缆', '无源铜缆']),
    ],
}

INTRO = {
    '人形机器人': '按产业链分段：灵巧手、丝杠与执行器、减速器与关节、电机与传感。'
                  '名单由程序每天扫巨潮公告全文自动生成——公告正文里写了这个词就收进来，没写就不收；'
                  '「角色」是命中的那个词本身，不是人给的评价。写了不等于赚到钱。',
    'AI 基建': '按环节分段：光模块与 CPO、AI 服务器、液冷、服务器电源、高速铜缆。'
               '名单由程序每天扫巨潮公告全文自动生成——公告正文里写了这个词就收进来，没写就不收；'
               '「角色」是命中的那个词本身，不是人给的评价。写了不等于赚到钱。',
}

# A 股代码：沪 600/601/603/605/688，深 000/001/002/003/300/301，北 4xx/8xx/920
CODE_OK = re.compile(r'^(60[0135]\d{3}|68[89]\d{3}|00[0123]\d{3}|30[01]\d{3}|[48]\d{5}|920\d{3})$')
# 公告标题里明显不含业务描述的（省得摘出来的句子是废话）
NOISE = re.compile(r'监事会|独立董事|章程|议事规则|管理制度|审计报告|内部控制|'
                   r'续聘|换届|候选人|提名|工作细则|'
                   r'信息披露(暂缓|豁免)|更正|澄清|风险提示|异常波动|'
                   r'股东大会通知|股东会决议|董事会决议|证券变动月报表|'
                   r'限售|解禁|质押|回购进展|独立财务顾问')


def opener():
    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    return urllib.request.build_opener(urllib.request.ProxyHandler({}),
                                       urllib.request.HTTPSHandler(context=ctx))


def search(op, keyword, sdate, edate, pages=2, size=50, retry=3):
    out = []
    for p in range(1, pages + 1):
        form = urllib.parse.urlencode({
            'searchkey': keyword, 'sdate': sdate, 'edate': edate,
            'isfulltext': 'true', 'sortName': 'nothing', 'sortType': 'desc',
            'pageNum': str(p), 'pageSize': str(size)}).encode()
        hdr = {'User-Agent': UA,
               'Referer': 'http://www.cninfo.com.cn/new/commonUrl?url=disclosure/list/notice',
               'Content-Type': 'application/x-www-form-urlencoded; charset=UTF-8',
               'X-Requested-With': 'XMLHttpRequest'}
        data = None
        for i in range(retry):
            try:
                with op.open(urllib.request.Request(SEARCH_API, headers=hdr, data=form),
                             timeout=25) as r:
                    data = json.loads(r.read().decode('utf-8', 'replace'))
                break
            except Exception:                                  # noqa: BLE001
                if i < retry - 1:
                    time.sleep(0.8 * (i + 1))
        if not data:
            break
        anns = data.get('announcements') or []
        out.extend(anns)
        if len(anns) < size:
            break
    return out


def clean_snippet(s):
    """去掉高亮标签、压缩空白，并切掉开头那些纯数字的表格碎片。"""
    s = re.sub(r'<[^>]+>', '', s or '')
    s = re.sub(r'[\s\u3000]+', ' ', s).strip()
    # 开头的 "784.19 916.48 小试阶段" 这类表格碎片：切到第一个汉字较多的位置
    m = re.match(r'^[\d\s.,%()\-—/、]+', s)
    if m and len(m.group(0)) > 4:
        s = s[m.end():].strip()
    return s


# 巨潮全文检索是分词匹配（「关节模组」会命中只写了「扫描模组」的段落），
# 所以必须回到片段里做一次精确核对，否则专利表、无关表格全会被当成命中。
PATENT_JUNK = re.compile(r'ZL\d{9,}|\d{11,13}|原始取得|专利号|申请号|授权公告号|证书号|实用新型|外观设计')


def exact_hit(snippet, kw):
    """片段里是否真的出现了这个关键词（PDF 提取会在中英文之间插空格，所以先去掉空白再比）。"""
    if not snippet:
        return False
    a = re.sub(r'[\s\u3000]+', '', snippet).lower()
    b = re.sub(r'[\s\u3000]+', '', kw).lower()
    return b in a


def zh_len(s):
    return len(re.findall(r'[\u4e00-\u9fff]', s or ''))


def is_noise_title(t):
    return bool(NOISE.search(t or ''))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--out', default='out/themes-auto.json')
    ap.add_argument('--days', type=int, default=365, help='回看天数')
    ap.add_argument('--pages', type=int, default=2, help='每个关键词取几页（每页 50 条）')
    ap.add_argument('--max-per-seg', type=int, default=200)
    ap.add_argument('--min-len', type=int, default=12, help='片段最短字数，太短的丢掉')
    ap.add_argument('--workers', type=int, default=6)
    ap.add_argument('--theme', default='', help='只做某个题材（调试）')
    a = ap.parse_args()

    today = time.strftime('%Y-%m-%d', time.localtime())
    sdate = time.strftime('%Y-%m-%d', time.localtime(time.time() - a.days * 86400))
    themes = [a.theme] if a.theme else list(SEGMENTS.keys())

    t0 = time.time()
    out_themes = []
    for theme in themes:
        segs_out = []
        for seg, kws in SEGMENTS[theme]:
            best = {}                     # code -> 最好的一条
            for kw in kws:
                try:
                    anns = search(opener(), kw, sdate, today, pages=a.pages)
                except Exception as e:                     # noqa: BLE001
                    print(f'  ! {kw} 查询失败 {type(e).__name__}', flush=True)
                    continue
                for x in anns:
                    code = str(x.get('secCode') or '')
                    if not CODE_OK.match(code):
                        continue
                    title = x.get('shortTitle') or x.get('announcementTitle') or ''
                    if is_noise_title(title):
                        continue
                    snip = clean_snippet(x.get('announcementContent'))
                    if len(snip) < a.min_len or zh_len(snip) < 6:
                        continue
                    if not exact_hit(snip, kw) or PATENT_JUNK.search(snip):
                        continue
                    try:
                        date = time.strftime('%Y-%m-%d',
                                             time.localtime(int(x['announcementTime']) / 1000))
                    except Exception:                      # noqa: BLE001
                        continue
                    adj = x.get('adjunctUrl') or ''
                    cur = best.get(code)
                    # 同一只票同一环节只留一条：优先日期新，日期相同优先片段长
                    if cur is None or (date, len(snip)) > (cur['evidence']['date'],
                                                          len(cur['evidence']['quote'])):
                        best[code] = {'code': code, 'name': x.get('secName') or '',
                                      'role': kw, 'kw': kw,
                                      'evidence': {'date': date, 'title': title,
                                                   'quote': snip,
                                                   'url': PDF_BASE + adj if adj else ''},
                                      'first_seen': date}
                print(f'   {seg} / {kw}: 累计 {len(best)} 只', flush=True)
            items = sorted(best.values(), key=lambda x: x['evidence']['date'], reverse=True)
            items = items[:a.max_per_seg]
            segs_out.append({'name': seg, 'total': len(items), 'items': items})
            print(f'  == {seg}: {len(items)} 家 · {time.time() - t0:.0f}s', flush=True)
        out_themes.append({'name': theme, 'intro': INTRO[theme], 'segments': segs_out})

    data = {
        '_source': ('巨潮资讯网公告全文检索（new/fulltextSearch/full，isfulltext=true）：'
                    f'窗口近 {a.days} 天，公告正文出现产业链关键词即收录，'
                    '摘录命中的原文片段并给出公告 PDF 链接。'
                    '角色=命中的关键词本身；「量产/验证」这类进度判断是人的判断，'
                    '机器给不了，本文件不含该字段。不构成投资建议。'),
        'mode': 'auto',
        'updated': today,
        'window_days': a.days,
        'from': sdate,
        'to': today,
        'themes': out_themes,
    }
    os.makedirs(os.path.dirname(a.out) or '.', exist_ok=True)
    with open(a.out, 'w', encoding='utf-8') as f:
        json.dump(data, f, ensure_ascii=False, separators=(',', ':'))
    n = sum(len(g['items']) for t in out_themes for g in t['segments'])
    uniq = len({i['code'] for t in out_themes for g in t['segments'] for i in g['items']})
    print(f'写出 {a.out} · {n} 行 / {uniq} 只 · {os.path.getsize(a.out) / 1024:.0f}KB · '
          f'{time.time() - t0:.0f}s', flush=True)


if __name__ == '__main__':
    sys.exit(main())
