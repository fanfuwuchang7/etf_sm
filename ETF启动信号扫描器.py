#!/usr/bin/env python3
"""
ETF启动信号扫描器 v2.0 - 含K线质量分 + T+1/T+2确认机制
数据来源：腾讯自选股 (westock)
"""

import os, sys, json, time, math, csv
from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed
import urllib.request
import urllib.parse

# ─── 配置 ──────────────────────────────────────────────
CACHE_DIR = "./etf_cache"
DASHBOARD_DIR = "./docs"
ETF_CSV = "./etf_list.csv"
WORKERS = 8  # 并发扫描线程数
os.makedirs(CACHE_DIR, exist_ok=True)
os.makedirs(DASHBOARD_DIR, exist_ok=True)


def load_etf_csv(path=ETF_CSV):
    """从CSV读取ETF列表，返回 {带前缀代码: 名称}。

    代码规则：5开头→上交所(sh)，1开头→深交所(sz)，0/3开头→深交所(sz)。
    """
    result = {}
    if not os.path.exists(path):
        print(f"⚠️ ETF列表文件不存在: {path}")
        return result
    with open(path, encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        for row in reader:
            code = (row.get("代码") or "").strip()
            name = (row.get("名称") or "").strip()
            if not code or not code.isdigit():
                continue
            prefix = "sh" if code[0] == "5" else "sz"
            result[prefix + code] = name
    return result

# 常用ETF列表（可扩展）
DEFAULT_ETFS = {
    "sh510050": "上证50ETF",
    "sh510300": "沪深300ETF",
    "sh510500": "中证500ETF",
    "sh512100": "中证1000ETF",
    "sh588000": "科创50ETF",
    "sz159915": "创业板ETF易方达",
    "sz159949": "创业板50ETF",
    "sh512480": "半导体ETF",
    "sh512760": "芯片ETF",
    "sz159781": "科创创业ETF",
    "sh513100": "纳指ETF",
    "sz159845": "中证1000ETF易方达",
}

# ─── 数据获取层 ──────────────────────────────────────────
def fetch_kline(code, days=120):
    """从腾讯自选股获取日K线，返回 list of dict"""
    cache_key = f"{code}_{days}"
    cache_file = f"{CACHE_DIR}/{cache_key}.json"
    
    # 优先读缓存（当天有效）
    if os.path.exists(cache_file) and (time.time() - os.path.getmtime(cache_file)) < 3600 * 6:
        with open(cache_file) as f:
            return json.load(f)
    
    url = f"http://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param={code},day,,,{days},qfq"
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        resp = urllib.request.urlopen(req, timeout=10).read().decode("utf-8")
        data = json.loads(resp)
        
        # 解析腾讯格式
        lines = []
        for key in ["data", code, "day"]:
            data = data.get(key, {}) if isinstance(data, dict) else {}
        
        # 修正：腾讯返回结构复杂，直接取 qfqday 或 day
        raw = None
        try:
            d = json.loads(resp)
            for k1 in [code, code.replace("sh","").replace("sz","")]:
                if k1 in d.get("data", {}):
                    day_data = d["data"][k1].get("day", [])
                    qfq_data = d["data"][k1].get("qfqday", [])
                    raw = qfq_data or day_data
                    break
        except:
            pass
        
        if not raw:
            print(f"⚠️ {code} 数据获取失败")
            return []
        
        result = []
        for item in raw:
            if len(item) >= 6:
                date_str = str(item[0])[:10]
                result.append({
                    "date": date_str,
                    "open": float(item[1]),
                    "close": float(item[2]),
                    "high": float(item[3]),
                    "low": float(item[4]),
                    "volume": float(item[5]),  # 手
                })
        
        result.sort(key=lambda x: x["date"])
        with open(cache_file, "w") as f:
            json.dump(result, f)
        return result
    
    except Exception as e:
        print(f"❌ 获取 {code} 失败: {e}")
        return []

def _parse_nav(parts):
    """解析净值/IOPV：优先字段85，异常时回退到78/81，均无效返回0

    腾讯接口字段44是总市值（亿元），不是净值——原版误用导致折价-99%。
    """
    try:
        price = float(parts[3]) if len(parts) > 3 and parts[3] else 0
    except (ValueError, IndexError):
        return 0.0
    if price <= 0:
        return 0.0
    for idx in (85, 78, 81):
        if len(parts) <= idx or not parts[idx]:
            continue
        try:
            v = float(parts[idx])
        except ValueError:
            continue
        # 净值通常与价格相差不到10%；偏差过大视为无效数据
        if v > 0 and abs(v / price - 1) < 0.10:
            return v
    return 0.0


def fetch_realtime(code):
    """获取实时行情（含成交额、溢价）"""
    url = f"http://qt.gtimg.cn/q={code}"
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        resp = urllib.request.urlopen(req, timeout=5).read().decode("gbk")
        parts = resp.split("~")
        if len(parts) > 45:
            return {
                "name": parts[1],
                "price": float(parts[3]) if parts[3] else 0,
                "change_pct": float(parts[32]) if parts[32] else 0,
                "amount": float(parts[37]) if parts[37] else 0,  # 万
                "pe": float(parts[39]) if parts[39] else 0,
                "nav": _parse_nav(parts),
                "pre_close": float(parts[4]) if parts[4] else 0,
            }
    except:
        pass
    return {}

# ─── 技术指标计算 ──────────────────────────────────────────
def calc_ma(prices, n):
    if len(prices) < n:
        return None
    return sum(prices[-n:]) / n

def calc_macd(closes):
    """标准MACD：DIF=EMA12-EMA26，DEA=DIF的9日EMA，柱=2*(DIF-DEA)"""
    if len(closes) < 26:
        return {"dif": 0, "dea": 0, "macd": 0}
    ema12 = ema26 = closes[0]
    difs = []
    for c in closes:
        ema12 = ema12 * 11/13 + c * 2/13
        ema26 = ema26 * 25/27 + c * 2/27
        difs.append(ema12 - ema26)
    dea = difs[0]
    for d in difs[1:]:
        dea = dea * 8/10 + d * 2/10
    dif = difs[-1]
    macd = 2 * (dif - dea)
    return {"dif": round(dif, 4), "dea": round(dea, 4), "macd": round(macd, 4)}

def calc_rsi(closes, n=14):
    if len(closes) < n+1:
        return 50
    gains = losses = 0
    for i in range(-n, 0):
        diff = closes[i] - closes[i-1]
        if diff > 0: gains += diff
        else: losses -= diff
    avg_gain = gains / n
    avg_loss = losses / n
    if avg_loss == 0: return 100
    rs = avg_gain / avg_loss
    return 100 - 100/(1+rs)

# ─── 核心评分引擎 ──────────────────────────────────────────
def score_etf(kline, realtime, prev_scores=None):
    """
    返回五维评分 + K线质量分
    prev_scores: 前一日评分记录（用于T+1确认）
    """
    if len(kline) < 61:
        return {"error": "数据不足"}
    
    closes = [k["close"] for k in kline]
    highs = [k["high"] for k in kline]
    lows = [k["low"] for k in kline]
    volumes = [k["volume"] for k in kline]
    
    latest = kline[-1]
    price = latest["close"]
    high = latest["high"]
    low = latest["low"]
    vol = latest["volume"]
    
    # ─── 维度1: 趋势 ───
    ma20 = calc_ma(closes, 20)
    ma60 = calc_ma(closes, 60)
    ma20_prev = calc_ma(closes[:-1], 20) if len(closes) > 21 else None
    
    trend_score = 0
    trend_detail = []
    
    if ma20 and price > ma20:
        trend_score += 1
        trend_detail.append("站上MA20")
    if ma20 and ma20_prev and ma20 > ma20_prev:
        trend_score += 1
        trend_detail.append("MA20上行")
    if ma20 and ma60 and ma20 > ma60:
        trend_score += 1
        trend_detail.append("MA20>MA60")
    if ma60 and price > ma60:
        trend_score += 1
        trend_detail.append("站上MA60")
    
    # ─── 维度2: 量能 ───
    vol_ma20 = calc_ma(volumes, 20)
    vol_ratio = vol / vol_ma20 if vol_ma20 else 0
    
    volume_score = 0
    volume_detail = []
    
    if vol_ratio >= 1.5:
        volume_score += 1
        volume_detail.append(f"量比{vol_ratio:.1f}x")
    if vol_ratio >= 2.0:
        volume_score += 1
        volume_detail.append("显著放量")
    if vol_ratio >= 3.0:
        volume_score -= 1  # 爆量预警
        volume_detail.append("⚠️爆量冲高")
    
    # 检查连续放量
    if len(volumes) >= 22:
        prev_ratio = volumes[-2] / vol_ma20 if vol_ma20 else 0
        if prev_ratio >= 1.3 and vol_ratio >= 1.3:
            volume_score += 1
            volume_detail.append("连续放量")
    
    # ─── 维度3: 动量 ───
    macd = calc_macd(closes)
    rsi = calc_rsi(closes)
    
    momentum_score = 0
    momentum_detail = []
    
    if macd["dif"] > macd["dea"]:
        momentum_score += 1
        momentum_detail.append("MACD金叉")
    if macd["macd"] > 0 and len(closes) > 9 and macd["macd"] > calc_macd(closes[:-1]).get("macd", 0):
        momentum_score += 1
        momentum_detail.append("红柱放大")
    if rsi < 80:
        momentum_score += 1
        momentum_detail.append(f"RSI({rsi:.0f})未超买")
    
    # ─── 维度4: 资金份额 ───
    fund_score = 0
    fund_detail = []
    
    # 用规模/净值推算份额变化
    if realtime and realtime.get("nav", 0) > 0 and realtime.get("amount", 0) > 0:
        est_shares = realtime["amount"] * 10000 / realtime["nav"]  # 估算份额
        # 与前5日均值比较
        if len(closes) >= 31:
            prev_amounts = [kline[i]["volume"] * kline[i]["close"] for i in range(-30, -5)]
            prev_nav = [closes[i] for i in range(-30, -5)]  # 近似
            prev_shares = sum(prev_amounts) / sum(prev_nav) if sum(prev_nav) > 0 else 0
            share_change = (est_shares - prev_shares) / prev_shares * 100 if prev_shares > 0 else 0
            
            if share_change > 1:
                fund_score += 1
                fund_detail.append(f"份额增长{share_change:.1f}%")
            elif share_change > 0.5:
                fund_detail.append(f"份额微增{share_change:.1f}%")
    
    # ─── 维度5: 折溢价 ───
    premium_score = 0
    premium_detail = []
    
    if realtime and realtime.get("nav", 0) > 0 and realtime.get("price", 0) > 0:
        premium = (realtime["price"] - realtime["nav"]) / realtime["nav"] * 100
        is_cross_border = any(x in realtime.get("name", "") for x in ["纳指", "标普", "恒生", "日经", "德国"])
        threshold = 1.0 if is_cross_border else 0.5
        
        if abs(premium) <= threshold:
            premium_score += 1
            premium_detail.append(f"溢价{premium:+.2f}%正常")
        elif premium > threshold:
            premium_detail.append(f"⚠️高溢价{premium:+.2f}%")
            premium_score -= 1
        else:
            premium_detail.append(f"折价{premium:+.2f}%")
    else:
        premium_detail.append("净值数据缺失")

    # ─── K线质量分（新增补丁一） ───
    quality_score = 0
    quality_warnings = []
    
    # 1. 收盘位置
    body_range = high - low
    if body_range > 0:
        close_position = (price - low) / body_range
        if close_position < 0.6:
            quality_warnings.append("冲高回落")
            quality_score -= 1
        else:
            quality_score += 1
    
    # 2. 上影线占比
    upper_shadow = high - max(latest["open"], price)
    body = abs(price - latest["open"])
    if body > 0 and upper_shadow / body > 0.5:
        quality_warnings.append("长上影")
        quality_score -= 1
    else:
        quality_score += 1
    
    # 3. 单日涨幅过大预警
    change_pct = realtime.get("change_pct", 0) if realtime else 0
    if abs(change_pct) > 7:
        quality_warnings.append(f"单日涨幅{change_pct:.1f}%情绪透支")
        quality_score -= 1
    else:
        quality_score += 1
    
    # 4. 位置判断：距MA60过远
    if ma60 and price > ma60:
        dist_from_ma60 = (price - ma60) / ma60 * 100
        if dist_from_ma60 > 20:
            quality_warnings.append(f"距MA60{dist_from_ma60:.0f}%偏高")
            quality_score -= 1
        else:
            quality_score += 1
    
    # 5. 突破有效性
    if len(closes) >= 41:
        recent_high = max(closes[-41:-1])
        if price > recent_high:
            break_pct = (price - recent_high) / recent_high * 100
            if break_pct < 2:
                quality_warnings.append("贴压力位未有效突破")
                quality_score -= 1
            else:
                quality_score += 1
    
    # ─── 综合评分 ───
    total_raw = trend_score + volume_score + momentum_score + fund_score + premium_score
    
    # 高溢价直接降级
    if any("高溢价" in w for w in premium_detail):
        total_raw -= 1
    
    # 最终判定
    status = ""
    if total_raw >= 4:
        status = "启动信号"
    elif total_raw >= 3:
        status = "观察名单"
    else:
        status = "无信号"
    
    # K线质量修正
    if quality_score <= 1:
        if status == "启动信号":
            status = "观察名单（K线质量差）"
        elif status == "观察名单":
            status = "无信号（K线质量差）"
    
    return {
        "date": latest["date"],
        "price": price,
        "change_pct": change_pct,
        "total_score": total_raw,
        "quality_score": quality_score,
        "status": status,
        "trend": {"score": trend_score, "detail": trend_detail},
        "volume": {"score": volume_score, "detail": volume_detail, "ratio": round(vol_ratio, 2)},
        "momentum": {"score": momentum_score, "detail": momentum_detail, "macd": macd, "rsi": round(rsi, 1)},
        "fund": {"score": fund_score, "detail": fund_detail},
        "premium": {"score": premium_score, "detail": premium_detail},
        "quality": {"score": quality_score, "warnings": quality_warnings},
        "ma20": round(ma20, 3) if ma20 else None,
        "ma60": round(ma60, 3) if ma60 else None,
    }

# ─── T+1/T+2确认机制（补丁二） ──────────────────────────
def check_confirmation(current_score, prev_scores):
    """
    根据历史评分进行T+1确认
    prev_scores: dict of {date: score_dict}
    返回: "已确认" / "观察中" / "已失效"
    """
    if not prev_scores:
        return "观察中"
    
    dates = sorted(prev_scores.keys(), reverse=True)
    today = current_score["date"]
    
    # 找最近的有效交易日
    prev_dates = [d for d in dates if d < today][:3]
    
    if not prev_dates:
        return "观察中"
    
    prev = prev_scores[prev_dates[0]]
    prev_status = prev.get("status", "")
    prev_price = prev.get("price", 0)
    curr_price = current_score.get("price", 0)
    
    # D日初筛 -> 观察池
    if prev_status in ["启动信号", "观察名单"]:
        # D+1确认：收盘仍在D日收盘上方（或缩量回踩不破实体底部）
        if curr_price >= prev_price * 0.98:  # 允许2%回踩
            # 检查量能没有断崖式萎缩
            prev_vol_ratio = prev.get("volume", {}).get("ratio", 0)
            curr_vol_ratio = current_score.get("volume", {}).get("ratio", 0)
            
            if curr_vol_ratio >= 0.8 or curr_vol_ratio >= prev_vol_ratio * 0.5:
                # 检查是否有第二日确认
                if len(prev_dates) >= 2:
                    prev2 = prev_scores[prev_dates[1]]
                    prev2_price = prev2.get("price", 0)
                    if curr_price >= prev2_price * 0.97:
                        return "✅ 已确认启动 (T+2)"
                    else:
                        return "⏳ 已确认 (T+1)"
                else:
                    return "⏳ 已确认 (T+1)"
            else:
                return "❌ 量能萎缩，已失效"
        else:
            return "❌ 跌破支撑，已失效"
    
    return "观察中"

# ─── 主扫描函数 ──────────────────────────────────────────
def scan_etfs(etf_list, top_n=0, min_score=0, load_history=False):
    """
    扫描ETF并输出三级名单
    etf_list: list of codes 或 dict of {code: name}
    top_n: 只输出前N个（按总分排序）
    min_score: 最低显示分数
    load_history: 是否加载历史评分用于T+1确认
    """
    results = []
    history_file = f"{CACHE_DIR}/history_scores.json"
    
    # 加载历史评分
    prev_scores = {}
    if load_history and os.path.exists(history_file):
        with open(history_file) as f:
            prev_scores = json.load(f)
    
    codes = list(etf_list.keys()) if isinstance(etf_list, dict) else etf_list
    total = len(codes)

    def scan_one(code):
        name = etf_list.get(code, "") if isinstance(etf_list, dict) else code
        kline = fetch_kline(code, 90)
        if not kline:
            return None
        realtime = fetch_realtime(code)
        if not realtime:
            return None
        score = score_etf(kline, realtime)
        if "error" in score:
            return None

        score["code"] = code
        score["name"] = realtime.get("name", name)
        score["confirmation"] = check_confirmation(score, prev_scores.get(code, {}))

        all_warnings = list(score.get("quality", {}).get("warnings", []))
        for dim in ["volume", "premium"]:
            for d in score.get(dim, {}).get("detail", []):
                if "⚠️" in d:
                    all_warnings.append(d.replace("⚠️", ""))
        score["warnings"] = all_warnings[:3]
        return score

    done = 0
    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        futures = {ex.submit(scan_one, code): code for code in codes}
        for fut in as_completed(futures):
            done += 1
            code = futures[fut]
            if done % 20 == 0 or done == total:
                print(f"\r扫描进度 {done}/{total} ...", end="", flush=True)
            try:
                score = fut.result()
                if score:
                    results.append(score)
            except Exception as e:
                print(f"\n⚠️ {code} 扫描异常: {e}")
    if total:
        print()  # 换行结束进度条

    # 排序：总分降序，同分按确认状态
    def sort_key(s):
        status_order = {"✅ 已确认启动 (T+2)": 4, "⏳ 已确认 (T+1)": 3, 
                       "观察中": 2, "❌": 1}
        base = s.get("total_score", 0)
        conf = status_order.get(s.get("confirmation", ""), 0)
        return (base * 10 + conf)
    
    results.sort(key=sort_key, reverse=True)
    
    # 过滤
    if min_score > 0:
        results = [r for r in results if r.get("total_score", 0) >= min_score]
    
    if top_n > 0:
        results = results[:top_n]
    
    return results

# ─── 格式化输出 ──────────────────────────────────────────
def print_results(results):
    """打印三级名单"""
    print("\n" + "="*80)
    print(f"📊 ETF启动信号扫描报告 - {datetime.now().strftime('%Y-%m-%d %H:%M')}")
    print("="*80)
    
    # 三级分类
    confirmed = [r for r in results if "已确认" in r.get("confirmation", "")]
    observing = [r for r in results if r.get("confirmation", "") == "观察中" and r.get("total_score", 0) >= 3]
    invalid = [r for r in results if "失效" in r.get("confirmation", "")]
    
    # 1. 已确认启动
    if confirmed:
        print(f"\n🟢 【已确认启动】({len(confirmed)}只)")
        print("-"*80)
        for r in confirmed:
            conf = r.get("confirmation", "")
            warn = " | ".join(r.get("warnings", []))
            warn_str = f" ⚠️ {warn}" if warn else ""
            print(f"  {r['code']} {r['name']} | 总分{r['total_score']} | {conf}{warn_str}")
            print(f"    价格:{r['price']:.3f} 涨幅:{r['change_pct']:+.2f}% 量比:{r['volume']['ratio']:.2f}")
            print(f"    趋势:{' '.join(r['trend']['detail'][:2])} | 动量:{' '.join(r['momentum']['detail'][:2])}")
    
    # 2. 观察池
    if observing:
        print(f"\n🟡 【观察池 - 待确认】({len(observing)}只)")
        print("-"*80)
        for r in observing:
            warn = " | ".join(r.get("warnings", []))
            warn_str = f" ⚠️ {warn}" if warn else ""
            print(f"  {r['code']} {r['name']} | 总分{r['total_score']} | 观察中{warn_str}")
            print(f"    价格:{r['price']:.3f} 涨幅:{r['change_pct']:+.2f}% 量比:{r['volume']['ratio']:.2f}")
    
    # 3. 已失效
    if invalid:
        print(f"\n🔴 【已失效】(需移出关注)")
        print("-"*80)
        for r in invalid[:5]:  # 最多显示5只
            print(f"  {r['code']} {r['name']} | 原因: {r.get('confirmation', '')}")
    
    print("\n" + "="*80)

# ─── 看板生成层（补齐可视化输出） ──────────────────────────
def _status_group(r):
    """把细分状态归并成看板三分类"""
    s = r.get("status", "")
    if s.startswith("启动信号"):
        return "启动信号"
    if s.startswith("观察名单"):
        return "观察池"
    return "无信号"

def _confirm_group(r):
    c = r.get("confirmation", "")
    if "已确认" in c:
        return "已确认"
    if "失效" in c:
        return "已失效"
    return "观察中"

def generate_dashboard(results, output_path=None):
    """把扫描结果渲染成自包含的交互式 HTML 看板（Chart.js，数据内嵌）

    output_path: 纯文件名则写入 DASHBOARD_DIR，含目录则按指定路径写入。
    """
    output_path = output_path or os.path.join(DASHBOARD_DIR, "index.html")
    if not os.path.dirname(output_path):
        output_path = os.path.join(DASHBOARD_DIR, output_path)
    os.makedirs(os.path.dirname(os.path.abspath(output_path)), exist_ok=True)
    payload = json.dumps(results, ensure_ascii=False).replace("</", "<\\/")
    csv_total = len(load_etf_csv())
    gen_time = datetime.now().strftime("%Y-%m-%d %H:%M")
    html = r"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>ETF启动信号扫描看板</title>
<link rel="icon" href="data:image/svg+xml,<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 100 100'><text y='.9em' font-size='90'>📈</text></svg>">
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.5.1"></script>
<style>
:root{--bg:#0b1220;--card:#151f32;--card2:#1b2940;--line:#26354f;--txt:#e8eef8;--sub:#93a4bd;
--green:#22c55e;--yellow:#eab308;--red:#ef4444;--blue:#3b82f6;--rose:#f43f5e;--slate:#94a3b8}
*{box-sizing:border-box;margin:0;padding:0}
body{font-family:-apple-system,BlinkMacSystemFont,"Segoe UI","Microsoft YaHei",sans-serif;
background:var(--bg);color:var(--txt);line-height:1.5;padding:20px}
.wrap{max-width:1440px;margin:0 auto}
header{background:linear-gradient(120deg,#16233c,#0f1a2e);border:1px solid var(--line);
border-radius:14px;padding:22px 26px;margin-bottom:18px;display:flex;justify-content:space-between;
align-items:flex-end;flex-wrap:wrap;gap:12px}
header h1{font-size:22px;letter-spacing:.5px}
header .sub{color:var(--sub);font-size:13px;margin-top:5px}
.badge{background:#1e3a5f;color:#8fc4ff;border:1px solid #2c5282;border-radius:20px;
padding:5px 14px;font-size:12px}
.kpis{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:14px;margin-bottom:18px}
.kpi{background:var(--card);border:1px solid var(--line);border-radius:12px;padding:18px 20px}
.kpi .label{color:var(--sub);font-size:12px;letter-spacing:.5px}
.kpi .value{font-size:30px;font-weight:700;margin-top:6px}
.kpi .foot{font-size:12px;color:var(--sub);margin-top:4px}
.charts{display:grid;grid-template-columns:repeat(auto-fit,minmax(420px,1fr));gap:14px;margin-bottom:18px}
.panel{background:var(--card);border:1px solid var(--line);border-radius:12px;padding:18px 20px}
.panel h3{font-size:14px;font-weight:600;margin-bottom:4px}
.panel .hint{font-size:11px;color:var(--sub);margin-bottom:12px}
.box{height:280px;position:relative}
.table-card{background:var(--card);border:1px solid var(--line);border-radius:12px;padding:18px 20px}
.table-head{display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:12px;margin-bottom:14px}
.table-head h3{font-size:14px}
.filters{display:flex;gap:10px;flex-wrap:wrap}
.filters select,.filters input{background:var(--card2);color:var(--txt);border:1px solid var(--line);
border-radius:6px;padding:6px 10px;font-size:12px;outline:none}
table{width:100%;border-collapse:collapse;font-size:12px}
th{text-align:left;padding:10px 8px;color:var(--sub);border-bottom:1px solid var(--line);
cursor:pointer;white-space:nowrap;user-select:none}
th:hover{color:var(--txt)}
td{padding:10px 8px;border-bottom:1px solid #1d2a40;white-space:nowrap}
tbody tr.main-row{cursor:pointer}
tbody tr.main-row:hover{background:#1b2940}
.tag{display:inline-block;padding:2px 9px;border-radius:10px;font-size:11px;font-weight:600}
.t-sig{background:#14361f;color:#4ade80}.t-obs{background:#3a2f0c;color:#facc15}
.t-none{background:#3b1d1d;color:#f87171}.t-conf{background:#132a49;color:#7db3ff}
.t-fail{background:#3b1620;color:#fb7185}.t-wait{background:#253247;color:#a9b9d0}
.up{color:#4ade80}.down{color:#f87171}
.detail-row td{background:#111b2d;white-space:normal;color:var(--sub);font-size:12px}
.dim{display:inline-block;margin:4px 14px 4px 0}
.dim b{color:#cfe0f7}
footer{color:var(--sub);font-size:12px;text-align:center;margin-top:18px}
@media(max-width:768px){
  body{padding:10px}
  header{padding:16px;align-items:flex-start}
  header h1{font-size:18px}
  .charts{grid-template-columns:1fr}
  .kpis{grid-template-columns:repeat(2,1fr);gap:10px}
  .kpi{padding:14px}
  .kpi .value{font-size:24px}
  .table-card{padding:12px}
  .table-head{flex-direction:column;align-items:stretch}
  .filters{justify-content:space-between}
  .filters select,.filters input{flex:1;min-width:0;font-size:12px}
  table,thead,tbody,tr,th,td{display:block;width:100%;box-sizing:border-box}
  thead{display:none}
  tbody tr.main-row{
    background:var(--card2);border:1px solid var(--line);border-radius:10px;
    margin-bottom:8px;padding:10px 12px;
  }
  tbody td{
    border:none;padding:3px 0;white-space:normal;
    display:flex;justify-content:space-between;align-items:center;gap:10px;
  }
  tbody td::before{content:attr(data-label);flex:0 0 46px;color:var(--sub);font-size:11px}
  tbody td.name-cell{
    font-weight:600;font-size:13px;border-bottom:1px solid var(--line);
    padding-bottom:6px;margin-bottom:4px;
  }
  tbody td.name-cell::before{display:none}
  tbody td.signal-cell{display:none}
  tbody tr.detail-row{
    background:#111b2d;border:1px solid var(--line);border-radius:10px;
    margin:-8px 0 8px;padding:12px;
  }
  tbody tr.detail-row td{display:block;padding:0}
  tbody tr.detail-row td::before{display:none}
}
</style>
</head>
<body>
<div class="wrap">
<header>
  <div><h1>ETF 启动信号扫描看板</h1><div class="sub">五维共振 + K线质量 + T+1/T+2 确认 · 数据内嵌，无需服务端</div></div>
  <div class="badge">生成时间 __GEN_TIME__</div>
</header>
<section class="kpis">
  <div class="kpi"><div class="label">扫描标的</div><div class="value" id="k-n">0</div><div class="foot">只 ETF</div></div>
  <div class="kpi"><div class="label">启动信号</div><div class="value" id="k-sig" style="color:var(--green)">0</div><div class="foot">初筛命中</div></div>
  <div class="kpi"><div class="label">观察池</div><div class="value" id="k-obs" style="color:var(--yellow)">0</div><div class="foot">待确认</div></div>
  <div class="kpi"><div class="label">已确认启动</div><div class="value" id="k-conf" style="color:var(--blue)">0</div><div class="foot">T+1 / T+2</div></div>
  <div class="kpi"><div class="label">平均总分</div><div class="value" id="k-avg">0.0</div><div class="foot">满分约 10</div></div>
  <div class="kpi"><div class="label">平均涨幅</div><div class="value" id="k-chg">0.00%</div><div class="foot">当日</div></div>
</section>
<section class="charts">
  <div class="panel"><h3>信号状态分布</h3><div class="hint">按归并后的三级状态统计</div><div class="box"><canvas id="c-status"></canvas></div></div>
  <div class="panel"><h3>五维平均得分</h3><div class="hint">各维度平均分对比（0~2 分）</div><div class="box"><canvas id="c-radar"></canvas></div></div>
  <div class="panel"><h3>总分排名</h3><div class="hint">颜色代表信号状态 · 悬停查看代码</div><div class="box"><canvas id="c-rank"></canvas></div></div>
  <div class="panel"><h3>涨幅 × 量比</h3><div class="hint">气泡大小 = 总分 · 右上角为放量上涨</div><div class="box"><canvas id="c-scatter"></canvas></div></div>
</section>
<section class="table-card">
  <div class="table-head">
    <h3>明细清单 <span style="color:var(--sub);font-weight:400" id="row-count"></span></h3>
    <div class="filters">
      <select id="f-status" onchange="apply()"><option value="all">全部状态</option><option>启动信号</option><option>观察池</option><option>无信号</option></select>
      <select id="f-conf" onchange="apply()"><option value="all">全部确认</option><option>已确认</option><option>观察中</option><option>已失效</option></select>
      <input id="f-min" type="number" min="0" max="10" value="0" placeholder="最低总分" onchange="apply()" style="width:100px">
    </div>
  </div>
  <table>
    <thead><tr>
      <th onclick="sortBy('code')">代码</th><th onclick="sortBy('name')">名称</th>
      <th onclick="sortBy('_g')">状态</th><th onclick="sortBy('total_score')">总分</th>
      <th onclick="sortBy('quality_score')">质量</th><th onclick="sortBy('price')">价格</th>
      <th onclick="sortBy('change_pct')">涨幅</th><th onclick="sortBy('ratio')">量比</th>
      <th onclick="sortBy('_c')">确认</th><th>信号要点</th>
    </tr></thead>
    <tbody id="tbody"></tbody>
  </table>
</section>
<footer>数据来源：腾讯自选股 · 本看板由 ETF启动信号扫描器.py 自动生成，仅供研究，不构成投资建议</footer>
</div>
<script>
const DATA = __DATA_JSON__;
const CSV_TOTAL = __CSV_TOTAL__;
const G={g:'#22c55e',o:'#eab308',n:'#ef4444',conf:'#3b82f6',fail:'#f43f5e',wait:'#94a3b8'};
const DIMS=[['趋势','trend'],['量能','volume'],['动量','momentum'],['资金','fund'],['折溢价','premium']];
function grp(r){const s=r.status||'';return s.indexOf('启动信号')===0?'启动信号':(s.indexOf('观察名单')===0?'观察池':'无信号');}
function cgrp(r){const c=r.confirmation||'';return c.indexOf('已确认')>=0?'已确认':(c.indexOf('失效')>=0?'已失效':'观察中');}
function esc(s){return String(s==null?'':s).replace(/[&<>"]/g,m=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[m]));}
DATA.forEach(r=>{r._g=grp(r);r._c=cgrp(r);r.ratio=(r.volume&&r.volume.ratio)||0;});
let filtered=DATA.slice(), sortKey='total_score', sortDir=-1, charts={};

function set(id,v){document.getElementById(id).textContent=v;}
function kpi(){
  const n=filtered.length;
  set('k-n',CSV_TOTAL);
  set('k-sig',filtered.filter(r=>r._g==='启动信号').length);
  set('k-obs',filtered.filter(r=>r._g==='观察池').length);
  set('k-conf',filtered.filter(r=>r._c==='已确认').length);
  set('k-avg',n?(filtered.reduce((s,r)=>s+(+r.total_score||0),0)/n).toFixed(1):'0.0');
  set('k-chg',n?(filtered.reduce((s,r)=>s+(+r.change_pct||0),0)/n).toFixed(2)+'%':'0.00%');
  set('row-count','· '+n+' 行');
}
function statusData(){return ['启动信号','观察池','无信号'].map(g=>filtered.filter(r=>r._g===g).length);}
function radarData(){
  return DIMS.map(([name,key])=>{
    const vals=filtered.map(r=>(r[key]&&+r[key].score)||0);
    return vals.length?vals.reduce((a,b)=>a+b,0)/vals.length:0;
  });
}
function ranked(){return filtered.slice().sort((a,b)=>(+b.total_score||0)-(+a.total_score||0));}
function colorOf(g){return g==='启动信号'?G.g:(g==='观察池'?G.o:G.n);}

function initCharts(){
  charts.status=new Chart(document.getElementById('c-status'),{
    type:'doughnut',
    data:{
      labels:['启动信号','观察池','无信号'],
      datasets:[{data:statusData(),backgroundColor:[G.g,G.o,G.n],
        borderColor:'#151f32',borderWidth:3}]
    },
    options:{
      responsive:true,maintainAspectRatio:false,cutout:'62%',
      plugins:{legend:{position:'right',labels:{color:'#c7d4e8',usePointStyle:true,padding:16}}}
    }
  });
  charts.radar=new Chart(document.getElementById('c-radar'),{
    type:'radar',
    data:{
      labels:DIMS.map(d=>d[0]),
      datasets:[{label:'五维均分',data:radarData(),borderColor:'#60a5fa',
        backgroundColor:'rgba(96,165,250,.22)',pointBackgroundColor:'#93c5fd',borderWidth:2}]
    },
    options:{
      responsive:true,maintainAspectRatio:false,
      scales:{r:{min:0,max:2,ticks:{stepSize:1,color:'#7f91ab',backdropColor:'transparent'},
        grid:{color:'#26354f'},angleLines:{color:'#26354f'},pointLabels:{color:'#c7d4e8'}}},
      plugins:{legend:{display:false}}
    }
  });
  charts.rank=new Chart(document.getElementById('c-rank'),{
    type:'bar',
    data:{labels:[],datasets:[{data:[],backgroundColor:[],borderRadius:4}]},
    options:{
      indexAxis:'y',responsive:true,maintainAspectRatio:false,
      scales:{x:{beginAtZero:true,max:10,ticks:{stepSize:2,color:'#7f91ab'},grid:{color:'#26354f'}},
        y:{ticks:{color:'#c7d4e8'},grid:{display:false}}},
      plugins:{
        legend:{display:false},
        tooltip:{callbacks:{afterLabel:c=>{
          const r=ranked()[c.dataIndex];
          return r?r.code+' · '+r._c:'';
        }}}
      }
    }
  });
  charts.scatter=new Chart(document.getElementById('c-scatter'),{
    type:'scatter',
    data:{datasets:['启动信号','观察池','无信号'].map(g=>({
      label:g,data:[],backgroundColor:colorOf(g)}))},
    options:{
      responsive:true,maintainAspectRatio:false,
      scales:{
        x:{title:{display:true,text:'当日涨幅 %',color:'#93a4bd'},
          grid:{color:'#26354f'},ticks:{color:'#7f91ab'}},
        y:{title:{display:true,text:'量比',color:'#93a4bd'},beginAtZero:true,
          grid:{color:'#26354f'},ticks:{color:'#7f91ab'}}
      },
      plugins:{
        legend:{position:'top',labels:{color:'#c7d4e8',usePointStyle:true}},
        tooltip:{callbacks:{label:c=>{
          const p=c.raw;
          return p.name+' 涨幅'+p.x+'% 量比'+p.y+' 总分'+p.s;
        }}}
      }
    }
  });
  updateCharts();
}
function updateCharts(){
  charts.status.data.datasets[0].data=statusData();charts.status.update('none');
  const rk=ranked();
  charts.rank.data.labels=rk.map(r=>r.name);
  charts.rank.data.datasets[0].data=rk.map(r=>r.total_score);
  charts.rank.data.datasets[0].backgroundColor=rk.map(r=>colorOf(r._g));
  charts.rank.update('none');
  charts.radar.data.datasets[0].data=radarData();charts.radar.update('none');
  charts.scatter.data.datasets.forEach((ds,i)=>{
    const g=['启动信号','观察池','无信号'][i];
    ds.data=filtered.filter(r=>r._g===g).map(r=>({x:+r.change_pct||0,y:+r.ratio||0,
      name:r.name,s:r.total_score,r:(+r.total_score||0)*2+4}));
  });
  charts.scatter.update('none');
}
function tag(txt,cls){return '<span class="tag '+cls+'">'+esc(txt)+'</span>';}
function signals(r){
  return DIMS.map(([n,k])=>{
    const d=(r[k]&&r[k].detail)||[];return d.length?('<span class="dim"><b>'+n+'：</b>'+esc(d.join('、'))+'</span>'):'';
  }).join('');
}
function renderTable(){
  const rows=filtered.slice().sort((a,b)=>{
    let x=a[sortKey],y=b[sortKey];
    if(x==null)x='';if(y==null)y='';
    return (x<y?-1:x>y?1:0)*sortDir;
  });
  document.getElementById('tbody').innerHTML=rows.map((r,i)=>{
    const cls=r._g==='启动信号'?'t-sig':(r._g==='观察池'?'t-obs':'t-none');
    const ccls=r._c==='已确认'?'t-conf':(r._c==='已失效'?'t-fail':'t-wait');
    const ch=(+r.change_pct||0),cs=ch>=0?'up':'down';
    const detail=[tag(r._g,cls),tag(r._c,ccls)].join(' ')+
      (r.warnings&&r.warnings.length?'<div style="margin-top:6px;color:#fbbf24">⚠ '+esc(r.warnings.join(' | '))+'</div>':'')+
      '<div style="margin-top:8px">'+signals(r)+'</div>';
    return '<tr class="main-row" onclick="toggle('+i+')">'+
      '<td data-label="代码">'+esc(r.code)+'</td>'+
      '<td data-label="名称" class="name-cell">'+esc(r.name)+'</td>'+
      '<td data-label="状态">'+tag(r._g,cls)+'</td>'+
      '<td data-label="总分"><b>'+(+r.total_score||0)+'</b></td>'+
      '<td data-label="质量">'+(+r.quality_score||0)+'</td>'+
      '<td data-label="价格">'+(+r.price||0).toFixed(3)+'</td>'+
      '<td data-label="涨幅" class="'+cs+'">'+(ch>=0?'+':'')+ch.toFixed(2)+'%</td>'+
      '<td data-label="量比">'+(+r.ratio||0).toFixed(2)+'</td>'+
      '<td data-label="确认">'+tag(r._c,ccls)+'</td>'+
      '<td data-label="信号" class="signal-cell">'+esc(((r.trend&&r.trend.detail)||[]).concat((r.volume&&r.volume.detail)||[]).slice(0,2).join('、'))+'</td></tr>'+
      '<tr class="detail-row" id="d'+i+'" style="display:none"><td colspan="10">'+detail+'</td></tr>';
  }).join('');
}
window.toggle=function(i){const el=document.getElementById('d'+i);el.style.display=el.style.display==='none'?'table-row':'none';};
window.sortBy=function(k){sortDir=(sortKey===k)?-sortDir:(k==='total_score'||k==='quality_score'||k==='change_pct'||k==='ratio'?-1:1);sortKey=k;renderTable();};
function apply(){
  const s=document.getElementById('f-status').value, c=document.getElementById('f-conf').value,
        m=+document.getElementById('f-min').value||0;
  filtered=DATA.filter(r=>(s==='all'||r._g===s)&&(c==='all'||r._c===c)&&((+r.total_score||0)>=m));
  kpi();updateCharts();renderTable();
}
kpi();initCharts();renderTable();
</script>
</body>
</html>"""
    html = html.replace("__DATA_JSON__", payload).replace("__GEN_TIME__", gen_time)
    html = html.replace("__CSV_TOTAL__", str(csv_total))
    with open(output_path, "w", encoding="utf-8") as f:
        f.write(html)
    return output_path

# ─── 主入口 ──────────────────────────────────────────
if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="ETF启动信号扫描器 v2.0（扫描列表来自 CSV）")
    parser.add_argument("--csv", type=str, help="指定ETF列表CSV路径（默认 ./etf_list.csv）")
    parser.add_argument("--limit", type=int, default=0, help="限制扫描只数（0=全部）")
    parser.add_argument("--workers", type=int, default=8, help="并发线程数（默认8）")
    parser.add_argument("--top", type=int, default=0, help="输出前N只")
    parser.add_argument("--min-score", type=int, default=0, help="最低总分")
    parser.add_argument("--json", type=str, help="输出JSON文件路径")
    parser.add_argument("--dashboard", type=str, nargs="?", const="index.html",
                        help="生成交互式HTML看板（默认写入 ./docs/index.html；可指定文件名或完整路径）")
    parser.add_argument("--load-history", action="store_true", help="加载历史评分进行T+1确认")
    parser.add_argument("--save-history", action="store_true", help="保存本次评分供下次确认")
    
    args = parser.parse_args()

    WORKERS = max(1, args.workers)  # 覆盖模块默认值

    # 扫描列表固定来自 CSV
    etf_list = load_etf_csv(args.csv) if args.csv else load_etf_csv()
    if not etf_list:
        raise SystemExit("❌ CSV列表为空，无法扫描")
    if args.limit > 0:
        etf_list = dict(list(etf_list.items())[:args.limit])
    print(f"📋 待扫描 {len(etf_list)} 只ETF（并发{WORKERS}线程）")

    # 执行扫描
    results = scan_etfs(
        etf_list,
        top_n=args.top,
        min_score=args.min_score,
        load_history=args.load_history
    )
    
    # 输出
    print_results(results)
    
    # 保存历史
    if args.save_history:
        history = {}
        history_file = f"{CACHE_DIR}/history_scores.json"
        if os.path.exists(history_file):
            with open(history_file) as f:
                history = json.load(f)
        
        for r in results:
            code = r["code"]
            if code not in history:
                history[code] = {}
            history[code][r["date"]] = {
                "status": r["status"],
                "price": r["price"],
                "total_score": r["total_score"],
                "volume": r["volume"],
                "quality_score": r["quality_score"],
            }
        
        with open(history_file, "w") as f:
            json.dump(history, f, ensure_ascii=False, indent=2)
        print(f"💾 历史评分已保存到 {history_file}")
    
    # JSON输出
    if args.json:
        with open(args.json, "w", encoding="utf-8") as f:
            json.dump(results, f, ensure_ascii=False, indent=2)
        print(f"📄 结果已导出到 {args.json}")

    # 看板输出
    if args.dashboard:
        path = generate_dashboard(results, args.dashboard)
        print(f"📈 交互看板已生成: {os.path.abspath(path)}")