#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
=============================================================================
新能源汽车用户行为与充电偏好分析系统 —— Flask Web 后端 v2
=============================================================================
70% 交互查询 API + 30% 图表数据 API

交互查询 API:
  POST /api/query/spatial     - 区域空间查询 (筛选区域/时间/指标)
  POST /api/query/temporal    - 时间趋势查询 (按小时/天/周聚合)
  POST /api/query/station     - 充电站详情查询
  POST /api/query/compare     - 区域对比查询
  POST /api/query/outlier     - 异常检测查询
  POST /api/query/search      - 关键词搜索

图表 API:
  GET  /api/chart/hourly_heatmap   - 24h×7天热力图
  GET  /api/chart/zone_rank        - 区域排行
  GET  /api/chart/price_elasticity - 价格弹性
  GET  /api/chart/cluster          - 聚类结果
  GET  /api/summary                - 总览 KPI
=============================================================================
"""

import os, glob, json
import math
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
from flask import Flask, jsonify, render_template, request
from flask_cors import CORS

app = Flask(__name__)
CORS(app)

# ====================== 配置 ======================
DATA_DIR = os.environ.get("DATA_PATH", os.path.join(os.path.dirname(__file__), "../data"))
CLEAN_DATA = os.path.join(DATA_DIR, "ev_charging_clean.csv")
RAW_INF_DATA = os.path.join(DATA_DIR, "raw", "inf.csv")
OUTPUT_DIR = os.path.join(DATA_DIR, "output")
AMAP_KEY = os.environ.get("AMAP_KEY", "")  # 高德地图 JS API Key
AMAP_SECRET = os.environ.get("AMAP_SECRET", "")  # 高德地图安全密钥 (JS API 2.0 需要)

# ====================== 深圳区域映射 ======================
SZ_DISTRICTS = [
    ("南山区", 113.88, 113.97, 22.48, 22.58),
    ("福田区", 114.03, 114.10, 22.51, 22.57),
    ("罗湖区", 114.10, 114.18, 22.53, 22.59),
    ("宝安区", 113.76, 113.95, 22.50, 22.80),
    ("龙华区", 113.97, 114.08, 22.63, 22.72),
    ("龙岗区", 114.10, 114.35, 22.57, 22.78),
    ("盐田区", 114.22, 114.30, 22.54, 22.63),
    ("光明区", 113.88, 113.98, 22.72, 22.82),
    ("坪山区", 114.30, 114.40, 22.67, 22.75),
    ("大鹏新区", 114.40, 114.52, 22.53, 22.62),
]

def get_district(lon: float, lat: float) -> str:
    """根据经纬度判断所属深圳行政区"""
    for name, lon_min, lon_max, lat_min, lat_max in SZ_DISTRICTS:
        if lon_min <= lon <= lon_max and lat_min <= lat <= lat_max:
            return name
    return "深圳市"

# ====================== 数据加载 (懒加载) ======================
_df_cache = None
_df_info = {}

def load_data() -> pd.DataFrame:
    global _df_cache, _df_info
    if _df_cache is not None:
        return _df_cache

    # 优先加载清洗后的数据, 否则用输出目录的聚合结果
    if os.path.exists(CLEAN_DATA):
        print(f"[数据] 加载 {CLEAN_DATA}")
        df = pd.read_csv(CLEAN_DATA)
    else:
        # fallback: 尝试拼接 output 目录的 Spark 输出
        df = _load_from_output()

    if "timestamp" in df.columns:
        df["timestamp"] = pd.to_datetime(df["timestamp"])
    if "date" in df.columns:
        df["date"] = pd.to_datetime(df["date"])

    _df_cache = df
    _df_info = {
        "rows": len(df), "cols": len(df.columns),
        "columns": df.columns.tolist(),
    }
    return df


def _load_from_output():
    csv_files = glob.glob(os.path.join(OUTPUT_DIR, "**", "*.csv"), recursive=True)
    all_dfs = []
    for f in csv_files:
        try:
            part_df = pd.read_csv(f)
            if not part_df.empty:
                all_dfs.append(part_df)
        except:
            pass
    if all_dfs:
        return pd.concat(all_dfs, ignore_index=True)
    return pd.DataFrame()


def _safe_json(obj):
    if isinstance(obj, pd.DataFrame):
        if obj.empty: return []
        return json.loads(obj.fillna(0).to_json(orient="records", force_ascii=False, date_format="iso"))
    return obj


def _parse_filters(req_json: dict) -> dict:
    """解析通用查询过滤器"""
    filters = {
        "zones": req_json.get("zones", None),        # 区域ID列表
        "date_from": req_json.get("date_from"),       # 起始日期
        "date_to": req_json.get("date_to"),           # 结束日期
        "hours": req_json.get("hours", None),          # 小时范围 [from, to]
        "metric": req_json.get("metric", "volume_kwh"),# 分析指标
        "group_by": req_json.get("group_by", "hour"),  # 聚合维度
        "top_n": req_json.get("top_n", 20),            # Top N
        "threshold": req_json.get("threshold", None),  # 自定义阈值
    }
    return filters


def _apply_filters(df: pd.DataFrame, fil: dict) -> pd.DataFrame:
    """将过滤器应用到 DataFrame"""
    if fil["zones"] and len(fil["zones"]) > 0:
        df = df[df["zone_id"].astype(str).isin([str(z) for z in fil["zones"]])]

    if "timestamp" in df.columns:
        if fil["date_from"]:
            df = df[df["timestamp"] >= pd.Timestamp(fil["date_from"])]
        if fil["date_to"]:
            df = df[df["timestamp"] <= pd.Timestamp(fil["date_to"])]
    elif "date" in df.columns:
        if fil["date_from"]:
            df = df[pd.to_datetime(df["date"]) >= pd.Timestamp(fil["date_from"])]
        if fil["date_to"]:
            df = df[pd.to_datetime(df["date"]) <= pd.Timestamp(fil["date_to"])]

    if fil["hours"] and len(fil["hours"]) == 2:
        if "hour" in df.columns:
            df = df[(df["hour"] >= fil["hours"][0]) & (df["hour"] <= fil["hours"][1])]

    return df


# ====================== 页面 ======================

@app.route("/")
def index():
    return render_template("index.html", amap_key=AMAP_KEY, amap_secret=AMAP_SECRET)


@app.route("/api/info")
def api_info():
    """数据集基本信息（用在前端初始化时）"""
    df = load_data()
    info = dict(_df_info)
    if not df.empty:
        zones = df["zone_id"].unique().tolist() if "zone_id" in df.columns else []
        hours = sorted(df["hour"].unique().tolist()) if "hour" in df.columns else list(range(24))
        date_range = [None, None]
        if "timestamp" in df.columns:
            date_range = [df["timestamp"].min().isoformat(), df["timestamp"].max().isoformat()]
        elif "date" in df.columns:
            date_range = [str(df["date"].min()), str(df["date"].max())]
        info.update({
            "zones": zones[:500],  # 最多返回500个区域
            "zone_count": len(zones),
            "hours": hours,
            "date_range": date_range,
            "metrics": [c for c in df.columns if c not in ["zone_id", "timestamp", "date", "time_col"]],
        })
    return jsonify(info)


# ====================== 70% 交互查询 API ======================

@app.route("/api/query/spatial", methods=["POST"])
def query_spatial():
    """
    空间查询: 指定区域 + 时间范围 + 指标, 返回聚合结果
    POST body: { zones, date_from, date_to, metric, group_by }
    """
    df = load_data()
    if df.empty: return jsonify({"error": "数据未加载"}), 500

    fil = _parse_filters(request.get_json() or {})
    metric = fil["metric"]
    if metric not in df.columns:
        metric = "volume_kwh" if "volume_kwh" in df.columns else df.columns[-1]

    df_f = _apply_filters(df, fil)

    if df_f.empty:
        return jsonify({"data": [], "total": 0})

    group_by = fil["group_by"]
    if group_by == "zone":
        agg = df_f.groupby("zone_id").agg(
            value=(metric, "sum"), count=(metric, "count"),
            avg=(metric, "mean"), max=(metric, "max")
        ).reset_index().sort_values("value", ascending=False).head(fil["top_n"])
    elif group_by == "hour":
        agg = df_f.groupby("hour").agg(
            value=(metric, "sum"), count=(metric, "count"),
            avg=(metric, "mean")
        ).reset_index().sort_values("hour")
    elif group_by == "day":
        agg = df_f.groupby(["date"] if "date" in df_f.columns else pd.Grouper(key="timestamp", freq="D")).agg(
            value=(metric, "sum"), count=(metric, "count")
        ).reset_index().sort_values("date" if "date" in df_f.columns else "timestamp")
    elif group_by == "time_segment" and "time_segment" in df_f.columns:
        agg = df_f.groupby("time_segment").agg(
            value=(metric, "sum"), count=(metric, "count")
        ).reset_index()
    else:
        agg = df_f.groupby("hour").agg(
            value=(metric, "sum"), count=(metric, "count")
        ).reset_index().sort_values("hour")

    return jsonify({"data": _safe_json(agg), "total": len(agg)})


@app.route("/api/query/temporal", methods=["POST"])
def query_temporal():
    """
    时间趋势查询: 分析指定指标的时间变化趋势
    POST body: { zones, date_from, date_to, hours, metric, group_by }
    """
    df = load_data()
    if df.empty: return jsonify({"error": "数据未加载"}), 500

    fil = _parse_filters(request.get_json() or {})
    metric = fil["metric"]
    if metric not in df.columns:
        metric = "volume_kwh" if "volume_kwh" in df.columns else df.columns[-1]

    df_f = _apply_filters(df, fil)

    group_by = fil["group_by"]
    if group_by == "hour":
        agg = df_f.groupby("hour")[metric].agg(["sum", "mean", "std", "count"]).reset_index()
        agg.columns = ["hour", "total", "avg", "std", "count"]
    elif group_by in ("day", "date"):
        date_col = "date" if "date" in df_f.columns else "timestamp"
        agg = df_f.groupby(pd.Grouper(key=date_col, freq="D"))[metric].agg(["sum", "mean", "count"]).reset_index()
        agg.columns = ["date", "total", "avg", "count"]
    elif group_by == "week":
        if "day_of_week" in df_f.columns:
            agg = df_f.groupby("day_of_week")[metric].agg(["sum", "mean", "count"]).reset_index()
            agg.columns = ["day_of_week", "total", "avg", "count"]
        else:
            date_col = "date" if "date" in df_f.columns else "timestamp"
            agg = df_f.groupby(pd.Grouper(key=date_col, freq="W"))[metric].agg(["sum", "mean", "count"]).reset_index()
            agg.columns = ["week", "total", "avg", "count"]
    else:
        agg = df_f.groupby("hour")[metric].agg(["sum", "mean", "count"]).reset_index()
        agg.columns = ["hour", "total", "avg", "count"]

    # 趋势统计
    trend_pct = None
    if len(agg) >= 2 and "avg" in agg.columns:
        first_val = agg["avg"].iloc[:len(agg)//2].mean()
        last_val = agg["avg"].iloc[len(agg)//2:].mean()
        if first_val and first_val != 0:
            trend_pct = round((last_val - first_val) / first_val * 100, 1)

    return jsonify({
        "data": _safe_json(agg),
        "trend_pct": trend_pct,
        "total": len(agg),
    })


@app.route("/api/query/compare", methods=["POST"])
def query_compare():
    """
    区域对比查询: 对比多个区域/时段的指标
    POST body: { zones, date_from, date_to, metric }
    """
    df = load_data()
    if df.empty: return jsonify({"error": "数据未加载"}), 500

    fil = _parse_filters(request.get_json() or {})
    metric = fil["metric"]
    if metric not in df.columns:
        metric = "volume_kwh" if "volume_kwh" in df.columns else df.columns[-1]

    df_f = _apply_filters(df, fil)

    # 多维度统计对比
    compare_cols = ["zone_id", "hour", "time_segment", "day_of_week"]
    available_cols = [c for c in compare_cols if c in df_f.columns]

    results = []
    for col in available_cols:
        agg = df_f.groupby(col)[metric].agg(["sum", "mean", "count", "std"]).reset_index()
        agg.columns = [col, "total", "avg", "count", "std"]
        results.append({
            "dimension": col,
            "data": _safe_json(agg.head(50)),
        })

    return jsonify({"comparisons": results})


@app.route("/api/query/outlier", methods=["POST"])
def query_outlier():
    """
    异常检测: 基于 IQR 检测异常高/低充电行为
    POST body: { zones, date_from, date_to, metric, threshold }
    """
    df = load_data()
    if df.empty: return jsonify({"error": "数据未加载"}), 500

    fil = _parse_filters(request.get_json() or {})
    metric = fil["metric"]
    if metric not in df.columns:
        metric = "volume_kwh" if "volume_kwh" in df.columns else df.columns[-1]

    df_f = _apply_filters(df, fil).copy()
    if df_f.empty:
        return jsonify({"data": [], "stats": {}, "total": 0})

    Q1 = df_f[metric].quantile(0.25)
    Q3 = df_f[metric].quantile(0.75)
    IQR = Q3 - Q1
    multiplier = fil.get("threshold") or 1.5
    lower = Q1 - multiplier * IQR
    upper = Q3 + multiplier * IQR

    outliers = df_f[(df_f[metric] < lower) | (df_f[metric] > upper)]
    high = outliers[outliers[metric] > upper].sort_values(metric, ascending=False).head(100)
    low  = outliers[outliers[metric] < lower].sort_values(metric).head(100)

    return jsonify({
        "high_outliers": _safe_json(high),
        "low_outliers": _safe_json(low),
        "stats": {
            "metric": metric, "Q1": float(Q1), "Q3": float(Q3),
            "IQR": float(IQR), "lower_bound": float(lower),
            "upper_bound": float(upper), "outlier_count": len(outliers),
            "outlier_pct": round(len(outliers) / len(df_f) * 100, 2),
        },
        "total": len(outliers),
    })


@app.route("/api/query/search", methods=["GET"])
def query_search():
    """关键词搜索区域"""
    df = load_data()
    q = request.args.get("q", "").strip()
    if not q or df.empty:
        return jsonify([])

    results = []
    if "zone_id" in df.columns:
        zones = df[df["zone_id"].astype(str).str.contains(q, case=False, na=False)]["zone_id"].unique()
        results = [{"zone_id": z, "type": "zone"} for z in zones[:100]]

    return jsonify(results)


@app.route("/api/query/fast_stats", methods=["GET"])
def query_fast_stats():
    """
    快速统计: 不传参数, 直接返回各维度 Top/Bottom
    """
    df = load_data()
    if df.empty: return jsonify({}), 500

    metric = request.args.get("metric", "volume_kwh")
    if metric not in df.columns:
        metric = "volume_kwh" if "volume_kwh" in df.columns else df.columns[-1]

    # Top 区域
    top_zones = df.groupby("zone_id")[metric].sum().nlargest(10).reset_index()
    bottom_zones = df.groupby("zone_id")[metric].sum().nsmallest(10).reset_index()

    # 峰值时段
    peak_hours = df.groupby("hour")[metric].mean().nlargest(3).reset_index()
    valley_hours = df.groupby("hour")[metric].mean().nsmallest(3).reset_index()

    # 高峰日期
    if "date" in df.columns:
        peak_dates = df.groupby("date")[metric].sum().nlargest(5).reset_index()
    else:
        peak_dates = pd.DataFrame()

    return jsonify({
        "top_zones": _safe_json(top_zones),
        "bottom_zones": _safe_json(bottom_zones),
        "peak_hours": _safe_json(peak_hours),
        "valley_hours": _safe_json(valley_hours),
        "peak_dates": _safe_json(peak_dates),
    })


# ====================== 30% 图表 API ======================

@app.route("/api/summary")
def api_summary():
    df = load_data()
    if df.empty: return jsonify({"total_charges": 0, "total_energy_mwh": 0, "zone_count": 0})

    metric = request.args.get("metric", "volume_kwh")
    m = metric if metric in df.columns else ("volume_kwh" if "volume_kwh" in df.columns else df.columns[-1])

    total_energy = df[m].sum()
    zone_count = df["zone_id"].nunique() if "zone_id" in df.columns else 0
    record_count = len(df)

    return jsonify({
        "total_records": int(record_count),
        "total_zone_count": int(zone_count),
        "total_energy_mwh": round(total_energy / 1000, 2),
        "total_energy_kwh": round(total_energy, 2),
        "avg_energy": round(df[m].mean(), 2),
        "peak_hour": int(df.groupby("hour")[m].mean().idxmax()) if "hour" in df.columns else 0,
    })


@app.route("/api/chart/hourly_heatmap")
def chart_hourly_heatmap():
    """24h × 7天 热力图数据"""
    df = load_data()
    if df.empty: return jsonify([])

    metric = request.args.get("metric", "volume_kwh")
    m = metric if metric in df.columns else "volume_kwh"

    if "hour" not in df.columns or "day_of_week" not in df.columns:
        return jsonify([])

    heat = df.groupby(["day_of_week", "hour"])[m].mean().reset_index()
    heat.columns = ["day", "hour", "value"]
    return jsonify(_safe_json(heat))


@app.route("/api/chart/zone_rank")
def chart_zone_rank():
    """区域排行数据"""
    df = load_data()
    if df.empty: return jsonify([])

    metric = request.args.get("metric", "volume_kwh")
    m = metric if metric in df.columns else "volume_kwh"

    top_n = int(request.args.get("n", 15))
    rank = df.groupby("zone_id")[m].agg(["sum", "mean", "count"]).nlargest(top_n, "sum").reset_index()
    rank.columns = ["zone_id", "total", "avg", "count"]
    return jsonify(_safe_json(rank))


@app.route("/api/chart/price_elasticity")
def chart_price_elasticity():
    """价格弹性：电价 vs 充电量"""
    df = load_data()
    if df.empty: return jsonify([])

    price_col = "e_price" if "e_price" in df.columns else None
    vol_col = "volume_kwh" if "volume_kwh" in df.columns else df.columns[-1]
    if not price_col:
        return jsonify([])

    # 按电价分桶
    df_p = df[[price_col, vol_col]].dropna()
    df_p["price_bucket"] = pd.cut(df_p[price_col], bins=10)
    elastic = df_p.groupby("price_bucket")[vol_col].agg(["mean", "count"]).reset_index()
    elastic["price_bucket"] = elastic["price_bucket"].astype(str)
    return jsonify(_safe_json(elastic))


@app.route("/api/chart/cluster")
def chart_cluster():
    """聚类结果 (从 Spark 输出读取)"""
    cluster_dir = os.path.join(OUTPUT_DIR, "cluster_stats")
    if os.path.exists(cluster_dir):
        try:
            csv_files = glob.glob(os.path.join(cluster_dir, "*.csv"))
            if csv_files:
                df = pd.read_csv(csv_files[0])
                return jsonify(_safe_json(df))
        except:
            pass
    return jsonify({"info": "聚类数据暂未生成, 请先运行 Spark 分析脚本"})


@app.route("/api/stations")
def api_stations():
    """返回所有充电站地理位置数据 (用于地图展示)"""
    stations_file = RAW_INF_DATA
    if not os.path.exists(stations_file):
        # fallback: 从清洗后的数据中提取唯一站点
        df = load_data()
        if df.empty:
            return jsonify([])
        if "longitude" in df.columns and "latitude" in df.columns:
            stations = df.groupby("zone_id").agg(
                longitude=("longitude", "first"),
                latitude=("latitude", "first"),
                charge_count=("volume_kwh", "sum") if "volume_kwh" in df.columns else ("occupancy", "sum"),
                station_count=("station_count", "first") if "station_count" in df.columns else ("zone_id", "count"),
            ).reset_index()
            stations["station_id"] = stations["zone_id"].apply(lambda x: f"zone_{x}")
            stations["charge_count"] = stations["charge_count"].round(0).astype(int)
            return jsonify(_safe_json(stations))
        return jsonify([])

    df_stations = pd.read_csv(stations_file)
    # inf.csv 列: station_id, longitude, latitude, charge_count, TAZID, area, perimeter
    cols_out = ["station_id", "longitude", "latitude", "charge_count"]
    available = [c for c in cols_out if c in df_stations.columns]
    return jsonify(_safe_json(df_stations[available].fillna(0)))


@app.route("/api/chart/daily_trend")
def chart_daily_trend():
    """每日充电量趋势"""
    df = load_data()
    if df.empty:
        return jsonify([])
    metric = request.args.get("metric", "volume_kwh")
    m = metric if metric in df.columns else "volume_kwh"
    date_col = "date" if "date" in df.columns else "timestamp"
    trend = df.groupby(pd.Grouper(key=date_col, freq="D"))[m].sum().reset_index()
    trend.columns = ["date", "value"]
    trend["date"] = trend["date"].astype(str)
    return jsonify(_safe_json(trend))


@app.route("/api/chart/weekday_compare")
def chart_weekday_compare():
    """周末 vs 工作日充电对比"""
    df = load_data()
    if df.empty:
        return jsonify([])
    metric = request.args.get("metric", "volume_kwh")
    m = metric if metric in df.columns else "volume_kwh"
    if "is_weekend" not in df.columns:
        return jsonify([])
    comp = df.groupby(["hour", "is_weekend"])[m].mean().reset_index()
    comp.columns = ["hour", "is_weekend", "value"]
    return jsonify(_safe_json(comp))


@app.route("/api/zones")
def api_zones():
    """返回带行政区名的区域列表 (用于前端下拉)"""
    df = load_data()
    if df.empty:
        return jsonify([])
    zones = df.groupby("zone_id").agg(
        longitude=("longitude", "first"),
        latitude=("latitude", "first"),
        total_volume=("volume_kwh", "sum"),
    ).reset_index()
    zones["district"] = zones.apply(lambda r: get_district(r["longitude"], r["latitude"]), axis=1)
    zones["label"] = zones.apply(lambda r: f"{r['district']} · 区{r['zone_id']}", axis=1)
    return jsonify(_safe_json(zones.sort_values("total_volume", ascending=False)))


@app.route("/api/chart/zone_forecast")
def chart_zone_forecast():
    """
    未来充电趋势预测:
    - 近30天逐区域日均充电量 → 线性回归拟合趋势
    - 预测未来7天水平 → Top区域排行
    """
    df = load_data()
    if df.empty:
        return jsonify([])
    metric = request.args.get("metric", "volume_kwh")
    m = metric if metric in df.columns else "volume_kwh"
    date_col = "date" if "date" in df.columns else "timestamp"

    all_dates = sorted(df[date_col].dt.date.unique() if date_col == "date" else df[date_col].unique())
    if len(all_dates) < 7:
        return jsonify([])
    recent_dates = all_dates[-30:]
    df_recent = df[df[date_col].apply(lambda x: x.date() if hasattr(x, 'date') else x).isin(recent_dates)]
    if df_recent.empty:
        return jsonify([])

    daily = df_recent.groupby([date_col, "zone_id"])[m].sum().reset_index()
    daily["day_num"] = daily[date_col].rank(method="dense").astype(int)

    results = []
    for z in daily["zone_id"].unique():
        zd = daily[daily["zone_id"] == z].sort_values("day_num")
        if len(zd) < 7:
            continue
        x = zd["day_num"].values.astype(float)
        y = zd[m].values.astype(float)
        n = len(x)
        slope = (n * (x * y).sum() - x.sum() * y.sum()) / max(n * (x * x).sum() - x.sum() ** 2, 1)
        intercept = (y.sum() - slope * x.sum()) / n
        future_x = np.arange(n + 1, n + 8)
        pred_mean = max(np.mean(slope * future_x + intercept), 0)
        results.append({
            "zone_id": int(z), "current_avg": round(float(y[-7:].mean()), 1),
            "predicted": round(float(pred_mean), 1), "slope": round(float(slope), 3),
            "trend": "上升" if slope > 0 else "下降",
            "growth_pct": round(float((pred_mean - y[-7:].mean()) / max(y[-7:].mean(), 1) * 100), 1),
        })

    results.sort(key=lambda r: r["predicted"], reverse=True)
    top = results[:15]
    # 附上行政区名
    zdf = df.groupby("zone_id").agg(longitude=("longitude","first"),latitude=("latitude","first")).reset_index()
    for r in top:
        row = zdf[zdf["zone_id"] == r["zone_id"]]
        r["district"] = get_district(row["longitude"].iloc[0], row["latitude"].iloc[0]) if not row.empty else "深圳市"

    return jsonify(_safe_json(pd.DataFrame(top)))


@app.route("/api/recommend/charging_advice")
def recommend_charging_advice():
    """
    智能充电推荐引擎:
    - 多因子加权评分: 占用率↓ + 电价↓ + 趋势↓ 三重归一化打分
    - 区域推荐: Top 5 最适合当前充电的区域
    - 时间推荐: Top 5 最佳充电时段
    """
    df = load_data()
    if df.empty:
        return jsonify({"zones": [], "times": []})

    # ---- 区域推荐 ----
    zone_agg = df.groupby("zone_id").agg(
        avg_occupancy=("occupancy", "mean") if "occupancy" in df.columns else pd.NamedAgg(column="volume_kwh", aggfunc="mean"),
        avg_e_price=("e_price", "mean") if "e_price" in df.columns else pd.NamedAgg(column="zone_id", aggfunc="count"),
        avg_volume=("volume_kwh", "mean"),
        lon=("longitude", "first"),
        lat=("latitude", "first"),
    ).reset_index()

    # 归一化 + 反向评分（越低越好 → 分数越高）
    for col, w in [("avg_occupancy", 0.4), ("avg_e_price", 0.35), ("avg_volume", 0.25)]:
        if col in zone_agg.columns:
            mn, mx = zone_agg[col].min(), zone_agg[col].max()
            if mx > mn:
                zone_agg["s_" + col] = 1 - (zone_agg[col] - mn) / (mx - mn)
            else:
                zone_agg["s_" + col] = 0.5
            zone_agg["score"] = zone_agg.get("score", 0) + zone_agg["s_" + col] * w

    zone_agg["score"] = zone_agg["score"].fillna(0.5)
    zone_top = zone_agg.sort_values("score", ascending=False).head(5)

    zones_out = []
    for _, r in zone_top.iterrows():
        district = get_district(r["lon"], r["lat"])
        occ_level = "空闲" if r.get("avg_occupancy", 1) < 0.3 else ("适中" if r.get("avg_occupancy", 1) < 0.6 else "繁忙")
        price_level = "低价" if r.get("avg_e_price", 999) < 0.8 else ("中价" if r.get("avg_e_price", 999) < 1.2 else "高价")
        zones_out.append({
            "zone_id": int(r["zone_id"]),
            "district": district,
            "score": round(float(r["score"]) * 100, 1),
            "avg_occupancy": round(float(r.get("avg_occupancy", 0)) * 100, 1),
            "avg_price": round(float(r.get("avg_e_price", 0)), 2),
            "occ_level": occ_level,
            "price_level": price_level,
            "lon": round(float(r["lon"]), 5),
            "lat": round(float(r["lat"]), 5),
        })

    # ---- 时间推荐 ----
    time_agg = df.groupby("hour").agg(
        avg_occupancy=("occupancy", "mean") if "occupancy" in df.columns else pd.NamedAgg(column="volume_kwh", aggfunc="mean"),
        avg_e_price=("e_price", "mean") if "e_price" in df.columns else pd.NamedAgg(column="volume_kwh", aggfunc="mean"),
    ).reset_index()

    for col, w in [("avg_occupancy", 0.55), ("avg_e_price", 0.45)]:
        if col in time_agg.columns:
            mn, mx = time_agg[col].min(), time_agg[col].max()
            if mx > mn:
                time_agg["s_" + col] = 1 - (time_agg[col] - mn) / (mx - mn)
            else:
                time_agg["s_" + col] = 0.5
            time_agg["score"] = time_agg.get("score", 0) + time_agg["s_" + col] * w

    time_agg["score"] = time_agg["score"].fillna(0.5)
    time_top = time_agg.sort_values("score", ascending=False).head(5)

    # 时段中文名
    def hour_label(h):
        if 0 <= h < 6: return "凌晨"
        elif 6 <= h < 9: return "清晨"
        elif 9 <= h < 12: return "上午"
        elif 12 <= h < 14: return "午间"
        elif 14 <= h < 18: return "下午"
        elif 18 <= h < 21: return "晚间"
        else: return "深夜"

    times_out = []
    for _, r in time_top.iterrows():
        h = int(r["hour"])
        occ = r.get("avg_occupancy", 0.5)
        price = r.get("avg_e_price", 1.0)
        times_out.append({
            "hour": h,
            "hour_str": f"{h:02d}:00",
            "segment": hour_label(h),
            "score": round(float(r["score"]) * 100, 1),
            "avg_occupancy": round(float(occ) * 100, 1),
            "avg_price": round(float(price), 2),
        })

    return jsonify({"zones": zones_out, "times": times_out})


def haversine(lon1, lat1, lon2, lat2):
    """计算两点间距离 (km) - Haversine 公式"""
    R = 6371.0
    dlon = math.radians(lon2 - lon1)
    dlat = math.radians(lat2 - lat1)
    a = math.sin(dlat/2)**2 + math.cos(math.radians(lat1)) * math.cos(math.radians(lat2)) * math.sin(dlon/2)**2
    return R * 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))


@app.route("/api/recommend/nearby")
def recommend_nearby():
    """
    虚拟定位附近充电推荐:
    - 输入: lon, lat (query params)
    - 计算所有 zone 距虚拟位置的距离
    - 筛选方圆5km内的区域
    - 多因子评分 (占用率↓ + 电价↓) → Top 3
    - 返回: zone_id, 行政区, 距离, 评分, 空闲/价格标签
    """
    lon = request.args.get("lon", type=float)
    lat = request.args.get("lat", type=float)
    radius = request.args.get("radius", 5.0, type=float)

    if lon is None or lat is None:
        return jsonify({"error": "缺少 lon/lat 参数"}), 400

    df = load_data()
    if df.empty:
        return jsonify([])

    # 每个 zone 取聚合指标 + 坐标
    zone_agg = df.groupby("zone_id").agg(
        avg_occupancy=("occupancy", "mean") if "occupancy" in df.columns else pd.NamedAgg(column="volume_kwh", aggfunc="mean"),
        avg_e_price=("e_price", "mean") if "e_price" in df.columns else pd.NamedAgg(column="volume_kwh", aggfunc="mean"),
        lon=("longitude", "first"),
        lat=("latitude", "first"),
        station_count=("station_count", "first") if "station_count" in df.columns else pd.NamedAgg(column="zone_id", aggfunc="count"),
    ).reset_index()

    # 计算距离
    zone_agg["distance_km"] = zone_agg.apply(
        lambda r: round(haversine(lon, lat, r["lon"], r["lat"]), 2), axis=1
    )
    nearby = zone_agg[zone_agg["distance_km"] <= radius].copy()

    if nearby.empty:
        # 放宽半径到10km重试
        nearby = zone_agg[zone_agg["distance_km"] <= radius * 2].copy()
        if nearby.empty:
            return jsonify({"zones": [], "virtual_loc": [lon, lat], "expanded": True})

    # 多因子评分 (占用率↓ + 电价↓)
    for col, w in [("avg_occupancy", 0.55), ("avg_e_price", 0.45)]:
        if col in nearby.columns:
            mn, mx = nearby[col].min(), nearby[col].max()
            if mx > mn:
                nearby["s_" + col] = 1 - (nearby[col] - mn) / (mx - mn)
            else:
                nearby["s_" + col] = 0.5
            nearby["score"] = nearby.get("score", 0) + nearby["s_" + col] * w
    nearby["score"] = nearby["score"].fillna(0.5)

    top = nearby.sort_values("score", ascending=False).head(3)

    out = []
    for _, r in top.iterrows():
        district = get_district(r["lon"], r["lat"])
        occ_level = "空闲" if r.get("avg_occupancy", 1) < 0.3 else ("适中" if r.get("avg_occupancy", 1) < 0.6 else "繁忙")
        price_level = "低价" if r.get("avg_e_price", 999) < 0.8 else ("中价" if r.get("avg_e_price", 999) < 1.2 else "高价")
        out.append({
            "zone_id": int(r["zone_id"]),
            "district": district,
            "distance_km": float(r["distance_km"]),
            "score": round(float(r["score"]) * 100, 1),
            "avg_occupancy": round(float(r.get("avg_occupancy", 0)) * 100, 1),
            "avg_price": round(float(r.get("avg_e_price", 0)), 2),
            "occ_level": occ_level,
            "price_level": price_level,
            "lon": round(float(r["lon"]), 5),
            "lat": round(float(r["lat"]), 5),
        })

    return jsonify({"zones": out, "virtual_loc": [lon, lat], "nearby_count": len(nearby)})


# ====================== 启动 ======================
if __name__ == "__main__":
    print("=" * 60)
    print(" 新能源汽车用户行为与充电偏好分析系统")
    print(" Flask 后端 v2 — 70% 交互查询 + 30% 图表")
    print(" 访问 http://localhost:5000")
    print("=" * 60)
    app.run(host="0.0.0.0", port=5000, debug=True)
