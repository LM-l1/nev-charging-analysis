# -*- coding: utf-8 -*-
"""
=============================================================================
UrbanEV 数据适配器 —— 将 UrbanEV 原始数据转换为系统分析格式
=============================================================================
UrbanEV 真实格式 (根据实际数据测定):
  - occupancy/duration/volume/e_price/s_price: 宽表, rows=时间, cols=TAZID(275个)
  - inf.csv: 1362个充电站 -> 聚合到 TAZID 级别
  - weather: 天气数据

输出格式 (ev_charging_clean.csv):
  zone_id | timestamp | hour | day | month | day_of_week | is_weekend | time_segment
  | occupancy | duration | volume_kwh | e_price | s_price
  | longitude | latitude | station_count | area
=============================================================================
"""
import os, sys
import pandas as pd
import numpy as np

RAW_DIR = os.path.join(os.path.dirname(__file__), "raw")
OUTPUT_FILE = os.path.join(os.path.dirname(__file__), "ev_charging_clean.csv")


def load_and_melt(filename: str, value_name: str) -> pd.DataFrame:
    """
    加载一个宽表CSV (rows=time, cols=TAZID) 并转为长表
    """
    path = os.path.join(RAW_DIR, filename)
    if not os.path.exists(path):
        print(f"  [跳过] {filename} 不存在")
        return None

    df = pd.read_csv(path)
    print(f"  [加载] {filename}: {df.shape[0]} 时间 × {df.shape[1]-1} TAZID")

    # time 列是时间戳
    time_col = [c for c in df.columns if c.lower() == 'time']
    if not time_col:
        print(f"  [错误] {filename} 没有 time 列")
        return None
    time_name = time_col[0]

    # TAZID 列 (排除 time)
    tazid_cols = [c for c in df.columns if c != time_name]

    # Melt: time 保留, 其他列为 value
    melted = df.melt(id_vars=[time_name], var_name="zone_id",
                     value_name=value_name)

    # 类型转换
    melted["zone_id"] = melted["zone_id"].astype(int)
    melted[value_name] = pd.to_numeric(melted[value_name], errors="coerce")

    # 解析时间
    melted["timestamp"] = pd.to_datetime(melted[time_name])
    melted = melted.drop(columns=[time_name])

    return melted


def load_inf_as_zones() -> pd.DataFrame:
    """
    加载 inf.csv, 将充电站聚合到 TAZID 级别
    """
    path = os.path.join(RAW_DIR, "inf.csv")
    if not os.path.exists(path):
        return None

    df = pd.read_csv(path)
    print(f"  [加载] inf.csv: {df.shape[0]} 个充电站")

    # 按 TAZID 聚合
    zones = df.groupby("TAZID").agg(
        station_count=("station_id", "count"),
        total_chargers=("charge_count", "sum"),
        longitude=("longitude", "mean"),
        latitude=("latitude", "mean"),
        area=("area", "first"),
        perimeter=("perimeter", "first"),
    ).reset_index()
    zones = zones.rename(columns={"TAZID": "zone_id"})
    zones["zone_id"] = zones["zone_id"].astype(int)
    print(f"  -> 聚合为 {zones.shape[0]} 个 TAZID 区域")
    return zones


def merge_all(metrics: list, zone_info: pd.DataFrame) -> pd.DataFrame:
    """
    合并所有指标到一个 DataFrame
    """
    print("\n[合并] 多指标 Join...")
    if not metrics:
        print("  [错误] 无数据可合并")
        return pd.DataFrame()

    # 从第一个指标获取 key
    merged = metrics[0][1][["zone_id", "timestamp"]].drop_duplicates()

    for metric_name, mdf in metrics:
        merged = merged.merge(mdf, on=["zone_id", "timestamp"], how="left")
        print(f"    + {metric_name}")

    # 连接区域元数据
    if zone_info is not None:
        merged["zone_id"] = merged["zone_id"].astype(int)
        zone_info["zone_id"] = zone_info["zone_id"].astype(int)
        merged = merged.merge(zone_info, on="zone_id", how="left")
        print(f"    + zone_info ({len(zone_info)} 区域)")

    # 衍生时间字段
    merged["hour"] = merged["timestamp"].dt.hour
    merged["day"] = merged["timestamp"].dt.day
    merged["month"] = merged["timestamp"].dt.month
    merged["day_of_week"] = merged["timestamp"].dt.dayofweek
    merged["is_weekend"] = merged["day_of_week"].isin([5, 6]).astype(int)
    merged["date"] = merged["timestamp"].dt.date

    # 时段
    def seg(h):
        if 0 <= h < 6:   return "凌晨(0-6)"
        elif 6 <= h < 12: return "上午(6-12)"
        elif 12 <= h < 18: return "下午(12-18)"
        else:              return "夜间(18-24)"
    merged["time_segment"] = merged["hour"].apply(seg)

    # 重命名方便使用
    rename_map = {}
    for c in merged.columns:
        if c == "duration":
            rename_map["duration"] = "duration_hours"
    merged = merged.rename(columns=rename_map)

    # 清理 NaN
    for c in ["station_count", "total_chargers", "area"]:
        if c in merged.columns:
            merged[c] = merged[c].fillna(0)

    return merged


def main():
    print("=" * 60)
    print(" UrbanEV 数据适配器 v2")
    print(" TAZID 宽表 -> 逐记录长表")
    print("=" * 60)

    if not os.path.exists(RAW_DIR):
        print(f"\n[错误] 原始数据目录不存在: {RAW_DIR}")
        return 1

    # Step 1: 加载并 melt 各指标
    print("\n[Step 1] 加载并转换指标...")
    metric_files = [
        ("occupancy.csv", "occupancy"),
        ("duration.csv", "duration"),
        ("volume.csv", "volume_kwh"),
        ("e_price.csv", "e_price"),
        ("s_price.csv", "s_price"),
    ]

    metrics = []
    for fname, mname in metric_files:
        result = load_and_melt(fname, mname)
        if result is not None:
            metrics.append((mname, result))

    if len(metrics) < 3:
        print(f"\n[错误] 只有 {len(metrics)} 个指标, 不足够分析")
        return 1

    # Step 2: 加载区域元数据
    print("\n[Step 2] 加载区域元数据...")
    zone_info = load_inf_as_zones()

    # Step 3: 合并
    print("\n[Step 3] 合并所有数据...")
    df = merge_all(metrics, zone_info)
    if df.empty:
        print("[错误] 合并后无数据")
        return 1

    print(f"\n  最终记录数: {len(df):,}")
    print(f"  区域数: {df['zone_id'].nunique():,}")
    print(f"  时间跨度: {df['timestamp'].min()} ~ {df['timestamp'].max()}")
    print(f"  字段数: {len(df.columns)}")
    print(f"  字段: {list(df.columns)}")

    # Step 4: 质量检查
    print("\n[Step 4] 数据质量...")
    for col in df.columns:
        miss = df[col].isna().mean()
        if miss > 0:
            print(f"  {col}: {miss:.1%} 缺失")

    # Step 5: 保存
    print(f"\n[Step 5] 保存: {OUTPUT_FILE}")
    df.to_csv(OUTPUT_FILE, index=False, encoding="utf-8")
    file_mb = os.path.getsize(OUTPUT_FILE) / (1024 * 1024)
    print(f"  文件大小: {file_mb:.1f} MB, 记录: {len(df):,}")

    print("\n" + "=" * 60)
    print(" 适配完成!")
    print("=" * 60)
    return 0


if __name__ == "__main__":
    sys.exit(main())
