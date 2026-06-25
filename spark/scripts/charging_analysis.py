#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
=============================================================================
新能源汽车用户行为与充电偏好分析系统 —— PySpark 分析脚本 v2
适配 UrbanEV 真实数据集 (深圳 247区 × 6个月)
=============================================================================
数据格式: 交通区 × 时间 的长表 (逐行 = 一区一小时)
字段: zone_id | timestamp | hour | day | month | day_of_week | is_weekend
      | occupancy | duration | volume_kwh | e_price | s_price
      | longitude | latitude | station_count | CBD | ...

分析模块:
  1. 时空充电负荷分布 (时/日/周 多粒度)
  2. 区域充电特征排名与聚类
  3. 用电量峰值与异常检测
  4. 电价弹性分析
  5. 结果汇总导出 (Web 可视化使用)
=============================================================================
"""

import os, sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark.sql.window import Window
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.clustering import KMeans

DATA_PATH = "/data/ev_charging_clean.csv"
OUTPUT_DIR = "/data/output"

spark = (
    SparkSession.builder
    .appName("UrbanEV-Charging-Analysis")
    .config("spark.sql.catalogImplementation", "hive")
    .config("spark.hadoop.hive.metastore.uris", "thrift://hive-server:9083")
    .config("spark.sql.adaptive.enabled", "true")
    .enableHiveSupport()
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

print("=" * 60)
print("  UrbanEV 充电行为分析引擎 v2")
print("=" * 60)


# ====== 1. 数据加载 ======
def load_data(path):
    print("\n[Step 1] 加载数据...")
    df = spark.read.option("header", "true").option("inferSchema", "true").csv(path)
    df = df.withColumn("timestamp", F.to_timestamp("timestamp"))
    # 自动检测可用字段
    numeric_cols = [f.name for f in df.schema.fields if f.dataType.typeName() in ("double","integer","long","float")]
    categorical_cols = [f.name for f in df.schema.fields if f.dataType.typeName() == "string"]
    print(f"  行数: {df.count():,}")
    print(f"  数值字段: {numeric_cols}")
    print(f"  分类字段: {categorical_cols}")
    return df, numeric_cols, categorical_cols


# ====== 2. 时间维度分析 ======
def temporal_analysis(df):
    print("\n[Step 2] 时间维度分析...")

    vol_col = "volume_kwh"
    if vol_col not in df.columns:
        vol_col = [c for c in df.columns if "volume" in c.lower()][0] if any("volume" in c.lower() for c in df.columns) else df.columns[-1]

    # 按小时聚合
    hourly = df.groupBy("hour").agg(
        F.count("*").alias("record_count"),
        F.round(F.avg(vol_col), 2).alias("avg_" + vol_col),
        F.round(F.sum(vol_col), 2).alias("total_" + vol_col),
        F.round(F.stddev(vol_col), 2).alias("stddev")
    ).orderBy("hour")
    hourly.coalesce(1).write.mode("overwrite").option("header", "true").csv(OUTPUT_DIR + "/hourly_stats")
    print("  -> /data/output/hourly_stats/")

    # 按时段
    df_seg = df.withColumn("time_segment",
        F.when((F.col("hour") >= 0) & (F.col("hour") < 6), "凌晨(0-6)")
         .when((F.col("hour") >= 6) & (F.col("hour") < 12), "上午(6-12)")
         .when((F.col("hour") >= 12) & (F.col("hour") < 18), "下午(12-18)")
         .otherwise("夜间(18-24)"))
    segment = df_seg.groupBy("time_segment").agg(
        F.count("*").alias("count"),
        F.round(F.sum(vol_col), 2).alias("total_energy")
    ).orderBy("time_segment")
    segment.coalesce(1).write.mode("overwrite").option("header", "true").csv(OUTPUT_DIR + "/segment_stats")
    print("  -> /data/output/segment_stats/")

    # 按星期
    daily = df.groupBy("day_of_week").agg(
        F.count("*").alias("charge_count"),
        F.round(F.avg(vol_col), 2).alias("avg_charge_energy")
    ).orderBy("day_of_week")
    daily.coalesce(1).write.mode("overwrite").option("header", "true").csv(OUTPUT_DIR + "/daily_stats")

    return hourly, segment, daily


# ====== 3. 区域分析 ======
def zone_analysis(df):
    print("\n[Step 3] 区域维度分析...")

    vol_col = "volume_kwh"
    if vol_col not in df.columns:
        vol_col = [c for c in df.columns if "volume" in c.lower()][0]

    zone_stats = df.groupBy("zone_id").agg(
        F.count("*").alias("total_records"),
        F.round(F.sum(vol_col), 2).alias("total_" + vol_col),
        F.round(F.avg(vol_col), 2).alias("avg_" + vol_col),
        F.round(F.max(vol_col), 2).alias("max_" + vol_col),
    ).orderBy(F.desc("total_" + vol_col))

    zone_stats.coalesce(1).write.mode("overwrite").option("header", "true").csv(OUTPUT_DIR + "/zone_stats")
    print("  -> /data/output/zone_stats/")
    zone_stats.show(10, truncate=False)

    return zone_stats


# ====== 4. 电价弹性 ======
def price_elasticity(df):
    if "e_price" not in df.columns or "volume_kwh" not in df.columns:
        print("\n[Step 4] 电价弹性分析: 无电价数据,跳过")
        return
    print("\n[Step 4] 电价弹性分析...")

    elastic = df.groupBy("e_price").agg(
        F.round(F.avg("volume_kwh"), 2).alias("avg_volume"),
        F.count("*").alias("count")
    ).orderBy("e_price")
    elastic.coalesce(1).write.mode("overwrite").option("header", "true").csv(OUTPUT_DIR + "/price_elasticity")

    # 相关系数
    corr_val = df.stat.corr("e_price", "volume_kwh")
    print(f"  电价-充电量相关系数: {corr_val:.4f}")
    return elastic


# ====== 5. 区域聚类 ======
def zone_clustering(df):
    print("\n[Step 5] 区域聚类分析...")

    vol_col = "volume_kwh"
    if vol_col not in df.columns:
        vol_col = [c for c in df.columns if "volume" in c.lower()][0]

    user_features = df.groupBy("zone_id").agg(
        F.round(F.avg(vol_col), 2).alias("avg_energy"),
        F.count("*").alias("activity_count"),
        F.round(F.sum(vol_col), 2).alias("total_energy"),
    )
    if "station_count" in df.columns:
        user_features = user_features.join(
            df.select("zone_id", "station_count").distinct(), "zone_id", "left"
        )
    user_features = user_features.dropna()

    feature_cols = [c for c in user_features.columns if c != "zone_id"]
    assembler = VectorAssembler(inputCols=feature_cols, outputCol="features_raw")
    df_vec = assembler.transform(user_features)
    scaler = StandardScaler(inputCol="features_raw", outputCol="features", withStd=True, withMean=True)
    df_scaled = scaler.fit(df_vec).transform(df_vec)

    k = 4
    model = KMeans(k=k, seed=42, featuresCol="features", predictionCol="cluster").fit(df_scaled)
    preds = model.transform(df_scaled)

    cluster_stats = preds.groupBy("cluster").agg(
        F.count("*").alias("zone_count"),
        F.round(F.avg("avg_energy"), 2).alias("avg_energy"),
        F.round(F.avg("activity_count"), 2).alias("avg_activity"),
        F.round(F.avg("total_energy"), 2).alias("avg_total_energy"),
    ).orderBy("cluster")
    cluster_stats.coalesce(1).write.mode("overwrite").option("header", "true").csv(OUTPUT_DIR + "/cluster_stats")
    cluster_stats.show(truncate=False)
    print("  -> /data/output/cluster_stats/")

    return cluster_stats


# ====== 6. 汇总 ======
def summary(df):
    print("\n[Step 6] 汇总统计...")
    vol_col = "volume_kwh" if "volume_kwh" in df.columns else df.columns[-1]
    total = df.count()
    zones = df.select("zone_id").distinct().count()
    total_energy = df.agg(F.round(F.sum(vol_col), 2)).collect()[0][0]

    summary_df = spark.createDataFrame([(
        total, zones, total_energy,
        round(total_energy / 1000, 2),
        round(total_energy / total, 2) if total > 0 else 0,
    )], ["total_records", "total_zones", "total_energy_kwh", "total_energy_mwh", "avg_charge_kwh"])

    summary_df.coalesce(1).write.mode("overwrite").option("header", "true").csv(OUTPUT_DIR + "/summary")
    summary_df.show(truncate=False)

    print(f"""
╔═══════════════════════════════════════════╗
║         UrbanEV 分析报告                  ║
╠═══════════════════════════════════════════╣
║  总记录数:  {total:>12,} 条              ║
║  区域数:    {zones:>12,} 个              ║
║  总充电量:  {total_energy:>12,.1f} kWh   ║
║             {round(total_energy/1000,2):>12,.1f} MWh  ║
╚═══════════════════════════════════════════╝
""")


# ====== Main ======
def main():
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    df, numeric_cols, categorical_cols = load_data(DATA_PATH)
    if df.rdd.isEmpty():
        print("[ERROR] 数据为空! 请先运行: python data/adapt_urbanev.py")
        return 1

    temporal_analysis(df)
    zone_analysis(df)
    price_elasticity(df)
    zone_clustering(df)
    summary(df)

    print("\n" + "=" * 60)
    print(" 分析完成! 结果: /data/output/")
    print("=" * 60)
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
