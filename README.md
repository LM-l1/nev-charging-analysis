# 新能源汽车用户行为与充电偏好分析系统

> 基于 Hadoop + Hive + Spark + Flask + ECharts 的大数据充电行为分析平台

## 项目简介

本项目基于 UrbanEV 真实数据集（Nature Scientific Data 2025 发表），覆盖深圳市 1,682 个充电站、275 个交通分析区（TAZ）、6 个月真实充电记录（119 万条），构建新能源汽车充电行为多维度分析系统。通过 Spark 分布式计算引擎进行时空维度挖掘、区域聚类和趋势预测，前端集成高德地图展示充电站地理分布，并以 ECharts 仪表盘呈现 6 维度可视化分析结果。

## 技术栈

| 层级 | 技术 |
|------|------|
| 数据采集 | Python (urllib, pandas) |
| 数据存储 | HDFS, Hive |
| 数据处理 | Spark SQL, Spark DataFrame |
| 机器学习 | Spark MLlib (KMeans 聚类) |
| Web 后端 | Flask + Flask-CORS |
| 前端可视化 | ECharts 5.5 + 高德地图 JS API 2.0 |
| 容器化 | Docker + Docker Compose |

## 快速开始

### 方式一：Docker（推荐）

```bash
# 1. 克隆项目并进入目录
cd docker-nev-analysis

# 2. 配置高德地图 API Key（用于地图功能）
#    编辑 .env 文件，填写你的 Key:
#    AMAP_KEY=你的高德JS API Key
#    AMAP_SECRET=你的安全密钥（可选）

# 3. 构建镜像并启动所有服务
docker-compose up -d --build

# 4. 浏览器访问
# http://localhost:5000  - Web 仪表板
```

### 方式二：本地运行 Web 服务

```bash
# 安装依赖
pip install flask flask-cors pandas numpy

# 设置环境变量
export DATA_PATH=./data
export AMAP_KEY=你的高德Key

# 启动
python web/app.py
# 访问 http://localhost:5000
```

## 项目结构

```
docker-nev-analysis/
├── .env                          # 环境变量配置 (AMAP_KEY等)
├── docker-compose.yml            # Docker 多服务编排
├── data/
│   ├── download_urbanev.py       # UrbanEV 数据集下载器
│   ├── adapt_urbanev.py          # 数据适配器 (宽表→长表转换)
│   ├── ev_charging_clean.csv     # 清洗后的标准数据集 (119万+条)
│   └── raw/                      # UrbanEV 原始数据 (14个CSV)
│       ├── occupancy.csv         # 充电占用率
│       ├── duration.csv          # 充电时长
│       ├── volume.csv            # 充电量 kWh
│       ├── e_price.csv           # 电价
│       ├── s_price.csv           # 服务费
│       ├── inf.csv               # 充电站元数据 (1362站)
│       ├── adj.csv               # 交通区邻接矩阵
│       ├── distance.csv          # 区间距离矩阵
│       ├── poi.csv               # POI 数据
│       ├── weather_airport.csv   # 机场气象
│       └── weather_central.csv   # 市中心气象
├── hive/
│   └── hive-site.xml             # Hive 客户端配置
├── spark/
│   ├── scripts/
│   │   └── charging_analysis.py  # PySpark 分析脚本 (5模块)
│   ├── Dockerfile                # Spark 容器镜像
│   └── requirements.txt
└── web/
    ├── app.py                    # Flask API 服务 (18个接口)
    ├── templates/
    │   └── index.html            # ECharts 可视化驾驶舱
    ├── Dockerfile                # Web 容器镜像
    └── requirements.txt
```

## 数据来源

| 数据集 | 描述 | 链接 |
|--------|------|------|
| UrbanEV | 深圳充电站真实运营数据 | [GitHub - IntelligentSystemsLab/UrbanEV](https://github.com/IntelligentSystemsLab/UrbanEV) |
| Nature Scientific Data | 学术发表数据集 (2025) | doi.org/10.1038/s41597-025-04817-7 |

### 数据规模

| 维度 | 数值 |
|------|------|
| 充电站数量 | 1,682 个 |
| 分析区域 (TAZ) | 275 个 |
| 时间跨度 | 6 个月 |
| 数据记录数 | 1,194,600 条 |
| 总充电量 | 311,652 MWh |

## 核心算法体系

本项目贯穿 **数据采集 → 数仓建模 → 分布式计算 → 机器学习 → 智能推荐** 五大环节，构建了完整的充电行为分析算法链。

### 算法总览

```
┌──────────────────────────────────────────────────────────────────┐
│                     算法分层架构                                   │
├──────────────┬───────────────────────────────────────────────────┤
│ 智能推荐层    │ 多因子加权评分 · 线性回归预测 · 反向Min-Max归一化    │
├──────────────┼───────────────────────────────────────────────────┤
│ 机器学习层   │ KMeans聚类 · StandardScaler标准化 · 简单线性回归    │
├──────────────┼───────────────────────────────────────────────────┤
│ 统计计算层   │ IQR异常检测 · Pearson相关系数 · 描述性统计(μ/σ/max) │
├──────────────┼───────────────────────────────────────────────────┤
│ 数据处理层   │ 宽表→长表熔融   · DataFrame分组聚合                  │
│              │ 时间窗口Rolling · 多粒度重采样(H/D/W/M)              │
├──────────────┼───────────────────────────────────────────────────┤
│ 地理空间层   │ 点面包含算法(Bounding Box) · 高德地图坐标渲染         │
└──────────────┴───────────────────────────────────────────────────┘
```

---

### 1. 数据适配算法

#### 1.1 宽表→长表熔融 (Melt)
**位置**: `data/adapt_urbanev.py`  
**输入**: UrbanEV 原始 CSV（rows=时间戳, cols=275个TAZID的矩阵）  
**输出**: 标准长表 `ev_charging_clean.csv`（每行 = 一区一小时）

| 步骤 | 算法 | 说明 |
|------|------|------|
| 宽表转长表 | `pandas.melt()` | 将 275列 × 时间行 的矩阵熔融为 `(时间, zone_id, 值)` 三元组 |
| 多文件合并 | `pandas.merge()` | 5个独立CSV（occupancy / duration / volume / e_price / s_price）按 `(timestamp, zone_id)` 做内连接 |
| 时间派生 | `pd.to_datetime` | 解析时间戳 → 派生 `hour / day / month / day_of_week / is_weekend` |
| 时段编码 | 条件分箱 | `0-6→凌晨 / 6-12→上午 / 12-18→下午 / 18-24→夜间` |
| 空间关联 | `groupby + merge` | 从 `inf.csv` 关联充电站坐标 → 按 zone_id 聚合 `longitude / latitude / station_count` |

---

### 2. 统计计算算法

#### 2.1 IQR 异常检测
**位置**: `web/app.py → query_outlier()`  
**原理**: 四分位距法检测离群值

$$
\begin{aligned}
Q_1 &= P_{25}(\text{data}) \\
Q_3 &= P_{75}(\text{data}) \\
IQR &= Q_3 - Q_1 \\
\text{下界} &= Q_1 - k \times IQR \\
\text{上界} &= Q_3 + k \times IQR
\end{aligned}
$$

其中 $k = 1.5$（默认，可调）。落在 `(下界, 上界)` 之外的值标记为异常值，分别输出高异常 Top 100 和低异常 Top 100。

| 指标 | 公式 | 说明 |
|------|------|------|
| 异常占比 | $\frac{N_{outliers}}{N_{total}} \times 100\%$ | 数据质量度量 |
| 异常分布 | 双侧输出（high_outliers + low_outliers） | 区分突发高峰和异常低谷 |

#### 2.2 Pearson 相关系数
**位置**: `spark/scripts/charging_analysis.py → price_elasticity()`  
**用途**: 电价弹性分析

$$r = \frac{\sum(x_i - \bar{x})(y_i - \bar{y})}{\sqrt{\sum(x_i - \bar{x})^2 \sum(y_i - \bar{y})^2}}$$

- $x$: 电价 $e\_price$  
- $y$: 充电量 $volume\_kwh$  
- $r$ 越接近 -1：电价越高 → 充电量越低（负弹性），越接近 0：无弹性

#### 2.3 描述性统计聚合
**位置**: `spark/scripts/charging_analysis.py → temporal_analysis() / zone_analysis()`  
**Spark 原语**: `F.avg()`, `F.sum()`, `F.count()`, `F.max()`, `F.stddev()`, `F.round()`

| 聚合维度 | 粒度 | 输出指标 |
|----------|------|----------|
| 时间 | hour / day / month / time_segment / day_of_week | avg + sum + stddev + count |
| 空间 | 275 个 zone_id | avg + sum + count + max + district |

---

### 3. 机器学习算法

#### 3.1 KMeans 区域聚类
**位置**: `spark/scripts/charging_analysis.py → zone_clustering()`  
**框架**: Spark MLlib

| 步骤 | 算法 | Spark API |
|------|------|-----------|
| 特征构建 | 按 zone_id 聚合 | `groupBy("zone_id").agg(avg_energy, activity_count, total_energy, station_count)` |
| 向量组装 | 多列拼接为 Feature Vector | `VectorAssembler(inputCols=[...], outputCol="features_raw")` |
| 特征标准化 | Z-Score 归一化 | `StandardScaler(withMean=True, withStd=True)` |
| 聚类 | KMeans (K=4) | `KMeans(k=4, seed=42, predictionCol="cluster")` |
| 结果评估 | 逐簇统计 | `groupBy("cluster").agg(count, avg_energy, avg_activity, avg_total_energy)` |

**特征选择**:
- `avg_energy`: 区域平均单次充电量
- `activity_count`: 区域活跃度（记录数）
- `total_energy`: 区域总充电量
- `station_count`: 区域内充电站密度

**聚类含义**:
| 簇标签 | 典型特征 | 业务解读 |
|--------|----------|----------|
| Cluster 0 | 高充电量 + 高活跃 | 核心充电热点 |
| Cluster 1 | 低充电量 + 低活跃 | 边缘区域 |
| Cluster 2 | 中充电量 + 高密度 | 居民区充电带 |
| Cluster 3 | 高充电量 + 低密度 | 商业/枢纽充电站 |

#### 3.2 简单线性回归（趋势预测）
**位置**: `web/app.py → chart_zone_forecast()`

对每个区域，用近30天日均充电量拟合最小二乘回归：

$$
\begin{aligned}
\text{斜率 } b &= \frac{n\sum x_i y_i - \sum x_i \sum y_i}{n\sum x_i^2 - (\sum x_i)^2} \\
\text{截距 } a &= \frac{\sum y_i - b\sum x_i}{n} \\
\hat{y}_{future} &= a + b \cdot x_{future}
\end{aligned}
$$

**预测流程**:
```
输入: 区域近30天日均充电量 [(day_1, v_1), ..., (day_30, v_30)]
  ↓
步骤1: 最小二乘线性回归 → 斜率b + 截距a
  ↓
步骤2: 未来7天预测均值 = mean(a + b·[31..37])
  ↓
步骤3: 趋势方向 = slope > 0 ? "上升" : "下降"
  ↓
步骤4: 增长率 = (predicted - recent_avg) / recent_avg × 100%
  ↓
输出: Top 15 区域按预测值降序
```

---

### 4. 智能推荐算法

#### 4.1 多因子加权评分（充电推荐引擎）
**位置**: `web/app.py → recommend_charging_advice()`

**核心思路**: "越低越好" → 反向 Min-Max 归一化 → 加权求和

##### 区域推荐

| 因子 | 权重 | 含义 | 评分方向 |
|------|------|------|----------|
| 占用率↓ | 40% | 空闲程度 | 占用越低 → 分越高 |
| 电价↓ | 35% | 充电成本 | 电价越低 → 分越高 |
| 充电量↓ | 25% | 负荷热度 | 负荷越低 → 分越高 |

**评分公式**:

$$
\begin{aligned}
\text{归一化: } & x'_{col} = \frac{x_{col} - \min(col)}{\max(col) - \min(col)} \quad \text{(Min-Max 归一化)} \\
\text{反向: } & s_{col} = 1 - x'_{col} \quad \text{(越低越好→越高分)} \\
\text{总分: } & Score = 0.40 \cdot s_{occupancy} + 0.35 \cdot s_{price} + 0.25 \cdot s_{volume}
\end{aligned}
$$

##### 时间推荐

| 因子 | 权重 | 含义 |
|------|------|------|
| 占用率↓ | 55% | 时段空闲度 |
| 电价↓ | 45% | 时段充电成本 |

**同公式，权重不同**: $Score_{time} = 0.55 \cdot s_{occupancy} + 0.45 \cdot s_{price}$

##### 状态标签
- 占用率 < 30% → 🟢 空闲 | 30%-60% → 🔵 适中 | > 60% → 🔴 繁忙
- 电价 < 0.8元 → 🟢 低价 | 0.8-1.2元 → 🔵 中价 | > 1.2元 → 🟡 高价

---

### 5. 地理空间算法

#### 5.1 Bounding Box 点面包含
**位置**: `web/app.py → get_district()`

```
算法: 矩形边界框 (Bounding Box)
输入: (经度 lon, 纬度 lat)
输出: 深圳10个行政区名

南山区: lon∈[113.88, 113.97], lat∈[22.48, 22.58]
福田区: lon∈[114.03, 114.10], lat∈[22.51, 22.57]
罗湖区: lon∈[114.10, 114.18], lat∈[22.53, 22.59]
宝安区: lon∈[113.76, 113.95], lat∈[22.50, 22.80]
龙华区: lon∈[113.97, 114.08], lat∈[22.63, 22.72]
龙岗区: lon∈[114.10, 114.35], lat∈[22.57, 22.78]
盐田区: lon∈[114.22, 114.30], lat∈[22.54, 22.63]
光明区: lon∈[113.88, 113.98], lat∈[22.72, 22.82]
坪山区: lon∈[114.30, 114.40], lat∈[22.67, 22.75]
大鹏新区: lon∈[114.40, 114.52], lat∈[22.53, 22.62]
```

每个充电站/区域的经纬度依次检查是否落在上述矩形框内，首个命中即返回对应行政区。

#### 5.2 充电站频次分级渲染
**位置**: `web/templates/index.html → renderMap()`

| 频次等级 | 阈值 | 颜色 | 半径 |
|----------|------|------|------|
| 高频 | > 100次 | 🟢 #52c41a | 14px |
| 中频 | 30-100次 | 🟠 #fa8c16 | 10px |
| 低频 | < 30次 | 🔵 #1677ff | 7px |

---

### 6. 数据预处理算法

#### 6.1 分组聚合查询
**位置**: `web/app.py → query_spatial() / query_temporal()`

支持 **5 种聚合维度 × 5 种指标** 的交叉查询：

| 聚合方式 | group_by 参数 | 说明 |
|----------|--------------|------|
| 时间粒度 | `hour` / `day` / `month` | 按时刻/日期/月份聚合 |
| 空间粒度 | `zone_id` | 按交通分析区聚合 |
| 分类粒度 | `time_segment` / `day_of_week` | 按时段/星期聚合 |

| 指标 | column 参数 | 聚合函数 |
|------|------------|----------|
| 充电量 | `volume_kwh` | sum / avg / max |
| 占用率 | `occupancy` | avg / stddev |
| 充电时长 | `duration` | avg / sum |
| 电价 | `e_price` | avg |
| 服务费 | `s_price` | avg |

#### 6.2 多粒度日期过滤
```
date_from / date_to 范围过滤
  → hour_from / hour_to 小时范围过滤
    → zones[] 区域列表过滤
      → metric 指标选择
        → group_by 聚合维度
```

### 算法复杂度概览

| 算法 | 时间复杂度 | 空间复杂度 | 引擎 |
|------|-----------|-----------|------|
| Widetable Melt | $O(R \times C)$ | $O(R \times C)$ | Pandas |
| IQR 异常检测 | $O(N \log N)$ | $O(N)$ | Pandas |
| Pearson 相关系数 | $O(N)$ | $O(1)$ | PySpark |
| KMeans (K=4) | $O(N \cdot K \cdot I \cdot D)$ | $O(N \cdot D)$ | Spark MLlib |
| 线性回归 | $O(N \cdot Z)$ | $O(Z)$ | NumPy |
| 多因子评分 | $O(Z + H)$ | $O(Z + H)$ | Pandas |
| Bounding Box | $O(D)$ | $O(1)$ | Python |
| 分组聚合 | $O(N)$ | $O(G)$ | Pandas / PySpark |

> $R$: 时间行数, $C$: TAZID列数, $N$: 数据行数, $K$: 聚类数, $I$: 迭代次数, $D$: 特征维度, $Z$: 区域数, $H$: 小时数, $G$: 分组数

## Spark 分析模块

`spark/scripts/charging_analysis.py` 实现五大分析模块：

1. **时间维度分析** — 按小时 / 时段 / 星期多粒度聚合，输出均值、标准差、总量
2. **区域维度分析** — 275 区域充电量排行，识别高负荷热点区域
3. **电价弹性分析** — 电价与充电量的相关系数计算，量化价格敏感度
4. **区域聚类分析** — 基于 KMeans 的区域特征聚类（充电量 + 活跃度 + 站点密度）
5. **峰值与异常检测** — 用电量峰值识别 + IQR 异常值检测

## API 接口

### 交互查询 (70%)

| 路径 | 方法 | 说明 |
|------|------|------|
| `/api/query/spatial` | POST | 区域空间查询（筛选区域/时间/指标维度） |
| `/api/query/temporal` | POST | 时间趋势查询（按小时/天/周聚合） |
| `/api/query/compare` | POST | 多区域对比查询 |
| `/api/query/outlier` | POST | 异常检测查询（IQR 算法） |
| `/api/query/search` | GET | 关键词搜索 |
| `/api/query/fast_stats` | GET | 快速统计（Top区域 / 峰谷时段） |

### 图表数据 (30%)

| 路径 | 方法 | 说明 |
|------|------|------|
| `/api/chart/hourly_heatmap` | GET | 24h × 7天 小时充电热力图 |
| `/api/chart/zone_rank` | GET | 区域充电量 Top N 排行 |
| `/api/chart/price_elasticity` | GET | 电价弹性分析数据 |
| `/api/chart/daily_trend` | GET | 每日充电量趋势线 |
| `/api/chart/weekday_compare` | GET | 工作日 vs 周末充电模式对比 |
| `/api/chart/zone_forecast` | GET | 线性回归区域充电趋势预测 |
| `/api/chart/cluster` | GET | Spark KMeans 聚类结果 |

### 地图与元数据

| 路径 | 方法 | 说明 |
|------|------|------|
| `/api/stations` | GET | 充电站地理位置数据（叠放高德地图） |
| `/api/zones` | GET | 区域列表（经纬度 → 深圳行政区映射） |
| `/api/summary` | GET | 仪表盘 KPI 总览（5项核心指标） |
| `/api/info` | GET | 系统元信息（字段 / 区域 / 日期范围） |

## 前端可视化驾驶舱

三个 Tab 模块，6 张 ECharts 图表 + 高德地图：

| Tab | 内容 |
|------|------|
| 📈 数据概览 | 仪表盘布局 — 24h趋势大图 + 3列 + 2列共6张图表 |
| 🗺️ 电站地图 | 高德地图展1,362个充电站分布（三级频次配色） |
| 📋 数据明细 | 可筛选项查询结果表（分页） |

### 6 维度图表

1. **24小时平均充电趋势** — 折线图 + 均值参考线
2. **每日总充电量变化** — 面积折线图，含趋势走向
3. **各区域充电量 Top 10** — 横向渐变柱状图（带行政区名）
4. **时段充电占比分布** — 环形饼图（凌晨/上午/下午/夜间）
5. **工作日 vs 周末充电模式** — 双线对比图
6. **未来充电趋势预测** — 近7日均值 vs 预测值双色柱状图（线性回归）

## 技术创新点

### 创新1：大数据全栈技术整合
- **数据采集层**：Python 自动下载 UrbanEV 14 个原始 CSV，`adapt_urbanev.py` 将宽表矩阵（时间 × 275区）转为标准长表格式
- **存储层**：HDFS 分布式存储 + Hive 数据仓库管理
- **计算层**：Spark 分布式计算引擎处理百万级充电记录，支持自适应查询优化（AQE）
- **服务层**：Flask 提供 18 个 RESTful API，懒加载数据缓存
- **展示层**：ECharts 5.5 + 高德地图 JS API 2.0 双引擎可视化

### 创新2：地理空间智能分析
- 经纬度 → 深圳 10 大行政区自动映射（南山/福田/罗湖/宝安/龙华/龙岗/盐田/光明/坪山/大鹏）
- 高德地图实时渲染 1,362 个充电站，三级频次配色 + 点击交互信息窗
- 为每个区域提供真实行政区标签，提升可读性

### 创新3：机器学习预测模型
- Spark MLlib KMeans 聚类分析：基于充电量、活跃度、站点密度的 275 区域自动分组
- 线性回归趋势预测：基于近 30 天数据拟合斜率，预测未来 7 天充电趋势
- Top 15 区域预测结果可视化，含趋势方向（上升/下降）和增长率百分比

### 创新4：交互式多维度查询引擎
- 支持 5 种聚合维度（按小时 / 区域 / 天 / 时段 / 星期） × 5 种指标（充电量 / 占用率 / 时长 / 电价 / 服务费）
- IQR 异常检测自动识别离群值
- 区域对比查询支持多区域平行分析

## Docker 服务架构

```
┌─────────────────────────────────────────────┐
│              Traefik / Nginx                 │
│              端口 5000 (Web)                 │
└─────────────────┬───────────────────────────┘
                  │
  ┌───────────────┼───────────────┐
  │               │               │
  ▼               ▼               ▼
┌──────┐    ┌──────────┐    ┌──────────┐
│ Web  │    │  Spark   │    │  Hive    │
│Server│    │  Master  │    │  Server  │
│Flask │    │PySpark   │    │Hive 3.1  │
└──────┘    └────┬─────┘    └────┬─────┘
                 │               │
                 ▼               ▼
          ┌──────────────────────────┐
          │     MySQL 8.0            │
          │  (Hive Metastore 元数据)  │
          └──────────────────────────┘
```

## 环境变量

| 变量 | 说明 | 默认值 |
|------|------|--------|
| `DATA_PATH` | 数据目录路径 | `./data` |
| `AMAP_KEY` | 高德地图 JS API Key | — |
| `AMAP_SECRET` | 高德地图安全密钥 | — |
| `MYSQL_ROOT_PASSWORD` | MySQL 密码 | `root` |
| `MYSQL_PORT` | MySQL 端口 | `3306` |
| `FLASK_PORT` | Web 服务端口 | `5000` |

## 致谢 / Acknowledgments

本项目的数据集来自 **UrbanEV** 项目，特此诚挚感谢数据提供方：

> **[IntelligentSystemsLab/UrbanEV](https://github.com/IntelligentSystemsLab/UrbanEV)**  
> *Urban-scale EV charging data — Nature Scientific Data, 2025*  
> DOI: [10.1038/s41597-025-04817-7](https://doi.org/10.1038/s41597-025-04817-7)  
> License: CC0 1.0 Universal (Public Domain)

UrbanEV 数据集覆盖深圳市 **1,682 个充电站**、**275 个交通分析区 (TAZ)**，提供了 6 个月的真实充电运营数据（含占用率、充电时长、充电量、电价、服务费、气象数据等），是研究城市级电动汽车充电行为的权威开源数据集。

我们衷心感谢 IntelligentSystemsLab 团队在数据采集、清洗和公开发布方面的卓越工作，为学术界和工业界提供了宝贵的研究基础设施。

**引用格式（BibTeX）：**
```bibtex
@article{urbanev2025,
  title     = {UrbanEV: An urban-scale electric vehicle charging dataset},
  author    = {IntelligentSystemsLab},
  journal   = {Nature Scientific Data},
  year      = {2025},
  doi       = {10.1038/s41597-025-04817-7},
  url       = {https://github.com/IntelligentSystemsLab/UrbanEV}
}
```

---

## 许可证

本项目代码采用 [MIT License](LICENSE) 开源。UrbanEV 数据集遵循其原始许可证 (CC0 1.0 Universal)。
