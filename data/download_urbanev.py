# -*- coding: utf-8 -*-
"""
=============================================================================
UrbanEV 真实数据集下载器
=============================================================================
从 GitHub 下载 UrbanEV 数据集 (Nature Scientific Data 2025 发表)
数据集: 深圳 1,682 个充电站, 24,798 个充电桩, 6 个月数据

使用方法: python download_urbanev.py
=============================================================================
"""
import os
import sys
import urllib.request
import urllib.error
import zipfile

# ====== UrbanEV 数据文件列表 ======
URBANEV_FILES = [
    "occupancy.csv",      # 充电占用率 (核心)
    "duration.csv",       # 充电时长 (核心)
    "volume.csv",         # 充电量 kWh (核心)
    "e_price.csv",        # 电价 (元/kWh)
    "s_price.csv",        # 服务费 (元/kWh)
    "volume-11kW.csv",    # 低功率充电量
    "inf.csv",            # 充电站/区元数据 (经纬度/容量/CBD/定价)
    "inf_raw.csv",        # 原始站点信息
    "adj.csv",            # 交通区邻接矩阵
    "distance.csv",       # 区距离矩阵
    "poi.csv",            # POI 数据
    "weather_airport.csv",# 机场气象数据
    "weather_central.csv",# 市中心气象数据
    "weather_header.txt", # 气象表头
]

BASE_URL = "https://raw.githubusercontent.com/IntelligentSystemsLab/UrbanEV/main/data/"

# 备用镜像 (按优先顺序)
MIRRORS = [
    BASE_URL,
    "https://raw.gitmirror.com/IntelligentSystemsLab/UrbanEV/main/data/",
    "https://ghproxy.com/https://raw.githubusercontent.com/IntelligentSystemsLab/UrbanEV/main/data/",
    "https://gh-proxy.com/https://raw.githubusercontent.com/IntelligentSystemsLab/UrbanEV/main/data/",
]


def download_file(url: str, save_path: str, timeout: int = 60) -> bool:
    """下载单个文件, 带进度显示"""
    try:
        print(f"  -> {os.path.basename(save_path)} ... ", end="", flush=True)
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            data = resp.read()
        with open(save_path, "wb") as f:
            f.write(data)
        size_mb = len(data) / (1024 * 1024)
        print(f"OK ({size_mb:.1f} MB)")
        return True
    except Exception as e:
        print(f"FAIL ({e})")
        return False


def main():
    output_dir = os.path.join(os.path.dirname(__file__), "raw")
    os.makedirs(output_dir, exist_ok=True)

    print("=" * 60)
    print(" UrbanEV 数据集下载器")
    print(" 来源: Nature Scientific Data 2025 | CC0 License")
    print(" 目标: data/raw/")
    print("=" * 60)

    success, failed = 0, 0

    for filename in URBANEV_FILES:
        save_path = os.path.join(output_dir, filename)

        # 跳过已下载的文件
        if os.path.exists(save_path):
            size_mb = os.path.getsize(save_path) / (1024 * 1024)
            if size_mb > 0.001:
                print(f"  [跳过] {filename} 已存在 ({size_mb:.1f} MB)")
                success += 1
                continue

        # 尝试多个镜像
        downloaded = False
        for mirror in MIRRORS:
            url = mirror + filename
            if download_file(url, save_path):
                downloaded = True
                success += 1
                break

        if not downloaded:
            failed += 1
            print(f"  [失败] {filename} 所有镜像均不可用")

    print(f"\n{'=' * 60}")
    print(f" 下载完成: {success} 成功, {failed} 失败")
    print(f" 数据目录: {output_dir}")

    if success > 0:
        total_size = sum(
            os.path.getsize(os.path.join(output_dir, f))
            for f in os.listdir(output_dir)
            if os.path.isfile(os.path.join(output_dir, f))
        )
        print(f" 总大小: {total_size / (1024 * 1024):.1f} MB")

    if failed > 0:
        print("\n 提示: 如果下载失败，可以使用以下命令手动下载:")
        print(f"   git clone --depth 1 https://github.com/IntelligentSystemsLab/UrbanEV.git")
        print(f"   然后把 data/ 目录复制到 {output_dir}/")
        print(f"   或使用镜像: git clone https://gitclone.com/github.com/IntelligentSystemsLab/UrbanEV.git")

    return 0 if failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
