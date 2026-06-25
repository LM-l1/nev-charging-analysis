# ============================================
# Spark 容器镜像 - 基于 bitnami/spark
# 使用中国镜像: docker.1ms.run/bitnami/spark:3.5.0
# ============================================
FROM docker.1ms.run/bitnami/spark:3.5.0

USER root

# 设置 pip 中国镜像源，加速 Python 包安装
RUN pip config set global.index-url https://pypi.tuna.tsinghua.edu.cn/simple

# 复制并安装 Python 依赖
COPY spark/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

# 下载 MySQL JDBC 驱动 —— 用于 Spark 连接 Hive Metastore
# 同时下载 Hadoop AWS SDK（如需读取 S3/OSS 数据可启用）
RUN mkdir -p /opt/bitnami/spark/jars && \
    cd /opt/bitnami/spark/jars && \
    curl -fsSL -o mysql-connector-java-8.0.33.jar \
    https://repo1.maven.org/maven2/mysql/mysql-connector-java/8.0.33/mysql-connector-java-8.0.33.jar

# 复制 PySpark 分析脚本
COPY spark/scripts/ /app/scripts/

# 设置工作目录
WORKDIR /app

# Spark Master 默认端口
EXPOSE 7077 8080
