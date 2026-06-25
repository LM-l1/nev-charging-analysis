# ============================================
# Web 可视化服务 Dockerfile
# ============================================
FROM docker.1ms.run/python:3.11-slim

WORKDIR /app

# 使用清华 PyPI 镜像
RUN pip config set global.index-url https://pypi.tuna.tsinghua.edu.cn/simple

# 安装依赖
COPY web/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 复制 Web 应用代码
COPY web/ /app/
COPY data/ /data/

# 启动 Flask
CMD ["python", "app.py"]
