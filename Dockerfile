FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app
COPY sample ./sample
COPY config ./config

EXPOSE 8000 1502

# 默认启动网关（HTTP 8000 + Modbus 只读监听口 1502）；
# 电表服务用同一镜像以 sample.meter_server 模块启动
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
