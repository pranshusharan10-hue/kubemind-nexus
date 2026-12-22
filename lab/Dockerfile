FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY lab/requirements.txt requirements.txt
RUN pip install --no-cache-dir -r requirements.txt
RUN useradd --uid 10001 --no-create-home lab
COPY lab/workload.py workload.py
COPY lab/faults.py faults.py
USER 10001
EXPOSE 8080
CMD ["uvicorn", "workload:app", "--host", "0.0.0.0", "--port", "8080", "--limit-concurrency", "128", "--no-access-log", "--timeout-graceful-shutdown", "10"]

