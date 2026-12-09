FROM python:3.12-slim
WORKDIR /svc
RUN pip install --no-cache-dir fastapi==0.115.6 uvicorn==0.34.0
COPY ledger.py server.py ./
EXPOSE 9000
CMD ["uvicorn", "server:app", "--host", "0.0.0.0", "--port", "9000", "--no-access-log"]
