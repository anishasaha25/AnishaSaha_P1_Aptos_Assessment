# One image, run as two replicas (app1, app2). The `test` stage adds the test suite.
FROM python:3.12-slim AS runtime
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /srv
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app ./app
EXPOSE 8000
# A single uvicorn process per container, so `kill -9` takes the whole replica down.
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000", "--backlog", "8192", "--no-access-log"]

FROM runtime AS test
COPY requirements-dev.txt .
RUN pip install --no-cache-dir -r requirements-dev.txt
COPY pytest.ini ./
COPY tests ./tests
COPY harness ./harness
CMD ["pytest", "-q"]
