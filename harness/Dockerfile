# Harness tools: seed, load, replay, race, invariant checker, allocation benchmark.
# Built from the repo root so the allocation benchmark can import the app's solver.
FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONPATH=/srv
WORKDIR /harness
RUN pip install --no-cache-dir httpx==0.28.1 "psycopg[binary]==3.2.3"
COPY app /srv/app
COPY harness /harness
CMD ["python", "check_invariants.py"]
