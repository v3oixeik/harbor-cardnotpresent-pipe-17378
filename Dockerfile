FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1
WORKDIR /workspace
COPY requirements.lock ./requirements.lock
RUN pip install --no-cache-dir -r requirements.lock
COPY environment ./environment
COPY db ./db
COPY fixtures ./fixtures
COPY instruction.md ./instruction.md
RUN useradd --create-home agent && chown -R agent:agent /workspace
USER agent
CMD ["python", "-m", "environment.pipeline.http_service"]
