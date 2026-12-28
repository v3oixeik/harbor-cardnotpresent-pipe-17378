FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1
WORKDIR /workspace
RUN pip install --no-cache-dir pydantic==2.10.3 sqlalchemy==2.0.36 pg8000==1.31.2 pyyaml==6.0.2 pytest==8.3.4 ruff==0.8.4
COPY environment ./environment
COPY instruction.md ./instruction.md
RUN useradd --create-home agent && chown -R agent:agent /workspace
USER agent
CMD ["python", "-m", "environment.seed_cnp_events"]
