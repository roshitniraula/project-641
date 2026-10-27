FROM python:3.11-slim

# Skip compiling cassandra-driver's optional C extensions (no gcc in -slim);
# the pure-Python driver is plenty fast for the dashboard's handful of queries.
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    CASS_DRIVER_NO_CYTHON=1 \
    CASS_DRIVER_NO_EXTENSIONS=1

WORKDIR /app

# Dependencies first, so editing app code doesn't re-run pip on every build.
COPY requirements.txt .
RUN pip install -r requirements.txt

COPY . .

RUN useradd --create-home --uid 1000 dash && chown -R dash /app
USER dash

EXPOSE 8501
HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
  CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://localhost:8501/_stcore/health').status==200 else 1)"

CMD ["streamlit", "run", "app.py", "--server.address=0.0.0.0", "--server.port=8501"]
