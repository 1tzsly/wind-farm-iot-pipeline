FROM python:3.12-slim AS base
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

FROM base AS test
COPY requirements-dev.txt pytest.ini ./
RUN pip install --no-cache-dir -r requirements-dev.txt
COPY src/ src/
COPY tests/ tests/
CMD ["pytest", "-p", "no:cacheprovider"]

FROM base AS dashboard
COPY requirements-dashboard.txt .
RUN pip install --no-cache-dir -r requirements-dashboard.txt
COPY src/ .
COPY dashboard/app.py .
USER nobody
ENV HOME=/tmp
CMD ["streamlit", "run", "app.py", "--server.address=0.0.0.0", "--server.headless=true", "--browser.gatherUsageStats=false", "--browser.serverAddress=localhost", "--client.toolbarMode=minimal"]

FROM base AS app
COPY src/ .
USER nobody
