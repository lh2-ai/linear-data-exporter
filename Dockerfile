FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

# Run as an ordinary user, not root. UID 1000 is ec2-user on Amazon Linux and
# ubuntu on Ubuntu, so files in the mounted data folder belong to you.
RUN useradd --create-home --uid 1000 exporter

WORKDIR /app
COPY requirements.txt .
RUN pip install -r requirements.txt
COPY linear_data_exporter.py .

USER exporter
# Raw data, progress and logs. Mount a host folder here so a new container
# picks up where the last one stopped.
VOLUME ["/data"]

ENTRYPOINT ["python", "/app/linear_data_exporter.py", "--out", "/data"]
CMD []
