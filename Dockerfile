FROM python:3.12-slim-bookworm

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    DATA_DIR=/data \
    DOWNLOADS_DIR=/downloads

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl ffmpeg \
    && rm -rf /var/lib/apt/lists/*

# Install latest N_m3u8DL-RE (linux-x64 static binary)
RUN python3 -c "import json, urllib.request; \
data = json.loads(urllib.request.urlopen('https://api.github.com/repos/nilaoda/N_m3u8DL-RE/releases/latest').read()); \
url = next(a['browser_download_url'] for a in data['assets'] if 'linux-x64' in a['name'] and a['name'].endswith('.tar.gz')); \
print(url)" > /tmp/re_url.txt \
    && curl -fL -o /tmp/re.tar.gz "$(cat /tmp/re_url.txt)" \
    && tar -xzf /tmp/re.tar.gz -C /tmp \
    && find /tmp -maxdepth 3 -type f -name "N_m3u8DL-RE" -exec mv {} /usr/local/bin/N_m3u8DL-RE \; \
    && chmod +x /usr/local/bin/N_m3u8DL-RE \
    && rm -rf /tmp/re.tar.gz /tmp/re_url.txt /tmp/N_m3u8DL-RE*

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app
RUN mkdir -p /data /downloads

EXPOSE 8000
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
