FROM python:3.12-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless ca-certificates \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY pyproject.toml README.md requirements-local.txt ./
COPY src ./src
RUN pip install --no-cache-dir -r requirements-local.txt -e '.[notebook]'
COPY configs ./configs
COPY notebooks ./notebooks
COPY docs ./docs
COPY tests ./tests
ENV SPARK_LOCAL_IP=127.0.0.1
EXPOSE 8888
CMD ["bash", "-lc", "jupyter lab --ip=0.0.0.0 --port=8888 --no-browser --allow-root --IdentityProvider.token=\"$JUPYTER_TOKEN\""]
