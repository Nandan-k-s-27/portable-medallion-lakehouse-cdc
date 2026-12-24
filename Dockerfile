# The pipeline as one image: `docker build -t medallion .` then `docker run --env-file ... medallion run`.
# Everything it keeps (the DuckDB file, answers) is under /data; mount a volume there.
FROM python:3.13-slim AS build
RUN pip install --no-cache-dir uv
WORKDIR /src
COPY pyproject.toml uv.lock README.md LICENSE ./
RUN uv export --locked --no-dev --extra snowflake --no-emit-project -o requirements.txt
COPY src src
COPY sql sql
COPY contracts contracts
COPY tests/data tests/data
COPY tests/fixtures tests/fixtures
RUN uv build --wheel -o /dist

FROM python:3.13-slim
COPY --from=build /src/requirements.txt /dist/*.whl /tmp/install/
RUN pip install --no-cache-dir --require-hashes -r /tmp/install/requirements.txt \
 && pip install --no-cache-dir --no-deps /tmp/install/*.whl && rm -r /tmp/install \
 && useradd --uid 10001 --create-home medallion && install -d -o medallion /data
ENV MEDALLION_DATA=/data PYTHONUNBUFFERED=1
WORKDIR /data
USER medallion
VOLUME /data
ENTRYPOINT ["medallion"]
