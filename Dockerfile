FROM python:3.12-slim

WORKDIR /app

COPY green_corridor/requirements.txt ./green_corridor/requirements.txt
# pypi.org has been flaky/timing out in some build environments (Condense's
# own build infra and a GitHub Actions runner both hit it); try a fast
# mirror first and fall back to the default index if that mirror is ever
# the one that's down instead.
RUN pip install --no-cache-dir --default-timeout=100 \
    -i https://pypi.tuna.tsinghua.edu.cn/simple \
    -r green_corridor/requirements.txt \
    || pip install --no-cache-dir --default-timeout=100 -r green_corridor/requirements.txt

COPY green_corridor/ ./green_corridor/
COPY docker-entrypoint.sh ./docker-entrypoint.sh
RUN chmod +x ./docker-entrypoint.sh

ENV PYTHONUNBUFFERED=1

ENTRYPOINT ["./docker-entrypoint.sh"]
