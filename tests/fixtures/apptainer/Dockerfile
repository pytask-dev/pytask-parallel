FROM python:3.12-slim

ARG PYTASK_COMMIT=4471d347ddc15c058c37fdc46eb4f0ff925aa000
ENV PIP_NO_CACHE_DIR=1
ENV PYTHONDONTWRITEBYTECODE=1

RUN apt-get update \
    && apt-get install -y --no-install-recommends git \
    && rm -rf /var/lib/apt/lists/*

RUN python -m pip install --no-cache-dir \
        "pytask @ git+https://github.com/pytask-dev/pytask.git@${PYTASK_COMMIT}" \
        click \
        cloudpickle \
        loky \
        pluggy \
        rich

COPY dist/*.whl /tmp/wheels/
RUN python -m pip install --no-cache-dir --no-deps /tmp/wheels/pytask_parallel-*.whl \
    && python -c "import pytask, pytask_parallel"
