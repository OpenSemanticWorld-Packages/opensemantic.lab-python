# Generic OPC UA client app. Build contexts: the lab clone (default) and the base clone ("base"):
#   docker build -f docker/client/Dockerfile --build-context base=../opensemantic.base-python .
# Base and lab are not released yet, so both are installed from source. The .git directories are not in the
# contexts, so the package versions are given to setuptools_scm as build arguments.
FROM python:3.12-slim

ARG BASE_VERSION=0.43.1
ARG LAB_VERSION=0.8.1

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

COPY --from=base . /src/base
COPY . /src/lab

RUN SETUPTOOLS_SCM_PRETEND_VERSION_FOR_OPENSEMANTIC_BASE=${BASE_VERSION} \
    SETUPTOOLS_SCM_PRETEND_VERSION_FOR_OPENSEMANTIC_LAB=${LAB_VERSION} \
    pip install "asyncua>=1.1.8,<2" "/src/base[controller]" "/src/lab[controller,view]" \
    && rm -rf /src

COPY docker/client/run_client.py /app/run_client.py

WORKDIR /data
EXPOSE 5006
CMD ["python", "/app/run_client.py"]
