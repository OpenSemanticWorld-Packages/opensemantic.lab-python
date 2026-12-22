# Generic OPC UA client app. Build contexts: the lab clone (default) and the base clone ("base"):
#   docker build -f docker/client/Dockerfile --build-context base=../opensemantic.base-python .
# Base and lab are not released yet, so both are built from source. The builder stage builds their wheels, the
# final stage installs only the wheels and their dependencies, without a source tree. The package versions are
# given to setuptools_scm as build arguments, because the lab context has no .git directory.
FROM python:3.12-slim AS builder

ARG BASE_VERSION=0.43.1
ARG LAB_VERSION=0.8.1

ENV PIP_NO_CACHE_DIR=1

COPY --from=base . /src/base
COPY . /src/lab

RUN SETUPTOOLS_SCM_PRETEND_VERSION_FOR_OPENSEMANTIC_BASE=${BASE_VERSION} \
    SETUPTOOLS_SCM_PRETEND_VERSION_FOR_OPENSEMANTIC_LAB=${LAB_VERSION} \
    pip wheel --no-deps --wheel-dir /wheels /src/base /src/lab

FROM python:3.12-slim

ARG BASE_VERSION=0.43.1
ARG LAB_VERSION=0.8.1

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

# The wheels are mounted for this step only, so no image layer holds them.
RUN --mount=type=bind,from=builder,source=/wheels,target=/wheels \
    pip install "asyncua>=1.1.8,<2" \
    "/wheels/opensemantic_base-${BASE_VERSION}-py3-none-any.whl[controller]" \
    "/wheels/opensemantic_lab-${LAB_VERSION}-py3-none-any.whl[controller,view]"

COPY docker/client/run_client.py /app/run_client.py

WORKDIR /data
EXPOSE 5006
CMD ["python", "/app/run_client.py"]
