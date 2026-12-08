# SPDX-FileCopyrightText: 2026 TOSSI Foundation
#
# SPDX-License-Identifier: Apache-2.0
#
# The MTLF (Model Training logical function, TS 23.288 clause 5.1): trains on the NWDAF's
# one-minute aggregates and serves Nnwdaf_MLModelProvision. Build from this directory:
#   docker build -t nwdaf-mtlf:dev mtlf/
# It runs as a non-root user; the model registry lives in /data/registry (mount a volume).

FROM python:3.12-slim-bookworm@sha256:935c3c5b12357a7e10caa9c1e6ca5692344d97cf229832ef584be2cec9fc03df

ARG VERSION=dev
LABEL org.opencontainers.image.title="nwdaf-mtlf" \
    org.opencontainers.image.version="${VERSION}" \
    org.opencontainers.image.licenses="Apache-2.0"

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /opt/mtlf
COPY requirements.txt .
RUN pip install --no-cache-dir --no-compile -r requirements.txt && \
    useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin mtlf && \
    mkdir -p /data/registry && chown 10001 /data/registry
COPY nwdaf_mtlf ./nwdaf_mtlf
USER 10001
EXPOSE 8080
CMD ["python", "-m", "nwdaf_mtlf.server", "--registry", "/data/registry", "--base-url", "http://nwdaf-mtlf:8080"]
