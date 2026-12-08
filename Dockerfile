# syntax=docker/dockerfile:1
FROM python:3.12.12-slim@sha256:f3fa41d74a768c2fce8016b98c191ae8c1bacd8f1152870a3f9f87d350920b7c
COPY --from=ghcr.io/astral-sh/uv:0.9.13@sha256:f07d1bf7b1fb4b983eed2b31320e25a2a76625bdf83d5ff0208fe105d4d8d2f5 /uv /usr/local/bin/uv
# kubectl lets the in-cluster harness scale TaskManagers and inject faults (checksum verified against dl.k8s.io).
ARG TARGETARCH
ARG KUBECTL_VERSION=v1.33.4
RUN python - <<PY
import hashlib, urllib.request
base = 'https://dl.k8s.io/release/${KUBECTL_VERSION}/bin/linux/${TARGETARCH}/kubectl'
data = urllib.request.urlopen(base, timeout=120).read()
expected = urllib.request.urlopen(base+'.sha256', timeout=60).read().decode().split()[0]
assert hashlib.sha256(data).hexdigest() == expected, 'kubectl checksum mismatch'
open('/usr/local/bin/kubectl','wb').write(data)
PY
RUN chmod 0755 /usr/local/bin/kubectl
WORKDIR /app
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-install-project --no-dev
COPY . /app/
RUN uv sync --frozen --no-dev
ENV PATH="/app/.venv/bin:$PATH" PYTHONUNBUFFERED=1
CMD ["uvicorn", "finstream.api:app", "--host", "0.0.0.0", "--port", "8000"]
