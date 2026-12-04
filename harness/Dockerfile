# The harness image holds only Python and the client libraries. The code comes from the
# repo mount (docker-compose.yml), so editing a script needs no rebuild.
FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Runs as root on purpose: it writes into the bind-mounted harness/out, which on Linux
# belongs to whatever user cloned the repo.
