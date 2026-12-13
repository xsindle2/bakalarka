FROM python:3.9.25-slim-trixie@sha256:2d97f6910b16bd338d3060f261f53f144965f755599aab1acda1e13cf1731b1b

WORKDIR /app
COPY requirements-mereni.txt /tmp/requirements-mereni.txt
RUN python -m pip install --no-cache-dir -r /tmp/requirements-mereni.txt \
    && python -m pip check
