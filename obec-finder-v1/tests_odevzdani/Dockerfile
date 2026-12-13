FROM python:3.12.2-slim-bookworm

WORKDIR /app

COPY requirements.txt /tmp/test-requirements.txt
RUN python -m pip install --no-cache-dir -r /tmp/test-requirements.txt \
    && python -m pip check

CMD ["python", "-B", "-m", "unittest", "discover", "-s", "tests_odevzdani", "-p", "test_*.py", "-v"]
