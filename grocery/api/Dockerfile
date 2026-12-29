FROM python:3.11-slim

WORKDIR /app

COPY base/api/requirements.txt .
# No build toolchain in this image (t_1440eff1): it used to apt-install gcc +
# libpq-dev and never remove them — 187 MB (measured: python:3.11-slim 130 MB
# -> 317 MB with, 130 MB purged). Nothing compiles here: psycopg2-binary ships
# its own libpq, so the headers and the compiler were never used.
#
# `--no-compile` + the prune drop the .pyc pip would otherwise write and each
# dependency's test suite; Python recompiles lazily on first import.
RUN pip install --no-cache-dir --no-compile -r requirements.txt \
 && find /usr/local/lib/python3.11 -name '__pycache__' -type d -prune -exec rm -rf {} + \
 && find /usr/local/lib/python3.11/site-packages -maxdepth 2 -type d \
        \( -name tests -o -name test \) -prune -exec rm -rf {} +

# Strip gas-station routes at build time (same pattern as standalone Dockerfile)
COPY grocery/standalone/strip_gas_station.py /tmp/strip_gas_station.py
COPY base/api/main.py /tmp/api_src.py
# Sibling modules main.py imports; must land next to the stripped main.py in the WORKDIR.
COPY base/api/csv_export.py csv_export.py
COPY base/api/generator_reset.py generator_reset.py
RUN python /tmp/strip_gas_station.py /tmp/api_src.py main.py \
 && rm /tmp/strip_gas_station.py /tmp/api_src.py

EXPOSE 8000
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000", "--reload"]
