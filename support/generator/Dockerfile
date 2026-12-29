FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir --no-compile -r requirements.txt \
 && find /usr/local/lib/python3.11 -name '__pycache__' -type d -prune -exec rm -rf {} + \
 && find /usr/local/lib/python3.11/site-packages -maxdepth 2 -type d \
        \( -name tests -o -name test \) -prune -exec rm -rf {} +

COPY . .

CMD ["python", "main.py"]
