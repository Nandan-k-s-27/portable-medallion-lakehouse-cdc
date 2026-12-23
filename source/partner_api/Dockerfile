FROM python:3.13-slim
RUN pip install --no-cache-dir fastapi==0.168.4 uvicorn==0.58.0 "psycopg[binary]==3.3.10"
COPY app.py /app/app.py
WORKDIR /app
USER nobody
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000"]
