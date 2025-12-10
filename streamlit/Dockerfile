FROM python:3.9-slim

WORKDIR /app

RUN pip install --no-cache-dir \
    streamlit==1.28.1 \
    pandas==2.0.3 \
    plotly==5.17.0 \
    sqlalchemy==2.0.21 \
    psycopg2-binary==2.9.7 \
    requests==2.31.0

COPY app.py .

EXPOSE 8501

CMD ["streamlit", "run", "app.py", "--server.address", "0.0.0.0", "--server.port", "8501"]