FROM apache/airflow:3.1.1

COPY requirements.txt .

# Instale as depdendências
RUN pip install -r requirements.txt
