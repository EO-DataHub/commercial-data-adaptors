FROM python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016
ENV PYTHONUNBUFFERED 1
ENV PYTHONPATH "/app"

RUN apt-get update
RUN python3 -m pip install --upgrade pip

WORKDIR /app

COPY ../requirements.txt /app
RUN python -m pip install -r requirements.txt 

COPY ../common /app/common
COPY ../airbus_optical_adaptor /app/airbus_optical_adaptor
ENTRYPOINT ["python", "-m", "airbus_optical_adaptor"]
