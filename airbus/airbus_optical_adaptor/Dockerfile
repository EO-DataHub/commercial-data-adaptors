FROM python:3.12-slim@sha256:0f59c3b79279cf86522808185036a94dea807d1588f3c954763aeb2b380e15d6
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
