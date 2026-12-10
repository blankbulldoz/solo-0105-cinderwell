FROM python:3.12-slim-bookworm
WORKDIR /app
COPY cinderwell ./cinderwell
COPY web ./web
EXPOSE 8769
ENTRYPOINT ["python3", "-m", "cinderwell", "--bind", "0.0.0.0", "--root", "/tmp/cinderwell-scratch"]
