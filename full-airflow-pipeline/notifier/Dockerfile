FROM python:3.11-slim

WORKDIR /app

# Install dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application code
COPY src/ ./src/

# Expose port for HTTP API
EXPOSE 5000

# Run the notifier service
CMD ["python", "-m", "src.notifier"]
