# =============================================================================
# Dockerfile — builds the Kafka Lag Inspector image
#
# Multi-stage approach not needed here (small Python app, no compiled assets).
# Layer order optimized for caching:
#   1. Install dependencies (slow, rarely changes)
#   2. Copy application code (fast, changes often)
# =============================================================================

# Use the official slim Python image — smaller than the full image
FROM python:3.11-slim

# Set working directory inside the container
WORKDIR /app

# Install system dependencies for kafka-python (some versions need librdkafka)
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    && rm -rf /var/lib/apt/lists/*

# Copy requirements first — this layer is cached unless requirements.txt changes
# Separating this from the source copy means pip install only reruns when
# requirements actually change (not on every code change)
COPY requirements.txt .

# Install Python dependencies
# --no-cache-dir reduces image size by not caching the pip download cache
RUN pip install --no-cache-dir -r requirements.txt

# Copy the application source code
# This layer is invalidated (and rebuilt) on any code change
COPY . .

# Expose port 5000 — must match the gunicorn bind port below
EXPOSE 5000

# Start with gunicorn — production WSGI server, single worker
# (single worker because kafka-python AdminClient is not thread-safe)
CMD ["gunicorn", "-w", "1", "-b", "0.0.0.0:5000", "--timeout", "30", "app:app"]
