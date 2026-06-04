# 1. Use an official, lightweight Python image
FROM python:3.9-slim

# 2. Set the working directory inside the container
WORKDIR /app

# 3. Copy our requirements file into the container
COPY requirements.txt .

# 4. Install the Python libraries
RUN pip install --no-cache-dir -r requirements.txt

# 5. Copy the rest of our code (server.py) into the container
COPY . .

# 6. Expose port 8000 so the outside world can talk to the API
EXPOSE 8000

# 7. The command to run the server when the container starts
CMD ["uvicorn", "server:app", "--host", "0.0.0.0", "--port", "8000"]