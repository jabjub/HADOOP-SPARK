# Interstellar Project REST Service

This folder contains the REST service for the Interstellar Project.
It provides a fully decoupled, distributed architecture to submit Hadoop and Spark jobs, check job status, and retrieve results over HTTP.

## Architecture Overview
This project uses a "Thin Client" architecture:
1. **The Server (`server.py`)** runs natively on the Master Node of the Hadoop cluster. It acts as the gateway to YARN and HDFS.
2. **The Client (`client.py`)** runs on your local computer (Windows/Mac). It never touches Hadoop directly; it only communicates with the server via REST HTTP requests.

## What is included
- `server.py` — FastAPI REST service (Runs on Master Node)
- `client.py` — Terminal client for submitting jobs and checking results (Runs Locally)
- `Dockerfile` — Container image definition for the service (Optional/Legacy)
- `requirements.txt` — Python dependencies
- `.env.example` — Environment variable template

---

## Part 1: Start the REST Server (On the Master Node)

The server must be running on the Master Node before any client can connect to it. 

1. **SSH into your Master Node** (e.g., `10.1.1.5`).
2. Navigate to the project directory:
   ```bash
   cd /home/hadoop/Interstellar_Project/REST
3. Install the required Python dependencies:
  
  pip3 install fastapi uvicorn pydantic requests
4. Start the server in the background:
Run this command so the server stays alive even after you close your SSH connection:

nohup python3 -m uvicorn server:app --host 0.0.0.0 --port 8000 > rest_api.log 2>&1 &

5. Verify it is running: 

curl http://localhost:8000/api/health

(You should receive {"status":"ok", ...})

Part 2: Run the Client (On your Local Machine)

Do not run the client inside the VM. To demonstrate a true cloud architecture, run the client from your personal desktop.

1    Create a folder named Cloud_Client on your local computer's Desktop.

2    Move or copy the client.py file into this Cloud_Client folder.

3    Open client.py in a text editor and ensure the SERVER_URL points to your Master Node's IP address (e.g., http://10.1.1.5:8000).

4    Open your computer's Terminal (Mac) or Command Prompt/PowerShell (Windows) and install the requests library:
    Bash

    pip install requests

5    Run the interactive client:
    Navigate to your desktop folder and launch the program:
    Bash

    cd Desktop/Cloud_Client
    python client.py

    (Note: Use python3 client.py on Mac/Linux).

You can now submit Spark and Hadoop jobs, filter by star ratings, and view Top 10 results directly from your local machine!

Key REST Endpoints

If you wish to bypass client.py and integrate this API with a Web App, Mobile App, or curl, use the following endpoints:

    POST /api/jobs — Submit a new job

    GET /api/jobs/{job_id} — Check job status and timing metadata

    GET /api/jobs/{job_id}/results — Retrieve the job result preview

    GET /api/health — Health check