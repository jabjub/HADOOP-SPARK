from fastapi import FastAPI
from pydantic import BaseModel
import datetime

# Initialize the FastAPI application
app = FastAPI(title="Cloud Computing Analytics API")

# Define the structure of the data the client must send us
class JobRequest(BaseModel):
    job_type: str  # Will be 'hadoop' or 'spark'
    dataset: str   # The name of the file to process
    reducers: int  # Number of reducers to use

# Endpoint 1: A simple welcome message to verify the server is alive
@app.get("/")
def read_root():
    return {"message": "Welcome to the Cloud Computing Project REST API"}

# Endpoint 2: Submit a job to the cluster
@app.post("/api/jobs/submit")
def submit_job(request: JobRequest):
    # In a later step, we will replace this print statement with 
    # the actual subprocess code to trigger Hadoop/Spark via terminal.
    print(f"Received request to start {request.job_type} job on {request.dataset}")
    
    # Generate a fake Job ID for now
    fake_job_id = f"job_{request.job_type}_{datetime.datetime.now().strftime('%M%S')}"
    
    return {
        "status": "Job successfully submitted to cluster",
        "job_id": fake_job_id,
        "parameters_received": request
    }

# Endpoint 3: Retrieve results
@app.get("/api/jobs/results")
def get_results(job_id: str):
    # Later, this will read the output from HDFS
    return {
        "job_id": job_id,
        "status": "COMPLETED",
        "top_words": ["the", "and", "cloud", "computing"]
    }