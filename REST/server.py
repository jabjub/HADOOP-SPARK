import paramiko
import datetime
from fastapi import FastAPI
from pydantic import BaseModel

app = FastAPI(title="Cloud Computing Analytics API")

class JobRequest(BaseModel):
    job_type: str
    dataset: str
    reducers: int

# SSH Credentials for the Master Node
SSH_HOST = "10.1.1.5"
SSH_USER = "hadoop"
SSH_PASS = "123"

@app.post("/api/jobs/submit")
def submit_job(request: JobRequest):
    job_id = f"job_{request.job_type}_{datetime.datetime.now().strftime('%H%M%S')}"
    output_dir = f"/output_{job_id}"
    
    if request.job_type == "hadoop":
        # The Chained Job requires a temporary folder for Job 1, and a final folder for Job 2
        job1_dir = f"/tmp/step1_{job_id}"
        # We will hardcode TopN to 20 for the API
        top_n = 20 
        
        # The exact command to trigger the Chained Pipeline using the NEW JAR
        command = f"/opt/hadoop/bin/hadoop jar distributed-nlp-analyzer-1.0-SNAPSHOT.jar it.unipi.hadoop.nlp.ChainedJobDriver {request.dataset} {job1_dir} {output_dir} {top_n}"
        
    elif request.job_type == "spark":
        # The exact command to trigger the PySpark script
        command = f"/opt/spark/bin/spark-submit /home/hadoop/Interstellar_Project/Spark/amazon_reviews_top_words.py --input {request.dataset} --output {output_dir}"
        
    else:
        return {"status": "Error", "error": "Invalid job type. Choose 'hadoop' or 'spark'."}

    try:
        # Connect to the Master Node
        ssh = paramiko.SSHClient()
        ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        ssh.connect(SSH_HOST, username=SSH_USER, password=SSH_PASS)
        
        # Run the command in the background using nohup (Logs saved to /home/hadoop/)
        stdin, stdout, stderr = ssh.exec_command(f"nohup {command} > /home/hadoop/{request.job_type}_job.log 2>&1 &")
        
        return {
            "status": f"{request.job_type.capitalize()} job successfully submitted to cluster via SSH",
            "job_id": job_id,
            "output_directory": output_dir,
            "command_run": command
        }
    except Exception as e:
        return {"status": "Failed to connect to cluster", "error": str(e)}

@app.get("/api/jobs/results")
def get_results(job_id: str):
    # This matches the folder name we created during submit
    output_dir = f"/output_{job_id}"
    
    # Use wildcard part-* to get results (works for both Hadoop's part-r-00000 and Spark's part-00000)
    command = f"/opt/hadoop/bin/hadoop fs -cat {output_dir}/part-* | head -n 40"
    
    try:
        # Open the SSH connection to the Master Node
        ssh = paramiko.SSHClient()
        ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        ssh.connect(SSH_HOST, username=SSH_USER, password=SSH_PASS)
        
        # Run the command and grab the output
        stdin, stdout, stderr = ssh.exec_command(command)
        results_text = stdout.read().decode('utf-8')
        error_text = stderr.read().decode('utf-8')
        
        # If the file isn't there, it might still be running
        if "No such file" in error_text:
            return {"job_id": job_id, "status": "Job is still running or failed. Check logs."}
            
        return {
            "job_id": job_id,
            "status": "Completed successfully",
            "top_words": results_text
        }
    except Exception as e:
        return {"status": "Failed to fetch results", "error": str(e)}
