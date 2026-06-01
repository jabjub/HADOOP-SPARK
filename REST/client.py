import requests
import time

# The address where your Docker API is listening
SERVER_URL = "http://localhost:8000"

def submit_analytics_job():
    print("\n--- Submit a New Job ---")
    
    # 1. Gather execution parameters from the user
    job_type = input("Enter job type (hadoop or spark): ").strip().lower()
    if job_type not in ['hadoop', 'spark']:
        print("Invalid choice. Returning to menu.")
        return

    dataset = input("Enter dataset name (e.g., pg100.txt): ").strip()
    reducers = input("Enter number of reducers (e.g., 2): ").strip()

    # 2. Package the parameters into a JSON dictionary
    payload = {
        "job_type": job_type,
        "dataset": dataset,
        "reducers": int(reducers) if reducers.isdigit() else 1
    }
    
    # 3. Send the POST request to the API
    try:
        response = requests.post(f"{SERVER_URL}/api/jobs/submit", json=payload)
        response_data = response.json()
        
        print("\n✅ Server Response:")
        print(f"Status: {response_data.get('status')}")
        
        # Check if there's an error, otherwise print the job ID
        if "error" in response_data:
            print(f"Error Details: {response_data.get('error')}")
        else:
            print(f"Job ID: {response_data.get('job_id')}")
            print(f"Command Triggered: {response_data.get('command_run')}")
        
    except requests.exceptions.ConnectionError:
        print("\n❌ Error: Could not connect to the API. Is your Docker container running?")

def check_results():
    print("\n--- Check Job Results ---")
    job_id = input("Enter the Job ID to check: ").strip()
    
    try:
        # Send a GET request with the job_id as a query parameter
        response = requests.get(f"{SERVER_URL}/api/jobs/results", params={"job_id": job_id})
        response_data = response.json()
        
        print(f"\n📊 Results for {job_id}:")
        print(f"Status: {response_data.get('status')}")
        
        # We use .get() here as well to avoid KeyErrors if 'top_words' isn't in the response yet
        if "top_words" in response_data:
             print(f"Top Words Found: {response_data.get('top_words')}")
        
    except requests.exceptions.ConnectionError:
        print("\n❌ Error: Could not connect to the API.")

# ---------------------------------------------------------
# Main Menu Loop
# ---------------------------------------------------------
while True:
    print("\n" + "="*35)
    print(" ☁️ Cloud Computing Analytics UI ☁️")
    print("="*35)
    print("1. Submit a Job")
    print("2. Check Job Results")
    print("3. Exit")
    
    choice = input("\nSelect an option (1-3): ").strip()
    
    if choice == "1":
        submit_analytics_job()
    elif choice == "2":
        check_results()
    elif choice == "3":
        print("Exiting. Goodbye!")
        break
    else:
        print("Invalid option, please try again.")
    
    time.sleep(1) # Slight pause to keep the terminal readable
