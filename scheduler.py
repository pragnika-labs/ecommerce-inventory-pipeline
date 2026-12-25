import schedule
import time
import subprocess
import sqlite3
import os
import sys

#Run from the project folder, whatever folder the script was started in
os.chdir(os.path.dirname(os.path.abspath(__file__)))

target_days = 30

def get_current_day():
    db_path = "database/sales.db"

    if not os.path.exists(db_path):
        return 0
    
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()

    try:
        cursor.execute("""
                       SELECT name FROM sqlite_master
                       WHERE type='table' AND name='sales_clean'
                       """)
        
        if not cursor.fetchone():
            return 0
        
        cursor.execute("SELECT MAX(day_number) FROM sales_clean")
        result = cursor.fetchone()[0]

        return result if result is not None else 0

    finally:
        conn.close()

#Runs one simulated day. If a step fails, the scheduler stops instead of retrying forever.
def daily_pipeline():
    current_day = get_current_day()
    if current_day >= target_days:
        print(f"[SCHEDULER] All {target_days} days complete")
        return schedule.clear()
    print()
    print("-"*35)
    print(f"[SCHEDULER] Starting day {current_day + 1} of {target_days}")
    print("-"*35)
    print()

    print("[STEP 1] Running generate_data.py....")
    print()
    result_generate = subprocess.run([sys.executable, "data/generate_data.py"])

    if result_generate.returncode != 0:
        print("[ERROR] generate_data.py failed")
        sys.exit(1)
    
    if not os.path.exists("data/today.csv"):
        print("[ERROR] today.csv not found")
        sys.exit(1)
    
    print("\n[STEP 2] Running etl_pipeline.py...\n")
    result_etl = subprocess.run([sys.executable, "pipeline/etl_pipeline.py"])

    if result_etl.returncode != 0:
        print("[ERROR] etl_pipeline.py failed")
        sys.exit(1)

    new_day = get_current_day()
    if new_day % 5 == 0:
        print(f"\n[SCHEDULER] Day {new_day} - Running analysis...")
        result_analysis = subprocess.run([sys.executable, "pipeline/analysis_report.py"])

        if result_analysis.returncode != 0:
            print("[ERROR] analysis_report.py failed")
            sys.exit(1)
    
    print()
    print(f"[SCHEDULER] Day {new_day} of {target_days} complete")

    if new_day >= target_days:
        print()
        print("-"*30)
        print(f"All {target_days} days complete")
        schedule.clear()
    else:
        remaining = target_days - new_day
        print(f"[SCHEDULER] {remaining} days remaining")
    print()
    print("-"*45 + "x" + "-"*45)


#Schedule setup
schedule.every(5).seconds.do(daily_pipeline)

print()
print("-"*30)
print("PIPELINE SCHEDULER STARTING")
print("-"*30)
print("\n[STARTUP] Running Day 1 immediately...")
print("\n[SCHEDULER] Running automatically every 5 seconds...")
print("[SCHEDULER] Press Ctrl+C to stop\n")
daily_pipeline()


#The job list is cleared after the last day, which ends this loop
while schedule.get_jobs():
    schedule.run_pending()
    time.sleep(1)
