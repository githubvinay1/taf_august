# This code first determines the project’s root directory by going three levels up from
# the current file location, then creates a report folder inside it if it doesn’t already exist. It generates a
# unique timestamp using the current date and time, which is used to create a report file name so every run has
# a separate file. The write_output function then opens this file in append mode (creating it if it doesn’t exist)
# and writes validation results into it, including the validation type, status (PASS/FAIL), and details. Overall,
# the flow is: identify project path → create report folder → generate timestamp-based file → write test results
# into that file whenever the function is called.
import datetime
import os

#ithe apan currunt file pasun main project folder paryant gelo then tith apa report navacha folder create kela
project_path =  os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))#this is used for this folder path
print("Project Path:", project_path)
report_dir = os.path.join(project_path,'report')# then it create a report folder in project
print("Report Dir:", report_dir)
os.makedirs(report_dir, exist_ok=True)#True means agar dolder already exist hai to vapas create nai karega
#
timestamp = datetime.datetime.now().strftime("%d%m%Y%H%M%S")#to take currunt timestamp

report_filename = os.path.join(report_dir, f"report_{timestamp}.txt") # this will create a report and name with currunt timestamp
print(report_filename)


def write_output(validation_type, status, details):
    with open(report_filename, "a") as report:# in the report file we append("a") report_filename
        report.write(f"{validation_type}: {status} Details: {details}\n ")#this data we will see in report