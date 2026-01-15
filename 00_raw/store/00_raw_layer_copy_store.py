
import shutil
from datetime import date

def fetch_csv_from_sftp(remote_path, table_name):
    today_str = date.today().strftime("%Y%m%d")
    target_path = f"Files/raw_data/daily/{table_name}_{today_str}.csv"
    shutil.copyfile(remote_path, target_path)

fetch_csv_from_sftp("/mnt/sftp/hana/t001w.csv", "t001w")
fetch_csv_from_sftp("/mnt/sftp/hana/t001k.csv", "t001k")
fetch_csv_from_sftp("/mnt/sftp/hana/t001.csv",  "t001")
fetch_csv_from_sftp("/mnt/sftp/hana/t005t.csv", "t005t")
