
import shutil
from datetime import date

def fetch_csv_from_sftp(remote_path, table_name):
    today_str = date.today().strftime("%Y%m%d")
    target_path = f"Files/raw_data/daily/{table_name}_{today_str}.csv"
    shutil.copyfile(remote_path, target_path)

fetch_csv_from_sftp("/mnt/sftp/hana/vbak.csv", "vbak")
fetch_csv_from_sftp("/mnt/sftp/hana/vbap.csv", "vbap")
