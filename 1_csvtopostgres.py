import os
import sys
import glob
import csv
from datetime import datetime
from pathlib import Path

# Try PostgreSQL drivers in order of preference
try:
    import pg8000.dbapi as postgres_driver
    DRIVER_TYPE = 'pg8000'
except ImportError:
    try:
        import psycopg2 as postgres_driver
        DRIVER_TYPE = 'psycopg2'
    except ImportError:
        try:
            import psycopg as postgres_driver
            DRIVER_TYPE = 'psycopg'
        except ImportError:
            print("Error: No PostgreSQL driver found. Please install 'pg8000' or 'psycopg2-binary'.")
            sys.exit(1)

# Database Configuration
DB_CONFIG = {
    'host': '192.168.50.115',
    'port': 5432,
    'user': 'postgres',
    'passwords': ['progres05', 'postgres05'],  # Primary password from prompt, fallback if needed
    'database': 'postgres'
}
DB_SCHEMA = 'transmission'
DB_TABLE = 'poi'

def parse_filename_metadata(filename: str):
    """
    Extract region and vendor from filename.
    Example: 'nt700_report_NER_ZTE.csv' -> region='NER', vendor='ZTE'
    """
    stem = Path(filename).stem
    parts = stem.split('_')
    
    region = 'UNKNOWN'
    vendor = 'UNKNOWN'
    
    if len(parts) >= 2:
        region = parts[-2]
        vendor = parts[-1]
    elif len(parts) == 1:
        region = parts[0]
        
    return region, vendor

def get_table_columns(cursor):
    """
    Fetch column names of target table transmission.poi from database.
    """
    query = """
        SELECT column_name 
        FROM information_schema.columns 
        WHERE table_schema = %s AND table_name = %s
        ORDER BY ordinal_position;
    """
    cursor.execute(query, (DB_SCHEMA, DB_TABLE))
    rows = cursor.fetchall()
    return [r[0] for r in rows]

def build_header_map(raw_headers, db_columns):
    """
    Map raw CSV headers to actual DB column names.
    Handles column name variations (e.g. outbound_rate vs outbound_rate(bps) vs outbound_bps).
    """
    db_cols_lower = {col.lower(): col for col in db_columns}
    
    # Common header aliases mapped to standard field concept
    alias_map = {
        'date': 'date',
        'datetime': 'date',
        'date_time': 'date',
        
        'peaktime': 'peak_time' if 'peak_time' in db_cols_lower else 'peaktime',
        'peak_time': 'peak_time' if 'peak_time' in db_cols_lower else 'peaktime',
        'peak time': 'peak_time' if 'peak_time' in db_cols_lower else 'peaktime',
        
        'hostname': 'hostname',
        'host_name': 'hostname',
        'host name': 'hostname',
        
        'port': 'port',
        'port_name': 'port',
        'port name': 'port',
        
        'inbound_rate': 'inbound_rate' if 'inbound_rate' in db_cols_lower else 'inbound_bps',
        'inbound_rate(bps)': 'inbound_rate' if 'inbound_rate' in db_cols_lower else 'inbound_bps',
        'inbound_rate (bps)': 'inbound_rate' if 'inbound_rate' in db_cols_lower else 'inbound_bps',
        'inbound_bps': 'inbound_rate' if 'inbound_rate' in db_cols_lower else 'inbound_bps',
        'inbound rate': 'inbound_rate' if 'inbound_rate' in db_cols_lower else 'inbound_bps',
        
        'outbound_rate': 'outbound_rate' if 'outbound_rate' in db_cols_lower else 'outbound_bps',
        'outbound_rate(bps)': 'outbound_rate' if 'outbound_rate' in db_cols_lower else 'outbound_bps',
        'outbound_rate (bps)': 'outbound_rate' if 'outbound_rate' in db_cols_lower else 'outbound_bps',
        'outbound_bps': 'outbound_rate' if 'outbound_rate' in db_cols_lower else 'outbound_bps',
        'outbound rate': 'outbound_rate' if 'outbound_rate' in db_cols_lower else 'outbound_bps',
        
        'port_description': 'port_description',
        'port description': 'port_description',
        
        'sub_interface': 'sub_interface',
        'sub interface': 'sub_interface',
        
        'region': 'region',
        'vendor': 'vendor',
        'folder_month': 'folder_month',
        'month': 'folder_month'
    }
    
    mapping = {}
    for i, raw_h in enumerate(raw_headers):
        clean_h = raw_h.strip().lower()
        target = alias_map.get(clean_h, clean_h)
        if target in db_cols_lower:
            mapping[i] = db_cols_lower[target]
            
    return mapping

def read_csv_file(file_path: str, region: str, vendor: str, folder_month: str, db_columns: list):
    """
    Reads CSV file, normalizes header columns, handles missing/extra columns, 
    and attaches region, vendor, and folder_month metadata.
    """
    encodings = ['utf-8-sig', 'utf-8', 'tis-620', 'cp874', 'latin-1']
    file_content = None
    
    for enc in encodings:
        try:
            with open(file_path, 'r', encoding=enc) as f:
                file_content = f.readlines()
                break
        except (UnicodeDecodeError, Exception):
            continue
            
    if not file_content:
        print(f"  [ERROR] Unable to read file: {file_path}")
        return []

    non_empty_lines = [line for line in file_content if line.strip()]
    if not non_empty_lines:
        print(f"  [WARNING] File is empty: {file_path}")
        return []

    sample = non_empty_lines[0]
    delimiter = ';' if sample.count(';') > sample.count(',') else ','
    
    reader = csv.reader(non_empty_lines, delimiter=delimiter)
    try:
        raw_headers = next(reader)
    except StopIteration:
        return []

    header_map = build_header_map(raw_headers, db_columns)
    
    rows_to_insert = []
    
    for row in reader:
        if not row or not any(row):
            continue
            
        row_data = {}
        for idx, val in enumerate(row):
            if idx in header_map:
                col_name = header_map[idx]
                row_data[col_name] = val.strip() if val else None
                
        # Override / attach metadata values from filename and folder
        row_data['region'] = region
        row_data['vendor'] = vendor
        row_data['folder_month'] = folder_month
        
        # Build tuple matching exact order of db_columns
        tuple_record = tuple(row_data.get(col) for col in db_columns)
        rows_to_insert.append(tuple_record)
        
    return rows_to_insert

def connect_db():
    """
    Connect to PostgreSQL database trying configured passwords.
    """
    last_err = None
    for pwd in DB_CONFIG['passwords']:
        try:
            conn = postgres_driver.connect(
                host=DB_CONFIG['host'],
                port=DB_CONFIG['port'],
                user=DB_CONFIG['user'],
                password=pwd,
                database=DB_CONFIG['database']
            )
            return conn
        except Exception as e:
            last_err = e
            
    print(f"[DB ERROR] Connection failed to {DB_CONFIG['host']}:{DB_CONFIG['port']}: {last_err}")
    return None

def process_folder(month_str: str):
    """
    Process all CSV files inside Download/<month_str> folder and store data into PostgreSQL.
    Supports local workspace and server path (/srv/chayon/pgw/poi/code).
    """
    possible_paths = [
        os.path.join("Download", month_str),
        os.path.join("..", "Download", month_str),
        os.path.join("/srv/chayon/pgw/poi", "Download", month_str),
        os.path.join("/srv/chayon/pgw/poi/code", "Download", month_str),
        month_str,
        os.path.join(".", "Download", month_str)
    ]
    
    target_dir = None
    for p in possible_paths:
        if os.path.isdir(p):
            target_dir = p
            break
            
    if not target_dir:
        print(f"[ERROR] Target directory not found for month '{month_str}'.")
        print(f"Checked paths: {possible_paths}")
        return

    csv_files = glob.glob(os.path.join(target_dir, "*.csv")) + glob.glob(os.path.join(target_dir, "*.CSV"))
    # Filter duplicates if any
    csv_files = list(set(csv_files))
    
    if not csv_files:
        print(f"[WARNING] No CSV files found in directory: {target_dir}")
        return

    print(f"Found {len(csv_files)} CSV file(s) in '{target_dir}' for folder_month '{month_str}'")

    conn = connect_db()
    if not conn:
        print("[ERROR] Cannot proceed without database connection.")
        return

    cursor = conn.cursor()
    
    # 1. Fetch DB Columns dynamically
    db_columns = get_table_columns(cursor)
    if not db_columns:
        print(f"[ERROR] Table '{DB_SCHEMA}.{DB_TABLE}' not found or has no columns.")
        conn.close()
        return
        
    print(f"Target DB Columns ({len(db_columns)}): {', '.join(db_columns)}")

    # 2. Clear existing records for this folder_month (idempotent / clean update)
    try:
        delete_query = f"DELETE FROM {DB_SCHEMA}.{DB_TABLE} WHERE folder_month = %s"
        cursor.execute(delete_query, (month_str,))
        conn.commit()
        print(f"Cleared existing records in {DB_SCHEMA}.{DB_TABLE} for folder_month = '{month_str}'")
    except Exception as e:
        conn.rollback()
        print(f"[WARNING] Could not clear existing records for month '{month_str}': {e}")

    # 3. Construct Insert Query dynamically
    col_names_str = ", ".join(db_columns)
    placeholders_str = ", ".join(["%s"] * len(db_columns))
    insert_query = f"INSERT INTO {DB_SCHEMA}.{DB_TABLE} ({col_names_str}) VALUES ({placeholders_str})"

    total_inserted = 0

    for file_path in csv_files:
        filename = os.path.basename(file_path)
        region, vendor = parse_filename_metadata(filename)
        print(f"Processing: {filename} -> Region: {region}, Vendor: {vendor}")
        
        rows = read_csv_file(file_path, region, vendor, month_str, db_columns)
        if not rows:
            print(f"  No valid rows found in {filename}")
            continue

        try:
            cursor.executemany(insert_query, rows)
            conn.commit()
            print(f"  Successfully inserted {len(rows)} row(s) from {filename}")
            total_inserted += len(rows)
        except Exception as e:
            conn.rollback()
            print(f"  [ERROR] Failed to insert data from {filename}: {e}")

    cursor.close()
    conn.close()
    print(f"\n==================================================================")
    print(f"SUCCESS: Total {total_inserted} row(s) stored into {DB_SCHEMA}.{DB_TABLE}")
    print(f"==================================================================")

def main():
    if len(sys.argv) > 1:
        target_month = sys.argv[1].strip()
    else:
        target_month = datetime.now().strftime("%Y-%m")
        
    print(f"Target Year-Month: {target_month}")
    process_folder(target_month)

if __name__ == "__main__":
    main()
