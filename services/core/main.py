import os
import json
import logging
from typing import List, Optional
from fastapi import FastAPI, HTTPException, UploadFile, File
from pydantic import BaseModel
import psycopg2
from psycopg2.extras import RealDictCursor
from minio import Minio
from dotenv import load_dotenv

load_dotenv()

# Configuration
PG_HOST = os.getenv('PG_HOST', 'localhost')
PG_PORT = os.getenv('PG_PORT', '5432')
PG_DB = os.getenv('PG_DB', 'aiot_metadata')
PG_USER = os.getenv('PG_USER', 'aiot_user')
PG_PASSWORD = os.getenv('PG_PASSWORD', 'aiot_password')

MINIO_ENDPOINT = os.getenv('MINIO_ENDPOINT', 'localhost:9000')
MINIO_ACCESS_KEY = os.getenv('MINIO_ROOT_USER', 'aiot_admin')
MINIO_SECRET_KEY = os.getenv('MINIO_ROOT_PASSWORD', 'aiot_password')
MINIO_BUCKET = "aiot-files"

app = FastAPI(title="AIoT Core API")

# Setup MinIO
minio_client = Minio(
    MINIO_ENDPOINT,
    access_key=MINIO_ACCESS_KEY,
    secret_key=MINIO_SECRET_KEY,
    secure=False
)

# Ensure bucket exists
if not minio_client.bucket_exists(MINIO_BUCKET):
    minio_client.make_bucket(MINIO_BUCKET)

def get_db_connection():
    conn = psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD
    )
    return conn

class Device(BaseModel):
    device_id: str
    name: str
    type: str
    metadata: Optional[dict] = {}

@app.get("/")
def read_root():
    return {"status": "online", "service": "Core API"}

@app.get("/devices", response_model=List[Device])
def list_devices():
    conn = get_db_connection()
    cursor = conn.cursor(cursor_factory=RealDictCursor)
    try:
        cursor.execute("SELECT device_id, name, type, metadata FROM devices")
        devices = cursor.fetchall()
        return devices
    finally:
        conn.close()

@app.post("/devices", response_model=Device)
def create_device(device: Device):
    conn = get_db_connection()
    cursor = conn.cursor()
    try:
        cursor.execute(
            "INSERT INTO devices (device_id, name, type, metadata) VALUES (%s, %s, %s, %s) RETURNING device_id",
            (device.device_id, device.name, device.type, json.dumps(device.metadata))
        )
        conn.commit()
        return device
    except psycopg2.errors.UniqueViolation:
        conn.rollback()
        raise HTTPException(status_code=400, detail="Device already exists")
    finally:
        conn.close()

@app.post("/upload")
def upload_file(file: UploadFile = File(...)):
    try:
        # Upload to MinIO
        minio_client.put_object(
            MINIO_BUCKET,
            file.filename,
            file.file,
            length=-1,
            part_size=10*1024*1024
        )
        return {"filename": file.filename, "url": f"http://{MINIO_ENDPOINT}/{MINIO_BUCKET}/{file.filename}"}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
