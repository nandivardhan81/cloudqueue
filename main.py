import asyncio, sqlite3, uuid, json, io, time, os
from datetime import datetime
from enum import Enum
from fastapi import FastAPI, BackgroundTasks, HTTPException
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
import httpx
from PIL import Image

DB_PATH = "jobs.db"

class JobStatus(str, Enum):
    QUEUED = "queued"
    PROCESSING = "processing"
    DONE = "done"
    FAILED = "failed"

class Job:
    def __init__(self, job_id, task_type, data):
        self.id = job_id
        self.task_type = task_type
        self.data = data
        self.status = JobStatus.QUEUED
        self.result = None
        self.error = None
        self.created_at = datetime.utcnow().isoformat()

    def to_dict(self):
        return {
            "job_id": self.id,
            "task_type": self.task_type,
            "status": self.status,
            "result": self.result,
            "error": self.error,
            "created_at": self.created_at,
        }

class JobManager:
    def __init__(self, db_path):
        self.db_path = db_path
        self._init_db()

    def _init_db(self):
        conn = sqlite3.connect(self.db_path)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS jobs (
                id TEXT PRIMARY KEY,
                task_type TEXT,
                data TEXT,
                status TEXT,
                result TEXT,
                error TEXT,
                created_at TEXT
            )
        """)
        conn.commit()
        conn.close()

    def add_job(self, task_type, data):
        job = Job(str(uuid.uuid4())[:8], task_type, data)
        conn = sqlite3.connect(self.db_path)
        conn.execute(
            "INSERT INTO jobs VALUES (?,?,?,?,?,?,?)",
            (job.id, job.task_type, json.dumps(job.data), job.status, None, None, job.created_at)
        )
        conn.commit()
        conn.close()
        return job

    def update_job(self, job_id, status, result=None, error=None):
        conn = sqlite3.connect(self.db_path)
        conn.execute(
            "UPDATE jobs SET status=?, result=?, error=? WHERE id=?",
            (status, json.dumps(result) if result is not None else None, error, job_id)
        )
        conn.commit()
        conn.close()

    def get_job(self, job_id):
        conn = sqlite3.connect(self.db_path)
        row = conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
        conn.close()
        if not row:
            return None
        return {
            "job_id": row[0], "task_type": row[1], "data": json.loads(row[2]) if row[2] else None,
            "status": row[3], "result": json.loads(row[4]) if row[4] else None,
            "error": row[5], "created_at": row[6],
        }

    def list_jobs(self, limit=50):
        conn = sqlite3.connect(self.db_path)
        rows = conn.execute("SELECT * FROM jobs ORDER BY created_at DESC LIMIT ?", (limit,)).fetchall()
        conn.close()
        return [{
            "job_id": r[0], "task_type": r[1], "status": r[3],
            "result": json.loads(r[4]) if r[4] else None, "created_at": r[6],
        } for r in rows]

manager = JobManager(DB_PATH)
os.makedirs("static/outputs", exist_ok=True)
app = FastAPI(title="CloudQueue")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

class JobRequest(BaseModel):
    type: str
    data: str

# ---------- Async task processors ----------
async def process_fetch_url(url: str):
    async with httpx.AsyncClient(timeout=10, follow_redirects=True) as client:
        resp = await client.get(url)
        text = resp.text
        title = ""
        if "<title>" in text and "</title>" in text:
            title = text.split("<title>")[1].split("</title>")[0].strip()
        word_count = len(text.split())
        return {"title": title, "word_count": word_count, "status_code": resp.status_code}

async def process_resize_image(url: str):
    async with httpx.AsyncClient(timeout=10, follow_redirects=True) as client:
        resp = await client.get(url)
        img = Image.open(io.BytesIO(resp.content)).convert("RGB")
        img.thumbnail((300, 300))
        out_path = f"static/outputs/{uuid.uuid4().hex[:8]}.jpg"
        img.save(out_path, "JPEG", quality=85)
        return {"output_path": f"/{out_path}", "size": img.size}

async def process_thumbnail(url: str):
    async with httpx.AsyncClient(timeout=10, follow_redirects=True) as client:
        resp = await client.get(url)
        img = Image.open(io.BytesIO(resp.content)).convert("RGB")
        img.thumbnail((120, 120))
        out_path = f"static/outputs/thumb_{uuid.uuid4().hex[:8]}.jpg"
        img.save(out_path, "JPEG", quality=80)
        return {"output_path": f"/{out_path}", "size": img.size}

TASKS = {
    "fetch_url": process_fetch_url,
    "resize_image": process_resize_image,
    "thumbnail": process_thumbnail,
}

async def run_job(job_id: str, task_type: str, data: str):
    manager.update_job(job_id, JobStatus.PROCESSING)
    await asyncio.sleep(0.8)  # simulate queue latency so status transitions are visible
    try:
        handler = TASKS.get(task_type)
        if not handler:
            raise ValueError(f"Unknown task type: {task_type}")
        result = await handler(data)
        manager.update_job(job_id, JobStatus.DONE, result=result)
    except Exception as e:
        manager.update_job(job_id, JobStatus.FAILED, error=str(e))

# ---------- Endpoints ----------
@app.post("/jobs")
async def create_job(req: JobRequest, background_tasks: BackgroundTasks):
    job = manager.add_job(req.type, req.data)
    background_tasks.add_task(run_job, job.id, req.type, req.data)
    return {"job_id": job.id, "status": job.status}

@app.get("/jobs/{job_id}")
async def get_job(job_id: str):
    job = manager.get_job(job_id)
    if not job:
        raise HTTPException(404, "Job not found")
    return job

@app.get("/jobs")
async def list_jobs():
    return manager.list_jobs()

app.mount("/static", StaticFiles(directory="static"), name="static")

@app.get("/")
async def root():
    return FileResponse("static/index.html")
