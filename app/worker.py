import hashlib
import json
import logging
import time
import uuid

from .config import settings
from .db import connect, init_db, money
from .storage import copy_object, get_bytes, put_bytes

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("backup-worker")

def generate_one_receipt():
    with connect() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT f.file_id,t.* FROM files f JOIN transfers t ON t.transfer_id=f.transfer_id "
            "WHERE f.original_key IS NULL AND f.run_id=%s ORDER BY f.created_at LIMIT 1",
            (settings.run_id,),
        )
        row = cur.fetchone()
        if not row:
            return False
        cur.execute("SELECT account_id,direction,amount FROM ledger_entries "
                    "WHERE transfer_id=%s ORDER BY direction",
                    (row["transfer_id"],))
        entries = [{"account_id": str(e["account_id"]), "direction": e["direction"],
                    "amount": money(e["amount"])} for e in cur.fetchall()]
        receipt = {
            "run_id": row["run_id"], "transfer_id": str(row["transfer_id"]),
            "from_account": str(row["from_account"]), "to_account": str(row["to_account"]),
            "amount": money(row["amount"]), "ledger": entries,
        }
        data = json.dumps(receipt, sort_keys=True, indent=2).encode()
        key = f"originals/{settings.run_id}/receipts/{row['transfer_id']}.json"
        digest = put_bytes(key, data)
        cur.execute(
            "UPDATE files SET original_key=%s,sha256=%s,size_bytes=%s,"
            "status='UPLOADED',updated_at=now() "
            "WHERE file_id=%s AND original_key IS NULL",
            (key, digest, len(data), row["file_id"]),
        )
        cur.execute("INSERT INTO backup_jobs(job_id,file_id,status) "
                    "VALUES (%s,%s,'PENDING') ON CONFLICT(file_id) DO NOTHING",
                    (uuid.uuid4(), row["file_id"]))
        cur.execute("UPDATE transfers SET status='RECEIPT_READY' "
                    "WHERE transfer_id=%s", (row["transfer_id"],))
        conn.commit()
        log.info("receipt generated transfer=%s sha256=%s", row["transfer_id"], digest)
        return True

def claim_job():
    with connect() as conn, conn.cursor() as cur:
        cur.execute(
            "WITH candidate AS ("
            " SELECT job_id FROM backup_jobs WHERE status='PENDING' "
            " OR (status='RUNNING' AND lease_until < now()) ORDER BY created_at LIMIT 1"
            ") UPDATE backup_jobs j SET status='RUNNING',worker_id=%s,"
            " lease_until=now()+(%s || ' seconds')::interval,attempts=j.attempts+1,updated_at=now() "
            " FROM candidate c WHERE j.job_id=c.job_id "
            " AND (j.status='PENDING' OR (j.status='RUNNING' AND j.lease_until<now())) "
            " RETURNING j.job_id,j.file_id,j.attempts",
            (settings.worker_id, settings.lease_seconds),
        )
        row = cur.fetchone()
        conn.commit()
        return row

def fail_job(job_id, message):
    with connect() as conn, conn.cursor() as cur:
        cur.execute(
            "UPDATE backup_jobs SET status=CASE WHEN attempts<3 THEN 'PENDING' ELSE 'FAILED' END,"
            " last_error=%s,worker_id=NULL,lease_until=NULL,updated_at=now() "
            " WHERE job_id=%s AND worker_id=%s AND status='RUNNING'",
            (message[:1000], job_id, settings.worker_id),
        )
        conn.commit()
    log.error("job failed job=%s error=%s", job_id, message)

def process_job(job):
    try:
        with connect() as conn, conn.cursor() as cur:
            cur.execute("SELECT * FROM files WHERE file_id=%s", (job["file_id"],))
            row = cur.fetchone()
        if not row or not row["original_key"]:
            raise ValueError("Original object is not ready")
        original = get_bytes(row["original_key"])
        if hashlib.sha256(original).hexdigest() != row["sha256"]:
            raise ValueError("Original checksum differs from catalogue")
        if settings.worker_delay_seconds:
            time.sleep(settings.worker_delay_seconds)
        backup_key = f"backups/{row['run_id']}/{row['file_id']}/{row['original_name']}"
        copy_object(row["original_key"], backup_key)
        backup = get_bytes(backup_key)
        if hashlib.sha256(backup).hexdigest() != row["sha256"]:
            raise ValueError("Backup checksum differs from catalogue")
        with connect() as conn, conn.cursor() as cur:
            cur.execute(
                "UPDATE backup_jobs SET status='VERIFIED',last_error=NULL,"
                "lease_until=NULL,updated_at=now() "
                " WHERE job_id=%s AND worker_id=%s AND status='RUNNING'",
                (job["job_id"], settings.worker_id),
            )
            if cur.rowcount != 1:
                conn.rollback()
                log.warning("completion ignored because another worker owns job=%s", job["job_id"])
                return
            cur.execute("UPDATE files SET backup_key=%s,status='BACKED_UP',"
                        "updated_at=now() WHERE file_id=%s",
                        (backup_key, row["file_id"]))
            conn.commit()
        log.info("backup verified file=%s attempts=%s", row["file_id"], job["attempts"])
    except Exception as exc:
        fail_job(job["job_id"], f"{type(exc).__name__}: {exc}")

def run():
    init_db()
    log.info("starting worker=%s run=%s", settings.worker_id, settings.run_id)
    while True:
        try:
            if generate_one_receipt():
                continue
            job = claim_job()
            if job:
                process_job(job)
            else:
                time.sleep(2)
        except Exception as exc:
            log.exception("worker loop error: %s", exc)
            time.sleep(3)

if __name__ == "__main__":
    run()
