"""Verify MinIO retention, scoped recovery credentials and a real PostgreSQL restore."""
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import secrets
import subprocess as sp
import sys
from tempfile import TemporaryDirectory
import time

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError, SSLError

if not __debug__ or os.getenv("DEFNEX_TEST_METADATA") != "1" or len(sys.argv) != 3:
    sys.exit("Set DEFNEX_TEST_METADATA=1 and supply BINARY DIRECTORY_WITH_MINIO_AND_MC")

folder = Path(sys.argv[2]).resolve(strict=True)
for name, digest in (("minio", "7c5bd8512c6e966455b1d198209358b2d191c77a83ab377c4073281065fb855f"),
                     ("mc", "01f866e9c5f9b87c2b09116fa5d7c06695b106242d829a8bb32990c00312e891")):
    assert sha256((folder / name).read_bytes()).hexdigest() == digest
bucket = "dr-" + secrets.token_hex(12)
env = {k: v for k, v in os.environ.items() if not k.startswith(("AWS_", "DEFNEX_", "MINIO_"))}
users = {role: (secrets.token_hex(10), secrets.token_hex(24)) for role in ("root", "writer", "reader")}


def docker(*args, extra=None):
    return sp.check_output(["docker", *args], text=True, env={**env, **(extra or {})}, timeout=75).strip()


def check_status(status, method, **kwargs):
    try:
        method(**kwargs)
    except ClientError as exc:
        assert exc.response["ResponseMetadata"]["HTTPStatusCode"] == status
        if status == 400:
            assert exc.response["Error"]["Code"] == "InvalidRequest"
            assert "WORM protected" in exc.response["Error"]["Message"]
    else:
        raise AssertionError(f"Expected HTTP {status} from {method.__name__}")


def exercise(cid, tls):
    endpoint = docker("port", cid, "9443/tcp")
    assert re.fullmatch(r"127\.0\.0\.1:\d+", endpoint)
    ca = str(tls / "public.crt")

    def s3(name, trust=ca):
        return boto3.client("s3", endpoint_url="https://" + endpoint, verify=trust,
                            aws_access_key_id=users[name][0], aws_secret_access_key=users[name][1],
                            region_name="us-east-1", config=Config(retries={"max_attempts": 0},
                            signature_version="s3v4", s3={"addressing_style": "path"}))

    for _ in range(45):
        try:
            docker("exec", cid, "sh", "-ec", '''/work/mc alias set local https://127.0.0.1:9443 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null 2>&1''')
            break
        except sp.CalledProcessError:
            time.sleep(1)
    else:
        raise RuntimeError("MinIO unavailable")
    root, writer, reader = s3("root"), s3("writer"), s3("reader")
    root.create_bucket(Bucket=bucket, ObjectLockEnabledForBucket=True)
    try:
        s3("root", True).head_bucket(Bucket=bucket)
    except SSLError:
        pass
    else:
        raise AssertionError("Untrusted certificate accepted")
    for role in ("writer", "reader"):
        actions = ["s3:GetObject"] + (["s3:PutObject"] if role == "writer" else [])
        policy = {"Version": "2012-10-17", "Statement": [
            {"Effect": "Allow", "Action": actions, "Resource": [f"arn:aws:s3:::{bucket}/defnex/backups/*"]}]}
        (tls / (role + ".json")).write_text(json.dumps(policy))
        docker("exec", "-e", "USER_ID", "-e", "PASS", "-e", "ROLE", cid, "sh", "-ec", """
            cd /work
            ./mc admin user add local "$USER_ID" "$PASS" >/dev/null
            ./mc admin policy create local "$ROLE" "/tls/$ROLE.json" >/dev/null
            ./mc admin policy attach local "$ROLE" --user "$USER_ID" >/dev/null
        """, extra=dict(USER_ID=users[role][0], PASS=users[role][1], ROLE=role))
    key = dict(Bucket=bucket, Key="defnex/backups/probe")
    check_status(403, reader.put_object, **key, Body=b"forbidden")
    check_status(403, writer.put_object, Bucket=bucket, Key="elsewhere", Body=b"forbidden")
    writer.put_object(**key, Body=b"original", IfNoneMatch="*")
    check_status(412, writer.put_object, **key, Body=b"changed", IfNoneMatch="*")
    assert reader.get_object(**key)["Body"].read() == b"original"
    check_status(403, writer.delete_object, **key)
    print("Untrusted CA denied, read/write scopes, delete denial and If-None-Match passed")

    # Short, real expiry on a synthetic version. No retention bypass or clock changes.
    expires = datetime.now(timezone.utc) + timedelta(seconds=14)
    version = root.put_object(**key, Body=b"locked", ObjectLockMode="COMPLIANCE",
                              ObjectLockRetainUntilDate=expires)["VersionId"]
    locked = dict(key, VersionId=version)
    check_status(400, root.delete_object, **locked)
    root.put_object_legal_hold(**locked, LegalHold={"Status": "ON"})
    root.put_object_lock_configuration(Bucket=bucket, ObjectLockConfiguration={
        "ObjectLockEnabled": "Enabled", "Rule": {"DefaultRetention": {"Mode": "COMPLIANCE", "Days": 1}}})
    dr = dict(env, DEFNEX_TEST_METADATA="1", DEFNEX_TEST_MINIO="1", DEFNEX_TEST_S3_ENDPOINT=endpoint,
              DEFNEX_TEST_CA=ca, DEFNEX_TEST_BUCKET=bucket, DEFNEX_TEST_WRITER=users["writer"][0],
              DEFNEX_TEST_WRITER_SECRET=users["writer"][1], DEFNEX_TEST_READER=users["reader"][0],
              DEFNEX_TEST_READER_SECRET=users["reader"][1])
    if "DEFNEX_PG_BIN" in os.environ:
        dr["DEFNEX_PG_BIN"] = os.environ["DEFNEX_PG_BIN"]
    sp.run([sys.executable, "-B", str(Path(__file__).with_name("check-disaster-recovery.py")),
            sys.argv[1]], check=True, timeout=300, env=dr)
    versions = root.list_object_versions(Bucket=bucket, Prefix="defnex/backups/")["Versions"]
    backups = [o for o in versions if o["Key"] != key["Key"]]
    assert len(backups) >= 2
    for obj in backups:
        ref = dict(Bucket=bucket, Key=obj["Key"], VersionId=obj["VersionId"])
        assert root.get_object_retention(**ref)["Retention"]["Mode"] == "COMPLIANCE"
        check_status(400, root.delete_object, **ref)
    time.sleep(max(0, (expires - datetime.now(timezone.utc)).total_seconds()) + 1)
    check_status(400, root.delete_object, **locked)
    root.put_object_legal_hold(**locked, LegalHold={"Status": "OFF"})
    root.delete_object(**locked)
    check_status(404, root.head_object, **locked)
    print(f"Locked {len(backups)} backup objects. Expiry, legal hold and version disposal passed")


with TemporaryDirectory() as temp:
    tls = Path(temp)
    sp.run([os.getenv("DEFNEX_TEST_OPENSSL", "openssl"), "req", "-newkey", "rsa:2048", "-nodes",
            "-x509", "-days", "1", "-subj", "/CN=fixture", "-addext", "subjectAltName=IP:127.0.0.1",
            "-keyout", "private.key", "-out", "public.crt"], cwd=temp, capture_output=True, check=True)
    opts = dict(MINIO_ROOT_USER=users["root"][0], MINIO_ROOT_PASSWORD=users["root"][1])
    cid = docker("run", "-d", "--pull=never", "--cap-drop=ALL", "--security-opt=no-new-privileges",
                 "--read-only", "--tmpfs", "/work:exec,size=512m", "--tmpfs", "/tmp:size=32m",
                 "-p", "127.0.0.1::9443", "-e", "HOME=/work", "-e", "MINIO_BROWSER=off",
                 "-e", "MINIO_ROOT_USER", "-e", "MINIO_ROOT_PASSWORD",
                 "-v", f"{folder / 'minio'}:/server:ro", "-v", f"{folder / 'mc'}:/client:ro",
                 "-v", f"{tls.resolve()}:/tls:ro", "--entrypoint", "sh", "postgres:16-alpine", "-ec",
                 """mkdir -p /work/.mc/certs/CAs /work/data /work/certs
cp /tls/private.key /tls/public.crt /work/certs/
cp /tls/public.crt /work/.mc/certs/CAs/test.crt
cp /server /work/minio
cp /client /work/mc
chmod 700 /work/minio /work/mc
exec /work/minio server /work/data --certs-dir /work/certs --address :9443""", extra=opts)
    assert re.fullmatch(r"[0-9a-f]{64}", cid)
    try:
        exercise(cid, tls)
    finally:
        docker("rm", "-fv", cid)
