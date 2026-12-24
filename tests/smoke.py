"""Black-box test. All storage, credentials and ports are disposable."""
import json, os, pathlib, random, secrets, subprocess, tempfile, time, urllib.request, urllib.error
from contextlib import contextmanager, ExitStack
import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

@contextmanager
def process(cmd, env=None):
    p = subprocess.Popen(cmd, env=env)
    try:
        yield p
    finally:
        p.terminate()
        try:
            p.wait(8)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait()

def wait(check):
    for _ in range(120):
        try:
            if check():
                return
        except OSError:
            pass
        time.sleep(.2)
    raise AssertionError("condition timed out")

def test():
    admin, port, dav = random.sample(range(16000, 30000), 3)
    url = f"http://127.0.0.1:{dav}/"
    token, secret = secrets.token_hex(18), secrets.token_hex(18)
    def api(path, body=None):
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(f"http://127.0.0.1:{admin}/v1/"+path,
            headers={"Authorization":"Bearer "+token}, data=data,
            method="PUT" if data else "GET")
        with urllib.request.urlopen(req,timeout=4) as res:
            return json.load(res)
    def online(name):
        return api("status")["buckets"].get(name)
    with tempfile.TemporaryDirectory() as d, ExitStack() as stack:
        root = pathlib.Path(d)
        (root/"files/photos").mkdir(parents=True)
        (root/"cloud/backups").mkdir(parents=True)
        config = {"connections":{"disk":{"provider":"local"},"other":{"provider":"webdav","url":url}},
                  "buckets":{"photos":{"connection":"disk","path":"photos"},"backups":{"connection":"other","path":"backups"}}}
        env = dict(os.environ, DATA_DIR=str(root/"state"), LOCAL_ROOT=str(root/"files"),
                   ADMIN_ADDR=f"127.0.0.1:{admin}",S3_ADDR=f"127.0.0.1:{port}",S3_ACCESS_KEY="client",
                   S3_SECRET_KEY=secret,ADMIN_TOKEN=token,PROBE_INTERVAL="2s",WEBDAV_URLS=url,
                   GATEWAY_CONFIG_JSON=json.dumps(config))
        binary = os.environ.get("GATEWAY_BINARY","./s3-drive-gateway")
        gateway = stack.enter_context(process([binary],env))
        s3 = boto3.client("s3",endpoint_url=f"http://127.0.0.1:{port}",region_name="us-east-1",
            aws_access_key_id="client",aws_secret_access_key=secret,
            config=Config(signature_version="s3v4",s3={"addressing_style":"path"}, retries={"max_attempts":0},
                          request_checksum_calculation="when_required",response_checksum_validation="when_required"))
        wait(lambda: online("photos"))
        assert not online("backups")
        try:
            s3.head_bucket(Bucket="backups")
            raise AssertionError("missing 503")
        except ClientError as e:
            assert e.response["ResponseMetadata"]["HTTPStatusCode"] == 503
        obj = dict(Bucket="photos",Key="фото/one + two.jpg")
        s3.put_object(**obj,Body=b"image")
        assert s3.get_object(**obj)["Body"].read()==b"image"
        mp=dict(Bucket="photos",Key="multi")
        upload=s3.create_multipart_upload(**mp)["UploadId"]
        part=s3.upload_part(**mp,UploadId=upload,PartNumber=1,Body=b"part")
        print("PASS degraded startup and signed I/O",flush=True)
        davp=stack.enter_context(process(["rclone","serve","webdav",str(root/"cloud"),"--addr",f"127.0.0.1:{dav}","--config",os.devnull]))
        wait(lambda: online("backups"))
        s3.complete_multipart_upload(**mp,UploadId=upload,MultipartUpload={"Parts":[{"PartNumber":1,"ETag":part["ETag"]}]})
        assert (root/"files/photos/multi").read_bytes()==b"part"
        s3.put_object(Bucket="backups",Key="test",Body=b"verified")
        assert (root/"cloud/backups/test").read_bytes()==b"verified"
        print("PASS reconnection, multipart drain, direct write",flush=True)
        davp.terminate()
        davp.wait(5)
        wait(lambda: not online("backups"))
        assert s3.get_object(**obj)["Body"].read()==b"image"
        config["buckets"].pop("backups")
        api("config",config)
        wait(lambda: online("photos"))
        assert api("config")==config
        assert gateway.poll() is None
        print("PASS disconnection and configuration API")

if __name__=="__main__":
    test()
