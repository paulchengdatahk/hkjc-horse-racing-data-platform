#!/usr/bin/env python3
"""Upload backup files to GCS with create-only service account.
Stdlib only. JWT signed via openssl. ifGenerationMatch=0 prevents overwrite.
"""
import base64, json, os, subprocess, sys, tempfile, time, urllib.parse, urllib.request

KEY_PATH = os.path.expanduser("~/.hkjc-backup-uploader-key.json")
BUCKET = os.environ.get("BACKUP_BUCKET", "your-backup-bucket")
SCOPE = "https://www.googleapis.com/auth/devstorage.write_only"

def b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()

def get_token() -> str:
    key = json.load(open(KEY_PATH))
    now = int(time.time())
    header = {"alg": "RS256", "typ": "JWT"}
    claim = {"iss": key["client_email"], "scope": SCOPE,
             "aud": "https://oauth2.googleapis.com/token",
             "iat": now, "exp": now + 3600}
    signing_input = f"{b64url(json.dumps(header).encode())}.{b64url(json.dumps(claim).encode())}"
    with tempfile.NamedTemporaryFile("w", delete=False) as f:
        f.write(key["private_key"]); pem = f.name
    os.chmod(pem, 0o600)
    try:
        sig = subprocess.run(["openssl", "dgst", "-sha256", "-sign", pem],
                             input=signing_input.encode(), capture_output=True, check=True).stdout
    finally:
        os.unlink(pem)
    jwt = f"{signing_input}.{b64url(sig)}"
    data = urllib.parse.urlencode({
        "grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer",
        "assertion": jwt}).encode()
    req = urllib.request.Request("https://oauth2.googleapis.com/token", data=data)
    return json.load(urllib.request.urlopen(req))["access_token"]

def upload(token: str, path: str) -> None:
    name = os.path.basename(path)
    url = (f"https://storage.googleapis.com/upload/storage/v1/b/{BUCKET}/o"
           f"?uploadType=media&name={urllib.parse.quote(name)}&ifGenerationMatch=0")
    body = open(path, "rb").read()
    req = urllib.request.Request(url, data=body, method="POST", headers={
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/octet-stream"})
    try:
        resp = json.load(urllib.request.urlopen(req))
        print(f"uploaded {name} {len(body)} bytes generation={resp.get('generation')}")
    except urllib.error.HTTPError as e:
        if e.code == 412:
            print(f"skip {name} already exists")
        else:
            raise

if __name__ == "__main__":
    token = get_token()
    for p in sys.argv[1:]:
        upload(token, p)
