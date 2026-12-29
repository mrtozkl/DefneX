"""Real, temporary Vault KV v2 for the managed password rotation drill."""
from contextlib import contextmanager
import json
import os
import re
import secrets
import ssl
import subprocess
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen


@contextmanager
def vault_server(temp):
    if os.environ.get("DEFNEX_TEST_VAULT") != "1":
        yield None
        return
    root = secrets.token_hex(28)
    image = "hashicorp/vault@sha256:268bb80aa9c6d13d65fcfa05c0c268caca068952240a8087291a6ce0b66e3a10"
    cid = subprocess.check_output([
        "docker", "run", "-d", "--pull=never", "--publish", "127.0.0.1::8200",
        "-e", "VAULT_DEV_ROOT_TOKEN_ID", "-e", "SKIP_SETCAP=1", image,
        "server", "-dev", "-dev-tls", "-dev-tls-cert-dir=/tmp", "-dev-listen-address=0.0.0.0:8200"
    ], env=dict(os.environ, VAULT_DEV_ROOT_TOKEN_ID=root), timeout=60, text=True).strip()
    assert re.fullmatch("[a-f0-9]{64}", cid)
    try:
        address = subprocess.check_output(["docker", "port", cid, "8200/tcp"], text=True).strip()
        assert re.fullmatch(r"127\.0\.0\.1:[0-9]+", address)
        address = "https://" + address
        ca = temp / "vault-ca.pem"
        for _ in range(40):
            if subprocess.call(["docker", "cp", cid + ":/tmp/vault-ca.pem", str(ca)],
                               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) == 0:
                break
            time.sleep(0.5)
        else:
            raise TimeoutError("Vault CA unavailable")
        tls = ssl.create_default_context(cafile=str(ca))

        def api(path, data=None, token=root):
            req = Request(address + "/v1/" + path, json.dumps(data).encode() if data else None,
                          {"X-Vault-Token": token, "Content-Type": "application/json"})
            with urlopen(req, context=tls, timeout=8) as res:
                if res.status != 204:
                    return json.load(res)

        api("sys/mounts/kv", {"type": "kv", "options": {"version": "2"}})
        path = "kv/data/replication/source"
        policy = 'path "' + path + '" { capabilities = ["read"] }'
        api("sys/policies/acl/source-reader", {"policy": policy})

        class Source:
            url = address
            cert = ca

            @staticmethod
            def publish(user, value):
                api(path, {"data": {"user": user, "password": value}})

            @staticmethod
            def issue():
                token = api("auth/token/create", {"policies": ["source-reader"], "no_default_policy": True,
                                                  "ttl": "10m"})["auth"]["client_token"]
                for other, data in [("kv/data/replication/other", None), (path, {"data": {"bad": True}})]:
                    try:
                        api(other, data, token)
                    except HTTPError as exc:
                        assert exc.code == 403
                    else:
                        raise AssertionError("Unexpected access to Vault")
                return token

            @staticmethod
            def revoke(token):
                api("auth/token/revoke", {"token": token})
                try:
                    api(path, token=token)
                except HTTPError as exc:
                    assert exc.code == 403
                else:
                    raise AssertionError("Revoked credential still works")

        yield Source()
    finally:
        subprocess.run(["docker", "rm", "-fv", cid], check=True, stdout=subprocess.DEVNULL, timeout=45)
