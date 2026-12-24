"""Check rollout guards. With a CRD directory, check rendered fields and types too."""
from pathlib import Path
import subprocess
import sys

args = ["helm", "template", "defnex-db", "charts/defnex-postgres",
        "--set", "archive.destination=s3://test-bucket/protected/",
        "--set", "archive.existingSecret=offsite"]
recovery = ["--set", "recovery.source=other-db", "--set-string", "recovery.targetTime=2026-09-01 00:01:23+00"]
live = subprocess.check_output(args, text=True)
clone = subprocess.check_output([*args, *recovery], text=True)
assert "instances: 3" in live and "failoverQuorum: true" in live and "dataDurability: required" in live
assert "podAntiAffinityType: required" in live and "number: 1" in live
assert "isWALArchiver: true" in live and "kind: ScheduledBackup" in live
assert "isWALArchiver" not in clone and "kind: ScheduledBackup" not in clone
assert 'serverName: "other-db"' in clone and "targetTime:" in clone and "initdb:" not in clone
for bad in (["--set", "archive.endpoint=http://plain"], ["--set", "recovery.source=missing"],
            [*recovery, "--set", "recovery.source=defnex-db"], [*recovery, "--is-upgrade"],
            ["--set", "archive.schedule=0 3 * * *"], [*recovery, "--set-string", "recovery.targetTime=now"]):
    assert subprocess.run([*args, *bad], capture_output=True).returncode != 0, bad
app = subprocess.check_output(["helm", "template", "app", "charts/defnex",
    "--set", "metadataPostgres.mode=external", "--set", "metadataPostgres.external.host=defnex-db-rw",
    "--set", "metadataPostgres.existingSecret=defnex-db-app", "--set", "metadataPostgres.external.passwordKey=password",
    "--set", "metadataPostgres.external.caSecret=defnex-db-ca", "--set", "controlPlane.auth.enabled=true",
    "--set", "controlPlane.auth.passwordSecret=console"], text=True)
assert app.count('value: "defnex-db-rw"') == app.count('key: "password"') == app.count('secretName: "defnex-db-ca"') == 2
if len(sys.argv) == 2:
    import yaml

    def validate(data, schema, path):
        if "enum" in schema:
            assert data in schema["enum"], path
        if schema.get("type") == "object":
            assert isinstance(data, dict) and set(schema.get("required", [])) <= data.keys(), path
            if "properties" in schema:
                for key, value in data.items():
                    sub = schema["properties"].get(key, schema.get("additionalProperties"))
                    assert isinstance(sub, dict), (path, key)
                    validate(value, sub, path + "." + key)
        elif schema.get("type") == "array":
            for obj in data:
                validate(obj, schema["items"], path)
        elif "type" in schema:
            assert type(data) is {"string": str, "integer": int, "boolean": bool}[schema["type"]], path

    for resource in yaml.safe_load_all(live + "\n" + clone):
        kind = resource["kind"]
        crd = Path(sys.argv[1], kind.lower() + "s.yaml")
        versions = yaml.safe_load(crd.read_bytes())["spec"]["versions"]
        spec = next(v for v in versions if v["name"] == "v1")["schema"]["openAPIV3Schema"]["properties"]["spec"]
        validate(resource["spec"], spec, kind)
    print("Cluster, ScheduledBackup and ObjectStore CRD field and type checks passed")
print("HA, writer endpoint, PITR and isolated recovery render checks passed")
