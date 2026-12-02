"""Run isolated durable vector cases with frozen source and executable verification."""
import argparse
import datetime as dt
import hashlib
import json
from pathlib import Path
import platform
import subprocess

def sha(p):
    with p.open("rb") as f:
        return hashlib.file_digest(f,"sha256").hexdigest()

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("source",type=Path)
    p.add_argument("source_manifest",type=Path)
    p.add_argument("binary",type=Path)
    p.add_argument("data",type=Path)
    p.add_argument("output",type=Path)
    p.add_argument("--count",type=int,default=10000)
    p.add_argument("--backends",nargs="+",choices=["native","sqlite"],default=["sqlite","native"])
    args=p.parse_args()
    source=json.loads(args.source_manifest.read_text())
    for path,value in source["files"].items():
        assert sha(args.source/path)==value,path
    driver=Path("experiments/native-storage/examples/phase10_durable_vectors.rs")
    assert sha(args.source/driver)==sha(driver)
    args.output.mkdir(exist_ok=False)
    fingerprint=sha(args.binary)
    (args.output/"configuration.json").write_text(json.dumps({
        "source_manifest":str(args.source_manifest),"source_archive_sha256":source["archive_sha256"],
        "source_files_verified":len(source["files"]),"driver_sha256":sha(driver),
        "executable_sha256":fingerprint,"host":platform.platform(),"features":"native-shared-wal,native-multimodel",
        "engine":"authenticated embedded tenant API","network":False,"rows":args.count,"dimension":384,
        "release":"cargo build --manifest-path experiments/native-storage/Cargo.toml --example phase10_durable_vectors --release --locked --offline",
        "corpus_sha256":sha(args.data/"esci-products.f32"),"holdout_sha256":sha(args.data/"esci-heldout.f32"),
        "rust":subprocess.check_output(["rustc","-Vv"],text=True)},indent=2)+"\n")
    for name in args.backends:
        command=[str(args.binary),name,str(args.count),str(args.data)]
        begin=dt.datetime.now(dt.timezone.utc)
        with (args.output/(name+".jsonl")).open("x") as out,(args.output/(name+".log")).open("x") as err:
            res=subprocess.run(["/usr/bin/time","-l",*command],stdout=out,stderr=err)
        assert sha(args.binary)==fingerprint
        with (args.output/"outcomes.jsonl").open("a") as out:
            print(json.dumps(dict(backend=name,argv=command,exit_code=res.returncode,
                started=begin.isoformat(),ended=dt.datetime.now(dt.timezone.utc).isoformat())),file=out)
        print(name,res.returncode,flush=True)
    return int(any(json.loads(r)["exit_code"] for r in (args.output/"outcomes.jsonl").read_text().splitlines()))
if __name__=="__main__":
    raise SystemExit(main())
