"""Run serial bounded resident-index cases and keep all results including refusals."""
import argparse
import datetime as dt
import hashlib
import json
import platform
import subprocess
from pathlib import Path

def sha(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f,"sha256").hexdigest()

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("binary",type=Path);p.add_argument("data",type=Path);p.add_argument("output",type=Path)
    args=p.parse_args()
    args.output.mkdir(parents=True,exist_ok=False)
    source=Path("crates/relay-core/src/retrieval_vector")
    origins=[*source.rglob("*.rs"),Path("experiments/native-storage/examples/phase10_vector.rs"),Path(__file__)]
    manifest={"argv":[str(args.binary),str(args.data),str(args.output)],"sha256":sha(args.binary),
      "source":{str(f):sha(f) for f in origins},"host":platform.platform(),"machine":platform.machine(),
      "cpu":subprocess.check_output(["sysctl","-n","machdep.cpu.brand_string"],text=True).strip(),
      "physical_memory":int(subprocess.check_output(["sysctl","-n","hw.memsize"],text=True)),
      "budget_mib":256,"compiler":subprocess.check_output(["rustc","-Vv"],text=True)}
    (args.output/"manifest.json").write_text(json.dumps(manifest,indent=2)+"\n")
    cases=[("esci",10000,384),("synthetic",10000,384),("synthetic",1000000,384),
           ("synthetic",100000,768),("synthetic",100000,1536),("synthetic",100000,3072),
           ("synthetic",1000000,768),("synthetic",1000000,1536),("synthetic",1000000,3072),
           ("synthetic",10000,768),("synthetic",10000,1536),("synthetic",10000,3072),
           ("esci",100000,384),("synthetic",100000,384)]
    for corpus,count,dim in cases:
        name=f"{corpus}-{count}-{dim}"
        command=[str(args.binary),str(count),str(dim),"32" if corpus=="esci" else "16","256"]
        if corpus=="esci": command.extend(map(str,(args.data/"esci-products.f32",args.data/"esci-heldout.f32")))
        start=dt.datetime.now(dt.timezone.utc)
        print(start.isoformat(),name,flush=True)
        with (args.output/(name+".jsonl")).open("x") as raw, (args.output/(name+".stderr")).open("x") as err:
            exitcode=subprocess.run(["/usr/bin/time","-l",*command],stdout=raw,stderr=err).returncode
        row=dict(case=name,command=command,exit_code=exitcode,start=start.isoformat(),end=dt.datetime.now(dt.timezone.utc).isoformat())
        with (args.output/"outcomes.jsonl").open("a") as out:print(json.dumps(row),file=out)
        if exitcode: print("failed",name,exitcode,flush=True)

if __name__=="__main__":main()
