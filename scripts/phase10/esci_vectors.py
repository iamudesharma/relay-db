"""Extract the pinned public ESCI vectors in bounded batches, with a separate holdout."""
import argparse
import hashlib
import json
from pathlib import Path
import numpy as np
import pyarrow.parquet as pq

DATASET = "https://huggingface.co/datasets/Qdrant/esci-products-multilingual-e5-small-embeddings"
REVISION = "5bbbfa8bef61f9e3603205bb0ef2916e78ff1aa7"

def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()

def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("directory", type=Path)
    p.add_argument("manifest", type=Path)
    args = p.parse_args()
    source = args.directory / "products.parquet"
    corpus = args.directory / "esci-products.f32"
    queries = args.directory / "esci-heldout.f32"
    product_ids = args.directory / "esci-product-ids.txt"
    parquet = pq.ParquetFile(source)
    train_end = parquet.metadata.num_rows - 128
    offset = 0
    with corpus.open("xb") as out, queries.open("xb") as heldout, product_ids.open("x") as ids:
        for batch in parquet.iter_batches(batch_size=128, columns=["product_id", "vector"]):
            arr = np.asarray(batch.column("vector").values).astype("<f4", copy=False).reshape(-1, 384)
            assert np.isfinite(arr).all()
            remaining = max(0, min(len(arr), train_end - offset))
            out.write(arr[:remaining].tobytes())
            heldout.write(arr[remaining:].tobytes())
            for pid in batch.column("product_id").to_pylist()[:remaining]:
                print(pid,file=ids)
            offset += len(arr)
    with args.manifest.open("x") as f:
        print(json.dumps(dict(dataset=DATASET,revision=REVISION,license="Apache-2.0 on dataset card",
            model="intfloat/multilingual-e5-small", dim=384, train_rows=train_end, holdout_rows=128,
            train="ordered first 164772 corpus rows", holdout="final 128 disjoint corpus rows",
            input_sha256=digest(source),ground_truth="exact cosine on the tested train prefix",
            files={p.name:digest(p) for p in (corpus,queries,product_ids)}),indent=2),file=f)

if __name__=="__main__":
    main()
