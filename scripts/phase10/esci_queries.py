"""Materialize the preregistered public ESCI subset and encode its queries outside RelayDB."""
import argparse
import hashlib
import json
from pathlib import Path
import time

import numpy as np
import onnxruntime as ort
import pyarrow.parquet as pq
from tokenizers import Tokenizer

REVISION='614241f622f53c4eeff9890bdc4f31cfecc418b3'
PREFIX='phase10-shopping-2026-v1/'
PROTOCOL=Path('docs/benchmarks/phase10-vector-fulltext/shopping/protocol.json')


def sha(p):
    with p.open('rb') as inp:
        return hashlib.file_digest(inp,'sha256').hexdigest()


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('parquets',type=Path)
    p.add_argument('model',type=Path)
    p.add_argument('tokenizer',type=Path)
    p.add_argument('output',type=Path)
    p.add_argument('manifest',type=Path)
    a=p.parse_args()
    a.output.mkdir(parents=True,exist_ok=False)
    products=a.parquets/'products.parquet'
    judgments=a.parquets/'judgments.parquet'
    groups=sorted(pq.read_table(judgments).to_pylist(),key=lambda r:hashlib.sha256((PREFIX+str(r['query_id'])).encode()).digest())[:64]
    ids={j['product_id'] for group in groups for j in group['judgments']}
    selected=set()
    sanity=[]
    with (a.output/'products.jsonl').open('x') as out:
        for batch in pq.ParquetFile(products).iter_batches(columns=['product_id','title','text','vector'],batch_size=256):
            for item in batch.to_pylist():
                if item['product_id'] not in ids:
                    if len(sanity)<4: sanity.append(item)
                    continue
                if item['product_id'] in selected: raise ValueError('duplicate selected published product')
                selected.add(item['product_id'])
                del item['text']
                print(json.dumps(item,separators=(',',':')),file=out)
    assert ids==selected
    options=ort.SessionOptions()
    options.intra_op_num_threads=1
    options.inter_op_num_threads=1
    start=time.perf_counter_ns()
    sess=ort.InferenceSession(str(a.model),sess_options=options,providers=['CPUExecutionProvider'])
    tokenizer=Tokenizer.from_file(str(a.tokenizer))
    tokenizer.enable_truncation(max_length=512)
    tokenizer.enable_padding(pad_id=tokenizer.token_to_id('<pad>'),pad_token='<pad>')
    def encode(strings):
        enc=tokenizer.encode_batch(strings)
        masks=np.array([v.attention_mask for v in enc],dtype=np.int64)
        inputs={'input_ids':np.array([v.ids for v in enc],dtype=np.int64),'attention_mask':masks,
                'token_type_ids':np.zeros(masks.shape,dtype=np.int64)}
        z=sess.run(None,{x.name:inputs[x.name] for x in sess.get_inputs()})[0]
        assert z.shape==(len(strings),masks.shape[1],384)
        # Reference model recipe: attention-masked mean pooling, followed by L2 normalization.
        z=(z*masks[:,:,None].astype(np.float32)).sum(axis=1)/masks.sum(axis=1,keepdims=True).astype(np.float32)
        return (z/np.linalg.norm(z,axis=1,keepdims=True)).astype('<f4')
    with (a.output/'queries.jsonl').open('x') as out:
        for i in range(0,len(groups),8):
            rows=groups[i:i+8]
            encoded=encode(['query: '+r['query'] for r in rows])
            for row,v in zip(rows,encoded,strict=True):
                print(json.dumps({**row,'embedding':v.tolist()},separators=(',',':')),file=out)
    encoding_ns=time.perf_counter_ns()-start
    published=np.asarray([r['vector'] for r in sanity],np.float32)
    published/=np.linalg.norm(published,axis=1,keepdims=True)
    check={}
    for prefix in ['', 'passage: ']:
        ours=encode([prefix+r['text'] for r in sanity])
        check[prefix]=(ours*published).sum(axis=1).tolist()
    manifest={'products':len(ids),'judged_groups':len(groups),'judgments':sum(len(g['judgments']) for g in groups),
              'query_ids':[r['query_id'] for r in groups],
              'only_products_within_subset':True,'selection':PREFIX,'official_model_revision':REVISION,
              'encoder':{'onnxruntime':ort.__version__,'providers':sess.get_providers(),'cpu_threads':1,'query_prefix':'query: ',
                         'runtime_plus_query_encoding_ns':encoding_ns,'output_384f32':True},
              'input_sha256':{str(p):sha(p) for p in [products,judgments,a.model,a.tokenizer,PROTOCOL,Path(__file__)]},
              'prepared_sha256':{p.name:sha(p) for p in sorted(a.output.glob('*.jsonl'))},
              'four_unjudged_source_vector_control':{'ids':[r['product_id'] for r in sanity],'cosine_recomputed_text':check},
              'publisher_dataset_revision':'5bbbfa8bef61f9e3603205bb0ef2916e78ff1aa7'}
    with a.manifest.open('x') as f: print(json.dumps(manifest,indent=2),file=f)
    print('Prepared',len(ids),'products and',len(groups),'query embeddings.')

if __name__=='__main__':
    main()
