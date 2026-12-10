"""Select a fixed HotpotQA holdout and encode its text outside RelayDB."""
import argparse
import hashlib
import json
import re
import time
from pathlib import Path

import numpy as np
import onnxruntime as ort
import pyarrow.parquet as pq
from tokenizers import Tokenizer

MODEL = 'multilingual-e5-small'
REVISION = '614241f622f53c4eeff9890bdc4f31cfecc418b3'
SALT = 'relaydb-phase11-hotpot-bridge-v1/'


def sha(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def normalized(text):
    return ' ' + ' '.join(re.findall(r'\w+', text.casefold())) + ' '


def entity(title):
    return hashlib.sha256(title.encode()).hexdigest()[:24]


def text_fits(title, sentences):
    return len(title.encode()) <= 256 and len((title + '\n' + ' '.join(sentences)).encode()) <= 4096


def choose(source, count):
    rows = pq.read_table(source, columns=['id', 'question', 'type', 'context', 'supporting_facts']).to_pylist()
    eligible = []
    for row in rows:
        titles = row['context']['title']
        sentences = row['context']['sentences']
        if (row['type'] == 'bridge' and len(set(titles)) == len(titles) == 10
                and all(text_fits(t, s) for t, s in zip(titles, sentences, strict=True))):
            eligible.append(row)
    return sorted(eligible, key=lambda r: hashlib.sha256((SALT + r['id']).encode()).digest())[:count]


def prepare(row):
    articles = dict(zip(row['context']['title'], row['context']['sentences'], strict=True))
    titles = {t: normalized(t.split(' (')[0]) for t in articles}
    data = []
    for title, sentences in articles.items():
        quote = title + '\n' + ' '.join(sentences)
        content = normalized(' '.join(sentences))
        mentions = sorted(other for other, alias in titles.items()
                          if other != title and len(alias.strip()) >= 4 and alias in content)[:3]
        data.append({'source_id': entity(title), 'title': title, 'text': quote, 'sentences': sentences,
                     'mentions': [entity(t) for t in mentions]})
    question = normalized(row['question'])
    anchors = [entity(t) for t, alias in titles.items() if len(alias.strip()) >= 4 and alias in question][:4]
    return {'id': row['id'], 'question': row['question'], 'anchors': anchors, 'articles': data,
            'gold': [[entity(t), i] for t, i in zip(row['supporting_facts']['title'],
                                                  row['supporting_facts']['sent_id'], strict=True)]}


def encoder(model, vocabulary, threads=1):
    options = ort.SessionOptions()
    options.intra_op_num_threads = threads
    options.inter_op_num_threads = 1
    session = ort.InferenceSession(str(model), sess_options=options, providers=['CPUExecutionProvider'])
    tokenizer = Tokenizer.from_file(str(vocabulary))
    tokenizer.enable_truncation(max_length=512)
    tokenizer.enable_padding(pad_id=tokenizer.token_to_id('<pad>'), pad_token='<pad>')

    def encode(texts):
        tokens = tokenizer.encode_batch(texts)
        masks = np.array([v.attention_mask for v in tokens], dtype=np.int64)
        arrays = {'input_ids': np.array([v.ids for v in tokens], dtype=np.int64),
                  'attention_mask': masks, 'token_type_ids': np.zeros_like(masks)}
        hidden = session.run(None, {x.name: arrays[x.name] for x in session.get_inputs()})[0]
        pooled = (hidden * masks[:, :, None]).sum(axis=1) / masks.sum(axis=1, keepdims=True)
        values = (pooled / np.linalg.norm(pooled, axis=1, keepdims=True)).astype(np.float32)
        assert values.shape == (len(texts), 384) and np.isfinite(values).all()
        return values.tolist()

    return encode


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for field in ('dataset', 'model', 'tokenizer', 'prepared', 'manifest'):
        parser.add_argument(field, type=Path)
    parser.add_argument('--cases', type=int, default=64)
    parser.add_argument('--offset', type=int, default=0, help='skip previously evaluated question IDs')
    parser.add_argument('--threads', type=int, choices=range(1, 5), default=1)
    args = parser.parse_args()
    if args.offset < 0 or args.cases < 1:
        parser.error('expected a nonnegative offset and positive case count')
    selected = choose(args.dataset, args.offset + args.cases)[args.offset:]
    assert len(selected) == args.cases
    began = time.perf_counter()
    encode = encoder(args.model, args.tokenizer, args.threads)
    cached_articles = {}
    with args.prepared.open('x') as out:
        for raw in selected:
            case = prepare(raw)
            case['embedding'] = encode(['query: ' + case['question']])[0]
            pending = [article for article in case['articles'] if article['source_id'] not in cached_articles]
            encoded = encode(['passage: ' + article['text'] for article in pending]) if pending else []
            for article, vector in zip(pending, encoded, strict=True):
                article['embedding'] = vector
                if args.offset:
                    cached_articles[article['source_id']] = (article['text'], vector)
            if args.offset:
                for article in case['articles']:
                    text, vector = cached_articles[article['source_id']]
                    if text != article['text']:
                        raise ValueError('article identity refers to different source text')
                    article['embedding'] = vector
            print(json.dumps(case, separators=(',', ':')), file=out)
    manifest = {'salt': SALT, 'criterion': 'bridge, ten distinct articles, all bounded UTF-8 source texts',
                'selected_ids': [r['id'] for r in selected], 'model': MODEL, 'revision': REVISION,
                'offset': args.offset, 'threads': args.threads,
                'seconds_including_model_load': time.perf_counter() - began, 'onnxruntime': ort.__version__,
                'sha256': {p.name: sha(p) for p in [args.dataset, args.model, args.tokenizer, args.prepared, Path(__file__)]}}
    args.manifest.write_text(json.dumps(manifest, indent=2) + '\n')


if __name__ == '__main__':
    main()
