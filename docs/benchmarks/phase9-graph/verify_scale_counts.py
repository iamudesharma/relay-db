"""Check successful scale query cardinalities against the deterministic generated graph."""
import argparse
from collections import deque
import itertools
import json
from pathlib import Path


def targets(vertex, nodes, edges):
    ordinary = (i for i in range(vertex, edges, nodes) if i % 16 != 15)
    hub = range(15, edges, 16) if vertex == 0 else ()
    for edge in itertools.chain(ordinary, hub):
        yield (edge % nodes + 1 + (edge // nodes) % 15) % nodes


def expected(plan, sample, nodes, edges):
    root = (7204 + sample * 7919) % nodes
    if plan in ('node_uniform', 'node_skewed', 'edge_lookup'):
        return 1
    if plan in ('one_hop', 'high_degree_bounded'):
        if plan == 'high_degree_bounded':
            root = 0
        return sum(1 for _ in itertools.islice(targets(root, nodes, edges), 8))
    depth = {'two_hop': 2, 'three_hop': 3}[plan]
    seen, pending = {root}, deque([(root, 0)])
    while pending:
        vertex, level = pending.popleft()
        for child in targets(vertex, nodes, edges):
            if child in seen:
                continue
            seen.add(child)
            if len(seen) - 1 == 16:
                return 16
            if level + 1 < depth:
                pending.append((child, level + 1))
    return len(seen) - 1


def check(row):
    fixture = row['workload']
    _, _, nodes, edges = fixture.split('/')
    count, rejected = row['offered'], row['budget_or_admission_rejections']
    truth = [expected(row['plan'], i, int(nodes), int(edges)) for i in range(1, count + 1)]
    seen = [s[2] for s in row['samples_visited_nodes_examined_edges_returned']]
    if len(seen) + rejected != count or len(seen) != row['successful']:
        raise ValueError(f'unreconciled outcomes for {fixture}/{row["plan"]}')
    # The capture omits the offered indices of rejected requests. Only the ordered
    # subsequence of completed result counts is identifiable in those cases.
    remaining = iter(truth)
    if not (seen == truth if not rejected else all(n in remaining for n in seen)):
        raise ValueError(f'returned cardinalities diverged in {fixture}/{row["plan"]}')
    return {'case':fixture, 'plan':row['plan'], 'offered':count, 'successes':len(seen),
            'rejected':rejected, 'verification':'ordered successful subsequence' if rejected else 'every query',
            'expected_zero_result_queries':truth.count(0), 'returned_rows':sum(seen)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('raw', nargs='+', type=Path)
    for path in parser.parse_args().raw:
        with path.open() as f:
            for line in f:
                row = json.loads(line)
                if row['type'] == 'read_outcomes':
                    print(json.dumps(check(row)))


if __name__ == '__main__':
    main()
