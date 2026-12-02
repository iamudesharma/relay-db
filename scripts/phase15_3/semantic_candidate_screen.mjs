// Independent development-only comparison over 4,096 vectors at 67 dimensions.
// Run with node scripts/phase15_3/semantic_candidate_screen.mjs.
const dimensions = 67;
const recordCount = 4096;
const seeds = [824594, 2265731];
const queryCount = 16;

function normalize(vector) {
  const norm = Math.sqrt(vector.reduce((total, value) => total + value * value, 0));
  return vector.map((value) => value / norm);
}

function dot(left, right) {
  return left.reduce((total, value, index) => total + value * right[index], 0);
}

function dominant(vector, count) {
  return vector.map((value, index) => [Math.abs(value), index])
    .sort((left, right) => right[0] - left[0] || left[1] - right[1])
    .slice(0, count);
}

function scalarCode(vector) {
  const scale = Math.max(...vector.map(Math.abs));
  // The generated values avoid integer half steps.
  return normalize(vector.map((value) => Math.round(value / scale * 127)));
}

function rankedIds(query, records) {
  return records.map((vector, id) => [dot(query, vector), id])
    .sort((left, right) => right[0] - left[0] || left[1] - right[1])
    .map((row) => row[1]);
}

function signedAxis(value, index) {
  return index * 2 + Number(value < 0);
}

function candidateRecall(reference, candidates) {
  return reference.filter((id) => candidates.includes(id)).length / 10;
}

function run(seed, distribution) {
  let state = seed;
  function random() {
    state ^= state << 13;
    state ^= state >>> 17;
    state ^= state << 5;
    return (state >>> 0) / 4294967296;
  }
  const noise = () => Array.from({ length: dimensions }, () => random() * 2 - 1);
  const centers = Array.from({ length: 24 }, () => normalize(noise()));
  const corpus = Array.from({ length: recordCount }, (_, id) => normalize(noise()
    .map((value, index) => distribution === 'clusters'
      ? value * .11 + centers[id % centers.length][index]
      : value)));
  const codes = corpus.map(scalarCode);
  const postings = new Map();
  corpus.forEach((vector, id) => {
    const [[magnitude, index]] = dominant(vector, 1);
    const axis = signedAxis(vector[index], index);
    if (!postings.has(axis)) postings.set(axis, []);
    postings.get(axis).push([magnitude, id]);
  });
  postings.forEach((rows) => rows.sort((left, right) => right[0] - left[0] || left[1] - right[1]));

  function coordinateCandidates(query, count) {
    const perAxis = Math.floor(64 / count);
    const proposals = dominant(query, count).flatMap(([weight, index]) =>
      (postings.get(signedAxis(query[index], index)) || []).slice(0, perAxis)
        .map(([magnitude, id]) => [magnitude * weight, id]));
    proposals.sort((left, right) => right[0] - left[0] || left[1] - right[1]);
    const prefix = Array.from({ length: 64 }, (_, index) => index);
    return [...new Set(proposals.map((row) => row[1]).concat(prefix))].slice(0, 56);
  }
  const totals = { coordinate4: 0, coordinate8: 0, scalarInt8: 0 };
  for (let index = 0; index < queryCount; index += 1) {
    const row = corpus[(2027 + 1129 * index) % recordCount];
    let query;
    if (distribution === 'uniform') {
      query = normalize(noise());
    } else {
      const changed = Array.from(row);
      const [[, first], [, second]] = dominant(row, 2);
      changed[first] *= .72;
      changed[second] *= 1.14;
      query = normalize(changed.map((value) => value + (random() - .5) * .024));
    }
    const exact = rankedIds(query, corpus).slice(0, 10);
    totals.coordinate4 += candidateRecall(exact, coordinateCandidates(query, 4));
    totals.coordinate8 += candidateRecall(exact, coordinateCandidates(query, 8));
    totals.scalarInt8 += candidateRecall(exact, rankedIds(query, codes).slice(0, 56));
  }
  return Object.fromEntries(Object.entries(totals).map(([plan, total]) => [plan, total / queryCount]));
}

const results = seeds.flatMap((seed) => ['uniform', 'clusters'].map((distribution) => ({
  seed,
  distribution,
  result: run(seed, distribution),
})));
console.log(JSON.stringify(results, null, 2));
