//! A bounded, cosine-only inverted file. The directory and selected postings
//! are verified before any result is returned; Float32 scores remain authoritative.
use super::*;

const PARENTS: usize = 16;
const CHILDREN: usize = 32;
const MAX_LISTS: usize = PARENTS * CHILDREN;
const TRAIN_ROWS: usize = 8_192;
const TRAIN_BYTES: usize = 16 << 20;
const TRAIN_ROUNDS: usize = 4;
const POST_BLOCK: usize = 16 << 10;
const SPAN_LIMIT: usize = 90_000;
const DEFAULT_PROBES: usize = 8;
const DESCRIPTOR: usize = 52;

fn stride(dimensions: usize) -> usize {
    DESCRIPTOR + dimensions * 4
}

fn training_count(def: &SearchDefinition) -> usize {
    def.max_records
        .min(TRAIN_ROWS)
        .min(TRAIN_BYTES / (def.dimensions * 4))
}

fn max_lists(def: &SearchDefinition) -> usize {
    MAX_LISTS.min(training_count(def).div_ceil(16) + PARENTS - 1)
}

pub(super) fn valid_directory_bytes(def: &SearchDefinition, length: usize) -> bool {
    let width = stride(def.dimensions);
    length > 0 && length.is_multiple_of(width) && length / width <= max_lists(def)
}

pub(super) fn work_bytes(def: &SearchDefinition, building: bool) -> usize {
    // Reading the directory briefly holds both its binary form and the decoded
    // centroids. Building additionally reserves samples, means, spool buffers,
    // duplicated Vec capacity during growth, and bounded encoded row identities.
    let dimensions = def.dimensions;
    let list_limit = max_lists(def);
    let directory = list_limit * (stride(dimensions) * 2 + 128);
    directory
        + if building {
            training_count(def) * (dimensions * 4 + 208)
                + (list_limit + PARENTS) * (dimensions * 8 + 128)
                + list_limit * POST_BLOCK
                + SPAN_LIMIT * size_of::<Span>() * 2
        } else {
            0
        }
}

pub(super) fn scratch_path(staging: &Path) -> PathBuf {
    staging.with_extension("postings")
}

fn unit(input: &[f32], output: &mut [f32]) -> bool {
    let squared: f64 = input.iter().map(|&x| f64::from(x).powi(2)).sum();
    let norm = squared.sqrt();
    if norm == 0.0 {
        output.fill(0.0);
        return false;
    }
    for (y, &x) in output.iter_mut().zip(input) {
        *y = (f64::from(x) / norm) as f32;
    }
    true
}

fn dot(a: &[f32], b: &[f32]) -> f32 {
    let (a, ar) = a.as_chunks::<8>();
    let (b, br) = b.as_chunks::<8>();
    let mut sums = [0.0; 8];
    for (a, b) in a.iter().zip(b) {
        for i in 0..8 {
            sums[i] += a[i] * b[i];
        }
    }
    sums.into_iter().sum::<f32>() + ar.iter().zip(br).map(|(a, b)| a * b).sum::<f32>()
}

fn nearest(values: &[f32], centers: &[Vec<f32>]) -> usize {
    let mut best = (f32::NEG_INFINITY, 0);
    for (i, center) in centers.iter().enumerate() {
        let score = dot(values, center);
        if score > best.0 {
            best = (score, i);
        }
    }
    best.1
}

fn fit(
    samples: &[&[f32]],
    target: usize,
    dimensions: usize,
    ctl: &GraphControl,
) -> Result<Vec<Vec<f32>>> {
    let mut centers = vec![samples[0].to_vec()];
    // Deterministic farthest-first seeds cover distinct directions and stop
    // creating redundant lists when the sample repeats the same vector.
    let mut similarities = vec![f32::NEG_INFINITY; samples.len()];
    while centers.len() < target {
        ctl.check()?;
        let last = centers.last().unwrap();
        let mut farthest = (f32::INFINITY, 0);
        for (i, sample) in samples.iter().enumerate() {
            similarities[i] = similarities[i].max(dot(last, sample));
            if similarities[i] < farthest.0 {
                farthest = (similarities[i], i);
            }
        }
        if farthest.0 >= 0.999_999 {
            break;
        }
        centers.push(samples[farthest.1].to_vec());
    }
    let mut counts = vec![0; centers.len()];
    let mut sums = vec![vec![0.0; dimensions]; centers.len()];
    for _ in 0..TRAIN_ROUNDS {
        counts.fill(0);
        for sum in &mut sums {
            sum.fill(0.0);
        }
        for block in samples.chunks(32) {
            ctl.check()?;
            for sample in block {
                let i = nearest(sample, &centers);
                counts[i] += 1;
                for (sum, &component) in sums[i].iter_mut().zip(*sample) {
                    *sum += component;
                }
            }
        }
        for ((center, sum), &count) in centers.iter_mut().zip(&sums).zip(&counts) {
            if count > 0 && sum.iter().any(|&x| x != 0.0) {
                unit(sum, center);
            }
        }
    }
    Ok(centers)
}

struct Routing {
    coarse: Vec<Vec<f32>>,
    leaves: Vec<Vec<Vec<f32>>>,
    offsets: Vec<usize>,
}

impl Routing {
    fn train<S: CatalogRead>(
        view: &View<'_, S>,
        stamp: &Stamp,
        ctl: &GraphControl,
    ) -> Result<Self> {
        let dimensions = stamp.definition.dimensions;
        let limit = training_count(&stamp.definition);
        let mut sample = BinaryHeap::<(u64, String)>::with_capacity(limit);
        visit_ids(view, stamp, ctl, |id| {
            let hash = Sha256::digest(id.as_bytes());
            let key = (u64::from_le_bytes(hash[..8].try_into().unwrap()), id);
            if sample.len() < limit {
                sample.push(key);
            } else if let Some(mut worst) = sample.peek_mut()
                && key < *worst
            {
                *worst = key;
            }
            Ok(())
        })?;
        let mut points = Vec::with_capacity(sample.len().max(1));
        for (_, id) in sample.into_sorted_vec() {
            ctl.check()?;
            let record =
                vector_record(view, &stamp.definition, &id)?.ok_or(Error::ResyncRequired)?;
            let mut point = vec![0.0; dimensions];
            if unit(&record.embedding.values, &mut point) {
                points.push(point);
            }
        }
        if points.is_empty() {
            let mut dummy = vec![0.0; dimensions];
            dummy[0] = 1.0;
            points.push(dummy);
        }
        let samples: Vec<&[f32]> = points.iter().map(Vec::as_slice).collect();
        let coarse = fit(
            &samples,
            PARENTS.min(samples.len().div_ceil(16)),
            dimensions,
            ctl,
        )?;
        let mut buckets = vec![Vec::new(); coarse.len()];
        for block in samples.chunks(32) {
            ctl.check()?;
            for &sample in block {
                buckets[nearest(sample, &coarse)].push(sample);
            }
        }
        let mut cursor = 0;
        let mut leaves = Vec::with_capacity(coarse.len());
        let mut offsets = Vec::with_capacity(coarse.len());
        for (center, bucket) in coarse.iter().zip(buckets) {
            let centers = if bucket.is_empty() {
                vec![center.clone()]
            } else {
                fit(
                    &bucket,
                    CHILDREN.min(bucket.len().div_ceil(16)),
                    dimensions,
                    ctl,
                )?
            };
            offsets.push(cursor);
            cursor += centers.len();
            leaves.push(centers);
        }
        Ok(Self {
            coarse,
            leaves,
            offsets,
        })
    }

    fn classify(&self, values: &[f32]) -> usize {
        let parent = nearest(values, &self.coarse);
        self.offsets[parent] + nearest(values, &self.leaves[parent])
    }
}

struct Span {
    offset: u64,
    bytes: usize,
}

struct Posting {
    rows: usize,
    bytes: u64,
    buffer: Vec<u8>,
    chain: Sha256,
    spans: Vec<Span>,
}

impl Posting {
    fn new() -> Self {
        Self {
            rows: 0,
            bytes: 0,
            buffer: Vec::with_capacity(POST_BLOCK),
            chain: Sha256::new(),
            spans: Vec::new(),
        }
    }

    fn flush(&mut self, spool: &mut Spool) -> Result<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        let length = (self.buffer.len() as u32).to_le_bytes();
        let digest = frame::block_digest(&self.buffer);
        let bytes = FRAME + self.buffer.len();
        let end = spool.bytes + bytes as u64;
        if end * 2 + spool.final_prefix > spool.budget || spool.frames >= SPAN_LIMIT {
            return Err(Error::Overloaded);
        }
        self.spans.push(Span {
            offset: spool.bytes,
            bytes,
        });
        spool.file.write_all(&length)?;
        spool.file.write_all(&digest)?;
        spool.file.write_all(&self.buffer)?;
        spool.bytes = end;
        spool.frames += 1;
        self.chain.update(length);
        self.chain.update(digest);
        self.bytes += bytes as u64;
        self.buffer.clear();
        Ok(())
    }
}

struct Spool {
    file: File,
    bytes: u64,
    frames: usize,
    budget: u64,
    final_prefix: u64,
}

pub(super) fn build<S: CatalogRead>(
    view: &View<'_, S>,
    stamp: &Stamp,
    ctl: &GraphControl,
    mut file: File,
    scratch: PathBuf,
    budget: u64,
    scope_fingerprint: [u8; 32],
) -> Result<(File, Metadata)> {
    let route = Routing::train(view, stamp, ctl)?;
    let mut posts: Vec<_> = route
        .leaves
        .iter()
        .flatten()
        .map(|_| Posting::new())
        .collect();
    let dimensions = stamp.definition.dimensions;
    let table_bytes = posts.len() * stride(dimensions);
    let final_prefix = (HEADER + table_bytes) as u64;
    if final_prefix > budget {
        return Err(Error::Overloaded);
    }
    let mut spool = Spool {
        file: create_private(&scratch)?,
        bytes: 0,
        frames: 0,
        budget,
        final_prefix,
    };
    let _cleanup = Staging(scratch);
    let mut point = vec![0.0; dimensions];
    let rows = visit_ids(view, stamp, ctl, |id| {
        let record = vector_record(view, &stamp.definition, &id)?.ok_or(Error::ResyncRequired)?;
        unit(&record.embedding.values, &mut point);
        let posting = &mut posts[route.classify(&point)];
        if posting.buffer.len() + row_size(&stamp.definition, &record) > POST_BLOCK {
            posting.flush(&mut spool)?;
        }
        encode_row(&stamp.definition, &record, &mut posting.buffer)?;
        posting.rows += 1;
        Ok(())
    })?;
    for posting in &mut posts {
        ctl.check()?;
        posting.flush(&mut spool)?;
    }
    let mut directory = Vec::with_capacity(table_bytes);
    let mut offset = final_prefix;
    file.seek(SeekFrom::Start(final_prefix))?;
    let mut block = vec![0; FRAME + POST_BLOCK];
    for (post, center) in posts.into_iter().zip(route.leaves.into_iter().flatten()) {
        directory.extend_from_slice(&offset.to_le_bytes());
        directory.extend_from_slice(&post.bytes.to_le_bytes());
        directory.extend_from_slice(&(post.rows as u32).to_le_bytes());
        directory.extend_from_slice(&post.chain.finalize());
        for component in center {
            directory.extend_from_slice(&component.to_le_bytes());
        }
        offset += post.bytes;
        for span in post.spans {
            ctl.check()?;
            spool.file.seek(SeekFrom::Start(span.offset))?;
            spool.file.read_exact(&mut block[..span.bytes])?;
            file.write_all(&block[..span.bytes])?;
        }
    }
    file.seek(SeekFrom::Start(HEADER as u64))?;
    file.write_all(&directory)?;
    let meta = Metadata {
        scope_fingerprint,
        stamp: stamp.clone(),
        rows,
        payload_bytes: offset - HEADER as u64,
        chain: frame::block_digest(&directory),
        directory_bytes: Some(table_bytes as u32),
    };
    Ok((file, meta))
}

pub(super) struct List {
    pub(super) region: Region,
    center: Vec<f32>,
}

pub(super) fn read_directory(
    file: &mut File,
    meta: &Metadata,
    ctl: &GraphControl,
) -> Result<Vec<List>> {
    let length = meta.directory_bytes.ok_or_else(invalid)? as usize;
    let dimensions = meta.stamp.definition.dimensions;
    if !valid_directory_bytes(&meta.stamp.definition, length) {
        return Err(invalid());
    }
    ctl.check()?;
    let mut data = vec![0; length];
    file.seek(SeekFrom::Start(HEADER as u64))?;
    file.read_exact(&mut data)?;
    if frame::block_digest(&data) != meta.chain {
        return Err(invalid());
    }
    let mut next = (HEADER + length) as u64;
    let mut count = 0usize;
    let end = HEADER as u64 + meta.payload_bytes;
    let min_row_bytes = (FIELDS + 1 + dimensions) as u64;
    let mut output = Vec::with_capacity(length / stride(dimensions));
    for row in data.chunks_exact(stride(dimensions)) {
        ctl.check()?;
        let offset = u64::from_le_bytes(row[..8].try_into().unwrap());
        let bytes = u64::from_le_bytes(row[8..16].try_into().unwrap());
        let rows = u32::from_le_bytes(row[16..20].try_into().unwrap()) as usize;
        let chain = row[20..DESCRIPTOR].try_into().unwrap();
        if offset != next
            || bytes > end - next
            || (rows == 0) != (bytes == 0)
            || rows as u64 * min_row_bytes > bytes
            || rows > meta.rows - count
        {
            return Err(invalid());
        }
        let center: Vec<_> = row[DESCRIPTOR..]
            .as_chunks::<4>()
            .0
            .iter()
            .map(|&bytes| f32::from_le_bytes(bytes))
            .collect();
        if center.iter().any(|x| !x.is_finite()) || !(0.99..=1.01).contains(&dot(&center, &center))
        {
            return Err(invalid());
        }
        output.push(List {
            region: Region {
                offset,
                bytes,
                rows,
                chain,
            },
            center,
        });
        count += rows;
        next += bytes;
    }
    if count != meta.rows || end != next {
        return Err(invalid());
    }
    Ok(output)
}

pub(super) fn plan(
    file: &mut File,
    meta: &Metadata,
    overlay: Option<&Overlay>,
    query: &SearchQuery,
    vector: &GraphVectorQuery,
    ctl: &GraphControl,
    mut timing: Option<&mut DiskPlanTiming>,
) -> Result<(Vec<Region>, DiskPlanDetails)> {
    let rows_total = overlay.map_or(meta.rows, |overlay| overlay.rows);
    if rows_total <= query.rank_window {
        return Err(Error::Overloaded);
    }
    let mut bytes_read = HEADER as u64
        + u64::from(meta.directory_bytes.unwrap_or_default())
        + overlay.map_or(0, |overlay| overlay.changes.bytes);
    if bytes_read > io_budget(ctl) {
        return Err(Error::Overloaded);
    }
    let directory_start = timing.as_ref().map(|_| Instant::now());
    let lists = read_directory(file, meta, ctl)?;
    if let (Some(timing), Some(started)) = (timing.as_deref_mut(), directory_start) {
        timing.directory_ms = elapsed_ms(started);
    }
    let selection_start = timing.as_ref().map(|_| Instant::now());
    let mut point = vec![0.0; vector.embedding.len()];
    unit(&vector.embedding, &mut point);
    let mut ranked: Vec<_> = lists
        .iter()
        .enumerate()
        .filter(|(_, list)| list.region.rows != 0)
        .map(|(i, list)| (dot(&point, &list.center), i))
        .collect();
    ranked.sort_unstable_by(|(a, ai), (b, bi)| b.total_cmp(a).then_with(|| ai.cmp(bi)));
    let mut rows_scanned = overlay.map_or(0, |overlay| overlay.changes.count());
    let mut regions = Vec::new();
    let bytes_limit = io_budget(ctl);
    for (_, i) in ranked
        .into_iter()
        .take(query.disk_probes.unwrap_or(DEFAULT_PROBES))
    {
        let region = lists[i].region;
        if rows_scanned + region.rows > query.max_scan || bytes_read + region.bytes > bytes_limit {
            break;
        }
        bytes_read += region.bytes;
        rows_scanned += region.rows;
        regions.push(region);
    }
    if regions.is_empty() {
        return Err(Error::Overloaded);
    }
    if let (Some(timing), Some(started)) = (timing, selection_start) {
        timing.centroid_and_selection_ms = elapsed_ms(started);
    }
    let details = DiskPlanDetails {
        lists_scanned: regions.len(),
        lists_total: lists.len(),
        rows_scanned,
        rows_total,
        bytes_read,
        overlay: overlay.map(|overlay| DiskOverlayPlan {
            base_watermark: meta.stamp.token(),
            touched_records: overlay.changes.count(),
            journal_entries: overlay.journal_entries,
        }),
        timing: None,
    };
    Ok((regions, details))
}
