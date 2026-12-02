LOAD 'age';
SET ROLE fixture_reader;
SET search_path = ag_catalog, pg_catalog;
SET statement_timeout = '250ms';
PREPARE prefs(agtype) AS
    SELECT DISTINCT ON (target_key, family) fact
    FROM (
        SELECT *, CASE kind WHEN '"PURCHASED"'::agtype THEN 'purchase'
            WHEN '"OWNS"'::agtype THEN 'ownership' ELSE 'preference' END AS family
        FROM cypher('catalog', $$
            MATCH (u:Customer)-[e]->(t)
            WHERE u.key = $customer AND e.inferred = false
                AND type(e) IN ['LIKES','DISLIKES','PREFERS','AVOIDS','OWNS','PURCHASED','INTERESTED_IN']
                AND e.valid_from <= $valid_at AND (e.valid_until IS NULL OR $valid_at < e.valid_until)
            RETURN t.key, type(e), e.recorded, e.valid_from, e.key,
                {id:e.key, source:u.key, target:t.key, kind:type(e), valid_from:e.valid_from,
                 valid_until:e.valid_until, inferred:e.inferred, evidence:e.evidence}
        $$, $1) AS rows(target_key agtype, kind agtype, recorded agtype, valid_from agtype, fact_id agtype, fact agtype)
    ) AS candidates
    ORDER BY target_key, family, recorded DESC, valid_from DESC,
        (kind IN ('"DISLIKES"'::agtype,'"AVOIDS"'::agtype)) DESC, fact_id DESC;
PREPARE sku(agtype) AS
    SELECT * FROM cypher('catalog', $$MATCH (p:Product) WHERE p.sku = $sku RETURN p.key$$, $1) AS (id agtype);
PREPARE names(agtype) AS
    SELECT * FROM cypher('catalog', $$MATCH (b:Brand) WHERE b.name = $name RETURN b.key ORDER BY b.key$$, $1) AS (id agtype);
