CREATE EXTENSION age;
LOAD 'age';
SET search_path = ag_catalog, pg_catalog;
SELECT create_graph('catalog');
SELECT * FROM cypher('catalog', $$
    CREATE (buyer:Customer {key:'buyer'}), (plain:Customer {key:'plain'}),
      (battery:Feature {key:'battery'}), (curved:Feature {key:'curved'}),
      (dock:ProductAccessory {key:'dock'}), (maker:Brand {key:'maker',name:'Orion'}),
      (alt:Brand {key:'alt-maker',name:'Orion'}),
      (a:Product {key:'a-curved', price_minor:500, available:true, currency:'USD', embedding_id:'embedding-a-curved'}),
      (b:Product {key:'b-expensive', price_minor:9000, available:true, currency:'USD', embedding_id:'embedding-b-expensive'}),
      (c:Product {key:'c-empty', price_minor:1500, available:false, currency:'USD', embedding_id:'embedding-c-empty'}),
      (d:Product {key:'d-compatible', price_minor:2000, available:true, currency:'USD', embedding_id:'embedding-d-compatible'}),
      (e:Product {key:'e-battery', sku:'P-500', price_minor:2500, available:true, currency:'USD', embedding_id:'embedding-e-battery'}),
      (f:Product {key:'f-compact', price_minor:3000, available:true, currency:'USD', embedding_id:'embedding-f-compact'}),
      (a)-[:MADE_BY {key:'brand-0'}]->(maker), (b)-[:MADE_BY {key:'brand-1'}]->(maker),
      (c)-[:MADE_BY {key:'brand-2'}]->(maker), (d)-[:MADE_BY {key:'brand-3'}]->(maker),
      (e)-[:MADE_BY {key:'brand-4'}]->(maker), (f)-[:MADE_BY {key:'brand-5'}]->(alt),
      (a)-[:HAS_FEATURE {key:'power-0'}]->(battery), (b)-[:HAS_FEATURE {key:'power-1'}]->(battery),
      (c)-[:HAS_FEATURE {key:'power-2'}]->(battery), (d)-[:HAS_FEATURE {key:'power-3'}]->(battery),
      (e)-[:HAS_FEATURE {key:'power-4'}]->(battery), (a)-[:HAS_FEATURE {key:'curve'}]->(curved),
      (a)-[:COMPATIBLE_WITH {key:'fits-0'}]->(dock), (b)-[:COMPATIBLE_WITH {key:'fits-1'}]->(dock),
      (c)-[:COMPATIBLE_WITH {key:'fits-2'}]->(dock), (d)-[:COMPATIBLE_WITH {key:'fits-3'}]->(dock),
      (f)-[:COMPATIBLE_WITH {key:'fits-5'}]->(dock),
      (buyer)-[:LIKES {key:'prior-like',valid_from:0,inferred:true,recorded:1,evidence:'event/prior-like'}]->(curved),
      (buyer)-[:DISLIKES {key:'correction',valid_from:10,inferred:false,recorded:1,evidence:'event/correction'}]->(curved),
      (buyer)-[:AVOIDS {key:'former-brand',valid_from:0,valid_until:5,inferred:false,recorded:1,evidence:'event/former-brand'}]->(maker),
      (buyer)-[:PREFERS {key:'battery-pref',valid_from:0,inferred:false,recorded:1,evidence:'event/battery-pref'}]->(battery),
      (buyer)-[:OWNS {key:'owns-dock',valid_from:0,inferred:false,recorded:1,evidence:'event/owns-dock'}]->(dock)
$$) AS (created agtype);
CREATE ROLE fixture_reader NOLOGIN;
GRANT USAGE ON SCHEMA ag_catalog, catalog TO fixture_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA ag_catalog, catalog TO fixture_reader;
ANALYZE;
