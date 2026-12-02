import time
import timeit
import os
import sys
sys.stdout.reconfigure(line_buffering=True)
from vfb_connect.cross_server_tools import VfbConnect

# Set up the VfbConnect instance
vc = VfbConnect(neo_endpoint=str(os.environ.get('PDBserver')), neo_credentials=('neo4j', str(os.environ.get('PDBpass'))))

# Monitoring function for running APOC periodic jobs
def is_apoc_jobs_running():
    query = """
    CALL dbms.listQueries() 
    YIELD query, status 
    WHERE status = 'running' AND (query CONTAINS 'apoc.periodic.iterate' OR query CONTAINS 'LOAD CSV')
    RETURN COUNT(*) AS running
    """
    try:
        result = vc.nc.commit_list(statements=[query])
        # Parsing the result based on the expected response structure
        if result and 'data' in result[0] and result[0]['data']:
            # Extract the count from the first row
            running_count = result[0]['data'][0]['row'][0]
            return running_count > 1
        return False
    except Exception as e:
        print(f"Error while checking APOC jobs: {e}")
        # Decide whether to treat this as running or not based on your requirements
        return True  # Assume jobs are running if there's an error

def monitor_apoc_jobs(check_interval=1800, max_wait_time=864000):
    """
    Monitor APOC periodic jobs and wait until all running jobs have completed.
    
    :param check_interval: Time in seconds between checks (default: 1800 seconds = 30 minutes)
    :param max_wait_time: Maximum time in seconds to wait before aborting (default: 86400 seconds = 24 hours)
    """
    print("Monitoring for running APOC periodic jobs...")
    start_time = time.time()
    try:
        while True:
            if is_apoc_jobs_running():
                elapsed = time.time() - start_time
                if elapsed > max_wait_time:
                    print("Maximum wait time exceeded. Exiting monitoring.")
                    break
                minutes = check_interval // 60
                print(f"An APOC periodic job is still running. Checking again in {minutes} minutes...")
                time.sleep(check_interval)
            else:
                print("No APOC periodic jobs are running. Exiting monitoring.")
                break
    except KeyboardInterrupt:
        print("Monitoring interrupted by user. Exiting.")

# Fix RO id edge types
start = timeit.default_timer()
print("Fix RO id edge types...")

# First, update ObjectProperty labels
vc.nc.commit_list(statements=[
    "MATCH (n:ObjectProperty) WHERE n.label STARTS WITH 'RO_' SET n.label = n.label_rdfs[0]"
])

# Merge underscore/space duplicate labels on ObjectProperty nodes: where the KB
# label is the underscore form and rdfs:label also carries the spaced form (e.g.
# RO_0002490 existence_overlaps / "existence overlaps"), keep one label - the
# spaced form, matching the edge labels set below - and drop the duplicate.
# Only touches nodes whose spaced twin is already in label_rdfs, so obsolete
# or genuinely different alternative labels are left alone.
vc.nc.commit_list(statements=[
    "MATCH (n:ObjectProperty) WHERE n.label CONTAINS '_' AND n.label_rdfs IS NOT NULL AND replace(n.label,'_',' ') IN n.label_rdfs "
    "WITH n, n.label AS old, replace(n.label,'_',' ') AS spaced "
    "SET n.label_rdfs = [x IN n.label_rdfs WHERE x <> old], n.label = spaced",
    "CALL apoc.periodic.iterate('MATCH ()-[r:existence_overlaps]->() WHERE r.label = \"existence_overlaps\" RETURN r', 'SET r.label=\"existence overlaps\"', {batchSize: 1000, parallel: false})"
])

# Process RO_0002292 (expresses) relationships
vc.nc.commit_list(statements=[
    "CALL apoc.periodic.iterate('MATCH (a)<-[r1:RO_0002292]-(b) RETURN a, b, r1', 'MERGE (a)<-[r2:expresses]-(b) SET r2 += r1 SET r2.label=\"expresses\" SET r2.type=\"Related\" DELETE r1', {batchSize: 100, parallel: false})"
])
start_monitor = timeit.default_timer()
monitor_apoc_jobs()
stop_monitor = timeit.default_timer()
print('Monitoring Run time: ', stop_monitor - start_monitor, 'seconds')

# Process RO_0002120 (synapsed_to) relationships
vc.nc.commit_list(statements=[
    "CALL apoc.periodic.iterate('MATCH (a)<-[r1:RO_0002120]-(b) RETURN a, b, r1', 'MERGE (a)<-[r2:synapsed_to]-(b) SET r2 += r1 SET r2.label=\"synapsed to\" SET r2.type=\"Related\" DELETE r1', {batchSize: 100, parallel: false})"
])
start_monitor = timeit.default_timer()
monitor_apoc_jobs()
stop_monitor = timeit.default_timer()
print('Monitoring Run time: ', stop_monitor - start_monitor, 'seconds')

# Process RO_0002175 (present_in_taxon) relationships
vc.nc.commit_list(statements=[
    "CALL apoc.periodic.iterate('MATCH (a)<-[r1:RO_0002175]-(b) RETURN a, b, r1', 'MERGE (a)<-[r2:present_in_taxon]-(b) SET r2 += r1 SET r2.label=\"present in taxon\" SET r2.type=\"Related\" DELETE r1', {batchSize: 100, parallel: false})"
])
start_monitor = timeit.default_timer()
monitor_apoc_jobs()
stop_monitor = timeit.default_timer()
print('Monitoring Run time: ', stop_monitor - start_monitor, 'seconds')

# Process RO_0002579 (is_indirect_form_of) relationships
vc.nc.commit_list(statements=[
    "CALL apoc.periodic.iterate('MATCH (a)<-[r1:RO_0002579]-(b) RETURN a, b, r1', 'MERGE (a)<-[r2:is_indirect_form_of]-(b) SET r2 += r1 SET r2.label=\"is indirect form of\" SET r2.type=\"Related\" DELETE r1', {batchSize: 100, parallel: false})"
])
start_monitor = timeit.default_timer()
monitor_apoc_jobs()
stop_monitor = timeit.default_timer()
print('Monitoring Run time: ', stop_monitor - start_monitor, 'seconds')

# Process RO_0002113 (has_presynaptic_terminals_in) relationships
vc.nc.commit_list(statements=[
    "CALL apoc.periodic.iterate('MATCH (a)<-[r1:RO_0002113]-(b) RETURN a, b, r1', 'MERGE (a)<-[r2:has_presynaptic_terminals_in]-(b) SET r2 += r1 SET r2.label=\"has presynaptic terminal in\" SET r2.type=\"Related\" DELETE r1', {batchSize: 100, parallel: false})"
])
start_monitor = timeit.default_timer()
monitor_apoc_jobs()
stop_monitor = timeit.default_timer()
print('Monitoring Run time: ', stop_monitor - start_monitor, 'seconds')

# Process RO_0002110 (has_postsynaptic_terminal_in) relationships
vc.nc.commit_list(statements=[
    "CALL apoc.periodic.iterate('MATCH (a)<-[r1:RO_0002110]-(b) RETURN a, b, r1', 'MERGE (a)<-[r2:has_postsynaptic_terminal_in]-(b) SET r2 += r1 SET r2.label=\"has postsynaptic terminal in\" SET r2.type=\"Related\" DELETE r1', {batchSize: 100, parallel: false})"
])
start_monitor = timeit.default_timer()
monitor_apoc_jobs()
stop_monitor = timeit.default_timer()
print('Monitoring Run time: ', stop_monitor - start_monitor, 'seconds')

# Final cleanup statements
vc.nc.commit_list(statements=[
    "MATCH (n) WHERE exists(n.nodeLabel) and n.nodeLabel = ['pub'] and NOT n:pub SET n:pub",
    "MERGE (p:pub {short_form:'Unattributed'}) ON CREATE SET p += {iri: 'http://flybase.org/reports/Unattributed', uniqueFacets: ['pub']} SET p:Entity SET p:Individual",
    "MATCH (n) WHERE NOT EXISTS(n.description) AND EXISTS(n.definition) WITH n, apoc.convert.fromJsonMap(n.definition[0]) AS def WHERE EXISTS(def.value) SET n.description = [def.value]"
])

stop = timeit.default_timer()
print('Run time: ', stop - start)

# Fix for missing Expression Pattern Tags
start = timeit.default_timer()
print("Fix for missing Expression Pattern Tags...")
vc.nc.commit_list(statements=[
    "MATCH (c:Class {short_form:'VFBext_0000010'})<-[:SUBCLASSOF|INSTANCEOF*]-(n) WHERE not n:Expression_pattern SET n:Expression_pattern;",
    # Instances of expression pattern classes that the FlyBase expression import (loadpdb2m
    # expression_runner) writes straight into pdb, after the OWL load has set node labels
    # from inferred types: e.g. bulk RNA-seq Samples sorted by P{Rh3-GAL4} (vfb-EPseq-ontology).
    "MATCH (n:Individual)-[:INSTANCEOF]->(:Class:Expression_pattern) WHERE NOT n:Expression_pattern SET n:Expression_pattern;"
])
stop = timeit.default_timer()
print('Run time: ', stop - start)

# Clean BLOCKED images removing anatomical ind and channel
start = timeit.default_timer()
print("Clean BLOCKED images removing anatomical ind and channel...")
vc.nc.commit_list(statements=[
    "MATCH (i:Individual)<-[:depicts]-(c:Individual)-[:INSTANCEOF]->(cc:Class {short_form:'VFBext_0000014'}) WHERE NOT (c)-[:in_register_with]->(:Template) DETACH DELETE c DETACH DELETE i"
])
stop = timeit.default_timer()
print('Run time: ', stop - start)

# Clean orphaned imageless individuals whose channel was already stripped.
# When every in_register_with edge is block:['Missing Image'] the channel is
# never loaded, so the depicts-keyed delete above cannot reach the individual
# and it survives as a bare stub (label == short_form, no typing/source/image).
# NB these are synaptic partners, so this also removes their synapsed_to edges
# — intended, as an imageless neuron cannot be displayed.
start = timeit.default_timer()
print("Clean orphaned imageless individuals (no channel, label == short_form)...")
vc.nc.commit_list(statements=[
    "CALL apoc.periodic.iterate("
    "'MATCH (i:Individual) WHERE i.short_form STARTS WITH \"VFB_\" AND i.label = i.short_form "
    "AND NOT (i)<-[:depicts]-(:Individual) "
    "AND NOT i:Template AND NOT i:DataSet AND NOT i:Cluster AND NOT i:pub AND NOT i:Person AND NOT i:Site "
    "RETURN i', "
    "'DETACH DELETE i', "
    "{batchSize: 500, parallel: false})"
])
stop = timeit.default_timer()
print('Run time: ', stop - start)

# Add has_neuron/region_connectivity labels
start = timeit.default_timer()
print("Add has_neuron/region_connectivity labels...")
vc.nc.commit_list(statements=[
    "CALL apoc.periodic.iterate('MATCH (a:Neuron)-[r:synapsed_to]->(b:Neuron) WHERE EXISTS(r.weight) RETURN a, b', 'SET a:has_neuron_connectivity SET b:has_neuron_connectivity', {batchSize: 100, parallel: false})"
])
# Start monitoring after executing commit_list statement
start_monitor = timeit.default_timer()
monitor_apoc_jobs()
stop_monitor = timeit.default_timer()
print('Monitoring Run time: ', stop_monitor - start_monitor, 'seconds')
vc.nc.commit_list(statements=[
    "CALL apoc.periodic.iterate('MATCH (n:Neuron)-[r:has_presynaptic_terminals_in]->(c:Synaptic_neuropil) RETURN n', 'SET n:has_region_connectivity', {batchSize: 100, parallel: false})"
])
# Start monitoring after executing commit_list statement
start_monitor = timeit.default_timer()
monitor_apoc_jobs()
stop_monitor = timeit.default_timer()
print('Monitoring Run time: ', stop_monitor - start_monitor, 'seconds')
vc.nc.commit_list(statements=[
    "CALL apoc.periodic.iterate('MATCH (n:Neuron)-[r:has_postsynaptic_terminal_in]->(c:Synaptic_neuropil) RETURN n', 'SET n:has_region_connectivity', {batchSize: 100, parallel: false})"
])
# Start monitoring after executing commit_list statement
start_monitor = timeit.default_timer()
monitor_apoc_jobs()
stop_monitor = timeit.default_timer()
print('Monitoring Run time: ', stop_monitor - start_monitor, 'seconds')
stop = timeit.default_timer()
print('Run time: ', stop - start)



# Clean NBLAST
start = timeit.default_timer()
print("Clean NBLAST...")
vc.nc.commit_list(statements=[
    "MATCH (a:NBLAST) REMOVE a:NBLAST",
    "MATCH (a:Individual)-[r1:has_similar_morphology_to]->(a) WHERE r1.NBLAST_score[0] = 1 DELETE r1",
    "MATCH (a:Individual)-[r1:has_similar_morphology_to]->(b:Individual) MATCH (b)-[r2:has_similar_morphology_to]->(a) WHERE NOT r1.NBLAST_score[0] = r2.NBLAST_score[0] MATCH (b)-[r:has_similar_morphology_to]-(a) WITH r1, r2, AVG(r.NBLAST_score[0]) AS mean SET r1.NBLAST_score=[mean] DELETE r2",
    "MATCH (a:Individual)-[r1:has_similar_morphology_to]->(b:Individual) MATCH (b)-[r2:has_similar_morphology_to]->(a) WHERE r1.NBLAST_score[0] = r2.NBLAST_score[0] DELETE r2",
    "MATCH (a:Individual)-[nblast:has_similar_morphology_to]-(b:Individual) SET a:NBLAST SET b:NBLAST"
])
stop = timeit.default_timer()
print('Run time: ', stop - start)

# Add any missing Project Labels
start = timeit.default_timer()
print("Add any missing Project Labels...")
vc.nc.commit_list(statements=[
    "MATCH (i:Individual)-[:database_cross_reference]->(s:Site {short_form:'catmaid_fafb'}) SET i:FAFB",
    "MATCH (i:Individual)-[:database_cross_reference]->(s:Site {short_form:'catmaid_l1em'}) SET i:L1EM",
    "MATCH (i:Individual)-[:database_cross_reference]->(s:Site {short_form:'catmaid_fanc'}) SET i:FANC",
    "MATCH (i:Individual)-[:database_cross_reference]->(s:Site {short_form:'neuprint_JRC_Hemibrain_1point1'}) SET i:FlyEM_HB",
    "MATCH (i:Individual)-[:database_cross_reference]->(s:Site) WHERE s.short_form IN ['FlyCircuit', 'FlyCircuit1v2'] SET i:FlyCircuit"
])
stop = timeit.default_timer()
print('Run time: ', stop - start)

# Synonym refs that are an ORCID, a curator pseudonym or a URL are resolved by IRI, not by splitting on ':'
# (splitting 'https://orcid.org/0000-...' gave pub '//orcid.org/0000-...' with iri 'http://https///orcid.org/...').
#   ORCID ('https://orcid.org/<id>', 'orcid.org/<id>', 'ORCID:<id>')  -> 'https://orcid.org/<ID>'
#   curator pseudonym listed on a Person node ('GOC:dos', 'FBC:DOS', 'FBC:CP') -> that Person's iri (its ORCID)
#   any other 'http(s)://...' -> the URL itself
# A Person whose iri matches is labelled :pub and cited directly (pdb enforces unique Entity iri, so a second
# node with the curator's ORCID iri cannot exist). Unknown ORCIDs / URLs get a pub node keyed on that iri.
# REF_IRI_EXPR expects `ref`; REF_IRI_PERSON adds the pseudonym lookup and yields `ref_iri` (null for prefix:id refs).
REF_IRI_EXPR = (
    "CASE WHEN ref =~ '(?i).*orcid.*[0-9]{4}-[0-9]{4}-[0-9]{4}-[0-9]{3}[0-9X]$' "
    "THEN 'https://orcid.org/' + toUpper(right(ref, 19)) "
    "WHEN ref =~ '(?i)^https?://.+' THEN ref ELSE NULL END"
)

# Preprints that FBbt still cites although the paper is out: a synonym ref to a key is cited as its value.
# Drop an entry once FBbt cites the published paper itself.
PUB_SUPERSEDED = {
    'doi:10.1101/2023.06.05.543407': 'doi:10.7554/eLife.97766.1',  # Marin et al. 2023 bioRxiv -> eLife 13:RP97766 (2024)
}
SUPERSEDED_MAP = "{" + ", ".join("`%s`: '%s'" % kv for kv in PUB_SUPERSEDED.items()) + "}"
_REF0 = "TRIM(COALESCE(syn.annotations.database_cross_reference[0], ''))"
FIRST_SYN_REF = "coalesce(" + SUPERSEDED_MAP + "[" + _REF0 + "], " + _REF0 + ")"
# iri of a prefix:id pub, as the pub-node creation below writes it (null for other prefixes)
PUB_IRI_EXPR = ("CASE WHEN prefix = 'doi' THEN 'https://doi.org/' + raw_id "
                "WHEN prefix = 'FlyBase' THEN 'http://flybase.org/reports/' + raw_id ELSE NULL END")


def report_iterate(results, what):
    """apoc.periodic.iterate reports failed batches in its result instead of raising: print them, so a batch that
    fails (e.g. on the pdb's unique-iri constraint) is not silently lost, as in run 20261105."""
    for res in results or []:
        try:
            cols = res['columns']
            for d in res['data']:
                row = dict(zip(cols, d['row']))
                if row.get('failedBatches') or row.get('errorMessages'):
                    print("WARNING %s: %s failed batches, %s failed operations: %s" % (
                        what, row.get('failedBatches'), row.get('failedOperations'), row.get('errorMessages')))
        except (KeyError, TypeError):
            continue


def ref_iri_person(carry):
    """Cypher that turns `ref` into `ref_iri`, carrying the variables in `carry` (comma-separated)."""
    return (
        "WITH " + carry + ", " + REF_IRI_EXPR + " AS url_iri "
        "OPTIONAL MATCH (cur:Person) WHERE url_iri IS NULL AND ref CONTAINS ':' AND ref IN coalesce(cur.pseudonyms, []) "
        "WITH " + carry + ", url_iri, head(collect(cur.iri)) AS cur_iri "
        "WITH " + carry + ", coalesce(url_iri, cur_iri) AS ref_iri "
    )

# Create missing pub nodes for synonym references (e.g. DOI-based refs not imported via FlyBase).
# Without this, MATCH (p:pub ...) in the synonym expansion silently drops any synonym whose
# database_cross_reference points to a pub node that doesn't yet exist in the graph.
#
# DOI pub nodes use short_form with ':' '.' '/' all replaced by '_', e.g.:
#   "doi:10.1101/2025.10.09.680999"  →  short_form: "doi_10_1101_2025_10_09_680999"
#   iri: "https://doi.org/10.1101/2025.10.09.680999"
#   DOI: ["10.1101/2025.10.09.680999"]
# FlyBase pub nodes use the ID after ':' as short_form, e.g.:
#   "FlyBase:FBrf0260535"  →  short_form: "FBrf0260535"
start = timeit.default_timer()
print("Creating missing pub nodes for synonym references...")
synonym_types_for_pubs = ["has_exact_synonym", "has_broad_synonym", "has_narrow_synonym", "has_related_synonym"]
create_pub_statements = []
for syn_type in synonym_types_for_pubs:
    create_pub_statements.append(
        "CALL apoc.periodic.iterate("
        "\"MATCH (primary) WHERE EXISTS(primary." + syn_type + ") "
        "UNWIND primary." + syn_type + " AS syn_str "
        "WITH apoc.convert.fromJsonMap(syn_str) AS syn "
        "WHERE EXISTS(syn.annotations.database_cross_reference) "
        "WITH " + FIRST_SYN_REF + " AS ref "
        "WHERE ref <> '' AND ref CONTAINS ':' "
        + ref_iri_person("ref") +
        "WITH ref WHERE ref_iri IS NULL "
        "WITH ref, "
        "SPLIT(ref, ':')[0] AS prefix, "
        "TRIM(SPLIT(ref, ':')[1]) AS raw_id "
        "WITH ref, prefix, raw_id, "
        "CASE WHEN prefix = 'doi' "
        "THEN 'doi_' + REPLACE(REPLACE(TRIM(raw_id), '.', '_'), '/', '_') "
        "ELSE raw_id END AS short_form_val "
        "WITH DISTINCT prefix, raw_id, short_form_val, "
        "CASE WHEN prefix = 'doi' THEN 'https://doi.org/' + raw_id "
        "WHEN prefix = 'FlyBase' THEN 'http://flybase.org/reports/' + raw_id "
        "ELSE 'http://' + prefix + '/' + raw_id END AS iri_val "
        # a node that already has this iri (e.g. a KB pub keyed doi_..._s41586_026_10735_w while this would make
        # doi_..._s41586-026-10735-w) is cited by iri in the expansion below; creating a second one fails the batch
        "OPTIONAL MATCH (other:Entity {iri: iri_val}) "
        "WITH prefix, raw_id, short_form_val, other WHERE other IS NULL "
        "RETURN prefix, raw_id, short_form_val\", "
        "\"MERGE (p:pub {short_form: short_form_val}) "
        "ON CREATE SET "
        "p.iri = CASE "
        "WHEN prefix = 'doi' THEN 'https://doi.org/' + raw_id "
        "WHEN prefix = 'FlyBase' THEN 'http://flybase.org/reports/' + raw_id "
        "ELSE 'http://' + prefix + '/' + raw_id END, "
        "p.curie = CASE WHEN prefix = 'doi' "
        "THEN 'doi:' + REPLACE(REPLACE(raw_id, '.', '_'), '/', '_') "
        "ELSE prefix + ':' + raw_id END, "
        "p.DOI = CASE WHEN prefix = 'doi' THEN [raw_id] ELSE [] END, "
        "p.label = short_form_val, "
        "p.uniqueFacets = ['pub'] "
        "SET p:Entity:Individual\", "
        "{batchSize: 500, iterateList: true})"
    )
    # ORCID / curator / URL refs: cite the matching Person (labelled :pub), else a pub keyed on the iri
    create_pub_statements.append(
        "CALL apoc.periodic.iterate("
        "\"MATCH (primary) WHERE EXISTS(primary." + syn_type + ") "
        "UNWIND primary." + syn_type + " AS syn_str "
        "WITH apoc.convert.fromJsonMap(syn_str) AS syn "
        "WHERE EXISTS(syn.annotations.database_cross_reference) "
        "WITH DISTINCT " + FIRST_SYN_REF + " AS ref "
        "WHERE ref <> '' "
        + ref_iri_person("ref") +
        "WITH DISTINCT ref_iri WHERE ref_iri IS NOT NULL "
        "RETURN ref_iri\", "
        "\"OPTIONAL MATCH (cur:Person {iri: ref_iri}) "
        "FOREACH (_ IN CASE WHEN cur IS NOT NULL THEN [1] ELSE [] END | SET cur:pub) "
        "WITH ref_iri, cur WHERE cur IS NULL "
        "OPTIONAL MATCH (other:Entity {iri: ref_iri}) "
        "WITH ref_iri, other WHERE other IS NULL "
        "MERGE (p:pub {iri: ref_iri}) "
        "ON CREATE SET "
        "p.short_form = CASE WHEN ref_iri STARTS WITH 'https://orcid.org/' "
        "THEN 'orcid_' + replace(substring(ref_iri, 18), '-', '_') "
        "ELSE 'url_' + apoc.text.replace(apoc.text.replace(ref_iri, '^https?://', ''), '[^A-Za-z0-9]+', '_') END, "
        "p.label = CASE WHEN ref_iri STARTS WITH 'https://orcid.org/' "
        "THEN 'ORCID ' + substring(ref_iri, 18) "
        "ELSE apoc.text.replace(ref_iri, '^https?://', '') END, "
        "p.uniqueFacets = ['pub'] "
        "SET p:Entity:Individual\", "
        "{batchSize: 500, iterateList: true})"
    )
report_iterate(vc.nc.commit_list(statements=create_pub_statements), "pub nodes for synonym refs")
stop = timeit.default_timer()
print('Run time: ', stop - start)
start_monitor = timeit.default_timer()
monitor_apoc_jobs()
stop_monitor = timeit.default_timer()
print('Monitoring Run time: ', stop_monitor - start_monitor, 'seconds')

# Expand any missing synonyms
# short_form lookup mirrors the schema above:
#   doi refs  → 'doi_' + replace('.','_') + replace('/','_') on the ID part
#   other refs → SPLIT(ref, ':')[1]  (e.g. FBrf0260535 for FlyBase)
start = timeit.default_timer()
print("Expand any missing synonyms...")
synonym_queries = [
    {"synonym_type": "has_exact_synonym", "scope": "has_exact_synonym"},
    {"synonym_type": "has_broad_synonym", "scope": "has_broad_synonym"},
    {"synonym_type": "has_narrow_synonym", "scope": "has_narrow_synonym"},
    {"synonym_type": "has_related_synonym", "scope": "has_related_synonym"}
]

statements = []
for query in synonym_queries:
    statements.append(
        "CALL apoc.periodic.iterate("
        "\"MATCH (primary) WHERE EXISTS(primary." + query['synonym_type'] + ") RETURN primary\", "
        "\"WITH primary, "
        "REDUCE(syns = [], syn IN primary." + query['synonym_type'] + " | syns + [apoc.convert.fromJsonMap(syn)]) AS syns "
        "UNWIND syns AS syn "
        "WITH primary, syn, " + FIRST_SYN_REF + " AS ref "
        + ref_iri_person("primary, syn, ref") +
        "WITH primary, syn, ref, ref_iri, "
        "CASE WHEN ref <> '' AND ref CONTAINS ':' THEN SPLIT(ref, ':')[0] ELSE NULL END AS prefix, "
        "CASE WHEN ref <> '' AND ref CONTAINS ':' THEN TRIM(SPLIT(ref, ':')[1]) ELSE NULL END AS raw_id "
        "WITH primary, syn, ref, ref_iri, prefix, raw_id, "
        "CASE WHEN prefix = 'doi' AND raw_id IS NOT NULL "
        "THEN 'doi_' + REPLACE(REPLACE(raw_id, '.', '_'), '/', '_') "
        "WHEN raw_id IS NOT NULL THEN raw_id "
        "ELSE 'Unattributed' END AS pub_short_form, "
        "CASE WHEN ref = '' OR NOT ref CONTAINS ':' THEN [syn.value] ELSE [ref] END AS unresolved_ref, "
        "CASE WHEN ref = '' OR NOT ref CONTAINS ':' THEN true ELSE false END AS missing_ref, "
        + PUB_IRI_EXPR + " AS pub_iri "
        "OPTIONAL MATCH (ip:pub {iri: ref_iri}) "
        "OPTIONAL MATCH (sp:pub {short_form: pub_short_form}) WHERE ref_iri IS NULL "
        "OPTIONAL MATCH (dp:pub {iri: pub_iri}) WHERE ref_iri IS NULL AND sp IS NULL "
        "WITH primary, syn, ref, coalesce(ip, sp, dp) AS p, unresolved_ref, missing_ref "
        "WITH primary, syn, ref, p, p IS NULL AS unresolved, unresolved_ref, missing_ref "
        "MATCH (fallback:pub {short_form: 'Unattributed'}) "
        "WITH primary, syn, ref, COALESCE(p, fallback) AS resolved_pub, (unresolved OR missing_ref) AS unresolved, unresolved_ref "
        "MERGE (primary)-[r:has_reference {typ: 'syn', value: [syn.value]}]->(resolved_pub) "
        "ON CREATE SET r += { "
        "iri: 'http://purl.org/dc/terms/references', "
        "scope: '" + query['scope'] + "', "
        "short_form: 'references', "
        "typ: 'syn', "
        "label: 'has_reference', "
        "type: 'Annotation'} "
        "SET r.has_synonym_type = syn.annotations.has_synonym_type "
        "WITH r, unresolved, unresolved_ref "
        "FOREACH (x IN CASE WHEN unresolved THEN [1] ELSE [] END | SET r.unresolved_ref = unresolved_ref)\", "
        "{batchSize: 500, iterateList: true})"
    )

# Commit the statements
report_iterate(vc.nc.commit_list(statements), "synonym has_reference edges")
stop = timeit.default_timer()
print('Run time: ' + str(stop - start))

# Start monitoring after executing all commit_list statements
start_monitor = timeit.default_timer()
monitor_apoc_jobs()
stop_monitor = timeit.default_timer()
print('Monitoring Run time: ', stop_monitor - start_monitor, 'seconds')

# Ensure all deprecated are labelled as such
start = timeit.default_timer()
print("Ensure all deprecated are labelled as such...")
vc.nc.commit_list(statements=[
    "MATCH (n:Individual) WHERE EXISTS(n.deprecated) AND n.deprecated = [true] AND NOT n:Deprecated SET n:Deprecated"
])
stop = timeit.default_timer()
print('Run time: ', stop - start)

# Ensure all xrefs are on separate edges
start = timeit.default_timer()
print("Ensure all xrefs are on separate edges...")
vc.nc.commit_list(statements=[
    "CALL apoc.periodic.iterate('MATCH (n)-[r:database_cross_reference]->(s:Site) WHERE SIZE(r.accession) > 1 RETURN n, s, r', 'SET r.accession = [r.accession[0]] CREATE (n)-[r1:database_cross_reference]->(s) SET r1 = r SET r1.accession = TAIL(r.accession)', {batchSize: 100, parallel: false})"
])
stop = timeit.default_timer()
print('Run time: ', stop - start)

# NBLAST / NeuronBridge similarity edges
# ---------------------------------------
# nblast_load.py resolves every score file outside the graph and writes the result in bulk; see
# its docstring. NBLAST_LOADER=legacy forces the original row-by-row statements below, and they
# are also used automatically if the fast loader cannot get as far as writing (missing DuckDB,
# short of disk, unreadable file).
def legacy_nblast_load():
    global start, stop, start_monitor, stop_monitor
    # ----- START OLD CODE TOBE REMOVED -----

    # Start monitoring after executing commit_list statement
    start_monitor = timeit.default_timer()
    monitor_apoc_jobs()
    stop_monitor = timeit.default_timer()
    print('Monitoring Run time: ', stop_monitor - start_monitor, 'seconds')

    vc.nc.commit_list([
        """
        LOAD CSV WITH HEADERS FROM 'file:///OL_FW_FC_ALL_ALL_SWC.tsv' AS row 
        FIELDTERMINATOR '\\t' 
        MATCH (s:Individual {short_form: row.query}), (b:Individual {short_form: row.target}) 
        WITH s, b, row.score as score
        OPTIONAL MATCH (s)-[r:has_similar_morphology_to]-(b)
        WITH s, b, r, score
        FOREACH (ignoreMe IN CASE WHEN r IS NULL THEN [1] ELSE [] END |
            MERGE (s)-[r:has_similar_morphology_to {
                iri: "http://n2o.neo/custom/has_similar_morphology_to",
                short_form: "has_similar_morphology_to",
                type: "Annotation",
                NBLAST_score: [score]
            }]->(b)
        )
        WITH s, b, r, score
        SET r.NBLAST_score = [score]
        SET s:NBLAST, b:NBLAST
        RETURN count(*) as relationships_processed
        """
    ])

    # Start monitoring after executing commit_list statement
    start_monitor = timeit.default_timer()
    monitor_apoc_jobs()
    stop_monitor = timeit.default_timer()
    print('Monitoring Run time: ', stop_monitor - start_monitor, 'seconds')

    vc.nc.commit_list([
        """
        LOAD CSV WITH HEADERS FROM 'file:///HB_to_HB_OL_FW_FC_SWC.tsv' AS row 
        FIELDTERMINATOR '\\t' 
        MATCH (s:Individual {short_form: row.query}), (b:Individual {short_form: row.target}) 
        WITH s, b, row.score as score
        OPTIONAL MATCH (s)-[r:has_similar_morphology_to]-(b)
        WITH s, b, r, score
        FOREACH (ignoreMe IN CASE WHEN r IS NULL THEN [1] ELSE [] END |
            MERGE (s)-[r:has_similar_morphology_to {
                iri: "http://n2o.neo/custom/has_similar_morphology_to",
                short_form: "has_similar_morphology_to",
                type: "Annotation",
                NBLAST_score: [score]
            }]->(b)
        )
        WITH s, b, r, score
        SET r.NBLAST_score = [score]
        SET s:NBLAST, b:NBLAST
        RETURN count(*) as relationships_processed
        """
    ])

    # --- END OLD CODE TOBE REMOVED ---

    # Start monitoring after executing all commit_list statements
    start_monitor = timeit.default_timer()
    monitor_apoc_jobs()
    stop_monitor = timeit.default_timer()
    print('Monitoring Run time: ', stop_monitor - start_monitor, 'seconds')

    # Process additional SWC <-> SWC NBLAST score files
    import glob
    import re
    start = timeit.default_timer()
    print("Processing additional SWC <-> SWC NBLAST score files...")

    # Find all files matching swc_swc_*.tsv pattern
    swc_files = glob.glob('swc_swc_*.tsv')
    print(f"Found {len(swc_files)} additional SWC files to process: {swc_files}")

    for swc_file in swc_files:
        file_start = timeit.default_timer()
        print(f"Processing {swc_file}...")
    
        # Execute LOAD CSV statement for each file
        vc.nc.commit_list([
            f"""
            LOAD CSV WITH HEADERS FROM 'file:///{swc_file}' AS row 
            FIELDTERMINATOR '\\t' 
            MATCH (s:Individual {{short_form: row.query}}), (b:Individual {{short_form: row.target}}) 
            WITH s, b, row.score as score
            OPTIONAL MATCH (s)-[r:has_similar_morphology_to]-(b)
            WITH s, b, r, score
            FOREACH (ignoreMe IN CASE WHEN r IS NULL THEN [1] ELSE [] END |
                MERGE (s)-[r:has_similar_morphology_to {{
                    iri: "http://n2o.neo/custom/has_similar_morphology_to",
                    short_form: "has_similar_morphology_to",
                    type: "Annotation",
                    NBLAST_score: [score]
                }}]->(b)
            )
            WITH s, b, r, score
            SET r.NBLAST_score = [score]
            SET s:NBLAST, b:NBLAST
            RETURN count(*) as relationships_processed
            """
        ])
    
        # Monitor APOC jobs for this file
        start_monitor = timeit.default_timer()
        monitor_apoc_jobs()
        stop_monitor = timeit.default_timer()
        print(f'Monitoring Run time for {swc_file}: ', stop_monitor - start_monitor, 'seconds')
    
        file_stop = timeit.default_timer()
        print(f'Processing time for {swc_file}: ', file_stop - file_start, 'seconds')

    stop = timeit.default_timer()
    print(f'Total time for additional SWC files: ', stop - start, 'seconds')


    # Loading SPLITS <-> SWC NBLAST scores from CSV
    start = timeit.default_timer()
    print("Loading SPLITS <-> SWC NBLAST scores from CSV...")
    vc.nc.commit_list([
        """ 
        LOAD CSV WITH HEADERS FROM 'file:///splits_swc.tsv' AS row 
        FIELDTERMINATOR '\\t' 
        MATCH (s:Individual {short_form: row.query}), (b:Individual {short_form: row.target}) 
        WITH s, b, row.score as score
        OPTIONAL MATCH (s)-[r:has_similar_morphology_to_part_of]-(b)
        WITH s, b, r, score
        FOREACH (ignoreMe IN CASE WHEN r IS NULL THEN [1] ELSE [] END |
            MERGE (s)-[r:has_similar_morphology_to_part_of {
                iri: "http://n2o.neo/custom/has_similar_morphology_to_part_of",
                short_form: "has_similar_morphology_to_part_of",
                type: "Annotation",
                NBLAST_score: [score]
            }]->(b)
        )
        WITH s, b, r, score
        SET r.NBLAST_score = [score]
        SET s:NBLASTexp, b:NBLASTexp
        RETURN count(*) as relationships_processed
        """
    ])

    # Start monitoring after executing commit_list statement
    start_monitor = timeit.default_timer()
    monitor_apoc_jobs()
    stop_monitor = timeit.default_timer()
    print('Monitoring Run time: ', stop_monitor - start_monitor, 'seconds')
    stop = timeit.default_timer()
    print('Run time: ', stop - start)

    # Process new-format NBLAST score files
    # -------------------------------------
    # Produced by VFB_similarity_import@efficient-nblast (the run-nblast-* Jenkins jobs).
    # These differ from the legacy swc_swc_*.tsv / splits_swc.tsv files above in two ways:
    #   * the pair columns are neuron_1 / neuron_2, not query / target
    #   * pairs are canonicalised (neuron_1 < neuron_2) and filtered on score only, with no
    #     top-N-per-neuron cap, so one template can contribute tens of millions of rows
    # The legacy loaders are left untouched; this block runs after them, so the new scores are
    # applied on top of the old ones. Where an edge already exists the higher score wins, which
    # both avoids duplicate edges and lets a pair scored in more than one template space keep
    # its best match regardless of the order the files are loaded in.
    #
    # Every row above the threshold is loaded. NBLAST_N2N_MIN_SCORE raises that threshold above
    # whatever the producing job used (default 0.25 = load the whole file).
    #
    # Deliberately no per-neuron top-N cap, the way the legacy swc_swc_* files were built: a
    # rank cut applies a different effective score threshold to every neuron, so it surfaces
    # weak matches for a neuron with few partners and hides strong ones for a neuron with many.
    # If volume ever has to come down, raise the score threshold - that cut means the same
    # thing for every neuron.
    start = timeit.default_timer()
    print("Processing new-format NBLAST score files...")

    # (glob, relationship type, node label). nblast_n_2_n_* also covers the
    # nblast_n_2_n_truncated_* hemibrain-bounding-box comparisons. nblast_n_2_split_* is the
    # new-format equivalent of splits_swc.tsv, so it gets the same part_of relationship.
    # Intermediate per-batch caches (<stem>_q<i>_t<j>.tsv) share the output stem and are
    # excluded here as well as in the copy job, in case one is left behind.
    n2n_specs = [
        ('nblast_n_2_n_*.tsv', 'has_similar_morphology_to', 'NBLAST'),
        ('nblast_n_2_split_*.tsv', 'has_similar_morphology_to_part_of', 'NBLASTexp'),
    ]
    # The 2026-10 split table is neuron/pattern (the read below takes either pair).
    # coverage_n_2_pattern_*.tsv is loaded only by nblast_load.py; this fallback leaves it out.
    if glob.glob('coverage_n_2_pattern_*.tsv'):
        print("WARNING: coverage_n_2_pattern_*.tsv present but not loaded by the row-by-row fallback")
    n2n_batch_cache = re.compile(r'_q\d+_t\d+\.tsv$')

    n2n_min_score = float(os.environ.get('NBLAST_N2N_MIN_SCORE', '0.25'))
    n2n_batch_size = int(os.environ.get('NBLAST_N2N_BATCH_SIZE', '10000'))

    for pattern, rel_type, node_label in n2n_specs:
        n2n_files = [f for f in sorted(glob.glob(pattern)) if not n2n_batch_cache.search(f)]
        print(f"Found {len(n2n_files)} {pattern} files to process: {n2n_files}")

        for n2n_file in n2n_files:
            file_start = timeit.default_timer()
            load_file = n2n_file

            print(f"Processing {load_file} -> {rel_type} (min score {n2n_min_score}, batch {n2n_batch_size})...")

            # Driving statement. The \\t below reaches Neo4j as \t inside the outer
            # double-quoted string, which unescapes to a literal tab for FIELDTERMINATOR.
            n2n_read = (
                f"LOAD CSV WITH HEADERS FROM 'file:///{load_file}' AS row "
                f"FIELDTERMINATOR '\\t' "
                f"WITH coalesce(row.neuron_1, row.neuron) AS q, coalesce(row.neuron_2, row.pattern) AS t, row.score AS score "
                f"WHERE q IS NOT NULL AND t IS NOT NULL AND toFloat(score) >= {n2n_min_score} "
                f"RETURN q, t, score"
            )

            # apoc.periodic.iterate prepends UNWIND $_batch ... WITH _batch.q AS q, so this
            # statement uses bare variables, matching the other iterate calls in this file.
            n2n_write = (
                "MATCH (s:Individual {short_form: q}), (b:Individual {short_form: t}) "
                f"OPTIONAL MATCH (s)-[r:{rel_type}]-(b) "
                "FOREACH (ignoreMe IN CASE WHEN r IS NULL THEN [1] ELSE [] END | "
                f"  MERGE (s)-[nr:{rel_type} {{ "
                f"    iri: 'http://n2o.neo/custom/{rel_type}', "
                f"    short_form: '{rel_type}', "
                "    type: 'Annotation' "
                "  }]->(b) "
                "  SET nr.NBLAST_score = [score] "
                ") "
                "FOREACH (ignoreMe IN CASE WHEN r IS NOT NULL AND "
                "         (r.NBLAST_score IS NULL OR toFloat(r.NBLAST_score[0]) < toFloat(score)) "
                "         THEN [1] ELSE [] END | "
                "  SET r.NBLAST_score = [score] "
                ") "
                f"SET s:{node_label}, b:{node_label}"
            )

            # apoc.periodic.iterate rather than a bare LOAD CSV: the VNC file alone is ~40M
            # rows, which will not fit in a single transaction.
            vc.nc.commit_list([
                f'CALL apoc.periodic.iterate("{n2n_read}", "{n2n_write}", '
                f'{{batchSize: {n2n_batch_size}, parallel: false}})'
            ])

            start_monitor = timeit.default_timer()
            monitor_apoc_jobs()
            stop_monitor = timeit.default_timer()
            print(f'Monitoring Run time for {load_file}: ', stop_monitor - start_monitor, 'seconds')

            file_stop = timeit.default_timer()
            print(f'Processing time for {load_file}: ', file_stop - file_start, 'seconds')

    stop = timeit.default_timer()
    print(f'Total time for new-format NBLAST files: ', stop - start, 'seconds')


    # Add Neuronbridge Hemibrain <-> slide code top 20 scores using USING PERIODIC COMMIT
    start = timeit.default_timer()
    print("Add Neuronbridge Hemibrain <-> slide code top 20 scores...")

    vc.nc.commit_list([
        """
        LOAD CSV WITH HEADERS FROM 'file:///top20_scores_agg_short_forms.tsv' AS row 
        FIELDTERMINATOR '\\t'
        MATCH (s:Individual {short_form: row.`n.short_form_x`}), (b:Individual {short_form: row.`n.short_form_y`})
        WITH s, b, row.score as score
        OPTIONAL MATCH (s)-[r:has_similar_morphology_to_part_of]-(b)
        WITH s, b, r, score
        FOREACH (ignoreMe IN CASE WHEN r IS NULL THEN [1] ELSE [] END |
            MERGE (s)-[r:has_similar_morphology_to_part_of {
                iri: "http://n2o.neo/custom/has_similar_morphology_to_part_of",
                short_form: "has_similar_morphology_to_part_of",
                type: "Annotation",
                neuronbridge_score: [score]
            }]->(b)
        )
        WITH s, b, r, score
        SET r.neuronbridge_score = [score]
        SET s:neuronbridge, b:neuronbridge
        RETURN count(*) as relationships_processed;
        """
    ])

    stop = timeit.default_timer()
    print('Run time: ', stop - start)


import re as _re
if os.environ.get("NBLAST_LOADER", "fast") == "legacy":
    print("NBLAST_LOADER=legacy: using the row-by-row NBLAST statements", flush=True)
    legacy_nblast_load()
else:
    import nblast_load
    try:
        nblast_load.load_all(str(os.environ.get("PDBserver")), str(os.environ.get("PDBpass")))
    except nblast_load.PreWriteError as e:
        # the polishing step fails on error/exception/failed in this log, and falling back is not one
        reason = _re.sub(r"(?i)error|exception|failed|time-out", "fault", str(e))
        print(f"WARNING: fast NBLAST loader stopped before writing ({reason}); using the row-by-row statements", flush=True)
        legacy_nblast_load()


# Start monitoring after executing all commit_list statements
start_monitor = timeit.default_timer()
monitor_apoc_jobs()
stop_monitor = timeit.default_timer()
print('Monitoring Run time: ', stop_monitor - start_monitor, 'seconds')


# Add any missing unique facets
start = timeit.default_timer()
print("Add any missing unique facets...")
vc.nc.commit_list(statements=[
    "MATCH (n:Deprecated) WHERE NOT EXISTS(n.uniqueFacets) AND NOT n.short_form STARTS WITH 'VFBc_' SET n.uniqueFacets=['Deprecated']",
    "MATCH (n:Deprecated) WHERE EXISTS(n.uniqueFacets) AND NOT n.short_form STARTS WITH 'VFBc_' AND NOT 'Deprecated' IN n.uniqueFacets SET n.uniqueFacets=n.uniqueFacets + ['Deprecated']",
    "MATCH (n:DataSet) WHERE NOT EXISTS(n.uniqueFacets) AND NOT n.short_form STARTS WITH 'VFBc_' SET n.uniqueFacets=['DataSet']",
    "MATCH (n:pub) WHERE NOT EXISTS(n.uniqueFacets) AND NOT n.short_form STARTS WITH 'VFBc_' SET n.uniqueFacets=['pub']",
    "MATCH (n:Person) WHERE NOT EXISTS(n.uniqueFacets) AND NOT n.short_form STARTS WITH 'VFBc_' SET n.uniqueFacets=['Person']",
    "MATCH (n:Site) WHERE NOT EXISTS(n.uniqueFacets) AND NOT n.short_form STARTS WITH 'VFBc_' SET n.uniqueFacets=['Site']",
    "MATCH (n:API) WHERE NOT EXISTS(n.uniqueFacets) AND NOT n.short_form STARTS WITH 'VFBc_' SET n.uniqueFacets=['API']",
    "MATCH (n:License) WHERE NOT EXISTS(n.uniqueFacets) AND NOT n.short_form STARTS WITH 'VFBc_' SET n.uniqueFacets=['License']",
    "MATCH (n:Expression_pattern:Split) WHERE NOT EXISTS(n.uniqueFacets) AND NOT n.short_form STARTS WITH 'VFBc_' SET n.uniqueFacets=['Expression_pattern','Split']",
    "MATCH (n:Expression_pattern) WHERE NOT EXISTS(n.uniqueFacets) AND NOT n.short_form STARTS WITH 'VFBc_' SET n.uniqueFacets=['Expression_pattern']",
    "MATCH (n:Class) WHERE NOT EXISTS(n.uniqueFacets) AND n.short_form STARTS WITH 'FBtp' SET n.uniqueFacets=['Transgenic_Construct']",
    "MATCH (n:Class) WHERE NOT EXISTS(n.uniqueFacets) AND n.short_form STARTS WITH 'FBti' SET n.uniqueFacets=['Insertion']",
    "MATCH (n:Class) WHERE NOT EXISTS(n.uniqueFacets) AND n.short_form STARTS WITH 'FBal' SET n.uniqueFacets=['Allele']",
    "MATCH (n:Class) WHERE NOT EXISTS(n.uniqueFacets) AND n.short_form STARTS WITH 'FBgn' SET n.uniqueFacets=['Gene']",
    "MATCH (n:Class) WHERE NOT EXISTS(n.uniqueFacets) AND n.short_form STARTS WITH 'FBrf' SET n.uniqueFacets=['FB_Reference']",
    "MATCH (n:Class) WHERE NOT EXISTS(n.uniqueFacets) AND n.short_form STARTS WITH 'FBim' SET n.uniqueFacets=['FB_Image']",
    "MATCH (n:Class) WHERE NOT EXISTS(n.uniqueFacets) AND n.short_form STARTS WITH 'FBdv' SET n.uniqueFacets=['Stage']",
    "MATCH (n:Class) WHERE n.short_form STARTS WITH 'FBdv' SET n:Stage",
    "MATCH (n:Class) WHERE n.short_form STARTS WITH 'FBgn' SET n:Gene",
    "MATCH (n:Class) WHERE NOT EXISTS(n.uniqueFacets) SET n.uniqueFacets=['Class']",
    "MATCH (n:Split) WHERE EXISTS(n.uniqueFacets) AND NOT n.short_form STARTS WITH 'VFBc_' AND NOT 'Split' IN n.uniqueFacets SET n.uniqueFacets=n.uniqueFacets + ['Split']"
])
stop = timeit.default_timer()
print('Run time: ', stop - start)

# Fixes for scRNAseq DataSets
start = timeit.default_timer()
print("Fixes for scRNAseq DataSets...")
vc.nc.commit_list(statements=[
    "MATCH (n:DataSet) WHERE n.short_form STARTS WITH 'FBlc' SET n:hasScRNAseq SET n:scRNAseq_DataSet",
    "MATCH (n:DataSet)<-[:has_source]-(:Individual)<-[:depicts]-(:Individual)-[:in_register_with]->(:Template) SET n:has_image",
    "MATCH (a)-[r1:licence]->(l:License) MERGE (a)-[r2:has_license]->(l) ON CREATE SET r2=r1 SET r2.label='has_license' DELETE r1",
    "MATCH (n:Cluster) WHERE EXISTS(n.uniqueFacets) AND NOT 'Cluster' IN n.uniqueFacets SET n.uniqueFacets= n.uniqueFacets + 'Cluster'",
    "MATCH (primary:Individual:Cluster)-[e:expresses]->(g:Gene:Class) SET g:hasScRNAseq",
    "MATCH (parent:Cell)<-[:SUBCLASSOF*]-(primary:Class)<-[:composed_primarily_of]-(c:Cluster)-[:has_source]->(ds:scRNAseq_DataSet) SET primary:hasScRNAseq SET parent:hasScRNAseq",
    # Bulk RNA-seq of driver-sorted cells (vfb-EPseq-ontology): the Dataset carries
    # BulkRNAseq_DataSet / hasBulkRNAseq from its file; label what its Samples reach, as
    # for scRNAseq Clusters above: the genes they express, their driver (expression
    # pattern) classes, and the FBbt types they are composed primarily of, with parent cells.
    "MATCH (:BulkRNAseq_DataSet)<-[:has_source]-(s:Individual:Sample)-[:expresses]->(g:Gene:Class) WITH DISTINCT g SET g:hasBulkRNAseq",
    "MATCH (:BulkRNAseq_DataSet)<-[:has_source]-(s:Individual:Sample)-[:INSTANCEOF]->(ep:Class:Expression_pattern) SET ep:hasBulkRNAseq",
    "MATCH (parent:Cell)<-[:SUBCLASSOF*]-(primary:Class)<-[:composed_primarily_of]-(s:Individual:Sample)-[:has_source]->(ds:BulkRNAseq_DataSet) SET primary:hasBulkRNAseq SET parent:hasBulkRNAseq",
    """
    MATCH ()-[r:expresses]->()
    WHERE EXISTS(r.expression_level)
    WITH r, SPLIT(TOSTRING(r.expression_level[0]), '.') AS parts
    WITH SIZE(parts[0]) AS beforeDecimalLength, SIZE(parts[1]) AS afterDecimalLength, r
    WITH MAX(beforeDecimalLength) AS maxBeforeDecimal, MAX(afterDecimalLength) AS maxAfterDecimal, COLLECT(r) AS relationships
    UNWIND relationships AS r
    WITH maxBeforeDecimal, maxAfterDecimal, r, SPLIT(TOSTRING(r.expression_level[0]), '.') AS parts
    WITH maxBeforeDecimal, maxAfterDecimal, r, parts,
         apoc.text.lpad(parts[0], maxBeforeDecimal, '0') AS beforeDecimalPadded,
         apoc.text.rpad(parts[1], maxAfterDecimal, '0') AS afterDecimalPadded
    SET r.expression_level_padded = [beforeDecimalPadded + '.' + afterDecimalPadded]
    """
])
stop = timeit.default_timer()
print('Run time: ', stop - start)

# Fix individual images missing a stage label. Class-based stage inference
# (the normal route) misses two known cases: EM/connectome individuals typed
# only against the generic FBbt "neuron" root (no leaf class, so no stage
# parentage - see e.g. Xu2020Neurons), and individuals typed against synthetic
# per-line VFBexp_FBtp* "whole expression pattern" stub classes that sit
# outside the FBbt anatomy hierarchy entirely (e.g. Dickson2017, Xie2018,
# Hampel2017). Both are still recoverable: every registered image is aligned
# to a Template, and every VFB_-prefixed Template already carries a correct
# Adult/Larva flag, so read the stage off that instead of the class.
#
# Scope is deliberately Individual:has_image AND short_form STARTS WITH
# 'VFB_' - has_image alone also matches DataSet nodes (DataSet is itself an
# Individual, and the "Fixes for scRNAseq DataSets" step below already sets
# has_image on qualifying DataSet nodes), which have no registered template
# of their own and would just show up as unresolvable noise; short_form
# STARTS WITH 'VFB_' excludes those. Dropping has_image entirely instead
# (Individual + short_form STARTS WITH 'VFB_' alone) was tried and rejected -
# it also pulls in ~118k individuals that are real anatomy individuals but
# were never registered to any template at all (e.g. connectome-only nodes
# known solely from connectivity), which this fix has no way to resolve.
#
# Audited against pdb 2026-09-01: 27,704 individuals resolve this way, all to
# Adult, none to Larva, none ambiguous (no individual's registered templates
# span both stages).
start = timeit.default_timer()
print("Fix individual images missing a stage label via their registered template...")
vc.nc.commit_list(statements=[
    "CALL apoc.periodic.iterate("
    "'MATCH (i:Individual:has_image) WHERE i.short_form STARTS WITH \"VFB_\" AND NOT i:Adult AND NOT i:Larva "
    "MATCH (i)<-[:depicts]-(:Individual)-[:in_register_with]->(:Template)-[:depicts]->(at:Template) "
    "WHERE at:Adult OR at:Larva "
    "RETURN DISTINCT i, at', "
    "'FOREACH (_ IN CASE WHEN at:Adult THEN [1] ELSE [] END | SET i:Adult) "
    "FOREACH (_ IN CASE WHEN at:Larva THEN [1] ELSE [] END | SET i:Larva)', "
    "{batchSize: 500, parallel: false})"
])
start_monitor = timeit.default_timer()
monitor_apoc_jobs()
stop_monitor = timeit.default_timer()
print('Monitoring Run time: ', stop_monitor - start_monitor, 'seconds')
stop = timeit.default_timer()
print('Run time: ', stop - start)

# Add DataSet-level stage & content-type labels, derived from the images each
# dataset contains, so a DataSet can be filtered by what it holds without first
# hopping through its images. Presence-based, like the has_neuron_connectivity/
# NBLAST/NBLASTexp flags above and the has_image flag below - a dataset can
# legitimately be both Adult and Larva, or Neuron + Split + Expression_pattern
# at once (e.g. a split-GAL4 dataset), so this is not a majority vote.
start = timeit.default_timer()
print("Add DataSet-level stage and content-type labels...")
vc.nc.commit_list(statements=[
    "MATCH (i:Individual:has_image)-[:has_source]->(d:DataSet) "
    "WITH d, "
    "sum(CASE WHEN i:Adult THEN 1 ELSE 0 END) AS n_adult, "
    "sum(CASE WHEN i:Larva THEN 1 ELSE 0 END) AS n_larva, "
    "sum(CASE WHEN i:Neuron THEN 1 ELSE 0 END) AS n_neuron, "
    "sum(CASE WHEN i:Split THEN 1 ELSE 0 END) AS n_split, "
    "sum(CASE WHEN i:Expression_pattern THEN 1 ELSE 0 END) AS n_ep, "
    "sum(CASE WHEN i:Expression_pattern_fragment THEN 1 ELSE 0 END) AS n_epf, "
    "sum(CASE WHEN i:has_neuron_connectivity THEN 1 ELSE 0 END) AS n_conn, "
    "sum(CASE WHEN i:NBLAST THEN 1 ELSE 0 END) AS n_nblast, "
    "sum(CASE WHEN i:NBLASTexp THEN 1 ELSE 0 END) AS n_nblastexp "
    "FOREACH (_ IN CASE WHEN n_adult > 0 THEN [1] ELSE [] END | SET d:Adult) "
    "FOREACH (_ IN CASE WHEN n_larva > 0 THEN [1] ELSE [] END | SET d:Larva) "
    "FOREACH (_ IN CASE WHEN n_neuron > 0 THEN [1] ELSE [] END | SET d:Neuron) "
    "FOREACH (_ IN CASE WHEN n_split > 0 THEN [1] ELSE [] END | SET d:Split) "
    "FOREACH (_ IN CASE WHEN n_ep > 0 THEN [1] ELSE [] END | SET d:Expression_pattern) "
    "FOREACH (_ IN CASE WHEN n_epf > 0 THEN [1] ELSE [] END | SET d:Expression_pattern_fragment) "
    "FOREACH (_ IN CASE WHEN n_conn > 0 THEN [1] ELSE [] END | SET d:has_neuron_connectivity) "
    "FOREACH (_ IN CASE WHEN n_nblast > 0 THEN [1] ELSE [] END | SET d:NBLAST) "
    "FOREACH (_ IN CASE WHEN n_nblastexp > 0 THEN [1] ELSE [] END | SET d:NBLASTexp)"
])
stop = timeit.default_timer()
print('Run time: ', stop - start)

# Remove any unique facet duplicates
start = timeit.default_timer()
print("Remove any unique facet duplicates...")
vc.nc.commit_list(statements=[
    "MATCH (n) WHERE EXISTS(n.uniqueFacets) SET n.uniqueFacets = apoc.coll.toSet(n.uniqueFacets)"
])
stop = timeit.default_timer()
print('Run time: ', stop - start)

# Expand term_replace_by parameter into edge links
start = timeit.default_timer()
print("Expand term_replace_by parameter into edge links...")
vc.nc.commit_list(statements=[
    "MATCH (n:Deprecated) WHERE EXISTS(n.term_replaced_by) AND NOT (n)-[:term_replaced_by]->() WITH n, REPLACE(n.term_replaced_by[0], ':', '_') AS id MATCH (r {short_form: id}) MERGE (n)-[t:term_replaced_by]->(r) ON CREATE SET t.iri = 'http://purl.obolibrary.org/obo/IAO_0100001', t.short_form = 'IAO_0100001', t.type = 'Annotation', t.label = 'term replaced by'"
])
stop = timeit.default_timer()
print('Run time: ', stop - start)

# Fix targeted schema issues
start = timeit.default_timer()
print("Fix targeted schema issues...")
vc.nc.commit_list(statements=[
    "MATCH ()-[r]->() WHERE EXISTS(r.pub) SET r.pub = r.pub + []",
    "MATCH ()-[r]->() WHERE EXISTS(r.typ) SET r.typ = (r.typ + [])[0]",
    "MATCH (n:pub) WHERE n.short_form STARTS WITH 'FBrf' AND NOT EXISTS(n.FlyBase) SET n.FlyBase = [n.short_form]",
    "MATCH (n:pub) WHERE EXISTS(n.FlyBase) SET n.FlyBase = [] + n.FlyBase"
])
stop = timeit.default_timer()
print('Run time: ', stop - start)

# Fix xref labels being used instead of label_rdfs
start = timeit.default_timer()
print("Fix xref labels being used instead of label_rdfs...")
vc.nc.commit_list(statements=[
    "MATCH (n) WHERE n.short_form = n.label AND EXISTS(n.label_rdfs) AND NOT n.label_rdfs[0] = n.label SET n.label=n.label_rdfs[0]",
    "MATCH (c:Class) WHERE c.label STARTS WITH 'wiki' AND EXISTS(c.label_rdfs) SET c.label = c.label_rdfs[0]",
    "MATCH (c:Class) WHERE c.short_form STARTS WITH 'GO_' AND NOT c.label = c.label_rdfs[0] SET c.label = c.label_rdfs[0]"
])
stop = timeit.default_timer()
print('Run time: ', stop - start)


# Create a list of Cypher statements for lineage_0 to lineage_30
start = timeit.default_timer()
print("Adding numerical lineage labels...")
lineage_statements = []
for i in range(31):  # 0 to 30 inclusive
    lineage_label = f"lineage_{i}"
    lineage_statements.append(
        f"MATCH (n:{lineage_label}) WHERE EXISTS(n.uniqueFacets) AND NOT '{lineage_label}' IN n.uniqueFacets "
        f"SET n.uniqueFacets = n.uniqueFacets + ['{lineage_label}']"
    )
    lineage_statements.append(
        f"MATCH (n:{lineage_label}) WHERE NOT EXISTS(n.uniqueFacets) SET n.uniqueFacets = ['{lineage_label}']"
    )

# Execute the lineage label statements
vc.nc.commit_list(statements=lineage_statements)
stop = timeit.default_timer()
print('Run time: ', stop - start)

# Add official named lineage labels to uniqueFacets
start = timeit.default_timer()
print("Adding official named lineage labels...")

# First, query all class labels ending with " lineage neuron"
query = """
MATCH (n:Class) WHERE n.label ENDS WITH ' lineage neuron' 
RETURN DISTINCT n.label as label
"""
named_lineages_result = vc.nc.commit_list(statements=[query])

# Transform results and create update statements
named_lineage_statements = []
if named_lineages_result and 'data' in named_lineages_result[0] and named_lineages_result[0]['data']:
    for record in named_lineages_result[0]['data']:
        # Extract the lineage name (remove " lineage neuron" suffix)
        lineage_name = record['row'][0].replace(' lineage neuron', '')
        # Create the new format: lineage_X
        lineage_label = f"lineage_{lineage_name}"
        
        # Create statements to update uniqueFacets, using backticks to escape special characters
        named_lineage_statements.append(
            f"MATCH (n:`{lineage_label}`) WHERE EXISTS(n.uniqueFacets) AND NOT '{lineage_label}' IN n.uniqueFacets "
            f"SET n.uniqueFacets = n.uniqueFacets + ['{lineage_label}']"
        )
        named_lineage_statements.append(
            f"MATCH (n:`{lineage_label}`) WHERE NOT EXISTS(n.uniqueFacets) SET n.uniqueFacets = ['{lineage_label}']"
        )

# Execute the named lineage label statements
if named_lineage_statements:
    vc.nc.commit_list(statements=named_lineage_statements)
    
stop = timeit.default_timer()
print('Run time: ', stop - start)

# Start monitoring after executing all commit_list statements
start_monitor = timeit.default_timer()
monitor_apoc_jobs()
stop_monitor = timeit.default_timer()
print('Monitoring Run time: ', stop_monitor - start_monitor, 'seconds')

# FlyBase self_xref: the KB loaders write 'FlyBase' but the FlyBase Site's short_form is 'FlyBaseSite', so term info
# found no Site and lost its FlyBase link; FBco/FBtp/FBal classes never got a marker. See flybase_self_xref.py.
import flybase_self_xref
flybase_self_xref.normalise_flybase_self_xref(vc.nc)

# Adding version
version = 'PDBv' + time.strftime('%Y-%m-%d')
vc.nc.commit_list(statements=["MERGE (v:API:Individual {short_form:'version'}) SET v.label='" + version + "' ;"])
