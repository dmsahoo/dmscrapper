# Databricks notebook source
# SSO internal rollback: remove the fake versions of the SSO documents in the noise list.
# Internal workspace, Serverless. Run first with DRY_RUN = True (counts only), then False.
# Rule per table: keep the LOWEST stored version of each listed document, delete higher versions,
# and renumber what is kept to version 1. document_diff rows of these documents are deleted.
# rule_versions is NOT touched here: rerun the rule versioning notebook afterwards.

DRY_RUN = True      # change to False for the real run, after checking the counts

LIST_TABLE = 'ucaiextdev.sng_rcm_ai.sso_noise_list_20261220'
KEEP_LOWEST_TABLES = [
    'ucaidev.sng_rcm_bronze.document_copy_log',
    'ucaidev.sng_rcm_silver.document_content',
    'ucaidev.sng_rcm_gold.document_chunks',
    'ucaidev.sng_rcm_gold.document_analysis',
    'ucaidev.sng_rcm_ai.chunk_embeddings',
]
DELETE_ALL_TABLES = ['ucaidev.sng_rcm_gold.document_diff']
VERSION_NAMES = ['version', 'document_version', 'doc_version', 'content_version', 'source_version']

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql import functions as F

docs = spark.table(LIST_TABLE).select('document_id').distinct()
print('Documents in the noise list:', docs.count())


def version_column(table_name):
    columns = {c.lower(): c for c in spark.table(table_name).columns}
    if 'document_id' not in columns:
        return None, 'no document_id column'
    for name in VERSION_NAMES:
        if name in columns:
            return columns[name], None
    return None, 'no version column'


report = []
for table_name in KEEP_LOWEST_TABLES:
    if not spark.catalog.tableExists(table_name):
        report.append((table_name, 'table not found, skipped', 0, 0))
        continue
    vcol, problem = version_column(table_name)
    if vcol is None:
        report.append((table_name, problem + ', skipped', 0, 0))
        continue
    rows = spark.table(table_name).join(docs, 'document_id')
    keep = rows.groupBy('document_id').agg(F.min(vcol).alias('keep_version'))
    marked = rows.join(keep, 'document_id')
    to_delete = marked.where(F.col(vcol) > F.col('keep_version')).count()
    to_renumber = marked.where((F.col(vcol) == F.col('keep_version')) & (F.col(vcol) > 1)).count()
    report.append((table_name, 'version column: ' + vcol, to_delete, to_renumber))
    if not DRY_RUN:
        target = DeltaTable.forName(spark, table_name)
        (target.alias('t').merge(keep.alias('s'), 't.document_id = s.document_id')
         .whenMatchedDelete(condition=f't.`{vcol}` > s.keep_version')
         .execute())
        (target.alias('t').merge(keep.alias('s'), 't.document_id = s.document_id')
         .whenMatchedUpdate(condition=f't.`{vcol}` > 1', set={vcol: F.lit(1)})
         .execute())

for table_name in DELETE_ALL_TABLES:
    if not spark.catalog.tableExists(table_name):
        report.append((table_name, 'table not found, skipped', 0, 0))
        continue
    to_delete = spark.table(table_name).join(docs, 'document_id').count()
    report.append((table_name, 'all rows of listed documents', to_delete, 0))
    if not DRY_RUN:
        (DeltaTable.forName(spark, table_name).alias('t')
         .merge(docs.alias('s'), 't.document_id = s.document_id')
         .whenMatchedDelete()
         .execute())

display(spark.createDataFrame(report, 'table string, rule string, rows_deleted long, rows_set_to_version_1 long'))
print('DRY RUN: nothing changed.' if DRY_RUN else 'DONE: changes applied.')
