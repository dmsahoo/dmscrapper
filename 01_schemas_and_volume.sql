/* =====================================================================
   01_schemas_and_volume.sql
   The four schemas of the internal workspace (P02 <branch>_<project>_<layer>) and the Bronze volume.
   The volume is EXTERNAL (client standard): its files live in the ADLS folder ${volume_location}.
   Before running: the admin creates a storage credential and an external location that covers that
   folder, and grants CREATE EXTERNAL VOLUME on the external location to whoever runs this file.
   The folder must not overlap a managed storage location or another table or volume.
   Placeholders ${...} are filled from config/<env>.yaml by notebooks/00_run_ddl.
   ===================================================================== */

CREATE SCHEMA IF NOT EXISTS ${catalog}.${bronze_schema}
COMMENT 'RCM Bronze: raw copies of the regulatory documents and their copy log';

CREATE SCHEMA IF NOT EXISTS ${catalog}.${silver_schema}
COMMENT 'RCM Silver: extracted text of every document version';

CREATE SCHEMA IF NOT EXISTS ${catalog}.${gold_schema}
COMMENT 'RCM Gold: chunks, CPDAP CPL records, differences and the app views';

CREATE SCHEMA IF NOT EXISTS ${catalog}.${ai_schema}
COMMENT 'RCM AI: embeddings, agent tools, vector index, app log and traces';

CREATE EXTERNAL VOLUME IF NOT EXISTS ${catalog}.${bronze_schema}.${volume}
LOCATION '${volume_location}'
COMMENT 'Documents copied from the external landing storage after the malware scan (external volume)';
