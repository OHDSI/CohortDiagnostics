-- Rename result tables to their cd_ prefixed names.
--
-- CohortDiagnostics 4.0.0 follows the HADES convention where the namespace
-- supplies the table prefix, so results can share a schema with other HADES
-- packages. This migration renames existing tables in place; no data is moved.
--
-- The sql_server file is the reference implementation. Platform folders must
-- contain a file of the same name, even where the statement is unchanged.
{DEFAULT @table_prefix = ''}

ALTER TABLE @database_schema.@table_prefixcohort RENAME TO @table_prefixcd_cohort;
ALTER TABLE @database_schema.@table_prefixsubset_definition RENAME TO @table_prefixcd_subset_definition;
ALTER TABLE @database_schema.@table_prefixcohort_count RENAME TO @table_prefixcd_cohort_count;
ALTER TABLE @database_schema.@table_prefixcohort_inclusion RENAME TO @table_prefixcd_cohort_inclusion;
ALTER TABLE @database_schema.@table_prefixcohort_inc_result RENAME TO @table_prefixcd_cohort_inc_result;
ALTER TABLE @database_schema.@table_prefixcohort_inc_stats RENAME TO @table_prefixcd_cohort_inc_stats;
ALTER TABLE @database_schema.@table_prefixcohort_overlap RENAME TO @table_prefixcd_cohort_overlap;
ALTER TABLE @database_schema.@table_prefixcohort_relationships RENAME TO @table_prefixcd_cohort_relationships;
ALTER TABLE @database_schema.@table_prefixconcept RENAME TO @table_prefixcd_concept;
ALTER TABLE @database_schema.@table_prefixconcept_ancestor RENAME TO @table_prefixcd_concept_ancestor;
ALTER TABLE @database_schema.@table_prefixconcept_relationship RENAME TO @table_prefixcd_concept_relationship;
ALTER TABLE @database_schema.@table_prefixconcept_sets RENAME TO @table_prefixcd_concept_sets;
ALTER TABLE @database_schema.@table_prefixconcept_synonym RENAME TO @table_prefixcd_concept_synonym;
ALTER TABLE @database_schema.@table_prefixdatabase RENAME TO @table_prefixcd_database;
ALTER TABLE @database_schema.@table_prefixdomain RENAME TO @table_prefixcd_domain;
ALTER TABLE @database_schema.@table_prefixincidence_rate RENAME TO @table_prefixcd_incidence_rate;
ALTER TABLE @database_schema.@table_prefixincluded_source_concept RENAME TO @table_prefixcd_included_source_concept;
ALTER TABLE @database_schema.@table_prefixinclusion_rule_stats RENAME TO @table_prefixcd_inclusion_rule_stats;
ALTER TABLE @database_schema.@table_prefixindex_event_breakdown RENAME TO @table_prefixcd_index_event_breakdown;
ALTER TABLE @database_schema.@table_prefixmetadata RENAME TO @table_prefixcd_metadata;
ALTER TABLE @database_schema.@table_prefixorphan_concept RENAME TO @table_prefixcd_orphan_concept;
ALTER TABLE @database_schema.@table_prefixrelationship RENAME TO @table_prefixcd_relationship;
ALTER TABLE @database_schema.@table_prefixresolved_concepts RENAME TO @table_prefixcd_resolved_concepts;
ALTER TABLE @database_schema.@table_prefixtemporal_analysis_ref RENAME TO @table_prefixcd_temporal_analysis_ref;
ALTER TABLE @database_schema.@table_prefixtemporal_covariate_ref RENAME TO @table_prefixcd_temporal_covariate_ref;
ALTER TABLE @database_schema.@table_prefixtemporal_covariate_value RENAME TO @table_prefixcd_temporal_covariate_value;
ALTER TABLE @database_schema.@table_prefixtemporal_covariate_value_dist RENAME TO @table_prefixcd_temporal_covariate_value_dist;
ALTER TABLE @database_schema.@table_prefixtemporal_time_ref RENAME TO @table_prefixcd_temporal_time_ref;
ALTER TABLE @database_schema.@table_prefixtime_series RENAME TO @table_prefixcd_time_series;
ALTER TABLE @database_schema.@table_prefixvisit_context RENAME TO @table_prefixcd_visit_context;
ALTER TABLE @database_schema.@table_prefixvocabulary RENAME TO @table_prefixcd_vocabulary;
ALTER TABLE @database_schema.@table_prefixcohort_summary_stats RENAME TO @table_prefixcd_cohort_summary_stats;
