-- Rename result tables to their cd_ prefixed names.
--
-- CohortDiagnostics 4.0.0 follows the HADES convention where the namespace
-- supplies the table prefix, so results can share a schema with other HADES
-- packages. This migration renames existing tables in place; no data is moved.
--
-- Guarded so it is safe to re-run. Platform folders must
-- contain a file of the same name, even where the statement is unchanged.
{DEFAULT @table_prefix = ''}

DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixcohort')
     AND NOT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixcd_cohort')
  THEN
    ALTER TABLE @database_schema.@table_prefixcohort RENAME TO @table_prefixcd_cohort;
  END IF;
END $$;
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixsubset_definition')
     AND NOT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixcd_subset_definition')
  THEN
    ALTER TABLE @database_schema.@table_prefixsubset_definition RENAME TO @table_prefixcd_subset_definition;
  END IF;
END $$;
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixcohort_count')
     AND NOT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixcd_cohort_count')
  THEN
    ALTER TABLE @database_schema.@table_prefixcohort_count RENAME TO @table_prefixcd_cohort_count;
  END IF;
END $$;
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixcohort_inclusion')
     AND NOT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixcd_cohort_inclusion')
  THEN
    ALTER TABLE @database_schema.@table_prefixcohort_inclusion RENAME TO @table_prefixcd_cohort_inclusion;
  END IF;
END $$;
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixcohort_inc_result')
     AND NOT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixcd_cohort_inc_result')
  THEN
    ALTER TABLE @database_schema.@table_prefixcohort_inc_result RENAME TO @table_prefixcd_cohort_inc_result;
  END IF;
END $$;
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixcohort_inc_stats')
     AND NOT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixcd_cohort_inc_stats')
  THEN
    ALTER TABLE @database_schema.@table_prefixcohort_inc_stats RENAME TO @table_prefixcd_cohort_inc_stats;
  END IF;
END $$;
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixcohort_overlap')
     AND NOT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixcd_cohort_overlap')
  THEN
    ALTER TABLE @database_schema.@table_prefixcohort_overlap RENAME TO @table_prefixcd_cohort_overlap;
  END IF;
END $$;
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixcohort_relationships')
     AND NOT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixcd_cohort_relationships')
  THEN
    ALTER TABLE @database_schema.@table_prefixcohort_relationships RENAME TO @table_prefixcd_cohort_relationships;
  END IF;
END $$;
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixconcept')
     AND NOT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixcd_concept')
  THEN
    ALTER TABLE @database_schema.@table_prefixconcept RENAME TO @table_prefixcd_concept;
  END IF;
END $$;
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixconcept_ancestor')
     AND NOT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixcd_concept_ancestor')
  THEN
    ALTER TABLE @database_schema.@table_prefixconcept_ancestor RENAME TO @table_prefixcd_concept_ancestor;
  END IF;
END $$;
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixconcept_relationship')
     AND NOT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixcd_concept_relationship')
  THEN
    ALTER TABLE @database_schema.@table_prefixconcept_relationship RENAME TO @table_prefixcd_concept_relationship;
  END IF;
END $$;
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixconcept_sets')
     AND NOT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixcd_concept_sets')
  THEN
    ALTER TABLE @database_schema.@table_prefixconcept_sets RENAME TO @table_prefixcd_concept_sets;
  END IF;
END $$;
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixconcept_synonym')
     AND NOT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixcd_concept_synonym')
  THEN
    ALTER TABLE @database_schema.@table_prefixconcept_synonym RENAME TO @table_prefixcd_concept_synonym;
  END IF;
END $$;
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixdatabase')
     AND NOT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixcd_database')
  THEN
    ALTER TABLE @database_schema.@table_prefixdatabase RENAME TO @table_prefixcd_database;
  END IF;
END $$;
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixdomain')
     AND NOT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixcd_domain')
  THEN
    ALTER TABLE @database_schema.@table_prefixdomain RENAME TO @table_prefixcd_domain;
  END IF;
END $$;
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixincidence_rate')
     AND NOT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixcd_incidence_rate')
  THEN
    ALTER TABLE @database_schema.@table_prefixincidence_rate RENAME TO @table_prefixcd_incidence_rate;
  END IF;
END $$;
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixincluded_source_concept')
     AND NOT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixcd_included_source_concept')
  THEN
    ALTER TABLE @database_schema.@table_prefixincluded_source_concept RENAME TO @table_prefixcd_included_source_concept;
  END IF;
END $$;
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixinclusion_rule_stats')
     AND NOT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixcd_inclusion_rule_stats')
  THEN
    ALTER TABLE @database_schema.@table_prefixinclusion_rule_stats RENAME TO @table_prefixcd_inclusion_rule_stats;
  END IF;
END $$;
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixindex_event_breakdown')
     AND NOT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixcd_index_event_breakdown')
  THEN
    ALTER TABLE @database_schema.@table_prefixindex_event_breakdown RENAME TO @table_prefixcd_index_event_breakdown;
  END IF;
END $$;
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixmetadata')
     AND NOT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixcd_metadata')
  THEN
    ALTER TABLE @database_schema.@table_prefixmetadata RENAME TO @table_prefixcd_metadata;
  END IF;
END $$;
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixorphan_concept')
     AND NOT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixcd_orphan_concept')
  THEN
    ALTER TABLE @database_schema.@table_prefixorphan_concept RENAME TO @table_prefixcd_orphan_concept;
  END IF;
END $$;
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixrelationship')
     AND NOT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixcd_relationship')
  THEN
    ALTER TABLE @database_schema.@table_prefixrelationship RENAME TO @table_prefixcd_relationship;
  END IF;
END $$;
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixresolved_concepts')
     AND NOT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixcd_resolved_concepts')
  THEN
    ALTER TABLE @database_schema.@table_prefixresolved_concepts RENAME TO @table_prefixcd_resolved_concepts;
  END IF;
END $$;
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixtemporal_analysis_ref')
     AND NOT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixcd_temporal_analysis_ref')
  THEN
    ALTER TABLE @database_schema.@table_prefixtemporal_analysis_ref RENAME TO @table_prefixcd_temporal_analysis_ref;
  END IF;
END $$;
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixtemporal_covariate_ref')
     AND NOT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixcd_temporal_covariate_ref')
  THEN
    ALTER TABLE @database_schema.@table_prefixtemporal_covariate_ref RENAME TO @table_prefixcd_temporal_covariate_ref;
  END IF;
END $$;
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixtemporal_covariate_value')
     AND NOT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixcd_temporal_covariate_value')
  THEN
    ALTER TABLE @database_schema.@table_prefixtemporal_covariate_value RENAME TO @table_prefixcd_temporal_covariate_value;
  END IF;
END $$;
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixtemporal_covariate_value_dist')
     AND NOT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixcd_temporal_covariate_value_dist')
  THEN
    ALTER TABLE @database_schema.@table_prefixtemporal_covariate_value_dist RENAME TO @table_prefixcd_temporal_covariate_value_dist;
  END IF;
END $$;
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixtemporal_time_ref')
     AND NOT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixcd_temporal_time_ref')
  THEN
    ALTER TABLE @database_schema.@table_prefixtemporal_time_ref RENAME TO @table_prefixcd_temporal_time_ref;
  END IF;
END $$;
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixtime_series')
     AND NOT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixcd_time_series')
  THEN
    ALTER TABLE @database_schema.@table_prefixtime_series RENAME TO @table_prefixcd_time_series;
  END IF;
END $$;
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixvisit_context')
     AND NOT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixcd_visit_context')
  THEN
    ALTER TABLE @database_schema.@table_prefixvisit_context RENAME TO @table_prefixcd_visit_context;
  END IF;
END $$;
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixvocabulary')
     AND NOT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixcd_vocabulary')
  THEN
    ALTER TABLE @database_schema.@table_prefixvocabulary RENAME TO @table_prefixcd_vocabulary;
  END IF;
END $$;
DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixcohort_summary_stats')
     AND NOT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema='@database_schema' AND table_name='@table_prefixcd_cohort_summary_stats')
  THEN
    ALTER TABLE @database_schema.@table_prefixcohort_summary_stats RENAME TO @table_prefixcd_cohort_summary_stats;
  END IF;
END $$;
