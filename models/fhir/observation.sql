MODEL (
  name fhir.observation,
  kind INCREMENTAL_BY_UNIQUE_KEY (unique_key fhir_id),
  cron '*/5 * * * *',
  allow_partials true,
  start '2026-01-01',
  grain (mspp_code, obs_id),
  columns (
    mspp_code VARCHAR(10),
    obs_id INT,
    fhir_id VARCHAR(36),
    patient_fhir_id VARCHAR(36),
    changed_at DATETIME,
    resource JSON
  ),
  audits (assert_observation_has_subject)
);

/*
  obs_openmrs -> FHIR Observation. An obs GROUP (a parent obs whose child obs carry
  obs_group_id = the parent's obs_id) becomes Observation.hasMember references to the
  child Observations, matching the OpenMRS fhir2 ObservationTranslator (groups are
  expressed via hasMember, not component). Each child is emitted as its own Observation
  row by this same model, so the references resolve within the per-patient bundle.
  Voided children are excluded. A change to any child advances the parent's changed_at
  (via GREATEST) so the parent re-pushes with an up-to-date hasMember.
*/
WITH members AS (
  -- A child referenced here MUST also survive the final SELECT's filters, otherwise the parent
  -- ships a hasMember pointing at an Observation that is in neither the bundle nor the SHR --
  -- and HAPI (enforce_referential_integrity_on_write=true) rejects the WHOLE transaction bundle.
  -- So the excluded-concept and resolvable-name predicates are repeated verbatim below.
  SELECT c.mspp_code,
         c.obs_group_id,
         JSON_ARRAYAGG(JSON_OBJECT(
           'reference', CONCAT('Observation/', @FHIR_ID(c.uuid)),
           'type', 'Observation')) AS arr,
         MAX(COALESCE(c.date_updated, c.date_changed, c.date_created, '1970-01-01 00:00:00')) AS chg
  FROM consolidated_db.obs_openmrs c
  LEFT JOIN consolidated_db.concept cqc ON cqc.concept_id = c.concept_id
  LEFT JOIN fhir.excluded_obs_concepts cxc
    ON CONVERT(cxc.uuid USING utf8mb4) COLLATE utf8mb4_unicode_ci
       = CONVERT(cqc.uuid USING utf8mb4) COLLATE utf8mb4_unicode_ci
  LEFT JOIN (
    SELECT concept_id, COALESCE(MAX(CASE WHEN locale = 'en' THEN name END), MAX(name)) AS name
    FROM consolidated_db.concept_name
    WHERE locale_preferred = 1 AND COALESCE(voided, 0) = 0
    GROUP BY concept_id
  ) ccn ON ccn.concept_id = c.concept_id
  WHERE c.obs_group_id IS NOT NULL AND COALESCE(c.voided, 0) = 0
    AND cxc.uuid IS NULL
    AND ccn.name IS NOT NULL
  GROUP BY c.mspp_code, c.obs_group_id
)
SELECT
  o.mspp_code,
  o.obs_id,
  @FHIR_ID(o.uuid) AS fhir_id,
  @FHIR_ID(per.uuid) AS patient_fhir_id,
  GREATEST(
    COALESCE(o.date_updated, o.date_changed, o.date_created, '1970-01-01 00:00:00'),
    COALESCE(mem.chg, '1970-01-01 00:00:00')
  ) AS changed_at,
  JSON_MERGE_PATCH(
   JSON_MERGE_PATCH(
    JSON_MERGE_PATCH(
      JSON_OBJECT(
        'resourceType', 'Observation',
        'id', @FHIR_ID(o.uuid),
        'meta', JSON_OBJECT('tag', JSON_ARRAY(JSON_OBJECT(
                  'system', @VAR('mspp_site_system', 'http://sedish-haiti.org/fhir/mspp-site'), 'code', o.mspp_code))),
        -- a voided obs is still sent, as entered-in-error, so the SHR withdraws it
        'status', CASE WHEN COALESCE(o.voided, 0) = 1 THEN 'entered-in-error' ELSE 'final' END,
        -- category (US Core / IPS expect it; FHIR "Preferred" binding). Derived from the OpenMRS
        -- concept class_id (standard concept-class seed): Test/LabSet -> laboratory, Procedure ->
        -- procedure, Finding/Symptom -> exam, else survey. Verified on live data (class 1 = CD4/
        -- viral load = lab; class 5 = Weight/Height = finding). Refine to concept-class NAMES once
        -- the concept_class dimension is in the extract (it currently isn't).
        'category', JSON_ARRAY(JSON_OBJECT('coding', JSON_ARRAY(JSON_OBJECT(
                      'system', 'http://terminology.hl7.org/CodeSystem/observation-category',
                      'code', CASE qc.class_id
                                WHEN 1  THEN 'laboratory'
                                WHEN 8  THEN 'laboratory'
                                WHEN 2  THEN 'procedure'
                                WHEN 5  THEN 'exam'
                                WHEN 12 THEN 'exam'
                                WHEN 13 THEN 'exam'
                                ELSE 'survey' END)))),
        'code', JSON_OBJECT(
                  'coding', JSON_ARRAY(JSON_OBJECT(
                              'code', COALESCE(qc.uuid, RPAD(CAST(o.concept_id AS CHAR), 36, 'A')),
                              'display', cn.name)),
                  'text', cn.name),
        'subject', JSON_OBJECT('reference', CONCAT('Patient/', @FHIR_ID(per.uuid)), 'type', 'Patient'),
        'effectiveDateTime', REPLACE(CAST(o.obs_datetime AS CHAR),' ','T'),
        'issued', REPLACE(CAST(o.date_created AS CHAR),' ','T')
      ),
      CASE
        WHEN o.value_numeric  IS NOT NULL THEN JSON_OBJECT('valueQuantity',
                                               JSON_MERGE_PATCH(
                                                 JSON_OBJECT('value', o.value_numeric),
                                                 CASE WHEN o.value_modifier IS NOT NULL
                                                      THEN JSON_OBJECT('comparator', o.value_modifier)
                                                      ELSE JSON_OBJECT() END))
        WHEN o.value_coded    IS NOT NULL THEN JSON_OBJECT('valueCodeableConcept',
                                               JSON_OBJECT('coding', JSON_ARRAY(JSON_OBJECT(
                                                 'code', COALESCE(vc.uuid, RPAD(CAST(o.value_coded AS CHAR), 36, 'A')),
                                                 'display', vcn.name))))
        WHEN o.value_datetime IS NOT NULL THEN JSON_OBJECT('valueDateTime', REPLACE(CAST(o.value_datetime AS CHAR),' ','T'))
        WHEN o.value_text     IS NOT NULL THEN JSON_OBJECT('valueString', o.value_text)
        WHEN o.value_drug     IS NOT NULL THEN JSON_OBJECT('valueCodeableConcept',
                                               JSON_OBJECT('coding', JSON_ARRAY(JSON_OBJECT(
                                                 'system', @VAR('drug_system', 'http://isanteplus.org/openmrs/drug'),
                                                 'code',   CAST(o.value_drug AS CHAR)))))
        ELSE JSON_OBJECT()
      END
    ),
    CASE WHEN enc.uuid IS NOT NULL
         THEN JSON_OBJECT('encounter', JSON_OBJECT('reference', CONCAT('Encounter/', @FHIR_ID(enc.uuid))))
         ELSE JSON_OBJECT() END
   ),
   -- hasMember: child obs references when this obs is a group parent (omitted otherwise).
   CASE WHEN mem.arr IS NOT NULL
        THEN JSON_OBJECT('hasMember', mem.arr)
        ELSE JSON_OBJECT() END
  ) AS resource
FROM consolidated_db.obs_openmrs o
JOIN consolidated_db.person_openmrs per
  ON per.mspp_code = o.mspp_code AND per.person_id = o.person_id
LEFT JOIN members mem
  ON mem.mspp_code = o.mspp_code AND mem.obs_group_id = o.obs_id
LEFT JOIN consolidated_db.encounter_openmrs enc
  ON enc.mspp_code = o.mspp_code AND enc.encounter_id = o.encounter_id
LEFT JOIN consolidated_db.concept qc ON qc.concept_id = o.concept_id
LEFT JOIN consolidated_db.concept vc ON vc.concept_id = o.value_coded
-- Drop demographic/address/social-registration concepts that are not clinical observations
-- (redundant with Patient demographics; were polluting the IPS "Results & Observations"). The list
-- is the configurable seed seeds/ref_excluded_obs_concepts.csv -> fhir.excluded_obs_concepts.
LEFT JOIN fhir.excluded_obs_concepts xc
  ON CONVERT(xc.uuid USING utf8mb4) COLLATE utf8mb4_unicode_ci
     = CONVERT(qc.uuid USING utf8mb4) COLLATE utf8mb4_unicode_ci
-- preferred name for the obs question concept (code.coding.display)
LEFT JOIN (
  SELECT concept_id, COALESCE(MAX(CASE WHEN locale = 'en' THEN name END), MAX(name)) AS name
  FROM consolidated_db.concept_name
  WHERE locale_preferred = 1 AND COALESCE(voided, 0) = 0
  GROUP BY concept_id
) cn ON cn.concept_id = o.concept_id
-- preferred name for the coded answer concept (valueCodeableConcept.coding.display)
LEFT JOIN (
  SELECT concept_id, COALESCE(MAX(CASE WHEN locale = 'en' THEN name END), MAX(name)) AS name
  FROM consolidated_db.concept_name
  WHERE locale_preferred = 1 AND COALESCE(voided, 0) = 0
  GROUP BY concept_id
) vcn ON vcn.concept_id = o.value_coded
WHERE xc.uuid IS NULL
  -- Drop observations whose question concept has no resolvable name. With no name, code.display and
  -- code.text are both null, so the IPS renders the raw code -- a padded CIEL uuid like
  -- "509167110AAAA..." -- as the observation name. This happens when the concept is absent from the
  -- consolidated concept dimension (CHARESS dump gap) or is the concept_id 0 placeholder (~160 junk
  -- obs). An observation we cannot name is not useful in a human-readable summary.
  AND cn.name IS NOT NULL
