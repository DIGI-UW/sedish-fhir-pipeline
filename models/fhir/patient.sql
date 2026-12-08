MODEL (
  name fhir.patient,
  kind INCREMENTAL_BY_UNIQUE_KEY (unique_key fhir_id),
  cron '*/5 * * * *',
  allow_partials true,
  start '2026-01-01',
  grain (mspp_code, patient_id),
  columns (
    mspp_code VARCHAR(10),
    patient_id INT,
    fhir_id VARCHAR(36),
    changed_at DATETIME,
    resource JSON
  ),
  audits (
    assert_patient_has_identifier,
    not_null(columns := (mspp_code, patient_id, fhir_id))
  )
);

WITH names AS (
  SELECT mspp_code, person_id,
         JSON_ARRAYAGG(
           JSON_MERGE_PATCH(
             JSON_OBJECT(
               'id',     uuid,
               'use',    CASE WHEN preferred = 1 THEN 'official' ELSE 'usual' END,
               'text',   CONCAT_WS(' ', NULLIF(prefix, ''), given_name, NULLIF(middle_name, ''), family_name),
               'family', family_name,
               'given',  CASE WHEN middle_name IS NOT NULL AND middle_name <> ''
                              THEN JSON_ARRAY(given_name, middle_name)
                              ELSE JSON_ARRAY(given_name) END),
             JSON_OBJECT(
               'prefix', CASE WHEN prefix IS NOT NULL AND prefix <> ''
                              THEN JSON_ARRAY(prefix) ELSE NULL END))) AS arr,
         MAX(COALESCE(date_updated, date_created)) AS chg
  FROM consolidated_db.person_name_openmrs
  WHERE COALESCE(voided, 0) = 0
    -- parts voided together with their patient (same date_voided) stay, so a voided patient still
    -- reaches OpenCR with its names and identifiers rather than as an empty record
     OR (mspp_code, person_id, date_voided) IN
        (SELECT mspp_code, patient_id, date_voided FROM consolidated_db.patient_openmrs WHERE voided = 1)
  GROUP BY mspp_code, person_id
),
addresses AS (
  SELECT mspp_code, person_id,
         JSON_ARRAYAGG(
           JSON_MERGE_PATCH(
             JSON_OBJECT(
               'id', uuid,
               'extension', JSON_ARRAY(JSON_OBJECT(
                 'url', 'http://fhir.openmrs.org/ext/address',
                 'extension', JSON_ARRAY(
                   JSON_OBJECT('url', 'http://fhir.openmrs.org/ext/address#address1', 'valueString', address1),
                   JSON_OBJECT('url', 'http://fhir.openmrs.org/ext/address#address2', 'valueString', address2),
                   JSON_OBJECT('url', 'http://fhir.openmrs.org/ext/address#address3', 'valueString', address3)))),
               'use',   CASE WHEN preferred = 1 THEN 'home' ELSE 'old' END,
               'city',  city_village,
               'state', state_province,
               'country', country),
             JSON_OBJECT(
               'district',   county_district,
               'postalCode', postal_code))) AS arr,
         MAX(COALESCE(date_updated, date_created)) AS chg
  FROM consolidated_db.person_address_openmrs
  WHERE COALESCE(voided, 0) = 0
    -- parts voided together with their patient (same date_voided) stay, so a voided patient still
    -- reaches OpenCR with its names and identifiers rather than as an empty record
     OR (mspp_code, person_id, date_voided) IN
        (SELECT mspp_code, patient_id, date_voided FROM consolidated_db.patient_openmrs WHERE voided = 1)
  GROUP BY mspp_code, person_id
),
idents AS (
  SELECT pi.mspp_code, pi.patient_id,
         JSON_MERGE_PATCH(
           JSON_OBJECT(
             'id', pi.uuid,
             'use', CASE WHEN pi.preferred = 1 THEN 'official' ELSE 'usual' END,
             'type', JSON_OBJECT('text', s.label),
             'system', s.system,
             'value', pi.identifier),
           CASE WHEN l.value_reference IS NOT NULL
                THEN JSON_OBJECT('extension', JSON_ARRAY(JSON_OBJECT(
                       'url', 'http://fhir.openmrs.org/ext/patient/identifier#location',
                       'valueReference', JSON_OBJECT(
                         'reference', CONCAT('Location/', @FHIR_ID(l.value_reference)),
                         'type', 'Location',
                         'display', l.name))))
                ELSE JSON_OBJECT() END
         ) AS ident,
         COALESCE(pi.date_updated, pi.date_created) AS chg
  FROM consolidated_db.patient_identifier_openmrs pi
  -- Resolve the system by identifier-type NAME, not the numeric id: patient_identifier_type ids are
  -- not stable across source EMRs, so a positional (id-based) mapping mislabels identifiers (e.g. an
  -- iSantePlus ID coming through as Code PC, a Code National as Code ST), which then fails to match
  -- the site's real-time feed in OpenCR. Joining on name keeps it correct per facility.
  -- patient_identifier_type is a PER-FACILITY dimension (composite PK patient_identifier_type_id +
  -- mspp_code): the consolidated DB holds one copy of the type table per source facility, so type id
  -- N exists once per mspp_code. Join on mspp_code too, or a patient's identifier matches every
  -- facility's copy of that type and fans out N-fold (N = number of facilities), emitting each
  -- identifier N times per source Patient in OpenCR.
  JOIN consolidated_db.patient_identifier_type pit
    ON pit.patient_identifier_type_id = pi.identifier_type
   AND pit.mspp_code = pi.mspp_code
  -- INNER JOIN: drop identifiers whose type isn't in the seed (no mapped system). A system-less
  -- identifier is useless to OpenCR/the SHR and showed up as a bare, unlabelled value in CRUX.
  -- Force a single collation on both sides: the seed table is created with the pipeline-db's
  -- MySQL-8 default (utf8mb4_0900_ai_ci) while the synced source is utf8mb4_unicode_ci, and an
  -- unqualified '=' between them raises "Illegal mix of collations" (MySQL 1267), failing the model.
  JOIN fhir.identifier_systems s
    ON CONVERT(s.label USING utf8mb4) COLLATE utf8mb4_unicode_ci
     = CONVERT(pit.name USING utf8mb4) COLLATE utf8mb4_unicode_ci
  LEFT JOIN consolidated_db.locations l ON l.location_id = pi.location_id
  WHERE (COALESCE(pi.voided, 0) = 0
         -- parts voided together with their patient (same date_voided) stay, so a voided patient still
         -- reaches OpenCR with its names and identifiers rather than as an empty record
         OR (pi.mspp_code, pi.patient_id, pi.date_voided) IN
            (SELECT mspp_code, patient_id, date_voided FROM consolidated_db.patient_openmrs WHERE voided = 1))
  UNION ALL
  -- fpnid (biometric national id) comes ONLY from national_fingerprint_mapping — the authoritative
  -- M2SYS dedup output (CHARESS spec). The EMR's patient_identifier "biometrics" type (6) is a local
  -- copy that can hold junk (e.g. a site+id number), so it is intentionally NOT in the seed and is
  -- dropped by the INNER JOIN above; this is the single source of the fpnid.
  SELECT m.mspp_code, m.patient_id,
         JSON_OBJECT(
           'use', 'official',
           'type', JSON_OBJECT('text', 'National FP ID'),
           'system', @VAR('national_id_system', 'http://isanteplus.org/openmrs/fhir2/6-biometrics-national-reference-code'),
           'value', m.national_id),
         COALESCE(m.updated_at, m.created_at)
  FROM consolidated_db.national_fingerprint_mapping m
  WHERE m.national_id IS NOT NULL AND m.statut IN ('UNIQUE', 'DOUBLON')
  UNION ALL
  -- SEDISH source key (mspp_code + patient_id): the idempotency key per the CHARESS spec.
  -- EVERY record carries it; OpenCR upserts the source record on it so the batch (this ETL)
  -- and real-time feeds converge with no duplicate, regardless of uuid format. The loader
  -- does a conditional update PUT /Patient?identifier=<source_key_system>|<mspp-patient_id>.
  SELECT sk.mspp_code, sk.patient_id,
         JSON_OBJECT(
           'use', 'official',
           'type', JSON_OBJECT('text', 'SEDISH Source Key'),
           'system', @VAR('source_key_system', 'http://sedish-haiti.org/fhir/source-key'),
           'value', CONCAT(sk.mspp_code, '-', CAST(sk.patient_id AS CHAR))),
         '1970-01-01 00:00:00'
  FROM consolidated_db.patient_openmrs sk
),
identifiers AS (
  SELECT mspp_code, patient_id, JSON_ARRAYAGG(ident) AS arr, MAX(chg) AS chg
  FROM idents GROUP BY mspp_code, patient_id
),
-- all fingerprint mapping changes, regardless of statut — so a status downgrade
-- (UNIQUE → A_REVOIR) advances changed_at and triggers a re-sync to OpenCR even
-- though the identifier is no longer emitted (idents filters UNIQUE/DOUBLON only).
fp_chg AS (
  SELECT mspp_code, patient_id,
         MAX(COALESCE(updated_at, created_at)) AS chg
  FROM consolidated_db.national_fingerprint_mapping
  GROUP BY mspp_code, patient_id
),
-- phone -> telecom, sourced like fhir2: the 'Telephone Number' person attribute.
-- Feeds OpenCR's phone match rule (decisionRules: telecom.where(system='phone').value).
phones AS (
  SELECT pa.mspp_code, pa.person_id, MIN(pa.value) AS phone
  FROM consolidated_db.person_attribute_openmrs pa
  JOIN consolidated_db.person_attribute_type pat
    ON pat.person_attribute_type_id = pa.person_attribute_type_id
   AND pat.mspp_code = pa.mspp_code
  WHERE COALESCE(pa.voided, 0) = 0
    AND pat.name = @VAR('phone_attribute_name', 'Telephone Number')
    AND pa.value IS NOT NULL AND pa.value <> ''
    -- demographic hygiene (CHARESS §4.3): neutralize junk so it can't falsely corroborate.
    AND TRIM(pa.value) NOT IN ('?', '00000000', '0000000000', 'N/A', 'n/a', '-')
    AND pa.value NOT REGEXP '^0+$'
  GROUP BY pa.mspp_code, pa.person_id
),
-- mother's maiden name: demographic corroborator for OpenCR linking (CHARESS §5.2).
-- Emitted as the standard HL7 patient-mothersMaidenName extension to match iSantePlus fhir2.
-- Junk values blacklisted per §4.3.
mothers AS (
  SELECT mspp_code, patient_id, MAX(TRIM(mother_name)) AS mother_name
  FROM consolidated_db.patient_isanteplus
  WHERE mother_name IS NOT NULL AND TRIM(mother_name) <> ''
    AND LOWER(TRIM(mother_name)) NOT IN ('unknown', 'inconnu', 'inconnue', 'n/a', 'na', 'none', '-', '?')
    AND COALESCE(voided, 0) = 0
  GROUP BY mspp_code, patient_id
),
-- Lieu de naissance: the registration obs group (165194) with one member per address level.
-- Values are whatever the source form saved (names on recent records, hierarchy ids on older
-- ones); emitted as-is in the standard patient-birthPlace extension — the consuming EMR's
-- register page matches its (identically-seeded) hierarchy options by text or value.
birthplaces AS (
  SELECT g.mspp_code, g.person_id AS patient_id,
         MAX(CASE WHEN m.concept_id = 165197 THEN m.value_text END) AS bp_departement,
         MAX(CASE WHEN m.concept_id = 1354   THEN m.value_text END) AS bp_commune,
         MAX(CASE WHEN m.concept_id = 165196 THEN m.value_text END) AS bp_section,
         MAX(CASE WHEN m.concept_id = 165195 THEN m.value_text END) AS bp_localite,
         MAX(CASE WHEN m.concept_id = 162725 THEN m.value_text END) AS bp_adresse,
         MAX(CASE WHEN m.concept_id = 165198 THEN m.value_text END) AS bp_pays
  FROM consolidated_db.obs_openmrs g
  JOIN consolidated_db.obs_openmrs m
    ON m.mspp_code = g.mspp_code AND m.obs_group_id = g.obs_id AND COALESCE(m.voided, 0) = 0
  WHERE g.concept_id = 165194 AND COALESCE(g.voided, 0) = 0
  GROUP BY g.mspp_code, g.person_id
)
SELECT
  pt.mspp_code,
  pt.patient_id,
  @FHIR_ID(per.uuid) AS fhir_id,
  GREATEST(
    COALESCE(per.date_updated, per.date_changed, per.date_created, '1970-01-01 00:00:00'),
    COALESCE(pt.date_updated,  pt.date_changed,  pt.date_created,  '1970-01-01 00:00:00'),
    COALESCE(nm.chg,   '1970-01-01 00:00:00'),
    COALESCE(ad.chg,   '1970-01-01 00:00:00'),
    COALESCE(ids.chg,  '1970-01-01 00:00:00'),
    COALESCE(fp.chg,   '1970-01-01 00:00:00')
  ) AS changed_at,
  JSON_MERGE_PATCH(
   JSON_MERGE_PATCH(
    JSON_MERGE_PATCH(
     JSON_OBJECT(
      'resourceType', 'Patient',
      'id', @FHIR_ID(per.uuid),
      -- facility provenance: originating site. code = mspp_code (machine), display = the facility
      -- name resolved from the MSPP registry (consolidated_db.locations.value_reference), falling
      -- back to the code when the site has no registry entry (e.g. synthetic test codes).
      'meta', JSON_OBJECT('tag', JSON_ARRAY(JSON_OBJECT(
                'system', @VAR('mspp_site_system', 'http://sedish-haiti.org/fhir/mspp-site'),
                'code', pt.mspp_code,
                'display', COALESCE(site_loc.name, pt.mspp_code)))),
      -- a voided patient is still sent, as active=false, so OpenCR is told
      'active', CAST(IF(COALESCE(per.voided, 0) = 0 AND COALESCE(pt.voided, 0) = 0, 'true', 'false') AS JSON),
      'gender', CASE
                  WHEN per.gender IN ('M', 'Male') THEN 'male'
                  WHEN per.gender IN ('F', 'Female') THEN 'female'
                  WHEN per.gender IN ('O', 'Other') THEN 'other' ELSE 'unknown' END,
      'birthDate', CASE WHEN COALESCE(per.birthdate_estimated, 0) = 1
                        THEN CAST(YEAR(per.birthdate) AS CHAR)
                        ELSE CAST(per.birthdate AS CHAR) END,
      'name', nm.arr,
      'address', ad.arr,
      'identifier', ids.arr
    ),
    CASE
      WHEN COALESCE(per.dead, 0) = 1 AND per.death_date IS NOT NULL
        THEN JSON_OBJECT('deceasedDateTime', REPLACE(CAST(per.death_date AS CHAR), ' ', 'T'))
      WHEN COALESCE(per.dead, 0) = 1
        THEN JSON_OBJECT('deceasedBoolean', CAST('true' AS JSON))
      ELSE JSON_OBJECT('deceasedBoolean', CAST('false' AS JSON))
    END
   ),
   -- telecom (phone) only when present; absent attribute => no telecom (no breakage).
   CASE WHEN ph.phone IS NOT NULL
        THEN JSON_OBJECT('telecom', JSON_ARRAY(JSON_OBJECT(
               'system', 'phone', 'value', ph.phone, 'use', 'mobile')))
        ELSE JSON_OBJECT() END
   ),
   -- Mother's name, emitted TWO ways from the one source value:
   --   * patient-mothersMaidenName extension — matches iSantePlus fhir2 output.
   --   * Patient.contact[relationship=MTH].name.text — what OpenCR's mother correlator (decision
   --     rule 3) reads. OpenCR's FHIRPath cannot evaluate extension(), so the rule needs the value
   --     on a plain path; contact.name.text is that path. Without this the mother rule is inert.
   CASE WHEN mo.mother_name IS NOT NULL
        THEN JSON_OBJECT(
               'contact', JSON_ARRAY(JSON_OBJECT(
                 'relationship', JSON_ARRAY(JSON_OBJECT('coding', JSON_ARRAY(JSON_OBJECT(
                   'system', 'http://terminology.hl7.org/CodeSystem/v3-RoleCode', 'code', 'MTH')))),
                 'name', JSON_OBJECT('text', mo.mother_name))))
        ELSE JSON_OBJECT() END,
   -- Extensions built as ONE array (JSON_MERGE_PATCH replaces arrays, so the mother and
   -- birthplace extensions cannot be merged from separate blocks).
   CASE
     WHEN mo.mother_name IS NOT NULL AND bp.mspp_code IS NOT NULL
       THEN JSON_OBJECT('extension', JSON_ARRAY(
              JSON_OBJECT('url', 'http://hl7.org/fhir/StructureDefinition/patient-mothersMaidenName', 'valueString', mo.mother_name),
              JSON_OBJECT('url', 'http://hl7.org/fhir/StructureDefinition/patient-birthPlace',
                 'valueAddress', JSON_OBJECT(
                   'city', bp.bp_commune, 'state', bp.bp_departement, 'country', bp.bp_pays,
                   'extension', JSON_ARRAY(JSON_OBJECT(
                     'url', 'http://fhir.openmrs.org/ext/address',
                     'extension', JSON_ARRAY(
                       JSON_OBJECT('url', 'http://fhir.openmrs.org/ext/address#address1', 'valueString', bp.bp_localite),
                       JSON_OBJECT('url', 'http://fhir.openmrs.org/ext/address#address2', 'valueString', bp.bp_adresse),
                       JSON_OBJECT('url', 'http://fhir.openmrs.org/ext/address#address3', 'valueString', bp.bp_section))))))))
     WHEN mo.mother_name IS NOT NULL
       THEN JSON_OBJECT('extension', JSON_ARRAY(JSON_OBJECT('url', 'http://hl7.org/fhir/StructureDefinition/patient-mothersMaidenName', 'valueString', mo.mother_name)))
     WHEN bp.mspp_code IS NOT NULL
       THEN JSON_OBJECT('extension', JSON_ARRAY(JSON_OBJECT('url', 'http://hl7.org/fhir/StructureDefinition/patient-birthPlace',
                 'valueAddress', JSON_OBJECT(
                   'city', bp.bp_commune, 'state', bp.bp_departement, 'country', bp.bp_pays,
                   'extension', JSON_ARRAY(JSON_OBJECT(
                     'url', 'http://fhir.openmrs.org/ext/address',
                     'extension', JSON_ARRAY(
                       JSON_OBJECT('url', 'http://fhir.openmrs.org/ext/address#address1', 'valueString', bp.bp_localite),
                       JSON_OBJECT('url', 'http://fhir.openmrs.org/ext/address#address2', 'valueString', bp.bp_adresse),
                       JSON_OBJECT('url', 'http://fhir.openmrs.org/ext/address#address3', 'valueString', bp.bp_section))))))))
     ELSE JSON_OBJECT() END
  ) AS resource
FROM consolidated_db.patient_openmrs pt
JOIN consolidated_db.person_openmrs per
  ON per.mspp_code = pt.mspp_code AND per.person_id = pt.patient_id
LEFT JOIN names nm ON nm.mspp_code = pt.mspp_code AND nm.person_id = pt.patient_id
LEFT JOIN addresses ad ON ad.mspp_code = pt.mspp_code AND ad.person_id = pt.patient_id
LEFT JOIN identifiers ids ON ids.mspp_code = pt.mspp_code AND ids.patient_id = pt.patient_id
LEFT JOIN fp_chg fp  ON fp.mspp_code  = pt.mspp_code AND fp.patient_id  = pt.patient_id
LEFT JOIN phones ph  ON ph.mspp_code  = pt.mspp_code AND ph.person_id   = pt.patient_id
-- site name lookup: locations.value_reference is the MSPP facility code (= the site's mspp_code);
-- global registry (value_reference is its PK, so this is a 1:1 lookup, no fan-out).
LEFT JOIN consolidated_db.locations site_loc ON site_loc.value_reference = pt.mspp_code
LEFT JOIN mothers mo ON mo.mspp_code  = pt.mspp_code AND mo.patient_id  = pt.patient_id
LEFT JOIN birthplaces bp ON bp.mspp_code = pt.mspp_code AND bp.patient_id = pt.patient_id
