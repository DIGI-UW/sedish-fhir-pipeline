# Codebase Audit: sedish-fhir-pipeline

Audited at `871c35c` (main), 2026-11-04. Scope: every tracked file (70). SQLMesh behaviour was checked against the v0.235.4 source (the version the image pins), and FHIR behaviour against the R4 spec. I could not reach a live `consolidated_db`, so claims about the source data rely on `external_models.yaml`, the OpenMRS data model, and the repo's own commit history. Every such claim is marked.

## Verdict

This is a SQLMesh + Python micro-batch pipeline. It mirrors the CHARESS consolidated OpenMRS database into a local MySQL, renders FHIR R4 JSON in SQL, and PUTs per-patient transaction bundles through OpenHIM to OpenCR and the SHR. The worst defect is in the storage model. Every clinical model is `INCREMENTAL_BY_UNIQUE_KEY`, and on MySQL that is an upsert that never deletes. So a record that is voided at the source stays in `fhir.*` and in the SHR. The most common case is an OpenMRS obs edit, which voids the old obs and creates a new one, so the SHR ends up holding both the old and the corrected value. The retraction step cannot see the problem either, because it compares the SHR against those same never-pruned tables. I would not call this clinically trustworthy until findings 1 to 4 are fixed. A second problem decides whether this scales: the design recomputes and rewrites every FHIR table on every cycle, so the "near-real-time" claim only holds at the 522-patient test scale.

## Findings summary

| # | Severity | Title | Location | Confidence |
|---|----------|-------|----------|------------|
| 1 | CRITICAL | Voided, edited and deleted source rows never leave `fhir.*`, so the SHR and OpenCR keep stale and duplicate clinical data | `models/fhir/*.sql` (kind), `loader/reconcile.py:81-83` | High |
| 2 | HIGH | Change detection uses source timestamps, not the emitted resource, so many real changes are never pushed | `models/fhir/patient.sql:198-205`, `encounter.sql:41`, `medication_statement.sql:73-76`, `loader/push_to_openhim.py:148-158` | High |
| 3 | HIGH | One rejected Patient stops every later identity push, permanently | `loader/push_to_openhim.py:236-259` | High |
| 4 | HIGH | Clinical data is permanently marked "pushed" without being sent when `fhir.patient` lags | `loader/run_continuous.sh:49-53`, `loader/push_to_openhim.py:290-300` | High |
| 5 | HIGH | Every cycle recomputes the whole source and rewrites every FHIR table | all `INCREMENTAL_BY_UNIQUE_KEY` models, SQLMesh `logical_merge` | High |
| 6 | HIGH | The sync and clinical-push steps hold whole tables in Python memory; identity paging is quadratic | `loader/sync_source.py:138-144,258-266`, `loader/push_to_openhim.py:276-282,164-167` | High |
| 7 | MEDIUM | The local mirror runs with `sql_mode=''` and checks only column names for drift, so it truncates and coerces silently | `loader/sync_source.py:117-136,275` | High |
| 8 | MEDIUM | References skip the target model's filters, and HAPI's referential integrity then rejects the whole bundle | `encounter.sql:74-78,89-91`, `observation.sql:117-119`, `medication_request.sql:58-66`, `immunization.sql:88-90`, `push_to_openhim.py:371-375` | Medium |
| 9 | MEDIUM | FHIR conformance: datetimes have no time zone (`issued` is invalid) and JSON `null`s are emitted | all models; `examples/patient.json:40`, `examples/patient-no-national-id.json:23` | High |
| 10 | MEDIUM | Every Condition, AllergyIntolerance and MedicationRequest is published as `active` forever | `condition.sql:48-52`, `allergy_intolerance.sql:56-60`, `medication_request.sql:45` | High |
| 11 | MEDIUM | Synthetic ids hash mutable, NULL-skipping fields; no uniqueness audit exists; SQLMesh drops duplicate keys silently | `condition.sql:38-39`, `medication_request.sql:36`, all `grain` vs `unique_key` | Medium |
| 12 | MEDIUM | Reconcile writes `status` on Condition and AllergyIntolerance, which have no such element, and cannot finish a scan at scale | `loader/reconcile.py:56-62,92-109` | High |
| 13 | MEDIUM | The image ignores `uv.lock`, runs as root, and is published without waiting for CI | `Dockerfile:3-9`, `.github/workflows/publish.yml` | High |
| 14 | LOW | Secrets are interpolated into YAML and Python source; default credentials are used silently | `docker-entrypoint.sh:46-70`, `push_to_openhim.py:60-68`, `sync_source.py:50-52` | High |
| 15 | LOW | `external_models.yaml` has drifted from the models, and the SQLMesh linter is off | `external_models.yaml:311-315`, `observation.sql:80` | High |
| 16 | LOW | Blocking audits stop a whole model over one dirty row, and one audit can never fail | `audits/assert_patient_has_identifier.sql`, model `audits(...)` | Medium |
| 17 | LOW | Nothing stops two copies of the loop running at once | `loader/run_continuous.sh` | Medium |
| 18 | ARCHITECTURAL | No test asserts the FHIR JSON, which is the actual product | `tests/**/*.yaml` | High |
| 19 | ARCHITECTURAL | No staging layer; logic is copy-pasted; `obs_openmrs` is scanned about 12 times per cycle | `models/fhir/*.sql` | High |
| 20 | LOW | The docs contradict the code in places that matter to operators | `README.md`, `examples/README.md`, `docs/cdc-integration-plan.md` | High |

## Fix first

1. **#1 (with #12)**: the SHR is accumulating clinically wrong data now. Every obs edit adds a duplicate, and nothing removes it.
2. **#4 and #3**: both turn a transient failure into permanent data loss or a permanent stall. The fixes are small and local to the loader.
3. **#2**: until changes are detected on content, edits to phone numbers, mother's names and encounter links never reach OpenCR or the SHR, and the logs show no sign of it.

## Findings

### CRITICAL #1: Voided, edited and deleted source rows never leave `fhir.*`

- **Location:** the `kind` of every clinical model and of `patient.sql` (for example `models/fhir/observation.sql:3`), the `WHERE COALESCE(x.voided,0)=0` filters (for example `observation.sql:155`), and `loader/reconcile.py:81-83`.
- **Evidence:**
  ```sql
  -- observation.sql
  kind INCREMENTAL_BY_UNIQUE_KEY (unique_key fhir_id),
  ...
  WHERE COALESCE(o.voided, 0) = 0
  ```
  SQLMesh v0.235.4 `MySQLEngineAdapter` uses `LogicalMergeMixin`, so `merge` becomes `_replace_by_key`:
  ```python
  delete_query = exp.select(key_exp).from_(temp_table)
  ...
  delete_filter = key_exp.isin(query=delete_query)
  self.delete_from(target_table, delete_filter)   # only keys PRESENT in the new result
  self.execute(insert_statement, ...)
  ```
  ```python
  # reconcile.py
  def expected_ids_for_view(cur, view):
      cur.execute(f"SELECT fhir_id FROM fhir.{view}")
  ```
- **Reachability:** this is the main path. `run_continuous.sh` runs `sqlmesh run`, which merges each model. When a row is voided at the source, the model's query stops returning its key, so the target never deletes it. Its `changed_at` stays the same, so the loader never re-pushes it. `reconcile.py` treats every `fhir_id` still in `fhir.<view>` as expected, so the stale row never counts as an orphan.
- **Failure vector:** OpenMRS obs are immutable. Editing a lab value voids the old obs and inserts a new one with a new uuid (`previous_version`). The pipeline pushes the new Observation, and the old one stays in `fhir.observation` and in the SHR. Voided encounters, allergies, diagnoses and prescriptions behave the same way. So do patients voided by an OpenMRS patient merge, which stay in OpenCR as live source records. The same holds for rows `sync_source.py` deletes because they are gone from the source. The stale rows vanish only when someone changes a model's SQL, because that rebuilds the physical table. Even then only the SHR side is cleaned, and only if reconcile is turned on. It is off by default.
- **Worst case:** the IPS or SHR shows a superseded value next to the corrected one, or an allergy or diagnosis the clinician voided as wrong. Nothing in the logs signals this. It is silent clinical-data corruption on the system's most common edit path.
- **Principle violated:** the target does not mirror the source. Deletion is not modelled, and an upsert-only sink is being used as if it were a mirror.
- **Confidence:** High for the mechanism (read in the SQLMesh source). How often it happens depends on how often sites void or edit records, which a live query can measure: `SELECT COUNT(*) FROM obs_openmrs WHERE voided=1 AND previous_version IS NULL` versus `obs` rows with `previous_version IS NOT NULL`.
- **Fix:** make the models mirror the source, then detect removals locally (no SHR scan needed):
  ```diff
  -  kind INCREMENTAL_BY_UNIQUE_KEY (unique_key fhir_id),
  -  cron '*/5 * * * *',
  -  allow_partials true,
  -  start '2026-01-01',
  +  kind FULL,
  +  cron '*/5 * * * *',
  ```
  This is no more expensive than today, because today's merge already recomputes everything (#5). In `push_to_openhim.py`, add a "gone" pass that compares push state with the current table:
  ```python
  def gone(cur, view):
      cur.execute(f"SELECT p.fhir_id FROM {STATE_DB}.pushed p "
                  f"LEFT JOIN fhir.{view} f ON f.fhir_id = p.fhir_id "
                  f"WHERE p.resource_type = %s AND f.fhir_id IS NULL", (view,))
      return [r[0] for r in cur.fetchall()]
  ```
  Retract each id with the correct per-type field (see #12), then delete its `pushed` row. This replaces the SHR `_offset` scan in `reconcile.py`. What retraction means for a Patient in OpenCR is a governance decision for CHARESS (the CDC doc already lists it as open), so leave Patient retraction behind a flag.

### HIGH #2: Change detection uses source timestamps, not the emitted resource

- **Location:** `models/fhir/patient.sql:198-205`, `encounter.sql:41`, `visit.sql:37`, `medication_statement.sql:73-76`, `medication_request.sql:38`, `observation.sql:60-63`, and the comparator in `loader/push_to_openhim.py:148-158`.
- **Evidence:**
  ```sql
  -- patient.sql: changed_at ignores ph (phone), mo (mother), bp (birthplace), site_loc
  GREATEST(per..., pt..., nm.chg, ad.chg, ids.chg, fp.chg) AS changed_at,
  -- medication_statement.sql: dose and indication are in the resource, not in changed_at
  GREATEST(COALESCE(p.date_updated, ...), COALESCE(drug.chg, ...)) AS changed_at,
  -- encounter.sql: type, location and partOf (visit) are not in changed_at
  COALESCE(e.date_updated, e.date_changed, e.date_created, '1970-01-01 00:00:00') AS changed_at,
  ```
- **Reachability:** every cycle. The models do recompute the resource JSON, because the merge rewrites it. But `_pending_sql` re-pushes only when `changed_at` differs, so a changed resource with an unchanged `changed_at` is never sent.
- **Failure vector:** these changes are lost:
  - Patient: an edited phone number (`person_attribute_openmrs` has no timestamp column in `external_models.yaml`), mother's name (`patient_isanteplus`), or birthplace obs. Phone and mother's name feed OpenCR's match rules (`patient.sql:149-150, 165-166, 246-249`).
  - Encounter: a changed visit link, location or encounter type.
  - MedicationStatement: an edited dose or indication.
  - Any resource: a fixed concept name.

  The sync ordering adds a second loss path. `sync_source.py` copies tables one at a time with no source snapshot. If an encounter and its obs are created between the `encounter_openmrs` pass and the `obs_openmrs` pass, the obs is copied first. It is then emitted with no `encounter` reference, and when the encounter arrives next cycle the obs `changed_at` does not move, so the link is never sent.
- **Worst case:** OpenCR keeps matching on stale phone and mother data. SHR resources keep missing or wrong links forever, and nothing in the logs shows it.
- **Principle violated:** the change signal is a proxy (source audit timestamps) for what actually matters (the bytes sent downstream). Every `GREATEST(...)` list has to be kept in sync with every join by hand, and they already have not been.
- **Confidence:** High.
- **Fix:** diff on what is sent. Add a content hash to every model and compare on it in the loader. Keep `changed_at` for logging only.
  ```diff
  -SELECT pt.mspp_code, pt.patient_id, @FHIR_ID(per.uuid) AS fhir_id, GREATEST(...) AS changed_at, JSON_MERGE_PATCH(...) AS resource
  +SELECT x.*, MD5(CAST(x.resource AS CHAR)) AS resource_hash FROM (
  +  SELECT pt.mspp_code, pt.patient_id, @FHIR_ID(per.uuid) AS fhir_id, GREATEST(...) AS changed_at, JSON_MERGE_PATCH(...) AS resource
  +  ...
  +) x
  ```
  ```diff
  -            f"WHERE p.changed_at IS NULL OR f.changed_at <> p.changed_at")
  +            f"WHERE p.resource_hash IS NULL OR f.resource_hash <> p.resource_hash")
  ```
  Add a `resource_hash CHAR(32)` column to `pushed` and backfill it from the current `fhir.*` on rollout, so the change does not trigger a full re-push. MySQL's `JSON_ARRAYAGG` has no `ORDER BY`, so array order can occasionally change between plans. That only causes an extra, idempotent re-push, never a missed one, which is the right way for this to fail.

### HIGH #3: One rejected Patient stops every later identity push, permanently

- **Location:** `loader/push_to_openhim.py:236-259`
- **Evidence:**
  ```python
  page = pending_page(cur, "patient", "fhir_id, resource", BATCH_SIZE, offset)   # ORDER BY f.fhir_id
  ...
  if not good:
      fail += len(patients)
      break                                   # stop; unmarked rows are retried next cycle
  ...
  mark_pushed(...); conn.commit()             # marked rows drop out -> keep reading offset 0
  ```
- **Reachability:** every live cycle. `send()` does not retry 4xx responses (`push_to_openhim.py:95-98`).
- **Failure vector:** suppose one Patient makes OpenCR or the mediator return a 4xx. That could be a bad identifier value, an id over 64 characters, or a payload the router rejects. Its page of 100 fails. Next cycle the pending set is again ordered by `fhir_id` and read from offset 0, so the same page is first and fails again. Every pending Patient with a later `fhir_id`, including all new registrations, waits behind it indefinitely. `send` returns only the first 160 characters of the error, and the same line repeats every 30 seconds.
- **Worst case:** OpenCR stops receiving new and updated patients nationwide until someone hand-edits data. `push_clinical` handles failures per patient and is not affected in the same way.
- **Principle violated:** failure isolation. A poison message must not block the queue.
- **Confidence:** High (read; the loop's ordering is deterministic).
- **Fix:** isolate the failing page, then park the poison record:
  ```diff
  -        if not good:
  -            fail += len(patients)
  -            break                                   # stop; unmarked rows are retried next cycle
  +        if not good:
  +            # isolate: push one by one so a single bad Patient cannot hold the page
  +            ok_rows = []
  +            for row, pat in zip(sorted(page, key=lambda r: r[0]), patients):
  +                s1 = post_bundle([pat])
  +                if s1 in ("200", "201"):
  +                    ok_rows.append(row)
  +                else:
  +                    fail += 1
  +                    log(f"  identity[POISON] Patient/{row[0]} -> {s1}")
  +            if not DRY_RUN:
  +                mark_pushed(cur, "patient", [(r[0], r[-1]) for r in ok_rows])
  +                conn.commit()
  +            offset += len(page) - len(ok_rows)          # step past the ones still failing
  +            ok += len(ok_rows)
  +            if len(page) < BATCH_SIZE:
  +                break
  +            continue
  ```
  Record poison ids with an attempt count, for example in a `loader_state.failed` table, so they show up on a dashboard and are not just repeated in the log.

### HIGH #4: Clinical data is marked pushed without being sent when `fhir.patient` lags

- **Location:** `loader/run_continuous.sh:49-53`, `loader/push_to_openhim.py:290-300`. `loader/tests/test_push_to_openhim.py:359` tests this behaviour as intended.
- **Evidence:**
  ```bash
  sqlmesh run --ignore-cron        || { echo "...sqlmesh run failed..."; pending=1; }
  python loader/push_to_openhim.py || { ... }          # runs even after a failed transform
  ```
  ```python
  if not patient:
      # voided/filtered patient -- not pushable; mark its clinical pushed so it doesn't retry
      # forever (a later real change advances changed_at and re-triggers it).
      ...
      _commit_marks(cur, marks_by_pat[pid])
  ```
- **Reachability:** the clinical models read `consolidated_db` directly and do not depend on `fhir.patient`. When `fhir.patient` fails and the clinical models succeed, the loader still runs. This has happened in production: commits `6d23530` (#31) and `de3f6b6` (#41) fix collation errors that "fail fhir.patient" or "stop the plan". During such a run, the clinical rows of every new patient have no Patient row, so they are marked pushed and never sent. The comment's assumption that "a later real change" will re-trigger them does not hold for historical data, which never changes again. The same loss hits a patient who is un-voided at the source.
- **Worst case:** permanent, silent loss from the SHR of all clinical history for every patient registered during a transform outage.
- **Principle violated:** an at-least-once pipeline must never acknowledge work it did not do.
- **Confidence:** High.
- **Fix:**
  ```diff
  -    sqlmesh run --ignore-cron        || { echo "$(ts) sqlmesh run failed — retrying next cycle"; pending=1; }
  -    python loader/push_to_openhim.py || { echo "$(ts) load failed — retrying next cycle"; pending=1; }
  +    if sqlmesh run --ignore-cron; then
  +      python loader/push_to_openhim.py || { echo "$(ts) load failed, retrying next cycle"; pending=1; }
  +    else
  +      echo "$(ts) sqlmesh run failed, skipping push this cycle"; pending=1
  +    fi
  ```
  ```diff
           if not patient:
               skipped += 1
               log(f"  clinical[SKIP] {pid}: no Patient row (voided/absent)")
  -            if not DRY_RUN:
  -                _commit_marks(cur, marks_by_pat[pid])
  -                committed = True
               continue
  ```
  Leaving the rows pending costs one cheap re-check per cycle. To stop a truly voided patient's clinical rows from churning, exclude them in the clinical models by joining `patient_openmrs` with `voided=0`, the same filter `fhir.patient` uses, instead of acknowledging them in the loader.

### HIGH #5: Every cycle recomputes the whole source and rewrites every FHIR table

- **Location:** every `INCREMENTAL_BY_UNIQUE_KEY` model (none uses `@start_ds`/`@end_ds` or any time predicate), `loader/run_continuous.sh:51`, and the SQLMesh `_replace_by_key` quoted in #1.
- **Evidence:** no model body references a macro time variable. `start '2026-01-01'`, `cron '*/5 * * * *'` and `allow_partials true` are all overridden by `--ignore-cron`. Each run CTASes the entire query result into a temp table, `DELETE`s every key present (that is, every row) from the target, and re-`INSERT`s all of it, in one transaction.
- **Reachability:** every cycle in which `sync_source.py` reports a change, which at national scale is effectively every cycle.
- **Failure vector:** the README reports roughly 2.39M patients. `obs_openmrs` for a national iSantePlus consolidation is plausibly in the tens to hundreds of millions of rows (unverified; measure it). Per cycle, the pipeline:
  - scans `obs_openmrs` about 12 times (#19);
  - writes every observation's JSON to a temp table;
  - deletes and reinserts it in one transaction, with the undo log, redo log and binlog that implies;
  - does the same for every other model.

  A 30-second loop cannot keep up. Cycles run back to back, latency grows, and the single huge transaction risks lock-wait timeouts and replication lag on the pipeline DB.
- **Worst case:** the pipeline falls behind indefinitely at production scale, while the README advertises delivery "within one cycle (default 30s)". This is the SQLMesh anti-pattern of using an incremental kind with no incremental predicate: it costs more than `FULL` and loses the delete semantics `FULL` would give.
- **Principle violated:** SQLMesh's incremental contract. An incremental model must restrict its input to the interval or key set being processed.
- **Confidence:** High for the mechanism. The volumes need a measurement.
- **Fix:** in the short term, use `FULL` (#1). It is honest and has the same cost. The real fix is to drive work by changed keys: `sync_source.py` already knows exactly which source PKs changed in each cycle (`changed`, `deleted` in `sync_table`).
  1. Persist the changed `(mspp_code, patient_id)` set to a `pipeline.changed_patients` table each cycle.
  2. Add a staging layer (#19). Have the FHIR models filter `WHERE (mspp_code, patient_id) IN (SELECT ... FROM pipeline.changed_patients)` and merge by key, plus a scheduled `FULL` reconciliation (nightly) that rebuilds from scratch to catch drift.

  That is the shape the CDC plan in `docs/cdc-integration-plan.md` already describes, so build toward it.

### HIGH #6: Sync and clinical push hold whole tables in Python memory; identity paging is quadratic

- **Location:** `loader/sync_source.py:138-144, 258-266`, `loader/push_to_openhim.py:276-282, 164-167, 181-190`
- **Evidence:**
  ```python
  # sync_source.py: every PK + timestamp of the table, both sides, as dicts
  cur.execute(f"SELECT {sel}, {expr if expr else 'NULL'} FROM {src}")
  return {tuple(r[:n]): r[n] for r in cur.fetchall()}
  ...
  loc = pk_chg(dcur, table, pk, val_expr, local=True)
  src = pk_chg(scur, table, pk, val_expr)
  ```
  ```python
  # push_to_openhim.py: ALL pending clinical rows, with full JSON, at once
  pending_rows = {v: pending(cur, v, "fhir_id, patient_fhir_id, resource") for v in CLINICAL_VIEWS}
  ```
- **Reachability:**
  - The sync runs every cycle over every table, including `obs_openmrs`, and full-scans the read-only production Consolidé each time.
  - The unpaged clinical load runs whenever the pending set is large: the initial load, any rebuild that changes `changed_at` semantics, or a restored state DB.
  - Identity paging: `fhir.*` tables have no index (SQLMesh creates none here), so every `ORDER BY f.fhir_id LIMIT 100` page anti-joins and sorts all 2.39M patients again. That is about 24,000 full scans for the initial load. `fetch_patients` does `WHERE fhir_id IN (...)` with no index, which is one full scan per 100 patients.
- **Failure vector:** two Python dicts of (tuple to datetime) for 100M obs rows need tens of GB, and the container is OOM-killed. Because the kill happens mid-sync, every cycle starts the same scan again. `push_clinical` commits its marks only once at the end (`push_to_openhim.py:311-312`), so an OOM or restart part-way through re-sends everything already sent.
- **Worst case:** the initial load or a re-sync can never finish, and it puts sustained full-table read load on CHARESS's production server every 30 seconds. The project's own CDC doc names that read load as a concern.
- **Principle violated:** bounded memory, and incremental acknowledgement.
- **Confidence:** High for the code paths. Medium for the thresholds, since row counts are unverified.
- **Fix:**
  - **Sync:** stream both sides ordered by PK with `pymysql.cursors.SSCursor` and do a sorted merge-diff, which uses constant memory. Better, add a source-side watermark on `date_updated` with a lookback window plus a periodic full diff, instead of a full scan every 30 seconds.
  - **Clinical push:** page by patient (keyset on `patient_fhir_id`), and commit marks per page.
  - **Indexes:** add them via SQLMesh post-statements, for example:
    ```sql
    @IF(@runtime_stage = 'creating', CREATE INDEX ix_fhir_id ON @this_model (fhir_id));
    @IF(@runtime_stage = 'creating', CREATE INDEX ix_patient ON @this_model (patient_fhir_id));
    ```
  - **Identity paging:** use keyset pagination (`WHERE f.fhir_id > %s ORDER BY f.fhir_id LIMIT %s`) instead of `OFFSET`. This also removes the DRY_RUN special case.

### MEDIUM #7: The local mirror runs non-strict and checks drift on column names only

- **Location:** `loader/sync_source.py:127` (names-only comparison), `:275` (`SET SESSION sql_mode=''`)
- **Evidence:**
  ```python
  if set(src_cols) == set(loc_cols):
      return
  ...
  dcur.execute("SET SESSION sql_mode=''")
  ```
- **Failure vector:** CHARESS widens a column, for example `person_attribute_openmrs.value VARCHAR(50)` to `(255)` or a `value_text` type change. The names still match, so the local DDL is not rebuilt, and with strict mode off MySQL silently truncates longer values, coerces invalid dates to `0000-00-00`, and so on. The row "succeeds", so it is not even counted in the `SKIP` log.
- **Worst case:** clinical text, phone numbers or identifiers are truncated in the SHR and OpenCR with no error anywhere.
- **Confidence:** High for the mechanism. It needs a source type change to trigger, hence MEDIUM.
- **Fix:** compare `(column_name, column_type, is_nullable)` from `information_schema.columns`, not just names. If `sql_mode=''` exists to accept zero dates from the source, narrow it to `sql_mode='STRICT_ALL_TABLES'` without `NO_ZERO_DATE`, so truncation fails loudly and only the date leniency stays.

### MEDIUM #8: References skip the target model's filters, and HAPI then rejects the whole bundle

- **Location:** `encounter.sql:89-91` (visit joined with no `voided` filter, feeding `partOf`), `observation.sql:131-132`, `medication_request.sql:65-66`, `immunization.sql:106-107` (encounter joined with no `voided` filter), and `push_to_openhim.py:371-375` (Locations are pushed after clinical data).
- **Evidence:**
  ```sql
  LEFT JOIN consolidated_db.visit_openmrs v
    ON v.visit_id = e.visit_id AND v.mspp_code = e.mspp_code     -- fhir.visit filters v.voided = 0
  ```
  `observation.sql:29-32` states the constraint itself: HAPI runs with `enforce_referential_integrity_on_write=true` and "rejects the WHOLE transaction bundle". The same rule was applied to `hasMember` in #40, but not to these references.
- **Failure vector:** a non-voided encounter in a voided visit, or an obs in a voided encounter, references a resource that `fhir.visit` / `fhir.encounter` never emit. On a fresh build, the initial load, or any rebuild, the SHR has never seen it, so that patient's bundle is rejected on every cycle. For Locations: on the initial load and whenever a new site is added, clinical bundles referencing `Location/id-NNNN` go out before `push_globals` and fail for one cycle. That case heals itself.
- **Confidence:** Medium. The code path is certain. How common inconsistent voids are in `consolidated_db` is unverified; check with `SELECT COUNT(*) FROM encounter_openmrs e JOIN visit_openmrs v USING (mspp_code, visit_id) WHERE e.voided=0 AND v.voided=1`.
- **Fix:** apply the same filter inside the join (`AND COALESCE(v.voided,0)=0`, `AND COALESCE(enc.voided,0)=0`), so the reference is omitted rather than left dangling. Move `push_globals` before `push_identity` in `main()`.

### MEDIUM #9: Datetimes have no time zone, and JSON `null`s are emitted

- **Location:** about 15 sites of `REPLACE(CAST(x AS CHAR),' ','T')` (for example `observation.sql:94-95`, `encounter.sql:55`, `patient.sql:233`), and the `JSON_OBJECT` calls with nullable values.
- **Evidence:** `examples/observation.json` has `"effectiveDateTime": "2026-01-02T09:05:00"`; `examples/patient-no-national-id.json:23` has `"address": null`; `examples/patient.json:40` has `"valueString": null`. `patient.sql:31-32` builds `JSON_ARRAY(given_name)`, which becomes `[null]` when `given_name` is NULL.
- **Failure vector:** FHIR R4 says a `dateTime` with a time "SHALL" carry a time zone, and `instant` (`Observation.issued`) always requires one. HAPI's lenient parser accepts the value and interprets it in the JVM's default zone. If the SHR container runs in UTC, every clinical time is stored 4 to 5 hours away from Haiti local time, and dates near midnight move to the wrong day. FHIR JSON forbids `null` values and `[null]` arrays. HAPI's default lenient handler drops them, but any validator or stricter consumer rejects the resource.
- **Confidence:** High for non-conformance. The actual shift depends on the SHR's time zone setting, which is unverified.
- **Fix:** one macro for all of them: `@FHIR_DATETIME(col)` producing `CONCAT(DATE_FORMAT(col,'%Y-%m-%dT%H:%i:%s'),'-05:00')`. Better, use `CONVERT_TZ` with the `America/Port-au-Prince` zone tables loaded, so DST is handled. Strip nulls with a final pass, for example a `JSON_REMOVE` pattern, or build optional members with the `CASE ... ELSE JSON_OBJECT()` merge idiom the models already use elsewhere.

### MEDIUM #10: Everything is published as `active` forever

- **Location:** `condition.sql:48-52` (`clinicalStatus` `active`), `allergy_intolerance.sql:56-60`, `medication_request.sql:45` (`'status', 'active'`)
- **Failure vector:** a diagnosis from 2014 appears as an active problem, and every prescription ever written appears as an active medication in the IPS. For MedicationRequest the source already has what is needed to do better: `next_dispensation_date` and `number_day` give an end date, after which `status` should be `completed`.
- **Worst case:** a clinician reading the summary sees a stale medication list and problem list that look current.
- **Confidence:** High. The comments say this deliberately mirrors the fhir2 runtime, but fhir2 serves one site's live record, while this feeds a cross-site longitudinal summary.
- **Fix:** derive `MedicationRequest.status` from `COALESCE(next_dispensation_date, authoredOn + number_day)` compared with `CURRENT_DATE`. For Condition, leave `clinicalStatus` out (it is optional when `verificationStatus` is not `entered-in-error`) unless the source states it, and do not assert `active`.

### MEDIUM #11: Synthetic ids hash mutable, NULL-skipping fields; uniqueness is not audited

- **Location:** `condition.sql:38-39`, `medication_request.sql:36`; `grain (mspp_code, patient_id)` against `unique_key fhir_id` in every model.
- **Evidence:**
  ```sql
  CONCAT('cond-', MD5(CONCAT_WS('|', d.mspp_code, d.encounter_id, d.location_id, d.group_id, d.code, d.diagnosed)))
  ```
- **Failure vector:**
  - `diagnosed` and `location_id` are editable attributes. Changing either produces a new id, so a new Condition is created and, because of #1, the old one is never removed.
  - `CONCAT_WS` skips NULLs, so `(…, NULL, 5, …)` and `(…, 5, NULL, …)` hash the same.
  - On the person-uuid side, two sites carrying the same `person.uuid` (cloned site databases; `tests/encounter/test_encounter_dirty_uuid.yaml` shows dirty uuids exist) give two rows with one `fhir_id`.
  - SQLMesh's `_replace_by_key` keeps one row per key (`insert_query.distinct(*key)`, documented as "Any duplicate, non-unique rows ... are omitted"), so the second row is dropped silently and arbitrarily.
- **Confidence:** Medium. The mechanism is certain. Whether duplicates exist live is unverified; check with `SELECT uuid, COUNT(DISTINCT mspp_code) FROM person_openmrs GROUP BY uuid HAVING COUNT(DISTINCT mspp_code)>1`.
- **Fix:** add `unique_values(columns := (fhir_id))` to every model, as a non-blocking audit that is alerted on. Make `grain` match the real key. Hash only immutable natural-key fields, and use `COALESCE(x,'')` inside `CONCAT_WS` so positions are preserved.

### MEDIUM #12: Reconcile writes `status` on types that have no `status`, and cannot finish at scale

- **Location:** `loader/reconcile.py:56-62, 92-109`, `VIEW_TO_TYPE` (`:38-49`)
- **Evidence:**
  ```python
  out["status"] = "entered-in-error"
  ```
- **Failure vector:** R4 `Condition` and `AllergyIntolerance` have no `status` element. Retraction for them belongs in `verificationStatus` (code `entered-in-error`). HAPI either rejects the unknown element, so the retraction fails, or drops it leniently and stores the resource unchanged, so the retraction looks successful and repeats every pass. Separately, `_offset` paging through every tagged Observation in HAPI gets slower the deeper it goes, and needs about 250,000 requests for 50M observations. At that size the pass cannot complete.
- **Confidence:** High for the spec point. The scale behaviour is inferred from HAPI's `_offset` implementation.
- **Fix:** branch on type (`verificationStatus` for Condition and AllergyIntolerance, `status` for the rest), and replace the SHR scan with the local `pushed` versus `fhir.*` diff in #1.

### MEDIUM #13: The image ignores the lockfile, runs as root, and publishes untested

- **Location:** `Dockerfile:3,7`; `.github/workflows/publish.yml` (no dependency on CI; actions pinned by tag); `pyproject.toml` (`sqlmesh>=0.235`); `.python-version` (3.13) against Dockerfile and CI (3.12).
- **Evidence:**
  ```dockerfile
  RUN pip install --no-cache-dir "sqlmesh==0.235.4" "pymysql>=1.1.1" cryptography
  ```
- **Failure vector:** CI tests against `uv.lock` (sqlglot 30.8.0), but the production image resolves `pymysql`, `cryptography` and any range sqlmesh allows for `sqlglot` at build time. This project generates MySQL through sqlglot, and its history already includes collation and transpile breakages, so a sqlglot float can change the SQL that runs in production without any test seeing it. The Dockerfile comment records that a float of exactly this kind has broken production before, yet `pyproject.toml` still floats. `publish.yml` pushes `:main` on every push to main, in parallel with CI and without waiting for it. The container runs as root.
- **Fix:** `COPY pyproject.toml uv.lock` then `uv sync --frozen --no-dev` in the image. Add a non-root `USER`. In `publish.yml`, trigger on `workflow_run` of "Build & Test" with `conclusion == success`. Pin actions by SHA. Use one Python version everywhere.

### LOW #14: Secrets are interpolated into YAML and Python source; defaults are silent

- **Location:** `docker-entrypoint.sh:46,52` (`password: $FHIR_DB_PASS` in a YAML flow map), `:70` (`password="$FHIR_DB_PASS"` inside a Python heredoc); the `root`/`root` and `consolidated`/`consolidated` defaults in `push_to_openhim.py:60-68` and `sync_source.py:50-52`.
- **Failure vector:** a password containing `,`, `}`, `#`, `: `, `"` or `\` corrupts `config.yaml` or the Python source, and the entrypoint's `until` loop retries forever while logging only "MySQL not ready". A missing `OPENHIM_PASS` silently falls back to a guessable default instead of failing at startup.
- **Fix:** pass values to Python through `os.environ` rather than string interpolation. Render YAML with values quoted (or have SQLMesh read env vars itself via `{{ env_var('FHIR_DB_PASS') }}` in `config.yaml`). Remove the credential defaults and fail fast.

### LOW #15: `external_models.yaml` drift; the SQLMesh linter is off

- **Location:** `external_models.yaml:311-315` declares `concept` as `(concept_id, uuid)` only, while `observation.sql:80` uses `qc.class_id`. The file's header says it was "Generated from schema/consolidated_db_schema.sql", which is not in the repo.
- **Impact:** with a declared external schema, SQLMesh cannot resolve `qc.class_id`. It warns and skips optimizing the observation query, which loses column-level lineage and type inference for the project's largest model. Unit tests still pass because the test fixture adds `class_id`. Nothing regenerates or checks the file against the source.
- **Fix:** regenerate with `sqlmesh create_external_models` against the local mirror in CI or at deploy time. Enable the linter in `config.yaml` (`linter: {enabled: true, rules: ["ambiguousorinvalidcolumn", "invalidselectstarexpansion", "noselectstar"]}`), which would have flagged this.

### LOW #16: Blocking audits stop a model over one row; one audit can never fail

- **Location:** `not_null(columns := (...))` on every model (blocking by default in SQLMesh); `audits/assert_patient_has_identifier.sql`.
- **Impact:** one source person with a NULL uuid makes `fhir.patient` fail its blocking audit, which stops the patient model every cycle. Through #4, that also feeds the clinical-loss path. Meanwhile `assert_patient_has_identifier` cannot fail, because `patient.sql:126-134` always emits the source-key identifier for every row it outputs.
- **Fix:** filter or quarantine bad rows in the model (a `fhir.rejects` table is a common pattern). Set data-quality audits to `blocking false`, keep blocking audits for invariants only, and replace the vacuous audit with one that asserts a site MRN or national id is present (non-blocking, alerted).

### LOW #17: Nothing stops two copies of the loop running at once

- **Location:** `loader/run_continuous.sh`, `docker-entrypoint.sh`.
- **Impact:** a swarm `start-first` update or `replicas: 2` runs two loops against the same SQLMesh state, mirror and `pushed` table: concurrent `sqlmesh run`s, concurrent `REPLACE INTO` on the mirror, and duplicate POSTs. Swarm's default `stop-first` avoids this, which is why this is LOW.
- **Fix:** take `SELECT GET_LOCK('sedish-fhir-pipeline', 0)` on a long-lived connection at the start of each cycle and skip the cycle if it is not granted.

### ARCHITECTURAL #18: No test asserts the FHIR JSON

- **Location:** all 12 files in `tests/`. Every one uses `partial: true` and checks only `mspp_code`, `*_id`, `fhir_id` and sometimes `changed_at`. Several comments say so directly (`test_observation_group_hasmember.yaml`: "The resource JSON isn't asserted here").
- **Impact:** the `resource` column is the product, and no regression in it can fail CI. That covers a wrong `valueQuantity`, a lost `partOf`, a broken extension, or a JSON `null`. Findings #8, #9 and #10 would each have been caught by one golden-file assertion. No test exercises voiding a row either, so #1 is untested.
- **Fix:** add a pytest suite that loads small fixtures into the CI MySQL, runs `sqlmesh plan` (or `context.render` plus execute), parses `resource` with `json.loads`, and compares it to `examples/*.json` after canonicalizing (`json.dumps(sort_keys=True)`). Key order then stops mattering, which removes the reason given for not asserting. Add a scenario test: void a source row and assert the FHIR row is gone and the loader produces a retraction.

### ARCHITECTURAL #19: No staging layer; logic is copy-pasted

- **Evidence:**
  - The "preferred concept name" subquery appears 8 times (`observation.sql` ×3, `condition.sql`, `allergy_intolerance.sql`, `medication_statement.sql` ×2, `immunization.sql`).
  - `COALESCE(x.uuid, RPAD(CAST(id AS CHAR), 36, 'A'))` appears about 10 times.
  - The `mspp-site` `meta.tag` block appears 9 times.
  - The timestamp-to-FHIR conversion appears about 15 times.
  - The collation workaround `CONVERT(... USING utf8mb4) COLLATE utf8mb4_unicode_ci` appears 3 times, and is the subject of two hotfix PRs.
  - `obs_openmrs` is scanned roughly 12 times per cycle across observation (2), patient (2), immunization (4) and medication_statement (4).
- **Impact:** each fix has to be repeated by hand. #2 and #8 are this problem showing up: the hasMember filter was fixed in one place and not its siblings. This is also what drives the cost in #5.
- **Fix:** follow SQLMesh's layered convention:
  - `stg.*` models (`kind VIEW` or `FULL`) over each external table, which normalize collation once, filter voids once, and expose `concept_preferred_name`, `obs_active`, and so on;
  - macros `@CONCEPT_CODING(id_col)`, `@FHIR_DATETIME(col)`, `@SITE_TAG(mspp)`;
  - `fhir.*` models built only on `stg.*`.

  SQLMesh's column-level lineage then shows which FHIR fields depend on which source columns, which is the dependency map #2 needs.

### LOW #20: The docs contradict the code

- `README.md` "Status": says `patient_identifier_type` "carries no rows". `patient.sql:94-104` INNER JOINs it by name, so if that were true every site MRN would be dropped. Commit `5e0107f` (#33) fixed a per-facility fan-out on that table, which means it has rows. One of these is wrong, and it decides whether OpenCR gets any MRNs at all. Verify it live and fix the README.
- `README.md` lists the `CLINICAL_VIEWS` default without `medication_statement` and `immunization` (code: `push_to_openhim.py:79`).
- `docs/cdc-integration-plan.md` calls DIRECT "the current production path". The README says SYNC is what runs.
- `examples/README.md` describes Condition coming from `patient_diagnosis` (it now reads `diagnosis`, #42) and a MedicationRequest `requester` that is no longer emitted.
- `README.md` says `FHIR_DB_NAME` is the "output schema". The output schema is always `fhir` (from the model names); `FHIR_DB_NAME` is only the connection's default database.

## Systemic patterns

1. **"Upsert only, timestamp-gated" runs through the whole design.** #1, #2, #4, #11 and #12 all come from treating the pipeline as an append/update stream when it is really a replication problem. The target has to equal f(source), including deletions. The repair is a single change in approach: mirror the source (`FULL`, later key-driven incremental), diff on emitted content, and treat "present in push state but absent from `fhir.*`" as a delete.
2. **SQLMesh is being used as a SQL runner, not a data-modelling framework.** The incremental kinds, intervals, `start`, `cron` and grains are all set but defeated by `--ignore-cron`, by queries with no time filter, and by `grain` values that differ from `unique_key`. Meanwhile the framework's useful features go unused: staging layers, macros for repeated logic, column lineage, the linter, non-blocking audits, `unique_values`, `create_external_models`, and post-statement indexes.
3. **Failure handling acknowledges work it did not do.** #3 (stop the queue), #4 (mark as pushed), the sync exit code (returning 20, "nothing changed", even when every table `FAILED`, `sync_source.py:293-306`), and the entrypoint treating that 20 as success on boot. Each one hides a failure behind a success code.
4. **The data's real shape is never asserted.** There are no uniqueness audits, no reference-integrity audits, and no golden-JSON tests. The commit history (#30, #31, #33, #38, #40, #41, #42) is a sequence of production discoveries that a fixture or audit could have caught first.
5. **Every clinical change re-PUTs the Patient to OpenCR** (`push_to_openhim.py:301`, `[patient, *clin]`). Bundling it is needed for SHR referential integrity, but if the mediator forwards it to OpenCR every time, OpenCR re-runs matching on each obs edit. Confirm with the fhir-router whether Patient entries in clinical bundles are sent to the SHR only.

## Coverage

- **Audited in depth:** `models/fhir/*.sql` (all 10), `models/ref_*.sql`, `seeds/*`, `audits/*`, `macros/__init__.py`, `loader/sync_source.py`, `loader/push_to_openhim.py`, `loader/reconcile.py`, `loader/run_continuous.sh`, `docker-entrypoint.sh`, `Dockerfile`, `.github/workflows/*`, `external_models.yaml`, `config.template.yaml`, `pyproject.toml`.
- **Skimmed:** `loader/tests/*` (names and the behaviours they lock in), `tests/*.yaml` (shape and what is asserted), `examples/*`, `documentation/*`, `docs/*`.
- **Not examined:** `uv.lock` beyond the sqlmesh and sqlglot versions.
- **Not verifiable statically:**
  - **Live `consolidated_db`:** row volumes, PK definitions, which tables carry timestamps, duplicate uuids across sites, inconsistent voids, and whether `patient_identifier_type` has rows. Each finding that depends on these names the query that settles it.
  - **SHR and OpenCR config:** HAPI's JVM time zone, its parser strictness, and how the fhir-router mediator routes Patient entries inside clinical bundles.
  - **SQLMesh at runtime:** I read the v0.235.4 adapter source but could not run `sqlmesh render` or `sqlmesh test` here. There is no local MySQL, and the dependency install stalled. The `class_id` warning in #15 is inferred from SQLMesh's documented behaviour on unresolvable columns.
- **Recommended next:**
  1. Run the verification queries listed in #1, #8, #11 and #20 against Consolidé.
  2. Run `sqlmesh lint` and `sqlmesh create_external_models` against the mirror.
  3. Load-test one cycle against a mirror at production size and time each stage.
  4. Validate a sample of produced bundles with the HL7 FHIR Validator (`validator_cli.jar -version 4.0.1`), which will list the #9 problems mechanically.
  5. Run `pip-audit` or `uv pip audit` on the lockfile and a container scan (`trivy image`) on the published image.
