-- =====================================================================================
-- Mental Health register (one row per cohort enrolment) for the Metabase dashboard
-- =====================================================================================
-- Source forms
--   * mental_health_intake        -> date column: date_of_inclusion
--   * psy_counselors_consultation -> Initial assessment AND Follow up (same form)
--                                    date column: date_of_consultation
--                                    form type:   type_of_consultation = 'Initial assessment' | 'Follow up'
--                                    who:         provider_type        = 'Counselor' | 'Psychologist'
--   * mental_health_discharge     -> date column: discharge_date
--
-- Column names follow the variable lists provided (snake_case). Single-select diagnosis/syndrome columns are assumed.
-- =====================================================================================

WITH
-- 1. INTAKE: every intake, its order per patient (readmissions) and the date of the next intake.
intake AS (
	SELECT
		patient_id,
		encounter_id AS intake_encounter_id,
		date_of_inclusion::date AS intake_date,
		ROW_NUMBER() OVER (PARTITION BY patient_id ORDER BY date_of_inclusion::date, encounter_id) AS intake_order,
		LEAD(date_of_inclusion::date) OVER (PARTITION BY patient_id ORDER BY date_of_inclusion::date, encounter_id) AS next_intake_date
	FROM mental_health_intake
),

-- 2. COHORT: one row per intake. The first discharge that falls between this intake and the next
--    intake (if any) closes the enrolment.
--    window_end = last day on which activity counts for this enrolment:
--      discharge date, else the day before the next intake, else NULL (still open).
cohort AS (
	SELECT
		i.patient_id,
		i.intake_encounter_id,
		i.intake_date,
		i.next_intake_date,
		CASE WHEN i.intake_order > 1 THEN 'Yes' END AS readmission,
		mhd.encounter_id AS discharge_encounter_id,
		mhd.discharge_date,
		COALESCE(mhd.discharge_date, GREATEST(i.next_intake_date - 1, i.intake_date)) AS window_end
	FROM intake i
	LEFT JOIN LATERAL (
		SELECT d.encounter_id, d.discharge_date::date AS discharge_date
		FROM mental_health_discharge d
		WHERE d.patient_id = i.patient_id
			AND d.discharge_date::date >= i.intake_date
			AND (i.next_intake_date IS NULL OR d.discharge_date::date < i.next_intake_date)
		ORDER BY d.discharge_date ASC
		LIMIT 1
	) mhd ON TRUE
),

-- 2b. REFERRALS entered on the intake form. Each option is stored one row per answer in its own table,
--     so they are combined into one comma-separated value per enrolment (linked by the intake encounter).
intake_internal_referrals AS (
	SELECT c.intake_encounter_id, STRING_AGG(DISTINCT r.internal_referrals, ', ' ORDER BY r.internal_referrals) AS internal_referrals
	FROM cohort c
	JOIN internal_referrals r ON r.encounter_id = c.intake_encounter_id   -- ASSUMPTION: encounter_id link
	WHERE r.internal_referrals IS NOT NULL
	GROUP BY c.intake_encounter_id
),
intake_external_referrals AS (
	SELECT c.intake_encounter_id, STRING_AGG(DISTINCT r.external_referrals, ', ' ORDER BY r.external_referrals) AS external_referrals
	FROM cohort c
	JOIN external_referrals r ON r.encounter_id = c.intake_encounter_id   -- ASSUMPTION: encounter_id link
	WHERE r.external_referrals IS NOT NULL
	GROUP BY c.intake_encounter_id
),

-- 2c. STRESSORS entered on the intake form: each of the three stressors is stored in its own table
--     (stressor_1, stressor_2, stressor_3), linked to the intake encounter.
intake_stressors AS (
	SELECT
		c.intake_encounter_id,
		s1.stressor_1,
		s2.stressor_2,
		s3.stressor_3
	FROM cohort c
	LEFT JOIN stressor_1 s1 ON s1.encounter_id = c.intake_encounter_id   -- ASSUMPTION: encounter_id link
	LEFT JOIN stressor_2 s2 ON s2.encounter_id = c.intake_encounter_id
	LEFT JOIN stressor_3 s3 ON s3.encounter_id = c.intake_encounter_id
),

-- 3. COHORT_CONSULTATIONS: every initial assessment / follow-up that falls inside an enrolment.
--    All the CTEs below reuse this one list instead of repeating the join each time.
cohort_consultations AS (
	SELECT
		c.intake_encounter_id,
		pcc.date_of_consultation::date AS consultation_date,
		pcc.type_of_consultation,
		pcc.provider_type,
		pcc.type_of_activity,
		pcc.visit_location,
		pcc.form_field_path,
		pcc.main_syndrome,
		pcc.additional_syndrome,
		pcc.main_diagnosis,
		pcc.secondary_diagnosis,
		pcc.cgi_s_score,
		pcc.cgi_i_score,
		pcc.intervention_setting,
		pcc.follow_up_needed,
		pcc.next_appointment_to_be_scheduled
	FROM cohort c
	JOIN psy_counselors_consultation pcc
		ON c.patient_id = pcc.patient_id
		AND pcc.date_of_consultation::date >= c.intake_date
		AND (c.window_end IS NULL OR pcc.date_of_consultation::date <= c.window_end)
),

-- 4. FIRST INITIAL ASSESSMENT (any provider): defines enrolment date and location.
--    If a counsellor and a psychologist assess on the same day, the counsellor is used.
first_initial_assessment AS (
	SELECT DISTINCT ON (intake_encounter_id)
		intake_encounter_id,
		consultation_date AS enrollment_date,
		visit_location AS enrollment_location
	FROM cohort_consultations
	WHERE type_of_consultation = 'Initial assessment'
	ORDER BY intake_encounter_id, consultation_date ASC, provider_type ASC
),

-- 5. SYNDROMES: pivot syndromes per initial assessment date; if several initial assessments exist
--    per enrolment, the data from the last one is reported.
syndrome_pivot AS (
	SELECT
		intake_encounter_id,
		consultation_date,
		MAX(main_syndrome) AS main_syndrome,
		MAX(additional_syndrome) AS additional_syndrome,
		MAX(CASE WHEN 'Depression' IN (main_syndrome, additional_syndrome) THEN 1 END) AS depression,
		MAX(CASE WHEN 'Anxiety' IN (main_syndrome, additional_syndrome) THEN 1 END) AS anxiety,
		MAX(CASE WHEN 'Trauma related' IN (main_syndrome, additional_syndrome) THEN 1 END) AS trauma_related_symptoms,
		MAX(CASE WHEN 'Behavioral/ Substance' IN (main_syndrome, additional_syndrome) THEN 1 END) AS behavioral_substance_problem,
		MAX(CASE WHEN 'Psychosis' IN (main_syndrome, additional_syndrome) THEN 1 END) AS psychosis,
		MAX(CASE WHEN 'Psycho-somatic / MUPS' IN (main_syndrome, additional_syndrome) THEN 1 END) AS psychosomatic_mups,
		MAX(CASE WHEN 'Neurocognitive' IN (main_syndrome, additional_syndrome) THEN 1 END) AS neurocognitive,
		MAX(CASE WHEN 'Epilepsy/Seizure' IN (main_syndrome, additional_syndrome) THEN 1 END) AS epilepsy_seizure,
		MAX(CASE WHEN 'Other' IN (main_syndrome, additional_syndrome) THEN 1 END) AS other_syndrome
	FROM cohort_consultations
	WHERE type_of_consultation = 'Initial assessment'
	GROUP BY intake_encounter_id, consultation_date
),
last_syndrome AS (
	SELECT DISTINCT ON (intake_encounter_id) *
	FROM syndrome_pivot
	ORDER BY intake_encounter_id, consultation_date DESC
),

-- 6. CGI scores.
--    Initial: CGI-S and CGI-I from the first initial assessment of the enrolment.
--    Last: the most recent non-empty CGI-S and the most recent non-empty CGI-I recorded on any consultation.
initial_cgis AS (
	SELECT DISTINCT ON (intake_encounter_id)
		intake_encounter_id,
		cgi_s_score AS cgi_s_score_at_initial_assessment,
		cgi_i_score AS cgi_i_score_at_initial_assessment
	FROM cohort_consultations
	WHERE type_of_consultation = 'Initial assessment'
	ORDER BY intake_encounter_id, consultation_date ASC
),
last_cgi_s AS (
	SELECT DISTINCT ON (intake_encounter_id) intake_encounter_id, cgi_s_score AS last_cgi_s_score
	FROM cohort_consultations
	WHERE cgi_s_score IS NOT NULL
	ORDER BY intake_encounter_id, consultation_date DESC
),
last_cgi_i AS (
	SELECT DISTINCT ON (intake_encounter_id) intake_encounter_id, cgi_i_score AS last_cgi_i_score
	FROM cohort_consultations
	WHERE cgi_i_score IS NOT NULL
	ORDER BY intake_encounter_id, consultation_date DESC
),

-- 6b. LATEST CONSULTATION STATUS: most recent non-empty value of each field across the enrolment's consultations.
last_consultation_status AS (
	SELECT
		intake_encounter_id,
		(ARRAY_AGG(intervention_setting ORDER BY consultation_date DESC) FILTER (WHERE intervention_setting IS NOT NULL))[1] AS last_intervention_setting,
		(ARRAY_AGG(follow_up_needed ORDER BY consultation_date DESC) FILTER (WHERE follow_up_needed IS NOT NULL))[1] AS last_follow_up_needed,
		(ARRAY_AGG(next_appointment_to_be_scheduled ORDER BY consultation_date DESC) FILTER (WHERE next_appointment_to_be_scheduled IS NOT NULL))[1] AS last_next_appointment_to_be_scheduled
	FROM cohort_consultations
	GROUP BY intake_encounter_id
),

-- 7. DIAGNOSES: main and secondary diagnosis from the most recent consultation that has either one
--    (if several consultations share that date, the values are merged).
last_diagnosis AS (
	SELECT DISTINCT ON (intake_encounter_id)
		intake_encounter_id,
		main_diagnosis,
		secondary_diagnosis,
		-- combined, comma-delimited (a diagnosis entered in both columns is listed once)
		CASE
			WHEN main_diagnosis = secondary_diagnosis THEN main_diagnosis
			ELSE CONCAT_WS(', ', main_diagnosis, secondary_diagnosis)
		END AS diagnosis_list
	FROM (
		SELECT
			intake_encounter_id,
			consultation_date,
			MAX(main_diagnosis) AS main_diagnosis,
			MAX(secondary_diagnosis) AS secondary_diagnosis
		FROM cohort_consultations
		WHERE main_diagnosis IS NOT NULL OR secondary_diagnosis IS NOT NULL
		GROUP BY intake_encounter_id, consultation_date
	) d
	ORDER BY intake_encounter_id, consultation_date DESC
),
-- One 1/NULL flag per diagnosis; a diagnosis counts if it is the main OR the secondary one.
last_mh_diagnosis AS (
	SELECT
		intake_encounter_id,
		MAX(CASE WHEN 'None' IN (main_diagnosis, secondary_diagnosis) THEN 1 END) AS none_mh,
		MAX(CASE WHEN 'Acute and transient psychotic disorder' IN (main_diagnosis, secondary_diagnosis) THEN 1 END) AS acute_transient_psychotic_disorder,
		MAX(CASE WHEN 'Acute stress reaction' IN (main_diagnosis, secondary_diagnosis) THEN 1 END) AS acute_stress_reaction,
		MAX(CASE WHEN 'Adjustment disorder' IN (main_diagnosis, secondary_diagnosis) THEN 1 END) AS adjustment_disorder,
		MAX(CASE WHEN 'Anxiety disorder' IN (main_diagnosis, secondary_diagnosis) THEN 1 END) AS anxiety_disorder,
		MAX(CASE WHEN 'Bipolar disorder' IN (main_diagnosis, secondary_diagnosis) THEN 1 END) AS bipolar_disorder,
		MAX(CASE WHEN 'Childhood emotional disorder' IN (main_diagnosis, secondary_diagnosis) THEN 1 END) AS childhood_emotional_disorder,
		MAX(CASE WHEN 'Conduct disorders' IN (main_diagnosis, secondary_diagnosis) THEN 1 END) AS conduct_disorders,
		MAX(CASE WHEN 'Delirium' IN (main_diagnosis, secondary_diagnosis) THEN 1 END) AS delirium,
		MAX(CASE WHEN 'Dementia' IN (main_diagnosis, secondary_diagnosis) THEN 1 END) AS dementia,
		MAX(CASE WHEN 'Dissociative and conversion disorder' IN (main_diagnosis, secondary_diagnosis) THEN 1 END) AS dissociative_conversion_disorder,
		MAX(CASE WHEN 'Dissociative convulsions' IN (main_diagnosis, secondary_diagnosis) THEN 1 END) AS dissociative_convulsions,
		MAX(CASE WHEN 'Seizure (not epileptic)' IN (main_diagnosis, secondary_diagnosis) THEN 1 END) AS seizure_not_epileptic,
		MAX(CASE WHEN 'Focal epilepsy' IN (main_diagnosis, secondary_diagnosis) THEN 1 END) AS focal_epilepsy,
		MAX(CASE WHEN 'Generalized epilepsy' IN (main_diagnosis, secondary_diagnosis) THEN 1 END) AS generalized_epilepsy,
		MAX(CASE WHEN 'Unknown or Unclassified epilepsy' IN (main_diagnosis, secondary_diagnosis) THEN 1 END) AS unknown_unclassified_epilepsy,
		MAX(CASE WHEN 'Hyperkinetic disorder' IN (main_diagnosis, secondary_diagnosis) THEN 1 END) AS hyperkinetic_disorder,
		MAX(CASE WHEN 'Intellectual disability' IN (main_diagnosis, secondary_diagnosis) THEN 1 END) AS intellectual_disability,
		MAX(CASE WHEN 'Mental or behavioural disorders due to multiple drug use or other psychoactive substances' IN (main_diagnosis, secondary_diagnosis) THEN 1 END) AS disorders_due_drug_psychoactive_substances,
		MAX(CASE WHEN 'Mental or behavioural disorders due to use of alcohol' IN (main_diagnosis, secondary_diagnosis) THEN 1 END) AS disorders_due_alcohol,
		MAX(CASE WHEN 'Mild depression' IN (main_diagnosis, secondary_diagnosis) THEN 1 END) AS mild_depression,
		MAX(CASE WHEN 'Moderate depression' IN (main_diagnosis, secondary_diagnosis) THEN 1 END) AS moderate_depression,
		MAX(CASE WHEN 'Nonorganic enuresis' IN (main_diagnosis, secondary_diagnosis) THEN 1 END) AS nonorganic_enuresis,
		MAX(CASE WHEN 'Obsessive compulsive disorder' IN (main_diagnosis, secondary_diagnosis) THEN 1 END) AS obsessive_compulsive_disorder,
		MAX(CASE WHEN 'Panic disorder' IN (main_diagnosis, secondary_diagnosis) THEN 1 END) AS panic_disorder,
		MAX(CASE WHEN 'Pervasive developmental disorder' IN (main_diagnosis, secondary_diagnosis) THEN 1 END) AS pervasive_developmental_disorder,
		MAX(CASE WHEN 'Post-partum depression' IN (main_diagnosis, secondary_diagnosis) THEN 1 END) AS postpartum_depression,
		MAX(CASE WHEN 'Post-partum psychosis' IN (main_diagnosis, secondary_diagnosis) THEN 1 END) AS postpartum_psychosis,
		MAX(CASE WHEN 'Post Traumatic Stress Disorder' IN (main_diagnosis, secondary_diagnosis) THEN 1 END) AS ptsd,
		MAX(CASE WHEN 'Schizophrenia' IN (main_diagnosis, secondary_diagnosis) THEN 1 END) AS schizophrenia,
		MAX(CASE WHEN 'Severe depression' IN (main_diagnosis, secondary_diagnosis) THEN 1 END) AS severe_depression,
		MAX(CASE WHEN 'Depression with psychotic symptoms' IN (main_diagnosis, secondary_diagnosis) THEN 1 END) AS depression_with_psychotic_symptoms,
		MAX(CASE WHEN 'Somatoform disorders' IN (main_diagnosis, secondary_diagnosis) THEN 1 END) AS somatoform_disorders,
		MAX(CASE WHEN 'Other' IN (main_diagnosis, secondary_diagnosis) THEN 1 END) AS other_mh
	FROM last_diagnosis
	GROUP BY intake_encounter_id
),

-- 8. SESSION COUNTS per enrolment, by provider type and type of activity.
--    Counselor / Psychologist come from provider_type; Initial assessment / Follow up from type_of_consultation.
--    "Other" = follow-up sessions with a recorded activity type that is not individual, light contact or missed
--    appointment (follow-ups with no activity type are NOT counted as other).
session_counts AS (
	SELECT
		intake_encounter_id,
		-- counsellors
		COUNT(*) FILTER (WHERE provider_type = 'Counselor' AND type_of_consultation = 'Initial assessment') AS counselor_initial_consultations,
		COUNT(*) FILTER (WHERE provider_type = 'Counselor' AND type_of_consultation = 'Follow up' AND type_of_activity = 'Individual session') AS counselor_fu_individual_sessions,
		COUNT(*) FILTER (WHERE provider_type = 'Counselor' AND type_of_consultation = 'Follow up' AND type_of_activity = 'Light contact') AS counselor_fu_light_contact_sessions,
		COUNT(*) FILTER (WHERE provider_type = 'Counselor' AND type_of_consultation = 'Follow up' AND type_of_activity IS NOT NULL AND type_of_activity NOT IN ('Individual session', 'Light contact', 'Missed appointment')) AS counselor_fu_other_sessions,
		-- psychologists
		COUNT(*) FILTER (WHERE provider_type = 'Psychologist' AND type_of_consultation = 'Initial assessment') AS psychologist_initial_consultations,
		COUNT(*) FILTER (WHERE provider_type = 'Psychologist' AND type_of_consultation = 'Follow up' AND type_of_activity = 'Individual session') AS psychologist_fu_individual_sessions,
		COUNT(*) FILTER (WHERE provider_type = 'Psychologist' AND type_of_consultation = 'Follow up' AND type_of_activity = 'Light contact') AS psychologist_fu_light_contact_sessions,
		COUNT(*) FILTER (WHERE provider_type = 'Psychologist' AND type_of_consultation = 'Follow up' AND type_of_activity IS NOT NULL AND type_of_activity NOT IN ('Individual session', 'Light contact', 'Missed appointment')) AS psychologist_fu_other_sessions
	FROM cohort_consultations
	GROUP BY intake_encounter_id
),

-- 9. LAST VISIT: the most recent contact across intake, consultations and discharge.
--    src sets the tie-break on the same day (discharge > consultation > intake).
visits AS (
	SELECT intake_encounter_id, consultation_date AS visit_date, visit_location, form_field_path, 2 AS src
	FROM cohort_consultations
	UNION ALL
	SELECT c.intake_encounter_id, c.intake_date, mhi.visit_location, mhi.form_field_path, 1
	FROM cohort c
	JOIN mental_health_intake mhi ON mhi.encounter_id = c.intake_encounter_id
	UNION ALL
	SELECT c.intake_encounter_id, c.discharge_date, mhd.visit_location, mhd.form_field_path, 3
	FROM cohort c
	JOIN mental_health_discharge mhd ON mhd.encounter_id = c.discharge_encounter_id
),
last_visit_location AS (
	SELECT DISTINCT ON (intake_encounter_id) intake_encounter_id, visit_location
	FROM visits
	WHERE visit_location IS NOT NULL
	ORDER BY intake_encounter_id, visit_date DESC, src DESC
),
last_visit_date AS (
	SELECT DISTINCT ON (intake_encounter_id)
		intake_encounter_id,
		visit_date AS last_visit_date,
		form_field_path AS last_visit
	FROM visits
	WHERE visit_date IS NOT NULL
	ORDER BY intake_encounter_id, visit_date DESC, src DESC
),

-- 10. AGE: corrects the incorrect age calculation in Bahmni-Mart.
base AS (
	SELECT
		p.person_id,
		p.birthyear,
		p.age::int AS age,
		CURRENT_DATE AS t,
		EXTRACT(YEAR FROM CURRENT_DATE)::int - p.birthyear AS delta
	FROM person_details_default p
	WHERE p.age IS NOT NULL
),
fixed AS (
	SELECT
		person_id,
		birthyear,
		t,
		delta,
		age,
		CASE
			WHEN age = delta THEN age
			WHEN age = delta - 1 THEN age
			WHEN age = delta + 1 THEN delta
			ELSE NULL
		END AS age_fixed,
		CASE
			WHEN age IN (delta, delta - 1) THEN 'as_is'
			WHEN age = delta + 1 THEN 'corrected_from_delta_plus_1'
			ELSE 'unusable'
		END AS age_fix_status
	FROM base
),
anchor AS (
	SELECT
		f.*,
		make_date(
			f.birthyear,
			EXTRACT(MONTH FROM f.t)::int,
			LEAST(
				EXTRACT(DAY FROM f.t)::int,
				EXTRACT(DAY FROM (date_trunc('month', make_date(f.birthyear, EXTRACT(MONTH FROM f.t)::int, 1)) + INTERVAL '1 month' - INTERVAL '1 day'))::int
			)
		) AS t_md_in_yob
	FROM fixed f
),
age_bounds AS (
	SELECT
		person_id,
		age_fixed,
		age_fix_status,
		CASE
			WHEN age_fixed = delta THEN make_date(birthyear, 1, 1)
			WHEN age_fixed = delta - 1 THEN (t_md_in_yob + INTERVAL '1 day')::date
			WHEN age_fixed IS NULL THEN make_date(birthyear, 1, 1)
		END AS dob_min,
		CASE
			WHEN age_fixed = delta THEN t_md_in_yob
			WHEN age_fixed = delta - 1 THEN make_date(birthyear, 12, 31)
			WHEN age_fixed IS NULL THEN make_date(birthyear, 12, 31)
		END AS dob_max
	FROM anchor
),
-- Age at intake, computed once. FLOOR (not a plain ::int, which rounds up) gives completed years.
admission_age AS (
	SELECT
		c.intake_encounter_id,
		FLOOR(((c.intake_date - ab.dob_min) + (c.intake_date - ab.dob_max))::numeric / (2 * 365.2425))::int AS age_admission
	FROM cohort c
	JOIN age_bounds ab ON c.patient_id = ab.person_id
)

-- =====================================================================================
-- MAIN QUERY
-- =====================================================================================
SELECT
	pid."Patient_Identifier",
	c.patient_id,
	c.intake_encounter_id,
	pa."otherPatientIdentifier",

	-- age
	ab.age_fixed::int AS age_current,
	CASE
		WHEN ab.age_fixed <= 3 THEN '0-3'
		WHEN ab.age_fixed BETWEEN 4 AND 7 THEN '04-07'
		WHEN ab.age_fixed BETWEEN 8 AND 14 THEN '08-14'
		WHEN ab.age_fixed BETWEEN 15 AND 17 THEN '15-17'
		WHEN ab.age_fixed BETWEEN 18 AND 59 THEN '18-59'
		WHEN ab.age_fixed >= 60 THEN '60+'
	END AS age_group_current,
	aa.age_admission,
	CASE
		WHEN aa.age_admission <= 3 THEN '0-3'
		WHEN aa.age_admission BETWEEN 4 AND 7 THEN '04-07'
		WHEN aa.age_admission BETWEEN 8 AND 14 THEN '08-14'
		WHEN aa.age_admission BETWEEN 15 AND 17 THEN '15-17'
		WHEN aa.age_admission BETWEEN 18 AND 59 THEN '18-59'
		WHEN aa.age_admission >= 60 THEN '60+'
	END AS age_group_admission,

	-- demographics
	pdd.gender,
	piv.state_province AS zone,
	pa."Education_level",
	pa."Personal_situation",
	pa."Living_conditions",

	-- enrolment and discharge
	c.intake_date,
	fia.enrollment_date,
	fia.enrollment_location,
	c.discharge_date,
	CASE WHEN fia.enrollment_date IS NOT NULL AND c.discharge_date IS NULL AND c.next_intake_date IS NULL THEN 'Yes' END AS in_cohort,
	c.readmission,
	CASE WHEN fia.enrollment_date IS NOT NULL AND fia.enrollment_date = c.discharge_date THEN 'Yes' END AS same_day_discharge,

	-- locations and last visit
	mhi.visit_location AS entry_visit_location,
	COALESCE(lvl.visit_location, mhi.visit_location) AS last_visit_location,
	CASE WHEN mhi.visit_location <> lvl.visit_location THEN 'Yes' END AS clinic_change,
	lvd.last_visit_date,
	(CURRENT_DATE - lvd.last_visit_date) AS days_since_last_visit,
	lvd.last_visit,

	-- referrals (entered on the intake form)
	mhi.source_of_initial_patient_referral,
	ir.internal_referrals,   -- options: Social Support / Trauma / SGBV / SRH / Psychologist
	er.external_referrals,   -- options: Psychiatrist / Legal
	CASE WHEN ir.internal_referrals ILIKE '%Social Support%' THEN 1 END AS "internal referral: social support",
	CASE WHEN ir.internal_referrals ILIKE '%Trauma%' THEN 1 END AS "internal referral: trauma",
	CASE WHEN ir.internal_referrals ILIKE '%SGBV%' THEN 1 END AS "internal referral: sgbv",
	CASE WHEN ir.internal_referrals ILIKE '%SRH%' THEN 1 END AS "internal referral: srh",
	CASE WHEN ir.internal_referrals ILIKE '%Psychologist%' THEN 1 END AS "internal referral: psychologist",
	CASE WHEN er.external_referrals ILIKE '%Psychiatrist%' THEN 1 END AS "external referral: psychiatrist",
	CASE WHEN er.external_referrals ILIKE '%Legal%' THEN 1 END AS "external referral: legal",

	-- stressors
	CASE WHEN 'Non-conflict-related medical condition' IN (st.stressor_1, st.stressor_2, st.stressor_3) THEN 1 END AS "stressor: non-conflict-related medical condition",
	CASE WHEN 'Conflict-related medical condition' IN (st.stressor_1, st.stressor_2, st.stressor_3) THEN 1 END AS "stressor: conflict-related medical condition",
	CASE WHEN 'Pre-existing mental health disorder' IN (st.stressor_1, st.stressor_2, st.stressor_3) THEN 1 END AS "stressor: pre-existing mental health disorder",
	CASE WHEN 'Extreme poverty / Financial crisis' IN (st.stressor_1, st.stressor_2, st.stressor_3) THEN 1 END AS "stressor: extreme poverty / financial crisis",
	CASE WHEN 'Hard living due to conflict' IN (st.stressor_1, st.stressor_2, st.stressor_3) THEN 1 END AS "stressor: hard living due to conflict",
	CASE WHEN 'House / property destroyed' IN (st.stressor_1, st.stressor_2, st.stressor_3) THEN 1 END AS "stressor: house/ property destroyed",
	CASE WHEN 'Intra-family related problem' IN (st.stressor_1, st.stressor_2, st.stressor_3) THEN 1 END AS "stressor: intra-family related problem",
	CASE WHEN 'Close relative detained / died / missing / injured' IN (st.stressor_1, st.stressor_2, st.stressor_3) THEN 1 END AS "stressor: close relative detained/died/missing/injured",
	CASE WHEN 'Close relative with medical disease' IN (st.stressor_1, st.stressor_2, st.stressor_3) THEN 1 END AS "stressor: close relative with medical disease",
	CASE WHEN 'Loss or excessive social role' IN (st.stressor_1, st.stressor_2, st.stressor_3) THEN 1 END AS "stressor: loss or excessive social role",
	CASE WHEN 'Victim of neglect' IN (st.stressor_1, st.stressor_2, st.stressor_3) THEN 1 END AS "stressor: victim of neglect",
	CASE WHEN 'Isolated / Social exclusion' IN (st.stressor_1, st.stressor_2, st.stressor_3) THEN 1 END AS "stressor: isolated / social exclusion",
	CASE WHEN 'Direct witness of violence' IN (st.stressor_1, st.stressor_2, st.stressor_3) THEN 1 END AS "stressor: direct witness of violence",
	CASE WHEN 'Direct victim of violence' IN (st.stressor_1, st.stressor_2, st.stressor_3) THEN 1 END AS "stressor: direct victim of violence",
	CASE WHEN 'Survivor of sexual violence' IN (st.stressor_1, st.stressor_2, st.stressor_3) THEN 1 END AS "stressor: survivor of sexual violence",
	CASE WHEN 'Detained' IN (st.stressor_1, st.stressor_2, st.stressor_3) THEN 1 END AS "stressor: detained",
	CASE WHEN 'Displaced due to conflict' IN (st.stressor_1, st.stressor_2, st.stressor_3) THEN 1 END AS "stressor: displaced due to conflict",
	CASE WHEN 'Pregnancy related' IN (st.stressor_1, st.stressor_2, st.stressor_3) THEN 1 END AS "stressor: pregnancy related",
	CASE WHEN 'Community conflict' IN (st.stressor_1, st.stressor_2, st.stressor_3) THEN 1 END AS "stressor: community conflict",
	CASE WHEN 'Other' IN (st.stressor_1, st.stressor_2, st.stressor_3) THEN 1 END AS "stressor: other",
	CASE WHEN 'None' IN (st.stressor_1, st.stressor_2, st.stressor_3) THEN 1 END AS "stressor: none",
	  (CASE WHEN st.stressor_1 IS NOT NULL AND st.stressor_1 <> 'None' THEN 1 ELSE 0 END)
	+ (CASE WHEN st.stressor_2 IS NOT NULL AND st.stressor_2 <> 'None' THEN 1 ELSE 0 END)
	+ (CASE WHEN st.stressor_3 IS NOT NULL AND st.stressor_3 <> 'None' THEN 1 ELSE 0 END) AS stressor_count,
	mhi.risk_factor_present,
	mhi.urgent_status,
	mhi.previous_mental_health_care_received,

	-- syndromes (last initial assessment)
	ls.main_syndrome,
	ls.additional_syndrome,
	ls.depression AS "syndrome: depression",
	ls.anxiety AS "syndrome: anxiety",
	ls.trauma_related_symptoms AS "syndrome: trauma related",
	ls.behavioral_substance_problem AS "syndrome: behavioral substance problem",
	ls.psychosis AS "syndrome: psychosis",
	ls.psychosomatic_mups AS "syndrome: psychosomatic mups",
	ls.neurocognitive AS "syndrome: neurocognitive",
	ls.epilepsy_seizure AS "syndrome: epilepsy seizure",
	ls.other_syndrome AS "syndrome: other",

	-- CGI scores
	ic.cgi_s_score_at_initial_assessment,
	ic.cgi_i_score_at_initial_assessment,
	lcs.last_cgi_s_score,
	lci.last_cgi_i_score,

	-- diagnoses (last consultation with a diagnosis)
	ld.main_diagnosis,
	ld.secondary_diagnosis,
	ld.diagnosis_list,
	mhdx.none_mh AS "diagnosis: no mental health diagnosis",
	mhdx.acute_transient_psychotic_disorder AS "diagnosis: acute and transient psychotic disorder",
	mhdx.acute_stress_reaction AS "diagnosis: acute stress reaction",
	mhdx.adjustment_disorder AS "diagnosis: adjustment disorder",
	mhdx.anxiety_disorder AS "diagnosis: anxiety disorder",
	mhdx.bipolar_disorder AS "diagnosis: bipolar disorder",
	mhdx.childhood_emotional_disorder AS "diagnosis: childhood emotional disorder",
	mhdx.conduct_disorders AS "diagnosis: conduct disorders",
	mhdx.delirium AS "diagnosis: delirium",
	mhdx.dementia AS "diagnosis: dementia",
	mhdx.dissociative_conversion_disorder AS "diagnosis: dissociative and conversion disorder",
	mhdx.dissociative_convulsions AS "diagnosis: dissociative convulsions",
	mhdx.seizure_not_epileptic AS "diagnosis: seizure (not epileptic)",
	mhdx.focal_epilepsy AS "diagnosis: focal epilepsy",
	mhdx.generalized_epilepsy AS "diagnosis: generalized epilepsy",
	mhdx.unknown_unclassified_epilepsy AS "diagnosis: unknown or unclassified epilepsy",
	mhdx.hyperkinetic_disorder AS "diagnosis: hyperkinetic disorder",
	mhdx.intellectual_disability AS "diagnosis: intellectual disability",
	mhdx.disorders_due_drug_psychoactive_substances AS "diagnosis: mental/behavioural disorders due to drug/psychoactive substances use",
	mhdx.disorders_due_alcohol AS "diagnosis: mental or behavioural disorders due to use of alcohol",
	mhdx.mild_depression AS "diagnosis: mild depression",
	mhdx.moderate_depression AS "diagnosis: moderate depression",
	mhdx.nonorganic_enuresis AS "diagnosis: nonorganic enuresis",
	mhdx.obsessive_compulsive_disorder AS "diagnosis: obsessive compulsive disorder",
	mhdx.panic_disorder AS "diagnosis: panic disorder",
	mhdx.pervasive_developmental_disorder AS "diagnosis: pervasive developmental disorder",
	mhdx.postpartum_depression AS "diagnosis: post-partum depression",
	mhdx.postpartum_psychosis AS "diagnosis: post-partum psychosis",
	mhdx.ptsd AS "diagnosis: post traumatic stress disorder",
	mhdx.schizophrenia AS "diagnosis: schizophrenia",
	mhdx.severe_depression AS "diagnosis: severe depression",
	mhdx.depression_with_psychotic_symptoms AS "diagnosis: depression with psychotic symptoms",
	mhdx.somatoform_disorders AS "diagnosis: somatoform disorders",
	mhdx.other_mh AS "diagnosis: other mental health diagnosis",

	-- discharge
	mhd.visit_location AS discharge_visit_location,
	mhd.mhos_at_discharge,
	mhd.cgi_s_score_at_discharge,
	mhd.cgi_i_score_at_discharge,
	mhd.single_visit,
	mhd.patient_outcome,

	-- latest consultation status
	lcstat.last_intervention_setting,
	lcstat.last_follow_up_needed,
	lcstat.last_next_appointment_to_be_scheduled,

	-- counsellor sessions (zeros shown explicitly)
	COALESCE(sc.counselor_initial_consultations, 0) AS counselor_initial_consultations,
	COALESCE(sc.counselor_fu_individual_sessions, 0) AS counselor_fu_individual_sessions,
	COALESCE(sc.counselor_initial_consultations, 0) + COALESCE(sc.counselor_fu_individual_sessions, 0) AS counselor_individual_sessions,
	COALESCE(sc.counselor_fu_other_sessions, 0) AS counselor_fu_other_sessions,
	COALESCE(sc.counselor_initial_consultations, 0) + COALESCE(sc.counselor_fu_individual_sessions, 0) + COALESCE(sc.counselor_fu_other_sessions, 0) AS counselor_sessions,
	COALESCE(sc.counselor_fu_light_contact_sessions, 0) AS counselor_fu_light_contact_sessions,

	-- psychologist sessions
	COALESCE(sc.psychologist_initial_consultations, 0) AS psychologist_initial_consultations,
	COALESCE(sc.psychologist_fu_individual_sessions, 0) AS psychologist_fu_individual_sessions,
	COALESCE(sc.psychologist_initial_consultations, 0) + COALESCE(sc.psychologist_fu_individual_sessions, 0) AS psychologist_individual_sessions,
	COALESCE(sc.psychologist_fu_other_sessions, 0) AS psychologist_fu_other_sessions,
	COALESCE(sc.psychologist_initial_consultations, 0) + COALESCE(sc.psychologist_fu_individual_sessions, 0) + COALESCE(sc.psychologist_fu_other_sessions, 0) AS psychologist_sessions,
	COALESCE(sc.psychologist_fu_light_contact_sessions, 0) AS psychologist_fu_light_contact_sessions,
	CASE WHEN COALESCE(sc.psychologist_initial_consultations, 0) > 0 THEN 'Yes' END AS followed_by_psychologist

FROM cohort c
LEFT JOIN patient_identifier pid ON c.patient_id = pid.patient_id
LEFT JOIN person_attributes pa ON c.patient_id = pa.person_id
LEFT JOIN patient_information_view piv ON c.patient_id = piv.person_id
LEFT JOIN person_details_default pdd ON c.patient_id = pdd.person_id
LEFT JOIN age_bounds ab ON c.patient_id = ab.person_id
LEFT JOIN admission_age aa ON c.intake_encounter_id = aa.intake_encounter_id
LEFT JOIN mental_health_intake mhi ON c.intake_encounter_id = mhi.encounter_id
LEFT JOIN intake_stressors st ON c.intake_encounter_id = st.intake_encounter_id
LEFT JOIN intake_internal_referrals ir ON c.intake_encounter_id = ir.intake_encounter_id
LEFT JOIN intake_external_referrals er ON c.intake_encounter_id = er.intake_encounter_id
LEFT JOIN mental_health_discharge mhd ON c.discharge_encounter_id = mhd.encounter_id
LEFT JOIN first_initial_assessment fia ON c.intake_encounter_id = fia.intake_encounter_id
LEFT JOIN last_syndrome ls ON c.intake_encounter_id = ls.intake_encounter_id
LEFT JOIN initial_cgis ic ON c.intake_encounter_id = ic.intake_encounter_id
LEFT JOIN last_mh_diagnosis mhdx ON c.intake_encounter_id = mhdx.intake_encounter_id
LEFT JOIN last_diagnosis ld ON c.intake_encounter_id = ld.intake_encounter_id
LEFT JOIN last_cgi_s lcs ON c.intake_encounter_id = lcs.intake_encounter_id
LEFT JOIN last_cgi_i lci ON c.intake_encounter_id = lci.intake_encounter_id
LEFT JOIN last_consultation_status lcstat ON c.intake_encounter_id = lcstat.intake_encounter_id
LEFT JOIN session_counts sc ON c.intake_encounter_id = sc.intake_encounter_id
LEFT JOIN last_visit_location lvl ON c.intake_encounter_id = lvl.intake_encounter_id
LEFT JOIN last_visit_date lvd ON c.intake_encounter_id = lvd.intake_encounter_id;