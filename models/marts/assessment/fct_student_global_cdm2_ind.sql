
WITH

fct_ie_flexible AS (

    SELECT DISTINCT
        student_barcode,
        batch_no,
        stud_present_flexible_sessions_type,
        flexible_type_session_completed
    FROM {{ ref('fct_IE') }}
    WHERE SAFE_CAST(batch_academic_year AS INT64) >= 2026

),

combined_flexible_sessions AS (

    SELECT
        student_barcode,
        batch_no,
        STRING_AGG(DISTINCT session_type, ', ') AS session_type,
        STRING_AGG(DISTINCT session_name, ', ') AS session_name
    FROM {{ ref('int_student_global_session_combined') }}
    WHERE SAFE_CAST(batch_academic_year AS INT64) >= 2026
      AND LOWER(TRIM(session_type)) = 'flexible'
      AND (
          session_name IS NULL
          OR NOT REGEXP_CONTAINS(LOWER(TRIM(session_name)), r'parent')
      )
    GROUP BY
        student_barcode,
        batch_no

),

cdm2_ind AS (

    SELECT
        base.student_id,
        base.student_barcode,
        base.gender,
        base.batch_no,
        base.batch_academic_year,
        base.batch_language,
        base.facilitator_id,
        base.facilitator_name,
        base.facilitator_email,
        base.school_id,
        base.school_name,
        base.school_taluka,
        base.school_ward,
        base.school_district,
        base.school_state,
        base.school_partner,
        base.school_area,
        base.donor_id,
        base.batch_donor,
        base.batch_grade,
        base.assessment_barcode,
        base.bl_createddate,
        base.bl_ca2_no,
        base.bl_q3_1,
        base.bl_q3_2,
        base.bl_q3_3,
        base.bl_q3_4,
        base.bl_q3_5,
        base.bl_q3_6,
        base.bl_q3_7,
        base.bl_q3_8,
        base.bl_q3_9,
        base.bl_q3_10,
        base.bl_q3_1_marks,
        base.bl_q3_2_marks,
        base.bl_q3_3_marks,
        base.bl_q3_4_marks,
        base.bl_q3_5_marks,
        base.bl_q3_6_marks,
        base.bl_q3_7_marks,
        base.bl_q3_8_marks,
        base.bl_q3_9_marks,
        base.bl_q3_10_marks,
        base.el_createddate,
        base.el_ca2_no,
        base.el_q3_1,
        base.el_q3_2,
        base.el_q3_3,
        base.el_q3_4,
        base.el_q3_5,
        base.el_q3_6,
        base.el_q3_7,
        base.el_q3_8,
        base.el_q3_9,
        base.el_q3_10,
        base.el_q3_1_marks,
        base.el_q3_2_marks,
        base.el_q3_3_marks,
        base.el_q3_4_marks,
        base.el_q3_5_marks,
        base.el_q3_6_marks,
        base.el_q3_7_marks,
        base.el_q3_8_marks,
        base.el_q3_9_marks,
        base.el_q3_10_marks,
        base.bl_q3_total_marks,
        base.el_q3_total_marks,
        base.bl_q3_bucket,
        base.el_q3_bucket,
        base.bl_el_q3_total_marks,
        base.bl_el_q3_status,
        base.type_of_assessment_filled,
        base.bl_el_q3_1,
        base.bl_el_q3_2,
        base.bl_el_q3_3,
        base.bl_el_q3_4,
        base.bl_el_q3_5,
        base.bl_el_q3_6,
        base.bl_el_q3_7,
        base.bl_el_q3_8,
        base.bl_el_q3_9,
        base.bl_el_q3_10,

        ie.stud_present_flexible_sessions_type,
        ie.flexible_type_session_completed

    FROM {{ ref('int_score_cdm2_ind') }} base

    LEFT JOIN fct_ie_flexible ie
        ON base.student_barcode = ie.student_barcode
       AND base.batch_no = ie.batch_no

    LEFT JOIN combined_flexible_sessions cs
        ON base.student_barcode = cs.student_barcode
       AND base.batch_no = cs.batch_no

)

SELECT
    *
FROM cdm2_ind
