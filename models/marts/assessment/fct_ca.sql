
WITH

fct_ie_flexible AS (

    SELECT DISTINCT
        student_barcode,
        batch_no,
        stud_present_flexible_sessions_type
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

global_ca AS (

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

        base.bl_createddate AS bl_ca_createddate,
        base.bl_ca1_no,

        base.bl_2a_a,
        base.bl_2a_b,
        base.bl_2a_c,
        base.bl_2a_d,
        base.bl_2a_e,
        base.bl_2a_f,
        base.bl_2a_g,
        base.bl_2a_h,

        base.bl_q2_a_marks,

        CASE
            WHEN base.bl_q2_a_marks IS NULL THEN 'Data Not Available'
            WHEN base.bl_q2_a_marks BETWEEN 4 AND 5 THEN 'High Awareness'
            WHEN base.bl_q2_a_marks = 3 THEN 'Moderate Awareness'
            WHEN base.bl_q2_a_marks BETWEEN 1 AND 2 THEN 'Low Awareness'
            WHEN base.bl_q2_a_marks = 0 THEN 'No Awareness'
        END AS bl_q2_a_bucket,

        base.bl_2b_a,
        base.bl_2b_b,
        base.bl_2b_c,
        base.bl_2b_d,
        base.bl_2b_e,
        base.bl_2b_f,
        base.bl_2b_g,

        base.bl_q2_b_marks,

        CASE
            WHEN base.bl_q2_b_marks IS NULL THEN 'Data Not Available'
            WHEN base.bl_q2_b_marks BETWEEN 4 AND 5 THEN 'High Awareness'
            WHEN base.bl_q2_b_marks = 3 THEN 'Moderate Awareness'
            WHEN base.bl_q2_b_marks BETWEEN 1 AND 2 THEN 'Low Awareness'
            WHEN base.bl_q2_b_marks = 0 THEN 'No Awareness'
        END AS bl_q2_b_bucket,

        base.el_createddate AS el_ca_createddate,
        base.el_ca1_no,

        base.el_q2_a_a,
        base.el_q2_a_b,
        base.el_q2_a_c,
        base.el_q2_a_d,
        base.el_q2_a_e,
        base.el_q2_a_f,
        base.el_q2_a_g,
        base.el_q2_a_h,

        base.el_q2_a_marks,

        CASE
            WHEN base.el_q2_a_marks IS NULL THEN 'Data Not Available'
            WHEN base.el_q2_a_marks BETWEEN 4 AND 5 THEN 'High Awareness'
            WHEN base.el_q2_a_marks = 3 THEN 'Moderate Awareness'
            WHEN base.el_q2_a_marks BETWEEN 1 AND 2 THEN 'Low Awareness'
            WHEN base.el_q2_a_marks = 0 THEN 'No Awareness'
        END AS el_2a_bucket,

        base.el_q2_b_a,
        base.el_q2_b_b,
        base.el_q2_b_c,
        base.el_q2_b_d,
        base.el_q2_b_e,
        base.el_q2_b_f,
        base.el_q2_b_g,

        base.el_q2_b_marks,

        CASE
            WHEN base.el_q2_b_marks IS NULL THEN 'Data Not Available'
            WHEN base.el_q2_b_marks BETWEEN 4 AND 5 THEN 'High Awareness'
            WHEN base.el_q2_b_marks = 3 THEN 'Moderate Awareness'
            WHEN base.el_q2_b_marks BETWEEN 1 AND 2 THEN 'Low Awareness'
            WHEN base.el_q2_b_marks = 0 THEN 'No Awareness'
        END AS el_2b_bucket,

        CASE
            WHEN base.el_q2_a_marks IS NULL
              OR base.bl_q2_a_marks IS NULL THEN NULL
            WHEN base.el_q2_a_marks > base.bl_q2_a_marks THEN 'Improvement'
            WHEN base.el_q2_a_marks < base.bl_q2_a_marks THEN 'Area for Growth'
            ELSE 'No Change'
        END AS bl_el_2a,

        CASE
            WHEN base.el_q2_b_marks IS NULL
              OR base.bl_q2_b_marks IS NULL THEN NULL
            WHEN base.el_q2_b_marks > base.bl_q2_b_marks THEN 'Improvement'
            WHEN base.el_q2_b_marks < base.bl_q2_b_marks THEN 'Area for Growth'
            ELSE 'No Change'
        END AS bl_el_2b,

        ie.stud_present_flexible_sessions_type,
        cs.session_type,
        cs.session_name

    FROM {{ ref('int_student_global_ca') }} base

    LEFT JOIN fct_ie_flexible ie
        ON base.student_barcode = ie.student_barcode
       AND base.batch_no = ie.batch_no

    LEFT JOIN combined_flexible_sessions cs
        ON base.student_barcode = cs.student_barcode
       AND base.batch_no = cs.batch_no

),

final AS (

    SELECT
        student_id,
        student_barcode,
        gender,
        batch_no,
        batch_academic_year,
        batch_language,
        facilitator_id,
        facilitator_name,
        facilitator_email,
        school_id,
        school_name,
        school_taluka,
        school_ward,
        school_district,
        school_state,
        school_partner,
        school_area,
        donor_id,
        batch_donor,
        batch_grade,
        assessment_barcode,
        bl_ca_createddate,
        bl_ca1_no,
        bl_2a_a,
        bl_2a_b,
        bl_2a_c,
        bl_2a_d,
        bl_2a_e,
        bl_2a_f,
        bl_2a_g,
        bl_2a_h,
        bl_q2_a_marks,
        bl_q2_a_bucket,
        bl_2b_a,
        bl_2b_b,
        bl_2b_c,
        bl_2b_d,
        bl_2b_e,
        bl_2b_f,
        bl_2b_g,
        bl_q2_b_marks,
        bl_q2_b_bucket,
        el_ca_createddate,
        el_ca1_no,
        el_q2_a_a,
        el_q2_a_b,
        el_q2_a_c,
        el_q2_a_d,
        el_q2_a_e,
        el_q2_a_f,
        el_q2_a_g,
        el_q2_a_h,
        el_q2_a_marks,
        el_2a_bucket,
        el_q2_b_a,
        el_q2_b_b,
        el_q2_b_c,
        el_q2_b_d,
        el_q2_b_e,
        el_q2_b_f,
        el_q2_b_g,
        el_q2_b_marks,
        el_2b_bucket,
        bl_el_2a,
        bl_el_2b,

        -- Flexible session columns appended at the end
        stud_present_flexible_sessions_type

    FROM global_ca

)

SELECT *
FROM final
