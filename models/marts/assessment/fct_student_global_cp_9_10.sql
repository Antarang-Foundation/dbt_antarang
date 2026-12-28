
WITH
    source AS (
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
            bl_createddate,
            bl_cp1_no,
            bl_q4_1_1,
            bl_q4_1_1_answer,
            bl_q4_1_1_facilitator,
            bl_q4_1_2,
            bl_q4_1_2_answer,
            bl_q4_1_2_facilitator,
            bl_q4_2_1,
            bl_q4_2_2,
            bl_q4_3_1,
            bl_q4_3_1_ans,
            bl_q4_3_2,
            bl_q4_3_2_ans,
            bl_q4_4_1,
            bl_q4_4_1_ans,
            bl_q4_4_2,
            bl_q4_4_2_ans,
            bl_q4_5_1,
            bl_q4_5_2,
            bl_q4_6_1,
            bl_q4_6_1_ans,
            bl_q4_6_2,
            bl_q4_6_2_ans,
            bl_q4_7_1,
            bl_q4_7_1_ans,
            bl_q4_7_2,
            bl_q4_7_2_ans,
            bl_q4_8_1,
            bl_q4_8_1_ans,
            bl_q4_8_2,
            bl_q4_8_2_ans,
            bl_q4_9,
            bl_q4_9_reason,
            bl_q4_10,
            bl_q4_11,
            bl_q4_11_ans,
            el_createddate,
            el_cp1_no,
            el_q4_1_1,
            el_q4_1_1_answer,
            el_q4_1_1_facilitator,
            el_q4_1_2,
            el_q4_1_2_answer,
            el_q4_1_2_facilitator,
            el_q4_2_1,
            el_q4_2_2,
            el_q4_3_1,
            el_q4_3_1_ans,
            el_q4_3_2,
            el_q4_3_2_ans,
            el_q4_4_1,
            el_q4_4_1_ans,
            el_q4_4_2,
            el_q4_4_2_ans,
            el_q4_5_1,
            el_q4_5_2,
            el_q4_6_1,
            el_q4_6_1_ans,
            el_q4_6_2,
            el_q4_6_2_ans,
            el_q4_7_1,
            el_q4_7_1_ans,
            el_q4_7_2,
            el_q4_7_2_ans,
            el_q4_8_1,
            el_q4_8_1_ans,
            el_q4_8_2,
            el_q4_8_2_ans,
            el_q4_9,
            el_q4_9_reason,
            el_q4_10,
            el_q4_11,
            el_q4_11_ans
        FROM {{ ref("int_student_global_cp_9_10") }}
    ),

    bl_marks AS (

        SELECT
            source.*,

            CASE WHEN TRIM(bl_q4_1_1) = 'A' THEN 1 ELSE 0 END AS bl_q4_1_1_marks,
            CASE WHEN TRIM(bl_q4_1_2) = 'A' THEN 1 ELSE 0 END AS bl_q4_1_2_marks,

            CASE
                WHEN bl_q4_2_1 = '*' THEN '*'
                WHEN bl_q4_2_1 IS NULL OR TRIM(bl_q4_2_1) = '' THEN '0'
                WHEN bl_q4_2_1 = 'M' THEN '0'
                ELSE '1'
            END AS bl_q4_2_1_marks,

            CASE
                WHEN bl_q4_2_2 = '*' THEN '*'
                WHEN bl_q4_2_2 IS NULL OR TRIM(bl_q4_2_2) = '' THEN '0'
                WHEN bl_q4_2_2 = 'M' THEN '0'
                ELSE '1'
            END AS bl_q4_2_2_marks,

            CASE WHEN TRIM(bl_q4_3_1) = 'A' THEN 1 ELSE 0 END AS bl_q4_3_1_marks,
            CASE WHEN TRIM(bl_q4_3_2) = 'A' THEN 1 ELSE 0 END AS bl_q4_3_2_marks,
            CASE WHEN TRIM(bl_q4_4_1) = 'A' THEN 1 ELSE 0 END AS bl_q4_4_1_marks,
            CASE WHEN TRIM(bl_q4_4_2) = 'A' THEN 1 ELSE 0 END AS bl_q4_4_2_marks,

            CASE
                WHEN bl_q4_5_1 = '*' THEN '*'
                WHEN bl_q4_5_1 IS NULL OR TRIM(bl_q4_5_1) = '' THEN '0'
                WHEN bl_q4_5_1 = 'I' THEN '0'
                ELSE '1'
            END AS bl_q4_5_1_marks,

            CASE
                WHEN bl_q4_5_2 = '*' THEN '*'
                WHEN bl_q4_5_2 IS NULL OR TRIM(bl_q4_5_2) = '' THEN '0'
                WHEN bl_q4_5_2 = 'I' THEN '0'
                ELSE '1'
            END AS bl_q4_5_2_marks,

            CASE WHEN TRIM(bl_q4_7_1) = 'A' THEN 1 ELSE 0 END AS bl_q4_7_1_marks,
            CASE WHEN TRIM(bl_q4_7_2) = 'A' THEN 1 ELSE 0 END AS bl_q4_7_2_marks,

            CASE
                WHEN COALESCE(TRIM(bl_q4_8_1), '') = '' THEN 0 ELSE 1
            END AS bl_q4_8_1_marks,

            CASE
                WHEN COALESCE(TRIM(bl_q4_8_2), '') = '' THEN 0 ELSE 1
            END AS bl_q4_8_2_marks,

            CASE
                WHEN bl_q4_9 IS NULL OR TRIM(bl_q4_9) = '' THEN NULL
                ELSE
                    IF(REGEXP_CONTAINS(bl_q4_9, r'(^|,\s*)A($|,\s*)'), 1, 0)
                    + IF(REGEXP_CONTAINS(bl_q4_9, r'(^|,\s*)B($|,\s*)'), 1, 0)
                    + IF(REGEXP_CONTAINS(bl_q4_9, r'(^|,\s*)C($|,\s*)'), 1, 0)
                    + IF(REGEXP_CONTAINS(bl_q4_9, r'(^|,\s*)D($|,\s*)'), 1, 0)
                    + IF(REGEXP_CONTAINS(bl_q4_9, r'(^|,\s*)E($|,\s*)'), 1, 0)
                    + IF(REGEXP_CONTAINS(bl_q4_9, r'(^|,\s*)F($|,\s*)'), 1, 0)
                    + IF(REGEXP_CONTAINS(bl_q4_9, r'(^|,\s*)G($|,\s*)'), 1, 0)
                    + IF(REGEXP_CONTAINS(bl_q4_9, r'(^|,\s*)H($|,\s*)'), 1, 0)
                    + IF(REGEXP_CONTAINS(bl_q4_9, r'(^|,\s*)I($|,\s*)'), 1, 0)
                    + IF(REGEXP_CONTAINS(bl_q4_9, r'(^|,\s*)J($|,\s*)'), 1, 0)
                    + IF(REGEXP_CONTAINS(bl_q4_9, r'(^|,\s*)K($|,\s*)'), 1, 0)
                    + IF(REGEXP_CONTAINS(bl_q4_9, r'(^|,\s*)L($|,\s*)'), 1, 0)
                    + IF(REGEXP_CONTAINS(bl_q4_9, r'(^|,\s*)M($|,\s*)'), 1, 0)
                    + IF(REGEXP_CONTAINS(bl_q4_9, r'(^|,\s*)N($|,\s*)'), 1, 0)
                    + IF(REGEXP_CONTAINS(bl_q4_9, r'(^|,\s*)O($|,\s*)'), 1, 0)
                    + IF(REGEXP_CONTAINS(bl_q4_9, r'(^|,\s*)P($|,\s*)'), 0.5, 0)
            END AS bl_q4_9_marks,

            CASE
                WHEN TRIM(bl_q4_10) = 'A' THEN 2
                WHEN TRIM(bl_q4_10) = 'B' THEN 1
                ELSE 0
            END AS bl_q4_10_marks

        FROM source
    ),

    bl_total AS (

        SELECT
            bl_marks.*,

            CASE
                WHEN bl_q4_1_1_marks IS NULL
                 AND bl_q4_2_1_marks IS NULL
                 AND bl_q4_3_1_marks IS NULL
                 AND bl_q4_4_1_marks IS NULL
                 AND bl_q4_5_1_marks IS NULL
                 AND bl_q4_7_1_marks IS NULL
                 AND bl_q4_8_1_marks IS NULL
                 AND bl_q4_9_marks IS NULL
                 AND bl_q4_10_marks IS NULL
                THEN NULL
                ELSE
                    COALESCE(bl_q4_1_1_marks, 0)
                    + COALESCE(SAFE_CAST(bl_q4_2_1_marks AS INT64), 0)
                    + COALESCE(bl_q4_3_1_marks, 0)
                    + COALESCE(bl_q4_4_1_marks, 0)
                    + COALESCE(SAFE_CAST(bl_q4_5_1_marks AS INT64), 0)
                    + COALESCE(bl_q4_7_1_marks, 0)
                    + COALESCE(bl_q4_8_1_marks, 0)
                    + COALESCE(bl_q4_9_marks, 0)
                    + COALESCE(bl_q4_10_marks, 0)
            END AS bl_q4_total_marks_cp1,

            CASE
                WHEN bl_q4_1_2_marks IS NULL
                 AND bl_q4_2_2_marks IS NULL
                 AND bl_q4_3_2_marks IS NULL
                 AND bl_q4_4_2_marks IS NULL
                 AND bl_q4_5_2_marks IS NULL
                 AND bl_q4_7_2_marks IS NULL
                 AND bl_q4_8_2_marks IS NULL
                 AND bl_q4_9_marks IS NULL
                 AND bl_q4_10_marks IS NULL
                THEN NULL
                ELSE
                    COALESCE(bl_q4_1_2_marks, 0)
                    + COALESCE(SAFE_CAST(bl_q4_2_2_marks AS INT64), 0)
                    + COALESCE(bl_q4_3_2_marks, 0)
                    + COALESCE(bl_q4_4_2_marks, 0)
                    + COALESCE(SAFE_CAST(bl_q4_5_2_marks AS INT64), 0)
                    + COALESCE(bl_q4_7_2_marks, 0)
                    + COALESCE(bl_q4_8_2_marks, 0)
                    + COALESCE(bl_q4_9_marks, 0)
                    + COALESCE(bl_q4_10_marks, 0)
            END AS bl_q4_total_marks_cp2

        FROM bl_marks
    ),

    bl_cri AS (

        SELECT
            bl_total.*,

            CASE
                WHEN bl_q4_total_marks_cp1 IS NULL THEN NULL
                ELSE SAFE_DIVIDE(
                    bl_q4_total_marks_cp1 - AVG(bl_q4_total_marks_cp1) OVER (),
                    STDDEV(bl_q4_total_marks_cp1) OVER ()
                )
            END AS bl_cri_z

        FROM bl_total
    ),

    bl_final AS (

        SELECT
            *,
            CASE
                WHEN bl_cri_z IS NULL THEN NULL
                WHEN bl_cri_z < -1 THEN 'Low Readiness'
                WHEN bl_cri_z > 1 THEN 'High Readiness'
                ELSE 'Moderate Readiness'
            END AS bl_cri_level
        FROM bl_cri
    ),

    el_marks AS (

        SELECT
            bl_final.*,

            CASE WHEN TRIM(el_q4_1_1) = 'A' THEN 1 ELSE 0 END AS el_q4_1_1_marks,
            CASE WHEN TRIM(el_q4_1_2) = 'A' THEN 1 ELSE 0 END AS el_q4_1_2_marks,

            CASE
                WHEN el_q4_2_1 = '*' THEN '*'
                WHEN el_q4_2_1 IS NULL OR TRIM(el_q4_2_1) = '' THEN '0'
                WHEN el_q4_2_1 = 'M' THEN '0'
                ELSE '1'
            END AS el_q4_2_1_marks,

            CASE
                WHEN el_q4_2_2 = '*' THEN '*'
                WHEN el_q4_2_2 IS NULL OR TRIM(el_q4_2_2) = '' THEN '0'
                WHEN el_q4_2_2 = 'M' THEN '0'
                ELSE '1'
            END AS el_q4_2_2_marks,

            CASE WHEN TRIM(el_q4_3_1) = 'A' THEN 1 ELSE 0 END AS el_q4_3_1_marks,
            CASE WHEN TRIM(el_q4_3_2) = 'A' THEN 1 ELSE 0 END AS el_q4_3_2_marks,
            CASE WHEN TRIM(el_q4_4_1) = 'A' THEN 1 ELSE 0 END AS el_q4_4_1_marks,
            CASE WHEN TRIM(el_q4_4_2) = 'A' THEN 1 ELSE 0 END AS el_q4_4_2_marks,

            CASE
                WHEN el_q4_5_1 = '*' THEN '*'
                WHEN el_q4_5_1 IS NULL OR TRIM(el_q4_5_1) = '' THEN '0'
                WHEN el_q4_5_1 = 'I' THEN '0'
                ELSE '1'
            END AS el_q4_5_1_marks,

            CASE
                WHEN el_q4_5_2 = '*' THEN '*'
                WHEN el_q4_5_2 IS NULL OR TRIM(el_q4_5_2) = '' THEN '0'
                WHEN el_q4_5_2 = 'I' THEN '0'
                ELSE '1'
            END AS el_q4_5_2_marks,

            CASE WHEN TRIM(el_q4_7_1) = 'A' THEN 1 ELSE 0 END AS el_q4_7_1_marks,
            CASE WHEN TRIM(el_q4_7_2) = 'A' THEN 1 ELSE 0 END AS el_q4_7_2_marks,

            CASE
                WHEN COALESCE(TRIM(el_q4_8_1), '') = '' THEN 0 ELSE 1
            END AS el_q4_8_1_marks,

            CASE
                WHEN COALESCE(TRIM(el_q4_8_2), '') = '' THEN 0 ELSE 1
            END AS el_q4_8_2_marks,

            CASE
                WHEN el_q4_9 IS NULL OR TRIM(el_q4_9) = '' THEN NULL
                ELSE
                    IF(REGEXP_CONTAINS(el_q4_9, r'(^|,\s*)A($|,\s*)'), 1, 0)
                    + IF(REGEXP_CONTAINS(el_q4_9, r'(^|,\s*)B($|,\s*)'), 1, 0)
                    + IF(REGEXP_CONTAINS(el_q4_9, r'(^|,\s*)C($|,\s*)'), 1, 0)
                    + IF(REGEXP_CONTAINS(el_q4_9, r'(^|,\s*)D($|,\s*)'), 1, 0)
                    + IF(REGEXP_CONTAINS(el_q4_9, r'(^|,\s*)E($|,\s*)'), 1, 0)
                    + IF(REGEXP_CONTAINS(el_q4_9, r'(^|,\s*)F($|,\s*)'), 1, 0)
                    + IF(REGEXP_CONTAINS(el_q4_9, r'(^|,\s*)G($|,\s*)'), 1, 0)
                    + IF(REGEXP_CONTAINS(el_q4_9, r'(^|,\s*)H($|,\s*)'), 1, 0)
                    + IF(REGEXP_CONTAINS(el_q4_9, r'(^|,\s*)I($|,\s*)'), 1, 0)
                    + IF(REGEXP_CONTAINS(el_q4_9, r'(^|,\s*)J($|,\s*)'), 1, 0)
                    + IF(REGEXP_CONTAINS(el_q4_9, r'(^|,\s*)K($|,\s*)'), 1, 0)
                    + IF(REGEXP_CONTAINS(el_q4_9, r'(^|,\s*)L($|,\s*)'), 1, 0)
                    + IF(REGEXP_CONTAINS(el_q4_9, r'(^|,\s*)M($|,\s*)'), 1, 0)
                    + IF(REGEXP_CONTAINS(el_q4_9, r'(^|,\s*)N($|,\s*)'), 1, 0)
                    + IF(REGEXP_CONTAINS(el_q4_9, r'(^|,\s*)O($|,\s*)'), 1, 0)
                    + IF(REGEXP_CONTAINS(el_q4_9, r'(^|,\s*)P($|,\s*)'), 0.5, 0)
            END AS el_q4_9_marks,

            CASE
                WHEN TRIM(el_q4_10) = 'A' THEN 2
                WHEN TRIM(el_q4_10) = 'B' THEN 1
                ELSE 0
            END AS el_q4_10_marks

        FROM bl_final
    ),

    el_total AS (

        SELECT
            el_marks.*,

            CASE
                WHEN el_q4_1_1_marks IS NULL
                 AND el_q4_2_1_marks IS NULL
                 AND el_q4_3_1_marks IS NULL
                 AND el_q4_4_1_marks IS NULL
                 AND el_q4_5_1_marks IS NULL
                 AND el_q4_7_1_marks IS NULL
                 AND el_q4_8_1_marks IS NULL
                 AND el_q4_9_marks IS NULL
                 AND el_q4_10_marks IS NULL
                THEN NULL
                ELSE
                    COALESCE(el_q4_1_1_marks, 0)
                    + COALESCE(SAFE_CAST(el_q4_2_1_marks AS INT64), 0)
                    + COALESCE(el_q4_3_1_marks, 0)
                    + COALESCE(el_q4_4_1_marks, 0)
                    + COALESCE(SAFE_CAST(el_q4_5_1_marks AS INT64), 0)
                    + COALESCE(el_q4_7_1_marks, 0)
                    + COALESCE(el_q4_8_1_marks, 0)
                    + COALESCE(el_q4_9_marks, 0)
                    + COALESCE(el_q4_10_marks, 0)
            END AS el_q4_total_marks_cp1,

            CASE
                WHEN el_q4_1_2_marks IS NULL
                 AND el_q4_2_2_marks IS NULL
                 AND el_q4_3_2_marks IS NULL
                 AND el_q4_4_2_marks IS NULL
                 AND el_q4_5_2_marks IS NULL
                 AND el_q4_7_2_marks IS NULL
                 AND el_q4_8_2_marks IS NULL
                 AND el_q4_9_marks IS NULL
                 AND el_q4_10_marks IS NULL
                THEN NULL
                ELSE
                    COALESCE(el_q4_1_2_marks, 0)
                    + COALESCE(SAFE_CAST(el_q4_2_2_marks AS INT64), 0)
                    + COALESCE(el_q4_3_2_marks, 0)
                    + COALESCE(el_q4_4_2_marks, 0)
                    + COALESCE(SAFE_CAST(el_q4_5_2_marks AS INT64), 0)
                    + COALESCE(el_q4_7_2_marks, 0)
                    + COALESCE(el_q4_8_2_marks, 0)
                    + COALESCE(el_q4_9_marks, 0)
                    + COALESCE(el_q4_10_marks, 0)
            END AS el_q4_total_marks_cp2

        FROM el_marks
    ),

    el_cri AS (

        SELECT
            el_total.*,

            CASE
                WHEN el_q4_total_marks_cp1 IS NULL THEN NULL
                ELSE SAFE_DIVIDE(
                    el_q4_total_marks_cp1 - AVG(el_q4_total_marks_cp1) OVER (),
                    STDDEV(el_q4_total_marks_cp1) OVER ()
                )
            END AS el_cri_z

        FROM el_total
    ),

    el_final AS (

        SELECT
            *,
            CASE
                WHEN el_cri_z IS NULL THEN NULL
                WHEN el_cri_z < -1 THEN 'Low Readiness'
                WHEN el_cri_z > 1 THEN 'High Readiness'
                ELSE 'Moderate Readiness'
            END AS el_cri_level
        FROM el_cri
    ),

    comparison AS (

        SELECT
            el_final.*,

            CASE
                WHEN bl_q4_total_marks_cp1 IS NULL OR el_q4_total_marks_cp1 IS NULL THEN NULL
                WHEN (el_q4_total_marks_cp1 - bl_q4_total_marks_cp1) > 0 THEN 'Improvement'
                WHEN (el_q4_total_marks_cp1 - bl_q4_total_marks_cp1) < 0 THEN 'Area for Growth'
                ELSE 'No Change'
            END AS bl_el_q4_marks,

            CASE
                WHEN bl_cri_z IS NULL OR el_cri_z IS NULL THEN NULL
                WHEN (el_cri_z - bl_cri_z) > 0 THEN 'Improvement'
                WHEN (el_cri_z - bl_cri_z) < 0 THEN 'Area for Growth'
                ELSE 'No Change'
            END AS bl_el_cri_z

        FROM el_final
    ),

    fct_ie_flexible AS (
    SELECT
        student_barcode,
        batch_no,
        MAX(stud_present_flexible_sessions_type)
            AS stud_present_flexible_sessions_type,
        MAX(flexible_type_session_completed)
            AS flexible_type_session_completed
    FROM {{ ref("fct_IE") }}
    WHERE SAFE_CAST(batch_academic_year AS INT64) >= 2026
    GROUP BY
        student_barcode,
        batch_no
),

    combined_flexible_sessions AS (

        SELECT DISTINCT
            student_barcode,
            batch_no,
            session_type,
            session_name
        FROM {{ ref("int_student_global_session_combined") }}
        WHERE SAFE_CAST(batch_academic_year AS INT64) >= 2026
          AND LOWER(TRIM(session_type)) = 'flexible'
          AND (
              session_name IS NULL
              OR NOT REGEXP_CONTAINS(
                  LOWER(TRIM(session_name)),
                  r'parent'
              )
          )

    ),

    final AS (

        SELECT
            comparison.student_id,
            comparison.student_barcode,
            comparison.gender,
            comparison.batch_no,
            comparison.batch_academic_year,
            comparison.batch_language,
            comparison.facilitator_id,
            comparison.facilitator_name,
            comparison.facilitator_email,
            comparison.school_id,
            comparison.school_name,
            comparison.school_taluka,
            comparison.school_ward,
            comparison.school_district,
            comparison.school_state,
            comparison.school_partner,
            comparison.school_area,
            comparison.donor_id,
            comparison.batch_donor,
            comparison.batch_grade,
            comparison.assessment_barcode,
            comparison.bl_createddate,
            comparison.bl_cp1_no,
            comparison.bl_q4_1_1_answer,
            comparison.bl_q4_1_1_facilitator,
            comparison.bl_q4_1_1_marks,
            comparison.bl_q4_1_2_answer,
            comparison.bl_q4_1_2_facilitator,
            comparison.bl_q4_1_2_marks,
            comparison.bl_q4_2_1,
            comparison.bl_q4_2_1_marks,
            -- Baseline CP G10 Bucket
CASE
    WHEN SAFE_CAST(comparison.bl_q4_2_1_marks AS FLOAT64) = 1
        THEN 'Clarity of Career Plan'
    WHEN SAFE_CAST(comparison.bl_q4_2_1_marks AS FLOAT64) = 0
        THEN 'No Clarity of Career Plan'
    ELSE 'DNA'
END AS bl_CP_G10_bucket,
            comparison.bl_q4_2_2,
            comparison.bl_q4_2_2_marks,
            comparison.bl_q4_3_1_ans,
            comparison.bl_q4_3_1_marks,
            comparison.bl_q4_3_2_ans,
            comparison.bl_q4_3_2_marks,
            comparison.bl_q4_4_1_ans,
            comparison.bl_q4_4_1_marks,
            comparison.bl_q4_4_2_ans,
            comparison.bl_q4_4_2_marks,
            comparison.bl_q4_5_1,
            comparison.bl_q4_5_1_marks,
            comparison.bl_q4_5_2,
            comparison.bl_q4_5_2_marks,
            comparison.bl_q4_6_1_ans,
            comparison.bl_q4_6_2_ans,
            comparison.bl_q4_7_1_ans,
            comparison.bl_q4_7_1_marks,
            comparison.bl_q4_7_2_ans,
            comparison.bl_q4_7_2_marks,
            comparison.bl_q4_8_1,
            comparison.bl_q4_8_1_ans,
            comparison.bl_q4_8_1_marks,
            comparison.bl_q4_8_2,
            comparison.bl_q4_8_2_ans,
            comparison.bl_q4_8_2_marks,
            comparison.bl_q4_9,
            comparison.bl_q4_9_marks,
            comparison.bl_q4_10,
            comparison.bl_q4_10_marks,
            comparison.bl_q4_11_ans,
            comparison.bl_q4_total_marks_cp1,
            comparison.bl_q4_total_marks_cp2,
            comparison.bl_cri_z,
            comparison.bl_cri_level,
            comparison.el_createddate,
            comparison.el_cp1_no,
            comparison.el_q4_1_1_answer,
            comparison.el_q4_1_1_facilitator,
            comparison.el_q4_1_1_marks,
            comparison.el_q4_1_2_answer,
            comparison.el_q4_1_2_facilitator,
            comparison.el_q4_1_2_marks,
            comparison.el_q4_2_1,
            comparison.el_q4_2_1_marks,
            -- Endline CP G10 Bucket
CASE
    WHEN SAFE_CAST(comparison.el_q4_2_1_marks AS FLOAT64) = 1
        THEN 'Clarity of Career Plan'
    WHEN SAFE_CAST(comparison.el_q4_2_1_marks AS FLOAT64) = 0
        THEN 'No Clarity of Career Plan'
    ELSE 'DNA'
END AS el_CP_G10_bucket,
            comparison.el_q4_2_2,
            comparison.el_q4_2_2_marks,
            comparison.el_q4_3_1_ans,
            comparison.el_q4_3_1_marks,
            comparison.el_q4_3_2_ans,
            comparison.el_q4_3_2_marks,
            comparison.el_q4_4_1_ans,
            comparison.el_q4_4_1_marks,
            comparison.el_q4_4_2_ans,
            comparison.el_q4_4_2_marks,
            comparison.el_q4_5_1,
            comparison.el_q4_5_1_marks,
            comparison.el_q4_5_2,
            comparison.el_q4_5_2_marks,
            comparison.el_q4_6_1_ans,
            comparison.el_q4_6_2_ans,
            comparison.el_q4_7_1_ans,
            comparison.el_q4_7_1_marks,
            comparison.el_q4_7_2_ans,
            comparison.el_q4_7_2_marks,
            comparison.el_q4_8_1,
            comparison.el_q4_8_1_ans,
            comparison.el_q4_8_1_marks,
            comparison.el_q4_8_2,
            comparison.el_q4_8_2_ans,
            comparison.el_q4_8_2_marks,
            comparison.el_q4_9,
            comparison.el_q4_9_marks,
            comparison.el_q4_10,
            comparison.el_q4_10_marks,
            comparison.el_q4_11_ans,
            comparison.el_q4_total_marks_cp1,
            comparison.el_q4_total_marks_cp2,
            comparison.el_cri_z,
            comparison.el_cri_level,
            comparison.bl_el_q4_marks,
            comparison.bl_el_cri_z,

            -- New columns
            ie.stud_present_flexible_sessions_type,
            ie.flexible_type_session_completed

        FROM comparison

LEFT JOIN fct_ie_flexible ie
    ON comparison.student_barcode = ie.student_barcode
   AND comparison.batch_no = ie.batch_no

    )
    
SELECT *
FROM final

