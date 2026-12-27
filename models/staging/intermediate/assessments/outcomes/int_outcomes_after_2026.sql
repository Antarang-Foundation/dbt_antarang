
WITH

-- =====================================================
-- 1. GLOBAL STUDENT DETAILS
-- =====================================================

dcp AS (
    SELECT DISTINCT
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
        batch_grade
    FROM {{ ref("int_student_global") }}
    WHERE SAFE_CAST(batch_academic_year AS INT64) >= 2026
),

-- =====================================================
-- 2. SACC - GRADE 11
-- Same scoring logic as the old form
-- =====================================================

sacc_base AS (
    SELECT
        student_id,
        bl_cdm1_no AS sacc_no,
        record_type,
        bl_q4_1,
        bl_q4_2,
        SAFE_CAST(bl_q4_marks AS FLOAT64) AS sacc_marks,

        CASE
            WHEN
                (bl_q4_1 IS NULL OR CONTAINS_SUBSTR(bl_q4_1, 'Not Sure'))
                AND
                (bl_q4_2 IS NULL OR CONTAINS_SUBSTR(bl_q4_2, 'Not Sure'))
            THEN 1
            ELSE 0
        END AS q4_null

    FROM {{ ref('int_student_global_assessment') }}
    WHERE SAFE_CAST(batch_academic_year AS INT64) >= 2026
),

sacc AS (
    SELECT
        student_id,

        MAX(IF(record_type = 'Baseline', sacc_no, NULL))
            AS bl_sacc_no,

        MAX(IF(record_type = 'Baseline', sacc_marks, NULL))
            AS bl_SACC_marks,

        MAX(
            CASE WHEN record_type = 'Baseline' THEN
                CASE
                    WHEN q4_null = 1 AND sacc_marks = 0
                        THEN 'DNA'
                    WHEN q4_null = 0 AND sacc_marks = 0
                        THEN '0 Self Aware Choice'
                    WHEN sacc_marks = 1
                        THEN 'Not Applicable'
                    WHEN sacc_marks >= 2 AND sacc_marks < 4
                        THEN '1 SelfAware Career Choice'
                    WHEN sacc_marks = 4
                        THEN '2 SelfAware Career Choices'
                END
            END
        ) AS bl_SACC_bucket,

        MAX(IF(record_type = 'Endline', sacc_no, NULL))
            AS el_sacc_no,

        MAX(IF(record_type = 'Endline', sacc_marks, NULL))
            AS el_SACC_marks,

        MAX(
            CASE WHEN record_type = 'Endline' THEN
                CASE
                    WHEN q4_null = 1 AND sacc_marks = 0
                        THEN 'DNA'
                    WHEN q4_null = 0 AND sacc_marks = 0
                        THEN '0 Self Aware Choice'
                    WHEN sacc_marks = 1
                        THEN 'Not Applicable'
                    WHEN sacc_marks >= 2 AND sacc_marks < 4
                        THEN '1 SelfAware Career Choice'
                    WHEN sacc_marks = 4
                        THEN '2 SelfAware Career Choices'
                END
            END
        ) AS el_SACC_bucket

    FROM sacc_base
    GROUP BY student_id
),

-- =====================================================
-- 3. CT - NEW FORM
-- =====================================================

ct_new_base AS (
    SELECT
        student_id,
        bl_ca2_no AS bl_ct_no,
        bl_q3_total_marks AS bl_CT_marks,
        bl_q3_bucket as bl_CT_bucket,
        el_q3_bucket as el_CT_bucket,

        /*(
            IF(bl_q3_1_marks >= 3, 1, 0) +
            IF(bl_q3_2_marks >= 3, 1, 0) +
            IF(bl_q3_3_marks >= 3, 1, 0) +
            IF(bl_q3_4_marks >= 3, 1, 0) +
            IF(bl_q3_5_marks >= 3, 1, 0) +
            IF(bl_q3_6_marks >= 3, 1, 0) +
            IF(bl_q3_7_marks >= 3, 1, 0) +
            IF(bl_q3_8_marks >= 3, 1, 0) +
            IF(bl_q3_9_marks >= 3, 1, 0) +
            IF(bl_q3_10_marks >= 3, 1, 0)
        ) AS bl_CT_marks,*/

        el_ca2_no AS el_ct_no,
        el_q3_total_marks AS el_CT_marks,

        /*(
            IF(el_q3_1_marks >= 3, 1, 0) +
            IF(el_q3_2_marks >= 3, 1, 0) +
            IF(el_q3_3_marks >= 3, 1, 0) +
            IF(el_q3_4_marks >= 3, 1, 0) +
            IF(el_q3_5_marks >= 3, 1, 0) +
            IF(el_q3_6_marks >= 3, 1, 0) +
            IF(el_q3_7_marks >= 3, 1, 0) +
            IF(el_q3_8_marks >= 3, 1, 0) +
            IF(el_q3_9_marks >= 3, 1, 0) +
            IF(el_q3_10_marks >= 3, 1, 0)
        ) AS el_CT_marks*/

    FROM {{ ref('fct_student_global_cdm2_ind') }}
),

ct_new AS (
    SELECT
        student_id,
        bl_ct_no,
        bl_CT_marks,
        bl_CT_bucket,

        /*CASE
            WHEN bl_CT_marks < 3
                THEN '0-2 Career Tracks'
            WHEN bl_CT_marks < 5
                THEN '3-4 Career Tracks'
            WHEN bl_CT_marks < 8
                THEN '5-7 Career Tracks'
            ELSE '8-10 Career Tracks'
        END AS bl_CT_bucket,*/

        el_ct_no,
        el_CT_marks,
        el_CT_bucket,

        /*CASE
            WHEN el_CT_marks < 3
                THEN '0-2 Career Tracks'
            WHEN el_CT_marks < 5
                THEN '3-4 Career Tracks'
            WHEN el_CT_marks < 8
                THEN '5-7 Career Tracks'
            ELSE '8-10 Career Tracks'
        END AS el_CT_bucket*/

    FROM ct_new_base
),

-- =====================================================
-- 4. CP G10 - NEW FORM
-- =====================================================

cp_g10_new AS (
    SELECT
        student_id,

        MAX(bl_cp1_no) AS bl_cp_g10_no,

        MAX(SAFE_CAST(bl_q4_2_1_marks AS FLOAT64))
            AS bl_CP_G10,

        CASE
            WHEN MAX(SAFE_CAST(bl_q4_2_1_marks AS FLOAT64)) = 1
                THEN 'Clarity of Career Plan'
            WHEN MAX(SAFE_CAST(bl_q4_2_1_marks AS FLOAT64)) = 0
                THEN 'No Clarity of Career Plan'
            WHEN MAX(SAFE_CAST(bl_q4_2_1_marks AS FLOAT64)) IS NULL
                THEN 'DNA'
        END AS bl_CP_G10_bucket,

        CAST(NULL AS STRING) AS bl_CP_G10_option,

        MAX(el_cp1_no) AS el_cp_g10_no,

        MAX(SAFE_CAST(el_q4_2_1_marks AS FLOAT64))
            AS el_CP_G10,

        CASE
            WHEN MAX(SAFE_CAST(el_q4_2_1_marks AS FLOAT64)) = 1
                THEN 'Clarity of Career Plan'
            WHEN MAX(SAFE_CAST(el_q4_2_1_marks AS FLOAT64)) = 0
                THEN 'No Clarity of Career Plan'
            WHEN MAX(SAFE_CAST(el_q4_2_1_marks AS FLOAT64)) IS NULL
                THEN 'DNA'
        END AS el_CP_G10_bucket,

        CAST(NULL AS STRING) AS el_CP_G10_option

    FROM {{ ref('fct_student_global_cp_9_10') }}
    GROUP BY student_id
),
-- =====================================================
-- 5. EL - NEW FORM
-- =====================================================

el_new AS (
    SELECT
        student_id,

        bl_cs_no AS bl_el_no,

        SAFE_CAST(bl_q4_total_marks AS FLOAT64) AS bl_EL,
        bl_q4_marks_bucket as bl_EL_bucket,
        /*CASE
            WHEN bl_q4_total_marks IS NULL
                THEN 'DNA'
            WHEN SAFE_CAST(bl_q4_total_marks AS FLOAT64) = 0
                THEN '0 Experiential Opportunities'
            WHEN SAFE_CAST(bl_q4_total_marks AS FLOAT64) BETWEEN 1 AND 2
                THEN '1-2 Experiential Opportunities'
            WHEN SAFE_CAST(bl_q4_total_marks AS FLOAT64) BETWEEN 3 AND 4
                THEN '3-4 Experiential Opportunities'
            WHEN SAFE_CAST(bl_q4_total_marks AS FLOAT64) BETWEEN 5 AND 7
                THEN '5-7 Experiential Opportunities'
        END AS bl_EL_bucket,*/

        el_cs_no AS el_el_no,

        SAFE_CAST(el_q4_total_marks AS FLOAT64) AS el_EL,
        el_q4_marks_bucket as el_EL_bucket,
        /*CASE
            WHEN el_q4_total_marks IS NULL
                THEN 'DNA'
            WHEN SAFE_CAST(el_q4_total_marks AS FLOAT64) = 0
                THEN '0 Experiential Opportunities'
            WHEN SAFE_CAST(el_q4_total_marks AS FLOAT64) BETWEEN 1 AND 2
                THEN '1-2 Experiential Opportunities'
            WHEN SAFE_CAST(el_q4_total_marks AS FLOAT64) BETWEEN 3 AND 4
                THEN '3-4 Experiential Opportunities'
            WHEN SAFE_CAST(el_q4_total_marks AS FLOAT64) BETWEEN 5 AND 7
                THEN '5-7 Experiential Opportunities'
        END AS el_EL_bucket*/

    FROM {{ ref('fct_student_global_cs') }}
),

-- =====================================================
-- 6. CRS - NEW FORM
-- =====================================================

crs_new AS (
    SELECT
        student_id,

        bl_cs_no AS bl_crs_no,

        SAFE_CAST(bl_q5_total_marks AS FLOAT64) AS bl_CRS,
        bl_q5_marks_bucket as bl_CRS_bucket,
        /*CASE
            WHEN bl_q5_total_marks IS NULL
                THEN 'DNA'
            WHEN SAFE_CAST(bl_q5_total_marks AS FLOAT64) = 0
                THEN '0 CRS'
            WHEN SAFE_CAST(bl_q5_total_marks AS FLOAT64) BETWEEN 1 AND 4
                THEN '1-4 CRS'
            WHEN SAFE_CAST(bl_q5_total_marks AS FLOAT64) BETWEEN 5 AND 7
                THEN '5-7 CRS'
            WHEN SAFE_CAST(bl_q5_total_marks AS FLOAT64) > 7
                THEN '8-9 CRS'
        END AS bl_CRS_bucket,*/

        el_cs_no AS el_crs_no,

        SAFE_CAST(el_q5_total_marks AS FLOAT64) AS el_CRS,
        el_q5_marks_bucket as el_CRS_bucket
        /*CASE
            WHEN el_q5_total_marks IS NULL
                THEN 'DNA'
            WHEN SAFE_CAST(el_q5_total_marks AS FLOAT64) = 0
                THEN '0 CRS'
            WHEN SAFE_CAST(el_q5_total_marks AS FLOAT64) BETWEEN 1 AND 4
                THEN '1-4 CRS'
            WHEN SAFE_CAST(el_q5_total_marks AS FLOAT64) BETWEEN 5 AND 7
                THEN '5-7 CRS'
            WHEN SAFE_CAST(el_q5_total_marks AS FLOAT64) > 7
                THEN '8-9 CRS'
        END AS el_CRS_bucket*/

    FROM {{ ref('fct_student_global_cs') }}
),

-- =====================================================
-- 7. CP G12 - NEW FORM
-- =====================================================

cp_g12_new AS (
    SELECT
        student_id,

        bl_cp2_no AS bl_cp_g12_no,

        SAFE_CAST(bl_q4_3_1_marks AS FLOAT64) AS bl_CP_G12,

        CASE
            WHEN bl_q4_3_1_marks IS NULL
                THEN 'DNA'
            WHEN SAFE_CAST(bl_q4_3_1_marks AS FLOAT64) = 0
                THEN 'No Clarity of Career Plan'
            WHEN SAFE_CAST(bl_q4_3_1_marks AS FLOAT64) = 1
                THEN 'Clarity of Career Plan'
        END AS bl_CP_G12_bucket,

        CAST(NULL AS STRING) AS bl_CP_G12_option,

        el_cp2_no AS el_cp_g12_no,

        SAFE_CAST(el_q4_3_1_marks AS FLOAT64) AS el_CP_G12,

        CASE
            WHEN el_q4_3_1_marks IS NULL
                THEN 'DNA'
            WHEN SAFE_CAST(el_q4_3_1_marks AS FLOAT64) = 0
                THEN 'No Clarity of Career Plan'
            WHEN SAFE_CAST(el_q4_3_1_marks AS FLOAT64) = 1
                THEN 'Clarity of Career Plan'
        END AS el_CP_G12_bucket,

        CAST(NULL AS STRING) AS el_CP_G12_option

    FROM {{ ref('fct_student_global_cp_11_12') }}
),

-- =====================================================
-- 8. FINAL OUTPUT
-- Keep this order identical to the old intermediate model
-- =====================================================

final as (SELECT
    -- Global fields
    dcp.student_id,
    dcp.student_barcode,
    dcp.gender,
    dcp.batch_no,
    dcp.batch_academic_year,
    dcp.batch_language,
    dcp.facilitator_id,
    dcp.facilitator_name,
    dcp.facilitator_email,
    dcp.school_id,
    dcp.school_name,
    dcp.school_taluka,
    dcp.school_ward,
    dcp.school_district,
    dcp.school_state,
    dcp.school_partner,
    dcp.school_area,
    dcp.donor_id,
    dcp.batch_donor,
    dcp.batch_grade,

    -- SACC
    sacc.bl_sacc_no,
    sacc.bl_SACC_marks,
    sacc.bl_SACC_bucket,
    sacc.el_sacc_no,
    sacc.el_SACC_marks,
    sacc.el_SACC_bucket,

    -- CT
    ct.bl_ct_no,
    ct.bl_CT_marks,
    ct.bl_CT_bucket,
    ct.el_ct_no,
    ct.el_CT_marks,
    ct.el_CT_bucket,

    -- CP G10
    cp10.bl_cp_g10_no,
    cp10.bl_CP_G10,
    cp10.bl_CP_G10_bucket,
    cp10.bl_CP_G10_option,
    cp10.el_cp_g10_no,
    cp10.el_CP_G10,
    cp10.el_CP_G10_bucket,
    cp10.el_CP_G10_option,

    -- EL
    el.bl_el_no,
    el.bl_EL,
    el.bl_EL_bucket,
    el.el_el_no,
    el.el_EL,
    el.el_EL_bucket,

    -- CRS
    crs.bl_crs_no,
    crs.bl_CRS,
    crs.bl_CRS_bucket,
    crs.el_crs_no,
    crs.el_CRS,
    crs.el_CRS_bucket,

    -- CP G12
    cp12.bl_cp_g12_no,
    cp12.bl_CP_G12,
    cp12.bl_CP_G12_bucket,
    cp12.bl_CP_G12_option,
    cp12.el_cp_g12_no,
    cp12.el_CP_G12,
    cp12.el_CP_G12_bucket,
    cp12.el_CP_G12_option

FROM dcp

LEFT JOIN sacc
    ON dcp.student_id = sacc.student_id

LEFT JOIN ct_new AS ct
    ON dcp.student_id = ct.student_id

LEFT JOIN cp_g10_new AS cp10
    ON dcp.student_id = cp10.student_id

LEFT JOIN el_new AS el
    ON dcp.student_id = el.student_id

LEFT JOIN crs_new AS crs
    ON dcp.student_id = crs.student_id

LEFT JOIN cp_g12_new AS cp12
    ON dcp.student_id = cp12.student_id
)

SELECT *
FROM final