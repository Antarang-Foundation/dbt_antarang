WITH

-- =====================================================
-- 1. GLOBAL STUDENT DETAILS
-- =====================================================

dcp AS (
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
        batch_grade

    FROM {{ ref("int_student_global") }}
    WHERE SAFE_CAST(batch_academic_year AS INT64) BETWEEN 2023 AND 2025
),

-- =====================================================
-- 2. OLD ASSESSMENT SOURCE
-- =====================================================

assessment_old AS (
    SELECT *
    FROM {{ ref('int_student_global_assessment') }}
    WHERE SAFE_CAST(batch_academic_year AS INT64)
          BETWEEN 2023 AND 2025
),

-- =====================================================
-- 3. SACC - GRADE 11
-- =====================================================

sacc_old_base AS (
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

    FROM assessment_old
    WHERE batch_grade = 'Grade 11'
),

sacc_old AS (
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

    FROM sacc_old_base
    GROUP BY student_id
),

-- =====================================================
-- 4. CT - GRADE 9
-- =====================================================

ct_old_base AS (
    SELECT
        student_id,
        bl_cdm2_no AS ct_no,
        record_type,
        SAFE_CAST(bl_q6_total_marks AS FLOAT64) AS ct_marks,

        CASE
            WHEN bl_q6_1 IS NULL
             AND bl_q6_2 IS NULL
             AND bl_q6_3 IS NULL
             AND bl_q6_4 IS NULL
             AND bl_q6_5 IS NULL
             AND bl_q6_6 IS NULL
             AND bl_q6_7 IS NULL
             AND bl_q6_8 IS NULL
             AND bl_q6_9 IS NULL
             AND bl_q6_10 IS NULL
             AND bl_q6_11 IS NULL
             AND bl_q6_12 IS NULL
            THEN 1
            ELSE 0
        END AS q6_null

    FROM assessment_old
    WHERE batch_grade = 'Grade 9'
),

ct_old AS (
    SELECT
        student_id,

        MAX(IF(record_type = 'Baseline', ct_no, NULL))
            AS bl_ct_no,

        MAX(IF(record_type = 'Baseline', ct_marks, NULL))
            AS bl_CT_marks,

        MAX(
            CASE WHEN record_type = 'Baseline' THEN
                CASE
                    WHEN q6_null = 1
                         AND ct_marks >= 0 AND ct_marks < 3
                        THEN 'DNA'
                    WHEN ct_marks >= 0 AND ct_marks < 3
                        THEN '0-2 Career Tracks'
                    WHEN ct_marks >= 3 AND ct_marks < 5
                        THEN '3-4 Career Tracks'
                    WHEN ct_marks >= 5 AND ct_marks < 8
                        THEN '5-7 Career Tracks'
                    WHEN ct_marks >= 8 AND ct_marks < 11
                        THEN '8-10 Career Tracks'
                    WHEN ct_marks > 10
                        THEN 'More than 10 Career Tracks'
                END
            END
        ) AS bl_CT_bucket,

        MAX(IF(record_type = 'Endline', ct_no, NULL))
            AS el_ct_no,

        MAX(IF(record_type = 'Endline', ct_marks, NULL))
            AS el_CT_marks,

        MAX(
            CASE WHEN record_type = 'Endline' THEN
                CASE
                    WHEN q6_null = 1
                         AND ct_marks >= 0 AND ct_marks < 3
                        THEN 'DNA'
                    WHEN ct_marks >= 0 AND ct_marks < 3
                        THEN '0-2 Career Tracks'
                    WHEN ct_marks >= 3 AND ct_marks < 5
                        THEN '3-4 Career Tracks'
                    WHEN ct_marks >= 5 AND ct_marks < 8
                        THEN '5-7 Career Tracks'
                    WHEN ct_marks >= 8 AND ct_marks < 11
                        THEN '8-10 Career Tracks'
                    WHEN ct_marks > 10
                        THEN 'More than 10 Career Tracks'
                END
            END
        ) AS el_CT_bucket

    FROM ct_old_base
    GROUP BY student_id
),

-- =====================================================
-- 5. CP G10 - GRADE 10
-- =====================================================

cp_g10_old_base AS (
    SELECT
        student_id,
        bl_cp_no,
        el_cp_no,
        record_type,

        -- Separate marks
        SAFE_CAST(bl_q8_marks AS FLOAT64) AS bl_q8_marks,
        SAFE_CAST(bl_q8_marks AS FLOAT64) AS el_q8_marks,

        -- Baseline option
        CASE
            WHEN bl_q8 = 'A' THEN 'Class 11/12: Arts'
            WHEN bl_q8 = 'B' THEN 'Class 11/12: Science'
            WHEN bl_q8 = 'C' THEN 'Class 11/12: Commerce'
            WHEN bl_q8 = 'D' THEN 'Diploma'
            WHEN bl_q8 = 'E' THEN 'Apprenticeship'
            WHEN bl_q8 = 'F' THEN 'Vocational Certificate Course'
            WHEN bl_q8 = 'G' THEN 'Work'
            WHEN bl_q8 = 'H' THEN 'I do not know'
            WHEN bl_q8 = 'I' THEN 'Nothing'
            WHEN bl_q8 = 'J' THEN 'I will not be completing 10th'
            WHEN bl_q8 = 'K' THEN 'Other'
            ELSE 'DNA'
        END AS bl_q8_options,

        -- Endline option
        CASE
            WHEN el_q8 = 'A' THEN 'Class 11/12: Arts'
            WHEN el_q8 = 'B' THEN 'Class 11/12: Science'
            WHEN el_q8 = 'C' THEN 'Class 11/12: Commerce'
            WHEN el_q8 = 'D' THEN 'Diploma'
            WHEN el_q8 = 'E' THEN 'Apprenticeship'
            WHEN el_q8 = 'F' THEN 'Vocational Certificate Course'
            WHEN el_q8 = 'G' THEN 'Work'
            WHEN el_q8 = 'H' THEN 'I do not know'
            WHEN el_q8 = 'I' THEN 'Nothing'
            WHEN el_q8 = 'J' THEN 'I will not be completing 10th'
            WHEN el_q8 = 'K' THEN 'Other'
            ELSE 'DNA'
        END AS el_q8_options

    FROM assessment_old
    WHERE batch_grade = 'Grade 10'
),

cp_g10_old AS (
    SELECT
        student_id,

        -- Baseline
        MAX(IF(record_type = 'Baseline', bl_cp_no, NULL))
            AS bl_cp_g10_no,

        MAX(IF(record_type = 'Baseline', bl_q8_marks, NULL))
            AS bl_CP_G10,

        MAX(
            CASE WHEN record_type = 'Baseline' THEN
                CASE
                    WHEN bl_q8_options = 'DNA' AND bl_q8_marks = 0
                        THEN 'DNA'
                    WHEN bl_q8_options != 'DNA' AND bl_q8_marks = 0
                        THEN 'No Clarity of Career Plan'
                    WHEN bl_q8_marks = 1
                        THEN 'Clarity of Career Plan'
                    WHEN bl_q8_marks = 0.5
                        THEN 'Others'
                END
            END
        ) AS bl_CP_G10_bucket,

        MAX(IF(record_type = 'Baseline', bl_q8_options, NULL))
            AS bl_CP_G10_option,

        -- Endline
        MAX(IF(record_type = 'Endline', el_cp_no, NULL))
            AS el_cp_g10_no,

        MAX(IF(record_type = 'Endline', el_q8_marks, NULL))
            AS el_CP_G10,

        MAX(
            CASE WHEN record_type = 'Endline' THEN
                CASE
                    WHEN el_q8_options = 'DNA' AND el_q8_marks = 0
                        THEN 'DNA'
                    WHEN el_q8_options != 'DNA' AND el_q8_marks = 0
                        THEN 'No Clarity of Career Plan'
                    WHEN el_q8_marks = 1
                        THEN 'Clarity of Career Plan'
                    WHEN el_q8_marks = 0.5
                        THEN 'Others'
                END
            END
        ) AS el_CP_G10_bucket,

        MAX(IF(record_type = 'Endline', el_q8_options, NULL))
            AS el_CP_G10_option

    FROM cp_g10_old_base
    GROUP BY student_id
),
-- =====================================================
-- 6. EL - GRADE 11
-- =====================================================

el_old_base AS (
    SELECT
        student_id,
        el_cs_no,
        record_type,
        SAFE_CAST(bl_q11_marks AS FLOAT64) AS q11_marks,

        CASE
            WHEN bl_q11_1 IN ('A', 'B')
              OR bl_q11_2 IN ('A', 'B')
              OR bl_q11_3 IN ('A', 'B')
              OR bl_q11_4 IN ('A', 'B')
              OR bl_q11_5 IN ('A', 'B')
              OR bl_q11_6 IN ('A', 'B')
              OR bl_q11_7 IN ('A', 'B')
              OR bl_q11_8 IN ('A', 'B')
              OR bl_q11_9 IN ('A', 'B')
            THEN 0
            ELSE 1
        END AS q11_null

    FROM assessment_old
    WHERE batch_grade = 'Grade 11'
),

el_old AS (
    SELECT
        student_id,

        MAX(IF(record_type = 'Baseline', el_cs_no, NULL))
            AS bl_el_no,

        MAX(IF(record_type = 'Baseline', q11_marks, NULL))
            AS bl_EL,

        MAX(
            CASE WHEN record_type = 'Baseline' THEN
                CASE
                    WHEN q11_null = 1 AND q11_marks = 0
                        THEN 'DNA'
                    WHEN q11_null = 0 AND q11_marks = 0
                        THEN '0 Experiential Opportunities'
                    WHEN q11_marks > 0 AND q11_marks < 1.5
                        THEN '1-2 Experiential Opportunities'
                    WHEN q11_marks > 1 AND q11_marks < 2.5
                        THEN '3-4 Experiential Opportunities'
                    WHEN q11_marks > 2
                        THEN '5-7 Experiential Opportunities'
                END
            END
        ) AS bl_EL_bucket,

        MAX(IF(record_type = 'Endline', el_cs_no, NULL))
            AS el_el_no,

        MAX(IF(record_type = 'Endline', q11_marks, NULL))
            AS el_EL,

        MAX(
            CASE WHEN record_type = 'Endline' THEN
                CASE
                    WHEN q11_null = 1 AND q11_marks = 0
                        THEN 'DNA'
                    WHEN q11_null = 0 AND q11_marks = 0
                        THEN '0 Experiential Opportunities'
                    WHEN q11_marks > 0 AND q11_marks < 1.5
                        THEN '1-2 Experiential Opportunities'
                    WHEN q11_marks > 1 AND q11_marks < 2.5
                        THEN '3-4 Experiential Opportunities'
                    WHEN q11_marks > 2
                        THEN '5-7 Experiential Opportunities'
                END
            END
        ) AS el_EL_bucket

    FROM el_old_base
    GROUP BY student_id
),

-- =====================================================
-- 7. CRS - GRADE 11
-- =====================================================

crs_old_base AS (
    SELECT
        student_id,
        bl_cs_no,
        el_cs_no,
        record_type,
        SAFE_CAST(bl_q15_marks AS FLOAT64) AS q15_marks,

        CASE
            WHEN (bl_q15_1 IS NULL OR bl_q15_1 = '*')
             AND (bl_q15_2 IS NULL OR bl_q15_2 = '*')
             AND (bl_q15_3 IS NULL OR bl_q15_3 = '*')
             AND (bl_q15_4 IS NULL OR bl_q15_4 = '*')
             AND (bl_q15_5 IS NULL OR bl_q15_5 = '*')
             AND (bl_q15_6 IS NULL OR bl_q15_6 = '*')
             AND (bl_q15_7 IS NULL OR bl_q15_7 = '*')
             AND (bl_q15_8 IS NULL OR bl_q15_8 = '*')
             AND (bl_q15_9 IS NULL OR bl_q15_9 = '*')
            THEN 1
            ELSE 0
        END AS q15_null

    FROM assessment_old
    WHERE batch_grade = 'Grade 11'
),

crs_old AS (
    SELECT
        student_id,

        MAX(IF(record_type = 'Baseline', bl_cs_no, NULL))
            AS bl_crs_no,

        MAX(IF(record_type = 'Baseline', q15_marks, NULL))
            AS bl_CRS,

        MAX(
            CASE WHEN record_type = 'Baseline' THEN
                CASE
                    WHEN q15_null = 1 AND q15_marks = 0
                        THEN 'DNA'
                    WHEN q15_null = 0 AND q15_marks = 0
                        THEN '0 CRS'
                    WHEN q15_marks BETWEEN 1 AND 4
                        THEN '1-4 CRS'
                    WHEN q15_marks BETWEEN 5 AND 7
                        THEN '5-7 CRS'
                    WHEN q15_marks > 7
                        THEN '8-9 CRS'
                END
            END
        ) AS bl_CRS_bucket,

        MAX(IF(record_type = 'Endline', el_cs_no, NULL))
            AS el_crs_no,

        MAX(IF(record_type = 'Endline', q15_marks, NULL))
            AS el_CRS,

        MAX(
            CASE WHEN record_type = 'Endline' THEN
                CASE
                    WHEN q15_null = 1 AND q15_marks = 0
                        THEN 'DNA'
                    WHEN q15_null = 0 AND q15_marks = 0
                        THEN '0 CRS'
                    WHEN q15_marks BETWEEN 1 AND 4
                        THEN '1-4 CRS'
                    WHEN q15_marks BETWEEN 5 AND 7
                        THEN '5-7 CRS'
                    WHEN q15_marks > 7
                        THEN '8-9 CRS'
                END
            END
        ) AS el_CRS_bucket

    FROM crs_old_base
    GROUP BY student_id
),

-- =====================================================
-- 8. CP G12 - GRADE 12
-- =====================================================

cp_g12_old_base AS (
    SELECT
        student_id,
        bl_fp_no AS cp_g12_no,
        record_type,
        bl_q21,
        SAFE_CAST(bl_q21_marks AS FLOAT64) AS cp_g12_marks,

        CASE
            WHEN bl_q21 IS NULL OR bl_q21 = '*'
                THEN 'DNA'
            WHEN SAFE_CAST(bl_q21_marks AS FLOAT64) = 0
                THEN 'No Clarity of Career Plan'
            WHEN SAFE_CAST(bl_q21_marks AS FLOAT64) = 0.5
                THEN 'Other'
            WHEN SAFE_CAST(bl_q21_marks AS FLOAT64) = 1
                THEN 'Clarity of Career Plan'
        END AS cp_g12_bucket

    FROM assessment_old
    WHERE batch_grade = 'Grade 12'
),

cp_g12_old AS (
    SELECT
        student_id,

        MAX(IF(record_type = 'Baseline', cp_g12_no, NULL))
            AS bl_cp_g12_no,

        MAX(IF(record_type = 'Baseline', cp_g12_marks, NULL))
            AS bl_CP_G12,

        MAX(IF(record_type = 'Baseline', cp_g12_bucket, NULL))
            AS bl_CP_G12_bucket,

        MAX(IF(record_type = 'Baseline', bl_q21, NULL))
            AS bl_CP_G12_option,

        MAX(IF(record_type = 'Endline', cp_g12_no, NULL))
            AS el_cp_g12_no,

        MAX(IF(record_type = 'Endline', cp_g12_marks, NULL))
            AS el_CP_G12,

        MAX(IF(record_type = 'Endline', cp_g12_bucket, NULL))
            AS el_CP_G12_bucket,

        MAX(IF(record_type = 'Endline', bl_q21, NULL))
            AS el_CP_G12_option

    FROM cp_g12_old_base
    GROUP BY student_id
)

-- =====================================================
-- 9. FINAL OUTPUT
-- =====================================================

SELECT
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

LEFT JOIN sacc_old AS sacc
    ON dcp.student_id = sacc.student_id

LEFT JOIN ct_old AS ct
    ON dcp.student_id = ct.student_id

LEFT JOIN cp_g10_old AS cp10
    ON dcp.student_id = cp10.student_id

LEFT JOIN el_old AS el
    ON dcp.student_id = el.student_id

LEFT JOIN crs_old AS crs
    ON dcp.student_id = crs.student_id

LEFT JOIN cp_g12_old AS cp12
    ON dcp.student_id = cp12.student_id