WITH

t1 AS (
    SELECT
        student_id,
        student_barcode,
        student_grade,
        gender,
        caste,
        student_batch_id,
        batch_id,
        batch_no,
        batch_academic_year,
        batch_grade,
        batch_language,
        batch_facilitator_id,
        batch_school_id,
        facilitator_id,
        facilitator_name,
        facilitator_email,
        school_id,
        school_name,
        school_academic_year,
        school_language,
        school_taluka,
        school_ward,
        school_district,
        school_state,
        school_partner,
        school_area,
        batch_donor_id,
        donor_id,
        batch_donor
    FROM {{ ref("int_student_global") }}
),

t2 AS (
    SELECT
        *,
        SAFE_CAST(q6_total_marks AS FLOAT64) AS ct_marks,

        CASE
            WHEN
                q6_9_marks IS NULL
                AND (q6_10 IS NULL OR TRIM(CAST(q6_10 AS STRING)) IN ('', '*'))
                AND q6_10_marks IS NULL
                AND (q6_11 IS NULL OR TRIM(CAST(q6_11 AS STRING)) IN ('', '*'))
                AND q6_11_marks IS NULL
                AND (q6_12 IS NULL OR TRIM(CAST(q6_12 AS STRING)) IN ('', '*'))
                AND q6_12_marks IS NULL
                AND (q6_13 IS NULL OR TRIM(CAST(q6_13 AS STRING)) IN ('', '*'))
                AND q6_13_marks IS NULL
            THEN 1
            ELSE 0
        END AS q6_null

    FROM {{ ref("int_cdm2_latest") }}
),

t3 AS (
    SELECT
        t1.*,
        t2.* EXCEPT(ct_marks, q6_null),

        MAX(
            CASE
                WHEN t2.record_type = 'Baseline' THEN
                    CASE
                        WHEN t2.q6_null = 1 AND t2.ct_marks >= 0 AND t2.ct_marks < 3
                            THEN 'DNA'
                        WHEN t2.ct_marks >= 0 AND t2.ct_marks < 3
                            THEN '0-2 Career Tracks'
                        WHEN t2.ct_marks >= 3 AND t2.ct_marks < 5
                            THEN '3-4 Career Tracks'
                        WHEN t2.ct_marks >= 5 AND t2.ct_marks < 8
                            THEN '5-7 Career Tracks'
                        WHEN t2.ct_marks >= 8 AND t2.ct_marks < 11
                            THEN '8-10 Career Tracks'
                        WHEN t2.ct_marks > 10
                            THEN 'More than 10 Career Tracks'
                    END
            END
        ) OVER (
            PARTITION BY t2.assessment_barcode
        ) AS bl_ct_bucket,

        MAX(
            CASE
                WHEN t2.record_type = 'Endline' THEN
                    CASE
                        WHEN t2.q6_null = 1 AND t2.ct_marks >= 0 AND t2.ct_marks < 3
                            THEN 'DNA'
                        WHEN t2.ct_marks >= 0 AND t2.ct_marks < 3
                            THEN '0-2 Career Tracks'
                        WHEN t2.ct_marks >= 3 AND t2.ct_marks < 5
                            THEN '3-4 Career Tracks'
                        WHEN t2.ct_marks >= 5 AND t2.ct_marks < 8
                            THEN '5-7 Career Tracks'
                        WHEN t2.ct_marks >= 8 AND t2.ct_marks < 11
                            THEN '8-10 Career Tracks'
                        WHEN t2.ct_marks > 10
                            THEN 'More than 10 Career Tracks'
                    END
            END
        ) OVER (
            PARTITION BY t2.assessment_barcode
        ) AS el_ct_bucket

    FROM t1
    FULL OUTER JOIN t2
        ON t1.student_barcode = t2.assessment_barcode
)

SELECT *
FROM t3