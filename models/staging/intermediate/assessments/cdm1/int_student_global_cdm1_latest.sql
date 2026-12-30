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

        CASE
            WHEN (
                q4_1 IS NULL
                OR CONTAINS_SUBSTR(q4_1, 'Not Sure')
            )
            AND (
                q4_2 IS NULL
                OR CONTAINS_SUBSTR(q4_2, 'Not Sure')
            )
            THEN 1
            ELSE 0
        END AS q4_null,

        SAFE_CAST(q4_marks AS FLOAT64) AS sacc_marks

    FROM {{ ref("int_cdm1_latest") }}
),

t3 AS (
    SELECT
        t1.*,
        t2.* EXCEPT(q4_null, sacc_marks),

        MAX(
            CASE
                WHEN t2.record_type = 'Baseline' THEN
                    CASE
                        WHEN t2.q4_null = 1 AND t2.sacc_marks = 0 THEN 'DNA'
                        WHEN t2.q4_null = 0 AND t2.sacc_marks = 0 THEN '0 Self Aware Choice'
                        WHEN t2.sacc_marks = 1 THEN 'Not Applicable'
                        WHEN t2.sacc_marks >= 2 AND t2.sacc_marks < 4 THEN '1 SelfAware Career Choice'
                        WHEN t2.sacc_marks = 4 THEN '2 SelfAware Career Choices'
                    END
            END
        ) OVER (
            PARTITION BY t2.assessment_barcode
        ) AS bl_sacc_bucket,

        MAX(
            CASE
                WHEN t2.record_type = 'Endline' THEN
                    CASE
                        WHEN t2.q4_null = 1 AND t2.sacc_marks = 0 THEN 'DNA'
                        WHEN t2.q4_null = 0 AND t2.sacc_marks = 0 THEN '0 Self Aware Choice'
                        WHEN t2.sacc_marks = 1 THEN 'Not Applicable'
                        WHEN t2.sacc_marks >= 2 AND t2.sacc_marks < 4 THEN '1 SelfAware Career Choice'
                        WHEN t2.sacc_marks = 4 THEN '2 SelfAware Career Choices'
                    END
            END
        ) OVER (
            PARTITION BY t2.assessment_barcode
        ) AS el_sacc_bucket

    FROM t1
    FULL OUTER JOIN t2
        ON t1.student_barcode = t2.assessment_barcode
)

SELECT *
FROM t3