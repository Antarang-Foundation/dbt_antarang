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
        *

    FROM {{ ref("int_cp_latest") }}
),

t3 AS (
    SELECT
        t1.*,
        t2.*,

        MAX(
            CASE
                WHEN t2.record_type = 'Baseline'
                THEN t2.q8_bucket
            END
        ) OVER (
            PARTITION BY t2.assessment_barcode
        ) AS bl_cp_g10_bucket,

        MAX(
            CASE
                WHEN t2.record_type = 'Endline'
                THEN t2.q8_bucket
            END
        ) OVER (
            PARTITION BY t2.assessment_barcode
        ) AS el_cp_g10_bucket

    FROM t1
    FULL OUTER JOIN t2
        ON t1.student_barcode = t2.assessment_barcode
)

SELECT *
FROM t3