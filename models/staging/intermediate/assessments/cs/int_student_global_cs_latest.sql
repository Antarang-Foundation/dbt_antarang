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

        SAFE_CAST(q11_marks AS FLOAT64) AS el_marks,
        SAFE_CAST(q15_marks AS FLOAT64) AS crs_marks,

        CASE
            WHEN
                q11_1 IN ('A', 'B')
                OR q11_2 IN ('A', 'B')
                OR q11_3 IN ('A', 'B')
                OR q11_4 IN ('A', 'B')
                OR q11_5 IN ('A', 'B')
                OR q11_6 IN ('A', 'B')
                OR q11_7 IN ('A', 'B')
                OR q11_8 IN ('A', 'B')
                OR q11_9 IN ('A', 'B')
            THEN 0
            ELSE 1
        END AS q11_null,

        CASE
            WHEN
                (q15_1 IS NULL OR q15_1 = '*')
                AND (q15_2 IS NULL OR q15_2 = '*')
                AND (q15_3 IS NULL OR q15_3 = '*')
                AND (q15_4 IS NULL OR q15_4 = '*')
                AND (q15_5 IS NULL OR q15_5 = '*')
                AND (q15_6 IS NULL OR q15_6 = '*')
                AND (q15_7 IS NULL OR q15_7 = '*')
                AND (q15_8 IS NULL OR q15_8 = '*')
                AND (q15_9 IS NULL OR q15_9 = '*')
            THEN 1
            ELSE 0
        END AS q15_null

    FROM {{ ref("int_cs_latest") }}
),

t3 AS (
    SELECT
        t1.*,
        t2.* EXCEPT(el_marks, crs_marks, q11_null, q15_null),

        -- Baseline EL Bucket
        MAX(
            CASE
                WHEN t2.record_type = 'Baseline' THEN
                    CASE
                        WHEN t2.q11_null = 1 AND t2.el_marks = 0 THEN 'DNA'
                        WHEN t2.q11_null = 0 AND t2.el_marks = 0 THEN '0 Experiential Opportunities'
                        WHEN t2.el_marks > 0 AND t2.el_marks < 1.5 THEN '1-2 Experiential Opportunities'
                        WHEN t2.el_marks > 1 AND t2.el_marks < 2.5 THEN '3-4 Experiential Opportunities'
                        WHEN t2.el_marks > 2 THEN '5-7 Experiential Opportunities'
                    END
            END
        ) OVER (
            PARTITION BY t2.assessment_barcode
        ) AS bl_el_bucket,

        -- Endline EL Bucket
        MAX(
            CASE
                WHEN t2.record_type = 'Endline' THEN
                    CASE
                        WHEN t2.q11_null = 1 AND t2.el_marks = 0 THEN 'DNA'
                        WHEN t2.q11_null = 0 AND t2.el_marks = 0 THEN '0 Experiential Opportunities'
                        WHEN t2.el_marks > 0 AND t2.el_marks < 1.5 THEN '1-2 Experiential Opportunities'
                        WHEN t2.el_marks > 1 AND t2.el_marks < 2.5 THEN '3-4 Experiential Opportunities'
                        WHEN t2.el_marks > 2 THEN '5-7 Experiential Opportunities'
                    END
            END
        ) OVER (
            PARTITION BY t2.assessment_barcode
        ) AS el_el_bucket,

        -- Baseline CRS Bucket
        MAX(
            CASE
                WHEN t2.record_type = 'Baseline' THEN
                    CASE
                        WHEN t2.q15_null = 1 AND t2.crs_marks = 0 THEN 'DNA'
                        WHEN t2.q15_null = 0 AND t2.crs_marks = 0 THEN '0 CRS'
                        WHEN t2.crs_marks BETWEEN 1 AND 4 THEN '1-4 CRS'
                        WHEN t2.crs_marks BETWEEN 5 AND 7 THEN '5-7 CRS'
                        WHEN t2.crs_marks > 7 THEN '8-9 CRS'
                    END
            END
        ) OVER (
            PARTITION BY t2.assessment_barcode
        ) AS bl_crs_bucket,

        -- Endline CRS Bucket
        MAX(
            CASE
                WHEN t2.record_type = 'Endline' THEN
                    CASE
                        WHEN t2.q15_null = 1 AND t2.crs_marks = 0 THEN 'DNA'
                        WHEN t2.q15_null = 0 AND t2.crs_marks = 0 THEN '0 CRS'
                        WHEN t2.crs_marks BETWEEN 1 AND 4 THEN '1-4 CRS'
                        WHEN t2.crs_marks BETWEEN 5 AND 7 THEN '5-7 CRS'
                        WHEN t2.crs_marks > 7 THEN '8-9 CRS'
                    END
            END
        ) OVER (
            PARTITION BY t2.assessment_barcode
        ) AS el_crs_bucket

    FROM t1
    FULL OUTER JOIN t2
        ON t1.student_barcode = t2.assessment_barcode
)

SELECT *
FROM t3