
WITH source AS (

    SELECT
        school_state,
        school_district,
        school_taluka,
        school_ward,
        school_partner,
        batch_academic_year,
        first_barcode,
        student_barcode,
        g9_barcode,
        g10_barcode,
        g11_barcode,
        g12_barcode,
        student_name,
        gender,
        birth_year,
        school_name,
        batch_no,
        batch_grade,
        facilitator_name,
        facilitator_email,
        g9_whatsapp_no,
        g10_whatsapp_no,
        g11_whatsapp_no,
        g12_whatsapp_no

    FROM {{ ref("dev_int_global_dcp") }}

),

latest_year AS (

    SELECT
        MAX(SAFE_CAST(batch_academic_year AS INT64)) AS academic_year
    FROM source

),

latest_facilitator_by_school AS (

    SELECT
        school_name,
        facilitator_name AS latest_facilitator_name,
        facilitator_email AS latest_facilitator_email

    FROM source

    WHERE facilitator_name IS NOT NULL
       OR facilitator_email IS NOT NULL

    QUALIFY
        ROW_NUMBER() OVER (
            PARTITION BY school_name
            ORDER BY
                SAFE_CAST(batch_academic_year AS INT64) DESC,
                SAFE_CAST(batch_no AS INT64) DESC
        ) = 1

),

mapping AS (

    SELECT
        s.*,

        CASE
            WHEN batch_grade = 'Grade 9' THEN 'Grade 10'
            WHEN batch_grade = 'Grade 10' THEN 'Grade 11'
            WHEN batch_grade = 'Grade 11' THEN 'Grade 12'
            WHEN batch_grade = 'Grade 12' THEN 'Passed Grade 12'
        END AS current_grade,

        CASE
            WHEN
                first_barcode != student_barcode
                OR (g9_barcode IS NOT NULL AND g9_barcode != student_barcode)
                OR (g10_barcode IS NOT NULL AND g10_barcode != student_barcode)
                OR (g11_barcode IS NOT NULL AND g11_barcode != student_barcode)
                OR (g12_barcode IS NOT NULL AND g12_barcode != student_barcode)
            THEN 'Linked'
            ELSE 'Not Linked'
        END AS linking_status

    FROM source s

),

student_barcodes AS (

    SELECT
        m.*,

        COALESCE(
            CAST(first_barcode AS STRING),
            CAST(student_barcode AS STRING)
        ) AS student_key

    FROM mapping m

),

pre_batch_candidates AS (

    SELECT
        curr.student_key,
        previous.batch_no AS pre_batch_no,
        SAFE_CAST(previous.batch_academic_year AS INT64)
            AS pre_batch_academic_year

    FROM student_barcodes curr

    JOIN student_barcodes previous
        ON curr.student_key = previous.student_key
        AND SAFE_CAST(previous.batch_academic_year AS INT64)
            < SAFE_CAST(curr.batch_academic_year AS INT64)
        AND previous.batch_no IS NOT NULL

    QUALIFY
        ROW_NUMBER() OVER (
            PARTITION BY curr.student_key, curr.batch_academic_year
            ORDER BY SAFE_CAST(previous.batch_academic_year AS INT64) DESC
        ) = 1

),

latest_student_batch AS (

    SELECT
        s.student_key,
        s.batch_no AS current_batch_no,
        s.linking_status AS current_linking_status

    FROM student_barcodes s

    CROSS JOIN latest_year y

    WHERE SAFE_CAST(s.batch_academic_year AS INT64) = y.academic_year

    QUALIFY
        ROW_NUMBER() OVER (
            PARTITION BY s.student_key
            ORDER BY s.batch_no DESC
        ) = 1

),

latest_student_whatsapp AS (

    SELECT
        student_key,

        COALESCE(
            g12_whatsapp_no,
            g11_whatsapp_no,
            g10_whatsapp_no,
            g9_whatsapp_no
        ) AS latest_whatsapp_no

    FROM student_barcodes

    QUALIFY
        ROW_NUMBER() OVER (
            PARTITION BY student_key
            ORDER BY SAFE_CAST(batch_academic_year AS INT64) DESC
        ) = 1

),

final AS (

    SELECT
        s.school_state,
        s.school_district,
        s.school_taluka,
        s.school_ward,
        s.school_partner,
        s.batch_academic_year,
        s.first_barcode,
        s.student_barcode,
        s.g9_barcode,
        s.g10_barcode,
        s.g11_barcode,
        s.g12_barcode,
        s.student_name,
        s.gender,
        s.birth_year,
        s.school_name,
        s.batch_no,
        s.batch_grade,
        s.facilitator_name,
        s.facilitator_email,

        w.latest_whatsapp_no,

        s.current_grade,
        s.linking_status,

        COALESCE(p.pre_batch_no, s.batch_no) AS pre_batch_no,

        CASE
            WHEN l.current_linking_status = 'Linked' THEN 'Linked'
            ELSE 'Unlinked'
        END AS uid_status,

        CASE
            WHEN l.current_linking_status = 'Linked'
            THEN l.current_batch_no
            ELSE NULL
        END AS current_batch_no,

        lf.latest_facilitator_name,
        lf.latest_facilitator_email

    FROM student_barcodes s

    LEFT JOIN pre_batch_candidates p
        ON s.student_key = p.student_key
        AND SAFE_CAST(s.batch_academic_year AS INT64)
            = p.pre_batch_academic_year + 1

    LEFT JOIN latest_student_batch l
        ON s.student_key = l.student_key

    LEFT JOIN latest_student_whatsapp w
        ON s.student_key = w.student_key

    LEFT JOIN latest_facilitator_by_school lf
        ON s.school_name = lf.school_name

)

SELECT *
FROM final

-- WHERE batch_no = '35480'
--where school_name = 'Govt. High School, Keri'
--where batch_academic_year = 2026

-- ORDER BY batch_academic_year
