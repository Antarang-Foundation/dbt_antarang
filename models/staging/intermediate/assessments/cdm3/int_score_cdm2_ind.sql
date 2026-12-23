with
    base as (select * from {{ ref("int_student_global_cdm2_ind") }}),

    final as (

        select

            *,

            -- ----------------------------------------------------------------
            -- BASELINE TOTAL
            -- ----------------------------------------------------------------
            coalesce(safe_cast(bl_q3_1_marks as int64))
            + coalesce(safe_cast(bl_q3_2_marks as int64))
            + coalesce(safe_cast(bl_q3_3_marks as int64))
            + coalesce(safe_cast(bl_q3_4_marks as int64))
            + coalesce(safe_cast(bl_q3_5_marks as int64))
            + coalesce(safe_cast(bl_q3_6_marks as int64))
            + coalesce(safe_cast(bl_q3_7_marks as int64))
            + coalesce(safe_cast(bl_q3_8_marks as int64))
            + coalesce(safe_cast(bl_q3_9_marks as int64))
            + coalesce(safe_cast(bl_q3_10_marks as int64)) as bl_q3_total_marks,

            -- ----------------------------------------------------------------
            -- ENDLINE TOTAL
            -- ----------------------------------------------------------------
            coalesce(safe_cast(el_q3_1_marks as int64))
            + coalesce(safe_cast(el_q3_2_marks as int64))
            + coalesce(safe_cast(el_q3_3_marks as int64))
            + coalesce(safe_cast(el_q3_4_marks as int64))
            + coalesce(safe_cast(el_q3_5_marks as int64))
            + coalesce(safe_cast(el_q3_6_marks as int64))
            + coalesce(safe_cast(el_q3_7_marks as int64))
            + coalesce(safe_cast(el_q3_8_marks as int64))
            + coalesce(safe_cast(el_q3_9_marks as int64))
            + coalesce(safe_cast(el_q3_10_marks as int64)) as el_q3_total_marks

        from base

    )

select

    final.*,

    -- ----------------------------------------------------------------
    -- BASELINE BUCKET
    -- ----------------------------------------------------------------
    case
        when bl_q3_total_marks is null
        then 'DNA'

        when bl_q3_total_marks < 10
        then '0-2 Career Tracks'

        when bl_q3_total_marks < 20
        then '2-4 Career Tracks'

        when bl_q3_total_marks < 30
        then '4-6 Career Tracks'

        when bl_q3_total_marks < 40
        then '6-8 Career Tracks'

        when bl_q3_total_marks <= 50
        then '8-10 Career Tracks'

        else 'DNA'
    end as bl_q3_bucket,
    -- ----------------------------------------------------------------
    -- ENDLINE BUCKET
    -- ----------------------------------------------------------------
    case
        when el_q3_total_marks is null
        then 'DNA'

        when el_q3_total_marks >= 0 and el_q3_total_marks < 10
        then '0-2 Career Tracks'

        when el_q3_total_marks >= 10 and el_q3_total_marks < 20
        then '2-4 Career Tracks'

        when el_q3_total_marks >= 20 and el_q3_total_marks < 30
        then '4-6 Career Tracks'

        when el_q3_total_marks >= 30 and el_q3_total_marks < 40
        then '6-8 Career Tracks'

        when el_q3_total_marks >= 40 and el_q3_total_marks <= 50
        then '8-10 Career Tracks'

        else 'DNA'
    end as el_q3_bucket,

    -- ----------------------------------------------------------------
    -- TOTAL IMPROVEMENT
    -- ----------------------------------------------------------------
    (el_q3_total_marks - bl_q3_total_marks) as bl_el_q3_total_marks,

    case
        when (el_q3_total_marks - bl_q3_total_marks) > 0
        then 'Improvement'

        when (el_q3_total_marks - bl_q3_total_marks) < 0
        then 'Area for Growth'

        when (el_q3_total_marks - bl_q3_total_marks) = 0
        then 'No Change'

        else 'DNA'
    end as bl_el_q3_status,

    -- ----------------------------------------------------------------
    -- TYPE OF ASSESSMENT FILLED
    -- ----------------------------------------------------------------
    case
        when bl_ca2_no is not null and el_ca2_no is not null
        then 'Both'

        when bl_ca2_no is not null
        then 'Baseline'

        when el_ca2_no is not null
        then 'Endline'

        else 'DNA'
    end as type_of_assessment_filled,

    -- ----------------------------------------------------------------
    -- QUESTION LEVEL IMPROVEMENT
    -- ----------------------------------------------------------------
    safe_cast(el_q3_1_marks as int64) - safe_cast(bl_q3_1_marks as int64) as bl_el_q3_1,

    safe_cast(el_q3_2_marks as int64) - safe_cast(bl_q3_2_marks as int64) as bl_el_q3_2,

    safe_cast(el_q3_3_marks as int64) - safe_cast(bl_q3_3_marks as int64) as bl_el_q3_3,

    safe_cast(el_q3_4_marks as int64) - safe_cast(bl_q3_4_marks as int64) as bl_el_q3_4,

    safe_cast(el_q3_5_marks as int64) - safe_cast(bl_q3_5_marks as int64) as bl_el_q3_5,

    safe_cast(el_q3_6_marks as int64) - safe_cast(bl_q3_6_marks as int64) as bl_el_q3_6,

    safe_cast(el_q3_7_marks as int64) - safe_cast(bl_q3_7_marks as int64) as bl_el_q3_7,

    safe_cast(el_q3_8_marks as int64) - safe_cast(bl_q3_8_marks as int64) as bl_el_q3_8,

    safe_cast(el_q3_9_marks as int64) - safe_cast(bl_q3_9_marks as int64) as bl_el_q3_9,

    safe_cast(el_q3_10_marks as int64)
    - safe_cast(bl_q3_10_marks as int64) as bl_el_q3_10

from final
