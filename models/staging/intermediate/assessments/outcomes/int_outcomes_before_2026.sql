with

    -- =====================================================
    -- 1. GLOBAL STUDENT DETAILS
    -- =====================================================
    dcp as (
        select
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

        from {{ ref("int_student_global") }}
        where safe_cast(batch_academic_year as int64) between 2023 and 2025
    ),

    -- =====================================================
    -- 2. OLD ASSESSMENT SOURCE
    -- =====================================================
    assessment_old as (
        select *
        from {{ ref("int_student_global_assessment") }}
        where safe_cast(batch_academic_year as int64) between 2023 and 2025
    ),

    -- =====================================================
    -- 3. SACC - GRADE 11
    -- =====================================================
    -- =====================================================
    -- 3. SACC - GRADE 11
    -- =====================================================
    sacc_old_base as (
        select
            student_id,
            safe_cast(batch_academic_year as int64) as batch_academic_year,
            cdm1_no as sacc_no,
            record_type,

            q4_1,
            q4_2,
            safe_cast(q4_marks as float64) as sacc_marks,

            case
                when
                    (q4_1 is null or contains_substr(q4_1, 'Not Sure'))
                    and (q4_2 is null or contains_substr(q4_2, 'Not Sure'))
                then 1
                else 0
            end as q4_null

        from {{ ref("int_student_global_cdm1_latest") }}
        where safe_cast(batch_academic_year as int64) between 2023 and 2025
    ),

    sacc_old as (
        select
            student_id,
            batch_academic_year,

            max(
                if(
                    record_type = 'Baseline',
                    nullif(trim(cast(sacc_no as string)), ''),
                    null
                )
            ) as bl_sacc_no,

            max(if(record_type = 'Baseline', sacc_marks, null)) as bl_sacc_marks,

            max(
                case
                    when record_type = 'Baseline'
                    then
                        case
                            when q4_null = 1 and sacc_marks = 0
                            then 'DNA'
                            when q4_null = 0 and sacc_marks = 0
                            then '0 Self Aware Choice'
                            when sacc_marks = 1
                            then 'Not Applicable'
                            when sacc_marks >= 2 and sacc_marks < 4
                            then '1 SelfAware Career Choice'
                            when sacc_marks = 4
                            then '2 SelfAware Career Choices'
                        end
                end
            ) as bl_sacc_bucket,

            max(
                if(
                    record_type = 'Endline',
                    nullif(trim(cast(sacc_no as string)), ''),
                    null
                )
            ) as el_sacc_no,

            max(if(record_type = 'Endline', sacc_marks, null)) as el_sacc_marks,

            max(
                case
                    when record_type = 'Endline'
                    then
                        case
                            when q4_null = 1 and sacc_marks = 0
                            then 'DNA'
                            when q4_null = 0 and sacc_marks = 0
                            then '0 Self Aware Choice'
                            when sacc_marks = 1
                            then 'Not Applicable'
                            when sacc_marks >= 2 and sacc_marks < 4
                            then '1 SelfAware Career Choice'
                            when sacc_marks = 4
                            then '2 SelfAware Career Choices'
                        end
                end
            ) as el_sacc_bucket

        from sacc_old_base
        group by student_id, batch_academic_year
    ),

    -- =====================================================
    -- 4. CT - GRADE 9
    -- =====================================================
    ct_old_base as (
        select
            student_id,
            safe_cast(batch_academic_year as int64) as batch_academic_year,
            cdm2_no as ct_no,
            record_type,

            safe_cast(q6_total_marks as float64) as ct_marks,

            case
                when
                    q6_9_marks is null
                    and (q6_10 is null or trim(cast(q6_10 as string)) in ('', '*'))
                    and q6_10_marks is null
                    and (q6_11 is null or trim(cast(q6_11 as string)) in ('', '*'))
                    and q6_11_marks is null
                    and (q6_12 is null or trim(cast(q6_12 as string)) in ('', '*'))
                    and q6_12_marks is null
                    and (q6_13 is null or trim(cast(q6_13 as string)) in ('', '*'))
                    and q6_13_marks is null
                then 1
                else 0
            end as q6_null

        from {{ ref("int_student_global_cdm2_latest") }}
        where safe_cast(batch_academic_year as int64) between 2023 and 2025
    ),

    ct_old as (
        select
            student_id,
            batch_academic_year,

            max(
                if(
                    record_type = 'Baseline',
                    nullif(trim(cast(ct_no as string)), ''),
                    null
                )
            ) as bl_ct_no,

            max(if(record_type = 'Baseline', ct_marks, null)) as bl_ct_marks,

            max(
                case
                    when record_type = 'Baseline'
                    then
                        case
                            when q6_null = 1 and ct_marks >= 0 and ct_marks < 3
                            then 'DNA'
                            when ct_marks >= 0 and ct_marks < 3
                            then '0-2 Career Tracks'
                            when ct_marks >= 3 and ct_marks < 5
                            then '3-4 Career Tracks'
                            when ct_marks >= 5 and ct_marks < 8
                            then '5-7 Career Tracks'
                            when ct_marks >= 8 and ct_marks < 11
                            then '8-10 Career Tracks'
                            when ct_marks > 10
                            then 'More than 10 Career Tracks'
                        end
                end
            ) as bl_ct_bucket,

            max(
                if(
                    record_type = 'Endline',
                    nullif(trim(cast(ct_no as string)), ''),
                    null
                )
            ) as el_ct_no,

            max(if(record_type = 'Endline', ct_marks, null)) as el_ct_marks,

            max(
                case
                    when record_type = 'Endline'
                    then
                        case
                            when q6_null = 1 and ct_marks >= 0 and ct_marks < 3
                            then 'DNA'
                            when ct_marks >= 0 and ct_marks < 3
                            then '0-2 Career Tracks'
                            when ct_marks >= 3 and ct_marks < 5
                            then '3-4 Career Tracks'
                            when ct_marks >= 5 and ct_marks < 8
                            then '5-7 Career Tracks'
                            when ct_marks >= 8 and ct_marks < 11
                            then '8-10 Career Tracks'
                            when ct_marks > 10
                            then 'More than 10 Career Tracks'
                        end
                end
            ) as el_ct_bucket

        from ct_old_base
        group by student_id, batch_academic_year
    ),

    -- =====================================================
    -- 5. CP G10 - GRADE 10
    -- =====================================================
    -- =====================================================
    -- 5. CP G10 - GRADE 10
    -- =====================================================
    cp_g10_old_base as (
        select
            student_id,
            safe_cast(batch_academic_year as int64) as batch_academic_year,

            cp_no,
            record_type,

            safe_cast(cp_total_marks as float64) as cp_total_marks,
            q8_bucket,

            -- Baseline option
            case
                when q10 = 'A'
                then 'Class 11/12: Arts'
                when q10 = 'B'
                then 'Class 11/12: Science'
                when q10 = 'C'
                then 'Class 11/12: Commerce'
                when q10 = 'D'
                then 'Diploma'
                when q10 = 'E'
                then 'Apprenticeship'
                when q10 = 'F'
                then 'Vocational Certificate Course'
                when q10 = 'G'
                then 'Work'
                when q10 = 'H'
                then 'I do not know'
                when q10 = 'I'
                then 'Nothing'
                when q10 = 'J'
                then 'I will not be completing 10th'
                when q10 = 'K'
                then 'Other'
                else 'DNA'
            end as q10_options

        from {{ ref("int_student_global_cp_latest") }}
        where safe_cast(batch_academic_year as int64) between 2023 and 2025
    ),

    cp_g10_old as (
        select
            student_id,
            batch_academic_year,

            -- Baseline
            max(
                if(
                    record_type = 'Baseline',
                    nullif(trim(cast(cp_no as string)), ''),
                    null
                )
            ) as bl_cp_g10_no,

            max(if(record_type = 'Baseline', cp_total_marks, null)) as bl_cp_g10,

            max(if(record_type = 'Baseline', q8_bucket, null)) as bl_cp_g10_bucket,

            max(if(record_type = 'Baseline', q10_options, null)) as bl_cp_g10_option,

            -- Endline
            -- Endline
            max(
                if(
                    record_type = 'Endline',
                    nullif(trim(cast(cp_no as string)), ''),
                    null
                )
            ) as el_cp_g10_no,

            max(if(record_type = 'Endline', cp_total_marks, null)) as el_cp_g10,

            max(if(record_type = 'Endline', q8_bucket, null)) as el_cp_g10_bucket,

            max(if(record_type = 'Endline', q10_options, null)) as el_cp_g10_option

        from cp_g10_old_base
        group by student_id, batch_academic_year
    ),
    -- =====================================================
    -- 6. EL - GRADE 11
    -- =====================================================
    el_old_base as (
        select
            student_id,
            safe_cast(batch_academic_year as int64) as batch_academic_year,
            el_cs_no,
            record_type,
            safe_cast(bl_q11_marks as float64) as q11_marks,

            case
                when
                    bl_q11_1 in ('A', 'B')
                    or bl_q11_2 in ('A', 'B')
                    or bl_q11_3 in ('A', 'B')
                    or bl_q11_4 in ('A', 'B')
                    or bl_q11_5 in ('A', 'B')
                    or bl_q11_6 in ('A', 'B')
                    or bl_q11_7 in ('A', 'B')
                    or bl_q11_8 in ('A', 'B')
                    or bl_q11_9 in ('A', 'B')
                then 0
                else 1
            end as q11_null

        from assessment_old
    ),

    el_old as (
        select
            student_id,
            batch_academic_year,

            max(nullif(trim(cast(el_cs_no as string)), '')) as bl_el_no,

            -- Baseline marks: Baseline only
            max(if(record_type = 'Baseline', q11_marks, null)) as bl_el,

            max(
                case
                    when record_type = 'Baseline'
                    then
                        case
                            when q11_null = 1 and q11_marks = 0
                            then 'DNA'
                            when q11_null = 0 and q11_marks = 0
                            then '0 Experiential Opportunities'
                            when q11_marks > 0 and q11_marks < 1.5
                            then '1-2 Experiential Opportunities'
                            when q11_marks > 1 and q11_marks < 2.5
                            then '3-4 Experiential Opportunities'
                            when q11_marks > 2
                            then '5-7 Experiential Opportunities'
                        end
                end
            ) as bl_el_bucket,

            max(nullif(trim(cast(el_cs_no as string)), '')) as el_el_no,

            max(if(record_type = 'Endline', q11_marks, null)) as el_el,

            max(
                case
                    when record_type = 'Endline'
                    then
                        case
                            when q11_null = 1 and q11_marks = 0
                            then 'DNA'
                            when q11_null = 0 and q11_marks = 0
                            then '0 Experiential Opportunities'
                            when q11_marks > 0 and q11_marks < 1.5
                            then '1-2 Experiential Opportunities'
                            when q11_marks > 1 and q11_marks < 2.5
                            then '3-4 Experiential Opportunities'
                            when q11_marks > 2
                            then '5-7 Experiential Opportunities'
                        end
                end
            ) as el_el_bucket

        from el_old_base
        group by student_id, batch_academic_year
    ),

    -- =====================================================
    -- 7. CRS - GRADE 11
    -- =====================================================
    crs_old_base as (
        select
            student_id,
            safe_cast(batch_academic_year as int64) as batch_academic_year,
            bl_cs_no,
            el_cs_no,
            record_type,
            safe_cast(bl_q15_marks as float64) as q15_marks,

            case
                when
                    (bl_q15_1 is null or bl_q15_1 = '*')
                    and (bl_q15_2 is null or bl_q15_2 = '*')
                    and (bl_q15_3 is null or bl_q15_3 = '*')
                    and (bl_q15_4 is null or bl_q15_4 = '*')
                    and (bl_q15_5 is null or bl_q15_5 = '*')
                    and (bl_q15_6 is null or bl_q15_6 = '*')
                    and (bl_q15_7 is null or bl_q15_7 = '*')
                    and (bl_q15_8 is null or bl_q15_8 = '*')
                    and (bl_q15_9 is null or bl_q15_9 = '*')
                then 1
                else 0
            end as q15_null

        from assessment_old
    ),

    crs_old as (
        select
            student_id,
            batch_academic_year,

            max(nullif(trim(cast(bl_cs_no as string)), '')) as bl_crs_no,

            max(if(record_type = 'Baseline', q15_marks, null)) as bl_crs,

            max(
                case
                    when record_type = 'Baseline'
                    then
                        case
                            when q15_null = 1 and q15_marks = 0
                            then 'DNA'
                            when q15_null = 0 and q15_marks = 0
                            then '0 CRS'
                            when q15_marks between 1 and 4
                            then '1-4 CRS'
                            when q15_marks between 5 and 7
                            then '5-7 CRS'
                            when q15_marks > 7
                            then '8-9 CRS'
                        end
                end
            ) as bl_crs_bucket,

            max(nullif(trim(cast(el_cs_no as string)), '')) as el_crs_no,

            max(if(record_type = 'Endline', q15_marks, null)) as el_crs,

            max(
                case
                    when record_type = 'Endline'
                    then
                        case
                            when q15_null = 1 and q15_marks = 0
                            then 'DNA'
                            when q15_null = 0 and q15_marks = 0
                            then '0 CRS'
                            when q15_marks between 1 and 4
                            then '1-4 CRS'
                            when q15_marks between 5 and 7
                            then '5-7 CRS'
                            when q15_marks > 7
                            then '8-9 CRS'
                        end
                end
            ) as el_crs_bucket

        from crs_old_base
        group by student_id, batch_academic_year
    ),

    -- =====================================================
    -- 8. CP G12 - GRADE 12
    -- =====================================================
    -- =====================================================
    -- 8. CP G12 - GRADE 12
    -- =====================================================
    cp_g12_old_base as (
        select
            student_id,
            safe_cast(batch_academic_year as int64) as batch_academic_year,

            cp_no,
            record_type,

            safe_cast(cp_total_marks as float64) as cp_g12_marks,
            q8_bucket,

            case
                when q10 = 'A'
                then 'Class 11/12: Arts'
                when q10 = 'B'
                then 'Class 11/12: Science'
                when q10 = 'C'
                then 'Class 11/12: Commerce'
                when q10 = 'D'
                then 'Diploma'
                when q10 = 'E'
                then 'Apprenticeship'
                when q10 = 'F'
                then 'Vocational Certificate Course'
                when q10 = 'G'
                then 'Work'
                when q10 = 'H'
                then 'I do not know'
                when q10 = 'I'
                then 'Nothing'
                when q10 = 'J'
                then 'I will not be completing 10th'
                when q10 = 'K'
                then 'Other'
                else 'DNA'
            end as q10_options

        from {{ ref("int_student_global_cp_latest") }}
        where safe_cast(batch_academic_year as int64) between 2023 and 2025
    ),

    cp_g12_old as (
        select
            student_id,
            batch_academic_year,

            -- Baseline
            max(
                if(
                    record_type = 'Baseline',
                    nullif(trim(cast(cp_no as string)), ''),
                    null
                )
            ) as bl_cp_g12_no,

            max(if(record_type = 'Baseline', cp_g12_marks, null)) as bl_cp_g12,

            max(if(record_type = 'Baseline', q8_bucket, null)) as bl_cp_g12_bucket,

            max(if(record_type = 'Baseline', q10_options, null)) as bl_cp_g12_option,

            -- Endline
            -- Endline
            max(
                if(
                    record_type = 'Endline',
                    nullif(trim(cast(cp_no as string)), ''),
                    null
                )
            ) as el_cp_g12_no,

            max(if(record_type = 'Endline', cp_g12_marks, null)) as el_cp_g12,

            max(if(record_type = 'Endline', q8_bucket, null)) as el_cp_g12_bucket,

            max(if(record_type = 'Endline', q10_options, null)) as el_cp_g12_option

        from cp_g12_old_base
        group by student_id, batch_academic_year
    ),
    -- =====================================================
    -- 9. FINAL OUTPUT
    -- =====================================================
    final_final as (
        select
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
            sacc.bl_sacc_marks,
            sacc.bl_sacc_bucket,
            sacc.el_sacc_no,
            sacc.el_sacc_marks,
            sacc.el_sacc_bucket,

            -- CT
            ct.bl_ct_no,
            ct.bl_ct_marks,
            ct.bl_ct_bucket,
            ct.el_ct_no,
            ct.el_ct_marks,
            ct.el_ct_bucket,

            -- CP G10
            cp10.bl_cp_g10_no,
            cp10.bl_cp_g10,
            cp10.bl_cp_g10_bucket,
            cp10.bl_cp_g10_option,
            cp10.el_cp_g10_no,
            cp10.el_cp_g10,
            cp10.el_cp_g10_bucket,
            cp10.el_cp_g10_option,

            -- EL
            el.bl_el_no,
            el.bl_el,
            el.bl_el_bucket,
            el.el_el_no,
            el.el_el,
            el.el_el_bucket,

            -- CRS
            crs.bl_crs_no,
            crs.bl_crs,
            crs.bl_crs_bucket,
            crs.el_crs_no,
            crs.el_crs,
            crs.el_crs_bucket,

            -- CP G12
            cp12.bl_cp_g12_no,
            cp12.bl_cp_g12,
            cp12.bl_cp_g12_bucket,
            cp12.bl_cp_g12_option,
            cp12.el_cp_g12_no,
            cp12.el_cp_g12,
            cp12.el_cp_g12_bucket,
            cp12.el_cp_g12_option

        from dcp

        left join
            sacc_old as sacc
            on dcp.student_id = sacc.student_id
            and safe_cast(dcp.batch_academic_year as int64) = sacc.batch_academic_year

        left join
            ct_old as ct
            on dcp.student_id = ct.student_id
            and safe_cast(dcp.batch_academic_year as int64) = ct.batch_academic_year

        left join
            cp_g10_old as cp10
            on dcp.student_id = cp10.student_id
            and safe_cast(dcp.batch_academic_year as int64) = cp10.batch_academic_year

        left join
            el_old as el
            on dcp.student_id = el.student_id
            and safe_cast(dcp.batch_academic_year as int64) = el.batch_academic_year

        left join
            crs_old as crs
            on dcp.student_id = crs.student_id
            and safe_cast(dcp.batch_academic_year as int64) = crs.batch_academic_year

        left join
            cp_g12_old as cp12
            on dcp.student_id = cp12.student_id
            and safe_cast(dcp.batch_academic_year as int64) = cp12.batch_academic_year
    )

select *
from final_final