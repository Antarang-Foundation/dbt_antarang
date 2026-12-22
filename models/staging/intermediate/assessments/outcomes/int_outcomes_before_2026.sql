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
    sacc_old_base as (
        select
            student_id,
            safe_cast(batch_academic_year as int64) as batch_academic_year,
            bl_cdm1_no as bl_sacc_no,
            el_cdm1_no as el_sacc_no,
            record_type,
            bl_q4_1,
            bl_q4_2,
            safe_cast(bl_q4_marks as float64) as bl_sacc_marks,
            safe_cast(el_q4_marks as float64) as el_sacc_marks,

            case
                when
                    (bl_q4_1 is null or contains_substr(bl_q4_1, 'Not Sure'))
                    and (bl_q4_2 is null or contains_substr(bl_q4_2, 'Not Sure'))
                then 1
                else 0
            end as q4_null

        from assessment_old
    ),

    sacc_old as (
        select
            student_id,
            batch_academic_year,

            max(nullif(trim(cast(bl_sacc_no as string)), '')) as bl_sacc_no,

            max(if(record_type = 'Baseline', bl_sacc_marks, null)) as bl_sacc_marks,

            max(
                case
                    when record_type = 'Baseline'
                    then
                        case
                            when q4_null = 1 and bl_sacc_marks = 0
                            then 'DNA'
                            when q4_null = 0 and bl_sacc_marks = 0
                            then '0 Self Aware Choice'
                            when bl_sacc_marks = 1
                            then 'Not Applicable'
                            when bl_sacc_marks >= 2 and bl_sacc_marks < 4
                            then '1 SelfAware Career Choice'
                            when bl_sacc_marks = 4
                            then '2 SelfAware Career Choices'
                        end
                end
            ) as bl_sacc_bucket,

            -- Endline SACC number (corrected)
            max(nullif(trim(cast(el_sacc_no as string)), '')) as el_sacc_no,

            max(if(record_type = 'Endline', el_sacc_marks, null)) as el_sacc_marks,

            max(
                case
                    when record_type = 'Endline'
                    then
                        case
                            when q4_null = 1 and el_sacc_marks = 0
                            then 'DNA'
                            when q4_null = 0 and el_sacc_marks = 0
                            then '0 Self Aware Choice'
                            when el_sacc_marks = 1
                            then 'Not Applicable'
                            when el_sacc_marks >= 2 and el_sacc_marks < 4
                            then '1 SelfAware Career Choice'
                            when el_sacc_marks = 4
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
            bl_cdm2_no as bl_ct_no,
            el_cdm2_no as el_ct_no,
            record_type,
            safe_cast(bl_q6_total_marks as float64) as bl_ct_marks,
            safe_cast(el_q6_total_marks as float64) as el_ct_marks,

            case
                when
                    bl_q6_1 is null
                    and bl_q6_2 is null
                    and bl_q6_3 is null
                    and bl_q6_4 is null
                    and bl_q6_5 is null
                    and bl_q6_6 is null
                    and bl_q6_7 is null
                    and bl_q6_8 is null
                    and bl_q6_9 is null
                    and bl_q6_10 is null
                    and bl_q6_11 is null
                    and bl_q6_12 is null
                then 1
                else 0
            end as q6_null

        from assessment_old
    ),

    ct_old as (
        select
            student_id,
            batch_academic_year,

            max(nullif(trim(cast(bl_ct_no as string)), '')) as bl_ct_no,

            max(if(record_type = 'Baseline', bl_ct_marks, null)) as bl_ct_marks,

            max(
                case
                    when record_type = 'Baseline'
                    then
                        case
                            when q6_null = 1 and bl_ct_marks >= 0 and bl_ct_marks < 3
                            then 'DNA'
                            when bl_ct_marks >= 0 and bl_ct_marks < 3
                            then '0-2 Career Tracks'
                            when bl_ct_marks >= 3 and bl_ct_marks < 5
                            then '3-4 Career Tracks'
                            when bl_ct_marks >= 5 and bl_ct_marks < 8
                            then '5-7 Career Tracks'
                            when bl_ct_marks >= 8 and bl_ct_marks < 11
                            then '8-10 Career Tracks'
                            when bl_ct_marks > 10
                            then 'More than 10 Career Tracks'
                        end
                end
            ) as bl_ct_bucket,

            max(nullif(trim(cast(el_ct_no as string)), '')) as el_ct_no,

            max(if(record_type = 'Endline', el_ct_marks, null)) as el_ct_marks,

            max(
                case
                    when record_type = 'Endline'
                    then
                        case
                            when q6_null = 1 and el_ct_marks >= 0 and el_ct_marks < 3
                            then 'DNA'
                            when el_ct_marks >= 0 and el_ct_marks < 3
                            then '0-2 Career Tracks'
                            when el_ct_marks >= 3 and el_ct_marks < 5
                            then '3-4 Career Tracks'
                            when el_ct_marks >= 5 and el_ct_marks < 8
                            then '5-7 Career Tracks'
                            when el_ct_marks >= 8 and el_ct_marks < 11
                            then '8-10 Career Tracks'
                            when el_ct_marks > 10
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
    cp_g10_old_base as (
        select
            student_id,
            safe_cast(batch_academic_year as int64) as batch_academic_year,
            bl_cp_no,
            el_cp_no,
            record_type,

            -- Separate marks
            safe_cast(bl_q8_marks as float64) as bl_q8_marks,
            safe_cast(el_q8_marks as float64) as el_q8_marks,

            -- Baseline option
            case
                when bl_q8 = 'A'
                then 'Class 11/12: Arts'
                when bl_q8 = 'B'
                then 'Class 11/12: Science'
                when bl_q8 = 'C'
                then 'Class 11/12: Commerce'
                when bl_q8 = 'D'
                then 'Diploma'
                when bl_q8 = 'E'
                then 'Apprenticeship'
                when bl_q8 = 'F'
                then 'Vocational Certificate Course'
                when bl_q8 = 'G'
                then 'Work'
                when bl_q8 = 'H'
                then 'I do not know'
                when bl_q8 = 'I'
                then 'Nothing'
                when bl_q8 = 'J'
                then 'I will not be completing 10th'
                when bl_q8 = 'K'
                then 'Other'
                else 'DNA'
            end as bl_q8_options,

            -- Endline option
            case
                when el_q8 = 'A'
                then 'Class 11/12: Arts'
                when el_q8 = 'B'
                then 'Class 11/12: Science'
                when el_q8 = 'C'
                then 'Class 11/12: Commerce'
                when el_q8 = 'D'
                then 'Diploma'
                when el_q8 = 'E'
                then 'Apprenticeship'
                when el_q8 = 'F'
                then 'Vocational Certificate Course'
                when el_q8 = 'G'
                then 'Work'
                when el_q8 = 'H'
                then 'I do not know'
                when el_q8 = 'I'
                then 'Nothing'
                when el_q8 = 'J'
                then 'I will not be completing 10th'
                when el_q8 = 'K'
                then 'Other'
                else 'DNA'
            end as el_q8_options

        from assessment_old
    ),

    cp_g10_old as (
        select
            student_id,
            batch_academic_year,

            -- Baseline
            max(nullif(trim(cast(bl_cp_no as string)), '')) as bl_cp_g10_no,

            max(if(record_type = 'Baseline', bl_q8_marks, null)) as bl_cp_g10,

            max(
                case
                    when record_type = 'Baseline'
                    then
                        case
                            when bl_q8_options = 'DNA' and bl_q8_marks = 0
                            then 'DNA'
                            when bl_q8_options != 'DNA' and bl_q8_marks = 0
                            then 'No Clarity of Career Plan'
                            when bl_q8_marks = 1
                            then 'Clarity of Career Plan'
                            when bl_q8_marks = 0.5
                            then 'Others'
                        end
                end
            ) as bl_cp_g10_bucket,

            max(if(record_type = 'Baseline', bl_q8_options, null)) as bl_cp_g10_option,

            -- Endline
            max(nullif(trim(cast(el_cp_no as string)), '')) as el_cp_g10_no,

            max(if(record_type = 'Endline', el_q8_marks, null)) as el_cp_g10,

            max(
                case
                    when record_type = 'Endline'
                    then
                        case
                            when el_q8_options = 'DNA' and el_q8_marks = 0
                            then 'DNA'
                            when el_q8_options != 'DNA' and el_q8_marks = 0
                            then 'No Clarity of Career Plan'
                            when el_q8_marks = 1
                            then 'Clarity of Career Plan'
                            when el_q8_marks = 0.5
                            then 'Others'
                        end
                end
            ) as el_cp_g10_bucket,

            max(if(record_type = 'Endline', el_q8_options, null)) as el_cp_g10_option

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
    cp_g12_old_base as (
        select
            student_id,
            safe_cast(batch_academic_year as int64) as batch_academic_year,
            bl_fp_no as cp_g12_no,
            record_type,
            bl_q21,
            safe_cast(bl_q21_marks as float64) as cp_g12_marks,

            case
                when bl_q21 is null or bl_q21 = '*'
                then 'DNA'
                when safe_cast(bl_q21_marks as float64) = 0
                then 'No Clarity of Career Plan'
                when safe_cast(bl_q21_marks as float64) = 0.5
                then 'Other'
                when safe_cast(bl_q21_marks as float64) = 1
                then 'Clarity of Career Plan'
            end as cp_g12_bucket

        from assessment_old
    ),

    cp_g12_old as (
        select
            student_id,
            batch_academic_year,

            max(nullif(trim(cast(cp_g12_no as string)), '')) as bl_cp_g12_no,

            max(if(record_type = 'Baseline', cp_g12_marks, null)) as bl_cp_g12,

            max(if(record_type = 'Baseline', cp_g12_bucket, null)) as bl_cp_g12_bucket,

            max(if(record_type = 'Baseline', bl_q21, null)) as bl_cp_g12_option,

            max(nullif(trim(cast(cp_g12_no as string)), '')) as el_cp_g12_no,

            max(if(record_type = 'Endline', cp_g12_marks, null)) as el_cp_g12,

            max(if(record_type = 'Endline', cp_g12_bucket, null)) as el_cp_g12_bucket,

            max(if(record_type = 'Endline', bl_q21, null)) as el_cp_g12_option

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
