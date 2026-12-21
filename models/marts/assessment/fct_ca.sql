with

    fct_ie_flexible as (

        select distinct
            student_barcode,
            batch_no,
            stud_present_flexible_sessions_type,
            flexible_type_session_completed
        from {{ ref("fct_IE") }}
        where safe_cast(batch_academic_year as int64) >= 2026

    ),

    combined_flexible_sessions as (

        select
            student_barcode,
            batch_no,
            string_agg(distinct session_type, ', ') as session_type,
            string_agg(distinct session_name, ', ') as session_name
        from {{ ref("int_student_global_session_combined") }}
        where
            safe_cast(batch_academic_year as int64) >= 2026
            and lower(trim(session_type)) = 'flexible'
            and (
                session_name is null
                or not regexp_contains(lower(trim(session_name)), r'parent')
            )
        group by student_barcode, batch_no

    ),

    global_ca as (

        select
            base.student_id,
            base.student_barcode,
            base.gender,
            base.batch_no,
            base.batch_academic_year,
            base.batch_language,
            base.facilitator_id,
            base.facilitator_name,
            base.facilitator_email,
            base.school_id,
            base.school_name,
            base.school_taluka,
            base.school_ward,
            base.school_district,
            base.school_state,
            base.school_partner,
            base.school_area,
            base.donor_id,
            base.batch_donor,
            base.batch_grade,
            base.assessment_barcode,

            base.bl_createddate as bl_ca_createddate,
            base.bl_ca1_no,

            base.bl_2a_a,
            base.bl_2a_b,
            base.bl_2a_c,
            base.bl_2a_d,
            base.bl_2a_e,
            base.bl_2a_f,
            base.bl_2a_g,
            base.bl_2a_h,

            base.bl_q2_a_marks,

            case
                when base.bl_q2_a_marks is null
                then 'Data Not Available'
                when base.bl_q2_a_marks between 4 and 5
                then 'High Awareness'
                when base.bl_q2_a_marks = 3
                then 'Moderate Awareness'
                when base.bl_q2_a_marks between 1 and 2
                then 'Low Awareness'
                when base.bl_q2_a_marks = 0
                then 'No Awareness'
            end as bl_q2_a_bucket,

            base.bl_2b_a,
            base.bl_2b_b,
            base.bl_2b_c,
            base.bl_2b_d,
            base.bl_2b_e,
            base.bl_2b_f,
            base.bl_2b_g,

            base.bl_q2_b_marks,

            case
                when base.bl_q2_b_marks is null
                then 'Data Not Available'
                when base.bl_q2_b_marks between 4 and 5
                then 'High Awareness'
                when base.bl_q2_b_marks = 3
                then 'Moderate Awareness'
                when base.bl_q2_b_marks between 1 and 2
                then 'Low Awareness'
                when base.bl_q2_b_marks = 0
                then 'No Awareness'
            end as bl_q2_b_bucket,

            base.el_createddate as el_ca_createddate,
            base.el_ca1_no,

            base.el_q2_a_a,
            base.el_q2_a_b,
            base.el_q2_a_c,
            base.el_q2_a_d,
            base.el_q2_a_e,
            base.el_q2_a_f,
            base.el_q2_a_g,
            base.el_q2_a_h,

            base.el_q2_a_marks,

            case
                when base.el_q2_a_marks is null
                then 'Data Not Available'
                when base.el_q2_a_marks between 4 and 5
                then 'High Awareness'
                when base.el_q2_a_marks = 3
                then 'Moderate Awareness'
                when base.el_q2_a_marks between 1 and 2
                then 'Low Awareness'
                when base.el_q2_a_marks = 0
                then 'No Awareness'
            end as el_2a_bucket,

            base.el_q2_b_a,
            base.el_q2_b_b,
            base.el_q2_b_c,
            base.el_q2_b_d,
            base.el_q2_b_e,
            base.el_q2_b_f,
            base.el_q2_b_g,

            base.el_q2_b_marks,

            case
                when base.el_q2_b_marks is null
                then 'Data Not Available'
                when base.el_q2_b_marks between 4 and 5
                then 'High Awareness'
                when base.el_q2_b_marks = 3
                then 'Moderate Awareness'
                when base.el_q2_b_marks between 1 and 2
                then 'Low Awareness'
                when base.el_q2_b_marks = 0
                then 'No Awareness'
            end as el_2b_bucket,

            case
                when base.el_q2_b_marks is null or base.bl_q2_b_marks is null
                then null
                when base.el_q2_b_marks > base.bl_q2_b_marks
                then 'Improvement'
                when base.el_q2_b_marks < base.bl_q2_b_marks
                then 'Area for Growth'
                else 'No Change'
            end as bl_el_2b,

            case
                when base.el_q2_a_marks is null or base.bl_q2_a_marks is null
                then null
                when base.el_q2_a_marks > base.bl_q2_a_marks
                then 'Improvement'
                when base.el_q2_a_marks < base.bl_q2_a_marks
                then 'Area for Growth'
                else 'No Change'
            end as bl_el_2a,

            ie.stud_present_flexible_sessions_type,
            ie.flexible_type_session_completed,
            cs.session_type,
            cs.session_name

        from {{ ref("int_student_global_ca") }} base

        left join
            fct_ie_flexible ie
            on base.student_barcode = ie.student_barcode
            and base.batch_no = ie.batch_no

        left join
            combined_flexible_sessions cs
            on base.student_barcode = cs.student_barcode
            and base.batch_no = cs.batch_no

    ),

    final as (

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
            batch_grade,
            assessment_barcode,
            bl_ca_createddate,
            bl_ca1_no,
            bl_2a_a,
            bl_2a_b,
            bl_2a_c,
            bl_2a_d,
            bl_2a_e,
            bl_2a_f,
            bl_2a_g,
            bl_2a_h,
            bl_q2_a_marks,
            bl_q2_a_bucket,
            bl_2b_a,
            bl_2b_b,
            bl_2b_c,
            bl_2b_d,
            bl_2b_e,
            bl_2b_f,
            bl_2b_g,
            bl_q2_b_marks,
            bl_q2_b_bucket,
            el_ca_createddate,
            el_ca1_no,
            el_q2_a_a,
            el_q2_a_b,
            el_q2_a_c,
            el_q2_a_d,
            el_q2_a_e,
            el_q2_a_f,
            el_q2_a_g,
            el_q2_a_h,
            el_q2_a_marks,
            el_2a_bucket,
            el_q2_b_a,
            el_q2_b_b,
            el_q2_b_c,
            el_q2_b_d,
            el_q2_b_e,
            el_q2_b_f,
            el_q2_b_g,
            el_q2_b_marks,
            el_2b_bucket,
            bl_el_2a,
            bl_el_2b,

            -- Flexible session columns appended at the end
            stud_present_flexible_sessions_type,
            flexible_type_session_completed

        from global_ca

    )

select *
from final
