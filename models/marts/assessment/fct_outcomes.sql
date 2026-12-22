WITH final AS (

    SELECT student_id, student_barcode, gender, batch_no, batch_academic_year, batch_language, facilitator_id, facilitator_name,
    facilitator_email, school_id, school_name, school_taluka, school_ward, school_district, school_state, school_partner, school_area,
    donor_id, batch_donor, batch_grade, bl_sacc_no, bl_SACC_marks, bl_SACC_bucket, el_sacc_no, el_SACC_marks, el_SACC_bucket,
    bl_ct_no, bl_CT_marks, bl_CT_bucket, el_ct_no, el_CT_marks, el_CT_bucket, bl_cp_g10_no, bl_CP_G10, bl_CP_G10_bucket,
    bl_CP_G10_option, el_cp_g10_no, el_CP_G10, el_CP_G10_bucket, bl_el_no, bl_EL, bl_EL_bucket, el_el_no, el_EL,
    el_EL_bucket, bl_crs_no, bl_CRS, bl_CRS_bucket, el_crs_no, el_CRS, el_CRS_bucket, bl_cp_g12_no, bl_CP_G12, bl_CP_G12_bucket,
    bl_CP_G12_option, el_cp_g12_no, el_CP_G12, el_CP_G12_bucket, el_CP_G12_option
    FROM {{ ref('int_outcomes_before_2026') }}

    UNION ALL

    SELECT student_id, student_barcode, gender, batch_no, batch_academic_year, batch_language, facilitator_id, facilitator_name,
    facilitator_email, school_id, school_name, school_taluka, school_ward, school_district, school_state, school_partner, school_area,
    donor_id, batch_donor, batch_grade, bl_sacc_no, bl_SACC_marks, bl_SACC_bucket, el_sacc_no, el_SACC_marks, el_SACC_bucket,
    bl_ct_no, bl_CT_marks, bl_CT_bucket, el_ct_no, el_CT_marks, el_CT_bucket, bl_cp_g10_no, bl_CP_G10, bl_CP_G10_bucket,
    bl_CP_G10_option, el_cp_g10_no, el_CP_G10, el_CP_G10_bucket, bl_el_no, bl_EL, bl_EL_bucket, el_el_no, el_EL,
    el_EL_bucket, bl_crs_no, bl_CRS, bl_CRS_bucket, el_crs_no, el_CRS, el_CRS_bucket, bl_cp_g12_no, bl_CP_G12, bl_CP_G12_bucket,
    bl_CP_G12_option, el_cp_g12_no, el_CP_G12, el_CP_G12_bucket, el_CP_G12_option
    FROM {{ ref('int_outcomes_after_2026') }}

)

SELECT *
FROM final
