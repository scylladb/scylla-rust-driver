// This file contains doctests for macros (`SerializeRow`, `SerializeValue`,
// `DeserializeRow`, `DeserializeValue`). All macro-related doctests should be placed here,
// rather than alongside other serialization/deserialization tests. The reason for this
// separation is that doctests cannot be placed inside `#[cfg(test)]` modules - they are
// only supported at the crate level or in regular (non-test) modules.

mod row {
    /// ```compile_fail
    ///
    /// #[derive(scylla_macros::SerializeRow)]
    /// #[scylla(crate = scylla_cql_core, skip_name_checks)]
    /// struct TestRow {}
    /// ```
    fn _test_struct_serialization_name_check_skip_requires_enforce_order() {}

    /// ```compile_fail
    ///
    /// #[derive(scylla_macros::SerializeRow)]
    /// #[scylla(crate = scylla_cql_core, skip_name_checks)]
    /// struct TestRow {
    ///     #[scylla(rename = "b")]
    ///     a: i32,
    /// }
    /// ```
    fn _test_struct_serialization_skip_name_check_conflicts_with_rename() {}

    /// ```compile_fail
    ///
    /// #[derive(scylla_macros::SerializeRow)]
    /// #[scylla(crate = scylla_cql_core)]
    /// struct TestRow {
    ///     #[scylla(rename = "b")]
    ///     a: i32,
    ///     b: String,
    /// }
    /// ```
    fn _test_struct_serialization_skip_rename_collision_with_field() {}

    /// ```compile_fail
    ///
    /// #[derive(scylla_macros::SerializeRow)]
    /// #[scylla(crate = scylla_cql_core)]
    /// struct TestRow {
    ///     #[scylla(rename = "c")]
    ///     a: i32,
    ///     #[scylla(rename = "c")]
    ///     b: String,
    /// }
    /// ```
    fn _test_struct_serialization_rename_collision_with_another_rename() {}

    /// ```compile_fail
    ///
    /// #[derive(scylla_macros::SerializeRow)]
    /// #[scylla(crate = scylla_cql_core, transparent)]
    /// struct TestRow {}
    /// ```
    fn _test_struct_serialization_transparent_requires_one_field() {}

    /// ```compile_fail
    ///
    /// #[derive(scylla_macros::SerializeRow)]
    /// #[scylla(crate = scylla_cql_core, transparent, flavor = "enforce_order")]
    /// struct TestRow((i32,));
    /// ```
    fn _test_struct_serialization_transparent_conflicts_with_flavor() {}

    /// ```compile_fail
    ///
    /// #[derive(scylla_macros::SerializeRow)]
    /// #[scylla(crate = scylla_cql_core, transparent)]
    /// struct TestRow {
    ///     #[scylla(flatten)]
    ///     a: (i32,),
    /// }
    /// ```
    fn _test_struct_serialization_transparent_conflicts_with_field_attributes() {}

    /// ```compile_fail
    ///
    /// #[derive(scylla_macros::DeserializeRow)]
    /// #[scylla(crate = scylla_cql_core, skip_name_checks)]
    /// struct TestRow {}
    /// ```
    fn _test_struct_deserialization_name_check_skip_requires_enforce_order() {}

    /// ```compile_fail
    ///
    /// #[derive(scylla_macros::DeserializeRow)]
    /// #[scylla(crate = scylla_cql_core, skip_name_checks)]
    /// struct TestRow {
    ///     #[scylla(rename = "b")]
    ///     a: i32,
    /// }
    /// ```
    fn _test_struct_deserialization_skip_name_check_conflicts_with_rename() {}

    /// ```compile_fail
    ///
    /// #[derive(scylla_macros::DeserializeRow)]
    /// #[scylla(crate = scylla_cql_core)]
    /// struct TestRow {
    ///     #[scylla(rename = "b")]
    ///     a: i32,
    ///     b: String,
    /// }
    /// ```
    fn _test_struct_deserialization_skip_rename_collision_with_field() {}

    /// ```compile_fail
    ///
    /// #[derive(scylla_macros::DeserializeRow)]
    /// #[scylla(crate = scylla_cql_core)]
    /// struct TestRow {
    ///     #[scylla(rename = "c")]
    ///     a: i32,
    ///     #[scylla(rename = "c")]
    ///     b: String,
    /// }
    /// ```
    fn _test_struct_deserialization_rename_collision_with_another_rename() {}

    /// ```compile_fail
    ///
    /// #[derive(scylla_macros::DeserializeRow)]
    /// #[scylla(crate = scylla_cql_core, transparent)]
    /// struct TestRow(i32, i32);
    /// ```
    fn _test_struct_deserialization_transparent_requires_one_field() {}

    /// ```compile_fail
    ///
    /// #[derive(scylla_macros::DeserializeRow)]
    /// #[scylla(crate = scylla_cql_core, transparent, flavor = "enforce_order")]
    /// struct TestRow((i32,));
    /// ```
    fn _test_struct_deserialization_transparent_conflicts_with_flavor() {}

    /// ```compile_fail
    ///
    /// #[derive(scylla_macros::DeserializeRow)]
    /// #[scylla(crate = scylla_cql_core, transparent)]
    /// struct TestRow {
    ///     #[scylla(rename = "b")]
    ///     a: (i32,),
    /// }
    /// ```
    fn _test_struct_deserialization_transparent_conflicts_with_field_attributes() {}
}

mod value {
    /// ```compile_fail
    ///
    /// #[derive(scylla_macros::SerializeValue)]
    /// #[scylla(crate = scylla_cql_core, skip_name_checks)]
    /// struct TestUdt {}
    /// ```
    fn _test_serialization_udt_bad_attributes_skip_name_check_requires_enforce_order() {}

    /// ```compile_fail
    ///
    /// #[derive(scylla_macros::SerializeValue)]
    /// #[scylla(crate = scylla_cql_core, flavor = "enforce_order", skip_name_checks)]
    /// struct TestUdt {
    ///     #[scylla(rename = "b")]
    ///     a: i32,
    /// }
    /// ```
    fn _test_serialization_udt_bad_attributes_skip_name_check_conflicts_with_rename() {}

    /// ```compile_fail
    ///
    /// #[derive(scylla_macros::SerializeValue)]
    /// #[scylla(crate = scylla_cql_core)]
    /// struct TestUdt {
    ///     #[scylla(rename = "b")]
    ///     a: i32,
    ///     b: String,
    /// }
    /// ```
    fn _test_serialization_udt_bad_attributes_rename_collision_with_field() {}

    /// ```compile_fail
    ///
    /// #[derive(scylla_macros::SerializeValue)]
    /// #[scylla(crate = scylla_cql_core)]
    /// struct TestUdt {
    ///     #[scylla(rename = "c")]
    ///     a: i32,
    ///     #[scylla(rename = "c")]
    ///     b: String,
    /// }
    /// ```
    fn _test_serialization_udt_bad_attributes_rename_collision_with_another_rename() {}

    /// ```compile_fail
    ///
    /// #[derive(scylla_macros::SerializeValue)]
    /// #[scylla(crate = scylla_cql_core, flavor = "enforce_order", skip_name_checks)]
    /// struct TestUdt {
    ///     a: i32,
    ///     #[scylla(allow_missing)]
    ///     b: bool,
    ///     c: String,
    /// }
    /// ```
    fn _test_serialization_udt_bad_attributes_name_skip_name_checks_limitations_on_allow_missing() {
    }

    /// ```
    ///
    /// #[derive(scylla_macros::SerializeValue)]
    /// #[scylla(crate = scylla_cql_core, flavor = "enforce_order", skip_name_checks)]
    /// struct TestUdt {
    ///     a: i32,
    ///     #[scylla(allow_missing)]
    ///     b: bool,
    ///     #[scylla(allow_missing)]
    ///     c: String,
    /// }
    /// ```
    fn _test_serialization_udt_good_attributes_name_skip_name_checks_limitations_on_allow_missing()
    {
    }

    /// ```
    /// #[derive(scylla_macros::SerializeValue)]
    /// #[scylla(crate = scylla_cql_core)]
    /// struct TestUdt {
    ///     a: i32,
    ///     #[scylla(allow_missing)]
    ///     b: bool,
    ///     c: String,
    /// }
    /// ```
    fn _test_serialization_udt_unordered_flavour_no_limitations_on_allow_missing() {}

    /// ```
    /// #[derive(scylla_macros::SerializeValue)]
    /// #[scylla(crate = scylla_cql_core)]
    /// struct TestUdt {
    ///     a: i32,
    ///     #[scylla(default_when_null)]
    ///     b: bool,
    ///     c: String,
    /// }
    /// ```
    fn _test_serialization_udt_default_when_null_is_accepted() {}

    /// ```compile_fail
    ///
    /// #[derive(scylla_macros::SerializeValue)]
    /// #[scylla(crate = scylla_cql_core, transparent)]
    /// struct TestUdt(i32, i32);
    /// ```
    fn _test_serialization_transparent_requires_one_field() {}

    /// ```compile_fail
    ///
    /// #[derive(scylla_macros::SerializeValue)]
    /// #[scylla(crate = scylla_cql_core, transparent)]
    /// enum TestUdt {
    ///     A(i32),
    /// }
    /// ```
    fn _test_serialization_transparent_requires_struct() {}

    /// ```compile_fail
    ///
    /// #[derive(scylla_macros::SerializeValue)]
    /// #[scylla(crate = scylla_cql_core, transparent, flavor = "match_by_name")]
    /// struct TestUdt(i32);
    /// ```
    fn _test_serialization_transparent_conflicts_with_flavor() {}

    /// ```compile_fail
    ///
    /// #[derive(scylla_macros::SerializeValue)]
    /// #[scylla(crate = scylla_cql_core, transparent, forbid_excess_udt_fields)]
    /// struct TestUdt(i32);
    /// ```
    fn _test_serialization_transparent_conflicts_with_forbid_excess_udt_fields() {}

    /// ```compile_fail
    ///
    /// #[derive(scylla_macros::SerializeValue)]
    /// #[scylla(crate = scylla_cql_core, transparent)]
    /// struct TestUdt {
    ///     #[scylla(allow_missing)]
    ///     a: i32,
    /// }
    /// ```
    fn _test_serialization_transparent_conflicts_with_field_attributes() {}

    /// ```compile_fail
    ///
    /// #[derive(scylla_macros::DeserializeValue)]
    /// #[scylla(crate = scylla_cql_core, skip_name_checks)]
    /// struct TestUdt {}
    /// ```
    fn _test_deserialization_udt_bad_attributes_skip_name_check_requires_enforce_order() {}

    /// ```compile_fail
    ///
    /// #[derive(scylla_macros::DeserializeValue)]
    /// #[scylla(crate = scylla_cql_core, flavor = "enforce_order", skip_name_checks)]
    /// struct TestUdt {
    ///     #[scylla(rename = "b")]
    ///     a: i32,
    /// }
    /// ```
    fn _test_deserialization_udt_bad_attributes_skip_name_check_conflicts_with_rename() {}

    /// ```compile_fail
    ///
    /// #[derive(scylla_macros::DeserializeValue)]
    /// #[scylla(crate = scylla_cql_core)]
    /// struct TestUdt {
    ///     #[scylla(rename = "b")]
    ///     a: i32,
    ///     b: String,
    /// }
    /// ```
    fn _test_deserialization_udt_bad_attributes_rename_collision_with_field() {}

    /// ```compile_fail
    ///
    /// #[derive(scylla_macros::DeserializeValue)]
    /// #[scylla(crate = scylla_cql_core)]
    /// struct TestUdt {
    ///     #[scylla(rename = "c")]
    ///     a: i32,
    ///     #[scylla(rename = "c")]
    ///     b: String,
    /// }
    /// ```
    fn _test_deserialization_udt_bad_attributes_rename_collision_with_another_rename() {}

    /// ```compile_fail
    ///
    /// #[derive(scylla_macros::DeserializeValue)]
    /// #[scylla(crate = scylla_cql_core, flavor = "enforce_order", skip_name_checks)]
    /// struct TestUdt {
    ///     a: i32,
    ///     #[scylla(allow_missing)]
    ///     b: bool,
    ///     c: String,
    /// }
    /// ```
    fn _test_deserialization_udt_bad_attributes_name_skip_name_checks_limitations_on_allow_missing()
    {
    }

    /// ```
    /// #[derive(scylla_macros::DeserializeValue)]
    /// #[scylla(crate = scylla_cql_core)]
    /// struct TestUdt {
    ///     a: i32,
    ///     #[scylla(allow_missing)]
    ///     b: bool,
    ///     c: String,
    /// }
    /// ```
    fn _test_deserialization_udt_unordered_flavour_no_limitations_on_allow_missing() {}

    /// ```compile_fail
    ///
    /// #[derive(scylla_macros::DeserializeValue)]
    /// #[scylla(crate = scylla_cql_core, transparent)]
    /// struct TestUdt {
    ///     a: i32,
    ///     b: i32,
    /// }
    /// ```
    fn _test_deserialization_transparent_requires_one_field() {}

    /// ```compile_fail
    ///
    /// #[derive(scylla_macros::DeserializeValue)]
    /// #[scylla(crate = scylla_cql_core, transparent, flavor = "enforce_order")]
    /// struct TestUdt(i32);
    /// ```
    fn _test_deserialization_transparent_conflicts_with_flavor() {}

    /// ```compile_fail
    ///
    /// #[derive(scylla_macros::DeserializeValue)]
    /// #[scylla(crate = scylla_cql_core, transparent, forbid_excess_udt_fields)]
    /// struct TestUdt(i32);
    /// ```
    fn _test_deserialization_transparent_conflicts_with_forbid_excess_udt_fields() {}

    /// ```compile_fail
    ///
    /// #[derive(scylla_macros::DeserializeValue)]
    /// #[scylla(crate = scylla_cql_core, transparent)]
    /// struct TestUdt {
    ///     #[scylla(default_when_null)]
    ///     a: i32,
    /// }
    /// ```
    fn _test_deserialization_transparent_conflicts_with_field_attributes() {}
}
