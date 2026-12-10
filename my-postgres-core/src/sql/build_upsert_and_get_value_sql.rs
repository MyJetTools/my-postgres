use crate::{sql_insert::SqlInsertModel, sql_select::SelectEntity};

use super::{SelectBuilder, SqlData, UsedColumns};

/// Renders `INSERT ... ON CONFLICT <target> DO SELECT RETURNING <select fields>`.
///
/// On conflict the existing row is returned untouched instead of being updated, so the
/// statement always yields the row - the inserted one or the one that was already there.
/// `ON CONFLICT ... DO SELECT` appeared in PostgreSQL 19; older servers reject it as a syntax error.
pub fn build_upsert_and_get_value_sql<TSelectEntity: SelectEntity, TInsertModel: SqlInsertModel>(
    model: &TInsertModel,
    table_name: &str,
    update_conflict_type: &crate::UpdateConflictType,
) -> SqlData {
    let mut sql_data = super::build_insert_sql(model, table_name, &mut UsedColumns::as_none());

    update_conflict_type.generate_sql(&mut sql_data.sql);

    sql_data.sql.push_str(" DO SELECT RETURNING ");

    // Only the column list of the select model goes into RETURNING; its ORDER BY / GROUP BY
    // parts have no meaning here.
    let mut select_builder = SelectBuilder::new();
    TSelectEntity::fill_select_fields(&mut select_builder);
    select_builder.fill_select_fields(&mut sql_data.sql);

    sql_data
}
