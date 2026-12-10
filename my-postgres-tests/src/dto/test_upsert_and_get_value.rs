use my_postgres::macros::{InsertDbEntity, SelectDbEntity};
use rust_extensions::date_time::DateTimeAsMicroseconds;

// The insert carries only what the caller knows: `id` comes from a sequence
// and `created` from a column default.
#[derive(InsertDbEntity, Debug)]
pub struct NewUserDto {
    pub username: String,
}

#[derive(SelectDbEntity, Debug)]
pub struct UserDto {
    pub id: i64,
    pub username: String,
}

#[derive(SelectDbEntity, Debug)]
pub struct UserWithCreatedDto {
    pub id: i64,
    pub username: String,
    #[sql_type("timestamp")]
    pub created: DateTimeAsMicroseconds,
}

#[derive(SelectDbEntity, InsertDbEntity, Debug)]
pub struct KeyValueDto {
    pub client_id: String,
    pub key: String,
    pub value: String,
}

#[cfg(test)]
mod tests {
    use my_postgres::{MyPostgres, MyPostgresError, UpdateConflictType};

    use super::*;

    // Never run - it only has to compile: the result type is inferred from the binding,
    // both on MyPostgres and on its retrying mirror.
    #[allow(dead_code)]
    async fn get_or_create_call_compiles(db: &MyPostgres) -> Result<UserDto, MyPostgresError> {
        let user: UserDto = db
            .upsert_and_get_value(
                "users",
                UpdateConflictType::OnUniqueColumnNameConstraint("username".into()),
                &NewUserDto {
                    username: "khabib".to_string(),
                },
            )
            .await?;

        let _same_user: UserDto = db
            .with_retries(3, std::time::Duration::from_millis(100))
            .upsert_and_get_value(
                "users",
                UpdateConflictType::OnUniqueColumnNameConstraint("username".into()),
                &NewUserDto {
                    username: "khabib".to_string(),
                },
            )
            .await?;

        Ok(user)
    }

    #[test]
    fn test_get_or_create_on_unique_column() {
        let model = NewUserDto {
            username: "khabib".to_string(),
        };

        let sql = my_postgres::sql::build_upsert_and_get_value_sql::<UserDto, _>(
            &model,
            "users",
            &UpdateConflictType::OnUniqueColumnNameConstraint("username".into()),
        );

        assert_eq!(
            sql.sql,
            "INSERT INTO users(username) VALUES ($1) ON CONFLICT (username) DO SELECT RETURNING id,username"
        );

        assert_eq!(sql.values.len(), 1);
        assert_eq!(sql.values.get(0).unwrap().as_str().unwrap(), "khabib");
    }

    #[test]
    fn test_get_or_create_on_primary_key_constraint() {
        let model = KeyValueDto {
            client_id: "client1".to_string(),
            key: "key1".to_string(),
            value: "value1".to_string(),
        };

        let sql = my_postgres::sql::build_upsert_and_get_value_sql::<KeyValueDto, _>(
            &model,
            "test",
            &UpdateConflictType::OnPrimaryKeyConstraint("pk_name".into()),
        );

        assert_eq!(
            sql.sql,
            "INSERT INTO test(client_id,key,value) VALUES ($1,$2,$3) ON CONFLICT ON CONSTRAINT pk_name DO SELECT RETURNING client_id,key,value"
        );

        assert_eq!(sql.values.len(), 3);
    }

    // The returned row is read by the same FromDbRow code as a SELECT, so RETURNING has to carry
    // the same aliases - a timestamp column is only readable under its adjusted name.
    #[test]
    fn test_returning_carries_select_aliases() {
        let model = NewUserDto {
            username: "khabib".to_string(),
        };

        let sql = my_postgres::sql::build_upsert_and_get_value_sql::<UserWithCreatedDto, _>(
            &model,
            "users",
            &UpdateConflictType::OnUniqueColumnNameConstraint("username".into()),
        );

        assert_eq!(
            sql.sql,
            r#"INSERT INTO users(username) VALUES ($1) ON CONFLICT (username) DO SELECT RETURNING id,username,(extract(EPOCH FROM created) * 1000000)::bigint as "created.transformed""#
        );
    }
}
