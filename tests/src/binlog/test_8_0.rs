#[cfg(test)]
mod test_normal {

    use common::binlog::column::column_value::SrcColumnValue::{
        BigInt, Int, MediumInt, SmallInt, TinyInt,
    };
    use tracing::debug;

    use binlog::events::binlog_event::BinlogEvent::{DeleteRows, TableMap, UpdateRows, WriteRows};
    use binlog::events::protocol::delete_rows_v12_event::DeleteRowsEvent;
    use binlog::factory::event_factory::{EventFactory, EventReaderOption, IEventFactory};

    use binlog::events::protocol::table_map_event::TableMapEvent;
    use binlog::events::protocol::update_rows_v12_event::UpdateRowsEvent;
    use binlog::events::protocol::write_rows_v12_event::WriteRowsEvent;
    use binlog::row::row_data::{RowData, UpdateRowData};
    use common::log::tracing_factory::TracingFactory;

    #[test]
    fn test() {
        TracingFactory::init_log(true);

        debug!("test");
    }

    #[test]
    fn test_table_map_event_write_rows_log_event() {
        let input = include_bytes!(
            "../../events/8.0/19_30_Table_map_event_Write_rows_log_event/binlog.000018"
        );
        let mut factory = EventFactory::new(false);
        let (_remain, output) = factory
            .parser_bytes(input, &EventReaderOption::default())
            .unwrap();

        match output.get(8).unwrap() {
            TableMap(TableMapEvent {
                table_id,
                flags,
                table_name,
                column_metadata,
                ..
            }) => {
                assert_eq!(*table_id, 90);
                assert_eq!(*flags, 1);
                assert_eq!(*table_name, "int_table");
                assert_eq!(*column_metadata, vec![0, 0, 0, 0, 0, 0]);
            }
            _ => panic!("should TableMapEvent"),
        }

        match output.get(9).unwrap() {
            WriteRows(WriteRowsEvent {
                table_id,
                columns_number,
                columns_present: _,
                rows: _,
                ..
            }) => {
                assert_eq!(*table_id, 90);
                assert_eq!(*columns_number, 6);
            }
            _ => panic!("should WriteRowsEvent"),
        }
    }

    #[test]
    fn test_update_rows_log_event() {
        let input = include_bytes!("../../events/8.0/31_update_rows_v2/binlog.000001");
        let mut factory = EventFactory::new(false);
        let (_remain, output) = factory
            .parser_bytes(input, &EventReaderOption::default())
            .unwrap();

        // values
        let before_update: RowData = RowData {
            cells: vec![
                Some(TinyInt(1)),
                Some(SmallInt(11)),
                Some(MediumInt(111)),
                Some(Int(1111)),
                Some(BigInt(11111)),
                Some(TinyInt(1)),
            ],
        };
        let after_update: RowData = RowData {
            cells: vec![
                Some(TinyInt(1)),
                Some(SmallInt(22)),
                Some(MediumInt(222)),
                Some(Int(1111)),
                Some(BigInt(11111)),
                Some(TinyInt(1)),
            ],
        };
        let row = UpdateRowData::new(before_update, after_update);
        let values = vec![row];

        match output.get(13).unwrap() {
            TableMap(TableMapEvent {
                table_id,
                flags,
                table_name,
                column_metadata,
                ..
            }) => {
                assert_eq!(*table_id, 91);
                assert_eq!(*flags, 1);
                assert_eq!(*table_name, "int_table");
                assert_eq!(*column_metadata, vec![0, 0, 0, 0, 0, 0]);
            }
            _ => panic!("should TableMapEvent"),
        }

        match output.get(14).unwrap() {
            UpdateRows(UpdateRowsEvent {
                table_id,
                columns_number,
                before_image_bits,
                after_image_bits,
                rows,
                ..
            }) => {
                assert_eq!(*table_id, 91);
                assert_eq!(*columns_number, 6);
                assert_eq!(*before_image_bits, vec![true, true, true, true, true, true]);
                assert_eq!(*after_image_bits, vec![true, true, true, true, true, true]);

                let rows_ = rows.clone();
                let len = &values.len();
                for i in 0..*len {
                    assert_eq!(rows_.get(i).unwrap(), values.get(i).unwrap());
                }
            }
            _ => panic!("should UpdateRowsEvent"),
        }
    }

    #[test]
    fn test_delete_rows_log_event() {
        let input = include_bytes!("../../events/8.0/32_delete_rows_v2/binlog.000001");
        let mut factory = EventFactory::new(false);
        let (_remain, output) = factory
            .parser_bytes(input, &EventReaderOption::default())
            .unwrap();

        // values
        let delete: RowData = RowData {
            cells: vec![
                Some(TinyInt(1)),
                Some(SmallInt(22)),
                Some(MediumInt(222)),
                Some(Int(1111)),
                Some(BigInt(11111)),
                Some(TinyInt(1)),
            ],
        };
        let delete_val = vec![delete];

        match output.get(18).unwrap() {
            TableMap(TableMapEvent {
                table_id,
                flags,
                table_name,
                column_metadata,
                ..
            }) => {
                assert_eq!(*table_id, 91);
                assert_eq!(*flags, 1);
                assert_eq!(*table_name, "int_table");
                assert_eq!(*column_metadata, vec![0, 0, 0, 0, 0, 0]);
            }
            _ => panic!("should TableMapEvent"),
        }

        match output.get(19).unwrap() {
            DeleteRows(DeleteRowsEvent {
                table_id,
                columns_number,
                flags: _,
                deleted_image_bits,
                rows,
                ..
            }) => {
                assert_eq!(*table_id, 91);
                assert_eq!(*columns_number, 6);
                assert_eq!(
                    *deleted_image_bits,
                    vec![true, true, true, true, true, true]
                );

                let rows_ = rows.clone();
                let len = &delete_val.len();
                for i in 0..*len {
                    assert_eq!(rows_.get(i).unwrap(), delete_val.get(i).unwrap());
                }
            }
            _ => panic!("should DeleteRowsEvent"),
        }
    }

    #[test]
    fn test_table_map_event_full_metadata() {
        use common::binlog::column::column_type::SrcColumnType;

        let input = include_bytes!("../../events/8.0/table_map_full_metadata/binlog.000004");
        let mut factory = EventFactory::new(false);
        let (remain, output) = factory
            .parser_bytes(input, &EventReaderOption::default())
            .unwrap();
        assert_eq!(remain.len(), 0);

        let table_map = output
            .iter()
            .find_map(|event| match event {
                TableMap(table_map) if table_map.get_table_name() == "t_full" => Some(table_map),
                _ => None,
            })
            .expect("t_full TableMapEvent");

        assert_eq!(table_map.get_database_name(), "full_meta");
        assert_eq!(table_map.get_table_name(), "t_full");
        assert_eq!(table_map.get_columns_number(), 11);
        assert_eq!(
            table_map.get_column_types(),
            vec![15, 8, 254, 254, 254, 16, 255, 3, 246, 252, 15]
        );
        assert_eq!(
            table_map.get_column_metadata_type(),
            vec![
                SrcColumnType::VarChar,
                SrcColumnType::LongLong,
                SrcColumnType::String,
                SrcColumnType::Enum,
                SrcColumnType::Set,
                SrcColumnType::Bit,
                SrcColumnType::Geometry,
                SrcColumnType::Long,
                SrcColumnType::NewDecimal,
                SrcColumnType::Blob,
                SrcColumnType::VarChar,
            ]
        );

        let infos = table_map.get_column_infos();
        assert_eq!(infos.len(), 11);

        // c_varchar: VARCHAR(64) utf8mb4, NOT NULL
        assert_eq!(infos[0].get_name(), "c_varchar");
        assert_eq!(infos[0].get_c_type(), Some(SrcColumnType::VarChar));
        assert_eq!(infos[0].get_meta(), 256);
        assert_eq!(infos[0].get_charset(), 255);
        assert!(!infos[0].is_pk());
        assert!(!infos[0].is_nullable());
        assert!(!infos[0].is_unsigned());

        // id: BIGINT UNSIGNED NOT NULL, primary key part
        assert_eq!(infos[1].get_name(), "id");
        assert_eq!(infos[1].get_c_type(), Some(SrcColumnType::LongLong));
        assert_eq!(infos[1].get_charset(), 0);
        assert!(infos[1].is_pk());
        assert!(!infos[1].is_nullable());
        assert!(infos[1].is_unsigned());

        // c_char: CHAR(10) latin1, DEFAULT NULL
        assert_eq!(infos[2].get_name(), "c_char");
        assert_eq!(infos[2].get_c_type(), Some(SrcColumnType::String));
        assert_eq!(infos[2].get_meta(), 65034);
        assert_eq!(infos[2].get_charset(), 8);
        assert!(!infos[2].is_pk());
        assert!(infos[2].is_nullable());

        // c_enum: ENUM('red','green','blue') utf8mb4, NOT NULL
        assert_eq!(infos[3].get_name(), "c_enum");
        assert_eq!(infos[3].get_c_type(), Some(SrcColumnType::Enum));
        assert_eq!(infos[3].get_meta(), 63233);
        assert_eq!(infos[3].get_charset(), 255);
        assert!(!infos[3].is_pk());
        assert!(!infos[3].is_nullable());
        assert_eq!(infos[3].get_set_enum_values(), ["red", "green", "blue"]);

        // c_set: SET('a','b','c') utf8mb4, DEFAULT NULL
        assert_eq!(infos[4].get_name(), "c_set");
        assert_eq!(infos[4].get_c_type(), Some(SrcColumnType::Set));
        assert_eq!(infos[4].get_meta(), 63489);
        assert_eq!(infos[4].get_charset(), 255);
        assert!(!infos[4].is_pk());
        assert!(infos[4].is_nullable());
        assert_eq!(infos[4].get_set_enum_values(), ["a", "b", "c"]);

        // c_bit: BIT(12) NOT NULL
        assert_eq!(infos[5].get_name(), "c_bit");
        assert_eq!(infos[5].get_c_type(), Some(SrcColumnType::Bit));
        assert_eq!(infos[5].get_meta(), 260);
        assert_eq!(infos[5].get_charset(), 0);
        assert!(!infos[5].is_pk());
        assert!(!infos[5].is_nullable());

        // c_geo: POINT NOT NULL
        assert_eq!(infos[6].get_name(), "c_geo");
        assert_eq!(infos[6].get_c_type(), Some(SrcColumnType::Geometry));
        assert_eq!(infos[6].get_meta(), 4);
        assert_eq!(infos[6].get_geo_type(), 1);
        assert!(!infos[6].is_nullable());

        // c_int: INT NOT NULL
        assert_eq!(infos[7].get_name(), "c_int");
        assert_eq!(infos[7].get_c_type(), Some(SrcColumnType::Long));
        assert_eq!(infos[7].get_charset(), 0);
        assert!(!infos[7].is_pk());
        assert!(!infos[7].is_nullable());
        assert!(!infos[7].is_unsigned());

        // c_dec: DECIMAL(10,2) DEFAULT NULL
        assert_eq!(infos[8].get_name(), "c_dec");
        assert_eq!(infos[8].get_c_type(), Some(SrcColumnType::NewDecimal));
        assert_eq!(infos[8].get_meta(), 2562);
        assert_eq!(infos[8].get_charset(), 0);
        assert!(!infos[8].is_pk());
        assert!(infos[8].is_nullable());

        // c_text: TEXT utf8mb4, DEFAULT NULL
        assert_eq!(infos[9].get_name(), "c_text");
        assert_eq!(infos[9].get_c_type(), Some(SrcColumnType::Blob));
        assert_eq!(infos[9].get_meta(), 2);
        assert_eq!(infos[9].get_charset(), 255);
        assert!(!infos[9].is_pk());
        assert!(infos[9].is_nullable());

        // code: VARCHAR(32) utf8mb4 NOT NULL, primary key part
        assert_eq!(infos[10].get_name(), "code");
        assert_eq!(infos[10].get_c_type(), Some(SrcColumnType::VarChar));
        assert_eq!(infos[10].get_meta(), 128);
        assert_eq!(infos[10].get_charset(), 255);
        assert!(infos[10].is_pk());
        assert!(!infos[10].is_nullable());

        assert_eq!(
            table_map.null_bitmap,
            vec![0, 0, 1, 0, 1, 0, 0, 0, 1, 1, 0]
        );

        let table_metadata = table_map
            .table_metadata
            .as_ref()
            .expect("FULL table metadata");
        assert_eq!(
            table_metadata.column_names.as_ref().unwrap(),
            &vec![
                "c_varchar".to_string(),
                "id".to_string(),
                "c_char".to_string(),
                "c_enum".to_string(),
                "c_set".to_string(),
                "c_bit".to_string(),
                "c_geo".to_string(),
                "c_int".to_string(),
                "c_dec".to_string(),
                "c_text".to_string(),
                "code".to_string(),
            ]
        );
        assert_eq!(table_metadata.simple_primary_keys, Some(vec![1, 10]));
        assert_eq!(table_metadata.signedness, Some(vec![true, false, false]));
        let default_charset = table_metadata.default_charset.as_ref().unwrap();
        assert_eq!(default_charset.default_charset, 255);
        assert_eq!(default_charset.charset_collations_pair, vec![(1, 8)]);
        assert_eq!(
            table_metadata
                .enum_and_set_default_charset
                .as_ref()
                .unwrap()
                .default_charset,
            255
        );
        assert_eq!(table_metadata.geometry_types, Some(vec![1]));
        assert_eq!(
            table_metadata.enum_string_values,
            Some(vec![vec![
                "red".to_string(),
                "green".to_string(),
                "blue".to_string()
            ]])
        );
        assert_eq!(
            table_metadata.set_string_values,
            Some(vec![vec![
                "a".to_string(),
                "b".to_string(),
                "c".to_string()
            ]])
        );
    }
}
