#[cfg(test)]
mod test {
    use binlog::alias::mysql::events::gtid_log_event::GtidLogEvent;
    use tracing::debug;

    use binlog::alias::mysql::events::previous_gtids_event::PreviousGtidsLogEvent;
    use binlog::alias::mysql::gtid::gtid::Gtid;
    use binlog::alias::mysql::gtid::gtid_set::GtidSet;
    use binlog::alias::mysql::gtid::uuid::Uuid;
    use binlog::events::binlog_event::BinlogEvent::{
        AnonymousGtidLog, BeginLoadQuery, DeleteRows, ExecuteLoadQueryEvent, FormatDescription,
        GtidLog, IntVar, PreviousGtidsLog, Query, Rand, Rotate, RowQuery, Stop, TableMap,
        UpdateRows, UserVar, WriteRows, XID,
    };
    use binlog::events::protocol::delete_rows_v12_event::DeleteRowsEvent;
    use binlog::events::protocol::format_description_log_event::FormatDescriptionEvent;
    use binlog::events::protocol::int_var_event::{IntVarEvent, IntVarEventType};
    use binlog::events::protocol::rotate_event::RotateEvent;
    use binlog::events::protocol::stop_event::StopEvent;
    use binlog::events::protocol::table_map_event::TableMapEvent;
    use binlog::events::protocol::update_rows_v12_event::UpdateRowsEvent;
    use binlog::events::protocol::user_var_event::{UserVarEvent, VariableValue};
    use binlog::events::protocol::write_rows_v12_event::WriteRowsEvent;
    use binlog::events::protocol::xid_event::XidLogEvent;
    use binlog::events::UserVarType;
    use binlog::factory::event_factory::{EventFactory, EventReaderOption, IEventFactory};
    use binlog::row::row_data::{RowData, UpdateRowData};

    use common::binlog::column::column_value::SrcColumnValue::{
        Blob, Decimal, Double, Float, Int, String,
    };
    use common::log::tracing_factory::TracingFactory;

    #[test]
    fn test() {
        TracingFactory::init_log(true);

        debug!("test");

        // 文件的内容
        let bytes = include_bytes!("../../data/spanish.in");
        println!("println： {:?}", bytes);
        print!("{}", std::string::String::from_utf8_lossy(bytes));
    }

    #[test]
    fn test_query() {
        let input = include_bytes!("../../events/5.7/02_query/log.bin");

        let mut factory = EventFactory::new(false);
        let (remain, output) = factory
            .parser_bytes(input, &EventReaderOption::debug())
            .unwrap();
        assert_eq!(remain.len(), 0);
        match output.get(3).unwrap() {
            Query { .. } => {}
            _ => panic!("should be query event"),
        }
    }

    #[test]
    fn test_stop() {
        let input = include_bytes!("../../events/5.7/03_stop/log.bin");
        println!("println： {:?}", input);
        debug!("log： read {:?} bytes", input);

        let mut factory = EventFactory::new(false);
        let (remain, output) = factory
            .parser_bytes(input, &EventReaderOption::default())
            .unwrap();
        assert_eq!(remain.len(), 0);
        match output.get(2).unwrap() {
            Stop(StopEvent { .. }) => {}
            _ => panic!("should be stop event"),
        }
    }

    #[test]
    fn test_rotate() {
        let input = include_bytes!("../../events/5.7/04_rotate/log.bin");
        let mut factory = EventFactory::new(false);
        let (remain, output) = factory
            .parser_bytes(input, &EventReaderOption::default())
            .unwrap();
        assert_eq!(remain.len(), 0);
        match output.get(2).unwrap() {
            Rotate(RotateEvent {
                binlog_filename,
                binlog_position,
                ..
            }) => {
                assert_eq!(binlog_filename, "mysql_bin.000002");
                assert_eq!(*binlog_position, 4);
            }
            _ => panic!("should be rotate"),
        }
    }

    #[test]
    fn test_intvar() {
        let input = include_bytes!("../../events/5.7/05_intvar/log.bin");
        let mut factory = EventFactory::new(false);
        let (remain, output) = factory
            .parser_bytes(input, &EventReaderOption::default())
            .unwrap();
        assert_eq!(remain.len(), 0);
        match output.get(8).unwrap() {
            IntVar(IntVarEvent { e_type, value, .. }) => {
                assert_eq!(e_type, &IntVarEventType::LastInsertIdEvent);
                assert_eq!(*value, 0);
            }
            _ => panic!("should be intvar"),
        }
    }

    #[test]
    fn test_rand() {
        let input = include_bytes!("../../events/5.7/13_rand/log.bin");
        let mut factory = EventFactory::new(false);
        let (remain, output) = factory
            .parser_bytes(input, &EventReaderOption::default())
            .unwrap();
        assert_eq!(remain.len(), 0);
        match output.get(8).unwrap() {
            Rand { seed1, seed2, .. } => {
                assert_eq!(*seed1, 694882935);
                assert_eq!(*seed2, 292094996);
            }
            _ => panic!("should be rand"),
        }
    }

    #[test]
    fn test_user_var() {
        let input = include_bytes!("../../events/5.7/14_user_var/log.bin");
        let mut factory = EventFactory::new(false);
        let (remain, output) = factory
            .parser_bytes(input, &EventReaderOption::default())
            .unwrap();
        assert_eq!(remain.len(), 0);
        // TODO need to test other types & null var
        match output.get(9).unwrap() {
            UserVar(UserVarEvent {
                name,
                value:
                    Some(VariableValue {
                        is_null: _,
                        var_type: _,
                        d_type,
                        collation,
                        ..
                    }),
                ..
            }) => {
                assert_eq!(name, "val_s");
                assert_eq!(*d_type, Some(UserVarType::STRING));
                assert_eq!(*collation, Some(33));
                // assert_eq!(
                //     *value,
                //     Some(vec![116, 101, 115, 116, 32, 98, 108, 111, 103])
                // )
            }
            _ => panic!("should be user var"),
        }
        match output.get(10).unwrap() {
            UserVar(UserVarEvent {
                name,
                value:
                    Some(VariableValue {
                        is_null: _,
                        var_type: _,
                        d_type,
                        collation,
                        ..
                    }),
                ..
            }) => {
                assert_eq!(name, "val_i");
                assert_eq!(*d_type, Some(UserVarType::INT));
                assert_eq!(*collation, Some(33));
                // assert_eq!(*value, Some(vec![100, 0, 0, 0, 0, 0, 0, 0]))
            }
            _ => panic!("should be user var"),
        }
        match output.get(11).unwrap() {
            UserVar(UserVarEvent {
                name,
                value:
                    Some(VariableValue {
                        is_null: _,
                        var_type: _,
                        d_type,
                        collation,
                        ..
                    }),
                ..
            }) => {
                assert_eq!(name, "val_d");
                assert_eq!(*d_type, Some(UserVarType::DECIMAL));
                assert_eq!(*collation, Some(33));
                // assert_eq!(*value, Some(vec![03, 02, 129, 0]))
            }
            _ => panic!("should be user var"),
        }
    }

    #[test]
    fn test_format_desc() {
        let input = include_bytes!("../../events/5.7/15_format_desc/log.bin");
        let mut factory = EventFactory::new(false);
        let (remain, output) = factory
            .parser_bytes(input, &EventReaderOption::default())
            .unwrap();
        assert_eq!(remain.len(), 0);
        assert_eq!(output.len(), 3);
        match output.get(0).unwrap() {
            FormatDescription(FormatDescriptionEvent {
                binlog_version,
                server_version: mysql_server_version,
                create_timestamp,
                ..
            }) => {
                assert_eq!(*binlog_version, 4);
                assert_eq!(mysql_server_version, "5.7.30-log");
                assert_eq!(*create_timestamp, 1596175634)
            }
            _ => panic!("should be format desc"),
        }
    }

    #[test]
    fn test_xid() {
        let input = include_bytes!("../../events/5.7/16_xid/log.bin");
        let mut factory = EventFactory::new(false);
        let (remain, output) = factory
            .parser_bytes(input, &EventReaderOption::default())
            .unwrap();
        assert_eq!(remain.len(), 0);
        match output.get(10).unwrap() {
            XID(XidLogEvent { xid, .. }) => {
                assert_eq!(*xid, 41);
            }
            _ => panic!("should be xid"),
        }
    }

    #[test]
    fn test_table_map() {
        use common::binlog::column::column_type::SrcColumnType::Long;
        use common::binlog::column::column_type::SrcColumnType::VarChar;

        // TODO need to test more column types
        let input = include_bytes!("../../events/5.7/19_table_map/log.bin");
        let mut factory = EventFactory::new(false);
        let (remain, output) = factory
            .parser_bytes(input, &EventReaderOption::default())
            .unwrap();
        assert_eq!(remain.len(), 0);
        match output.get(8).unwrap() {
            TableMap(TableMapEvent {
                table_id,
                table_name,
                flags,
                column_metadata,
                column_metadata_type,
                null_bitmap,
                ..
            }) => {
                assert_eq!(*table_id, 110);
                assert_eq!(table_name, "boxercrab");
                assert_eq!(*flags, 1);
                assert_eq!(*column_metadata_type, vec![Long, VarChar]);
                assert_eq!(*column_metadata, vec![0, 160]);
                assert_eq!(*null_bitmap, vec![0, 0]);
            }
            _ => panic!("should be table_map"),
        }
    }

    #[test]
    fn test_row_query() {
        let input = include_bytes!("../../events/5.7/29_row_query/log.bin");
        let mut factory = EventFactory::new(false);
        let (remain, output) = factory
            .parser_bytes(input, &EventReaderOption::default())
            .unwrap();
        assert_eq!(remain.len(), 0);
        match output.get(8).unwrap() {
            RowQuery { query_text, .. } => assert_eq!(
                query_text,
                "INSERT INTO `boxercrab` (`title`) VALUES ('hahhhhhhhhh')"
            ),
            _ => panic!("should be row_query"),
        }
    }

    #[test]
    fn test_begin_load_query_and_exec_load_query() {
        let input = include_bytes!("../../events/5.7/17_18_load/log.bin");
        let mut factory = EventFactory::new(false);
        let (remain, output) = factory
            .parser_bytes(input, &EventReaderOption::default())
            .unwrap();
        assert_eq!(remain.len(), 0);
        match output.get(4).unwrap() {
            BeginLoadQuery {
                file_id,
                block_data,
                ..
            } => {
                assert_eq!(*file_id, 1);
                assert_eq!(block_data, "1,\"abc\"\n");
            }
            _ => panic!("should be begin load query"),
        };
        match output.get(5).unwrap() {
            ExecuteLoadQueryEvent {
                thread_id,
                file_id,
                start_pos,
                end_pos,
                schema,
                query,
                ..
            } => {
                assert_eq!(*thread_id, 23);
                assert_eq!(*file_id, 1);
                assert_eq!(*start_pos, 9);
                assert_eq!(*end_pos, 37);
                assert_eq!(schema, "default");
                assert_eq!(query, "LOAD DATA INFILE '/tmp/data.txt' INTO TABLE `boxercrab` FIELDS TERMINATED BY ',' OPTIONALLY  ENCLOSED BY '\"' ESCAPED BY '\\\\' LINES TERMINATED BY '\\n' (`i`, `c`)");
            }
            _ => panic!("should be exec load query"),
        }
    }

    #[test]
    fn test_write_rows_v2() {
        let input = include_bytes!("../../events/5.7/30_write_rows_v2/log.bin");
        let mut factory = EventFactory::new(false);
        let (remain, output) = factory
            .parser_bytes(input, &EventReaderOption::default())
            .unwrap();
        assert_eq!(remain.len(), 0);

        let _row_data = RowData::new_with_cells(vec![
            Some(common::binlog::column::column_value::SrcColumnValue::BigInt(1)),
            Some(common::binlog::column::column_value::SrcColumnValue::String("abcde".to_string())),
        ]);

        match output.get(10).unwrap() {
            WriteRows(WriteRowsEvent {
                table_id,
                columns_number,
                rows: _,
                ..
            }) => {
                assert_eq!(*table_id, 111);
                assert_eq!(*columns_number, 2);
                // assert_eq!(*rows, vec![row_data])
            }
            _ => panic!("should write_rows_v2"),
        }
    }

    #[test]
    fn test_update_rows_v2() {
        let input = include_bytes!("../../events/5.7/31_update_rows_v2/log.bin");
        let mut factory = EventFactory::new(false);
        let (_remain, output) = factory
            .parser_bytes(input, &EventReaderOption::default())
            .unwrap();
        let update_row = output.get(5).unwrap();
        let abc = "abc".to_string();
        let xd = "xd".to_string();
        let abc_bytes = vec![97, 98, 99];
        let xd_bytes = vec![120, 100];

        // values
        let before_update: RowData = RowData {
            cells: vec![
                Some(Int(1)),
                Some(String(abc.clone())),
                Some(String(abc.clone())),
                Some(Blob(abc_bytes.clone())),
                Some(Blob(abc_bytes.clone())),
                Some(Blob(abc_bytes.clone())),
                Some(Float(1.0)),
                Some(Double(2.0)),
                Some(Decimal("3.0000".to_string())), // NewDecimal(vec![128, 0, 3, 0, 0])
            ],
        };
        let after_update: RowData = RowData {
            cells: vec![
                Some(Int(1)),
                Some(String(xd.clone())),
                Some(String(xd.clone())),
                Some(Blob(xd_bytes.clone())),
                Some(Blob(xd_bytes.clone())),
                Some(Blob(xd_bytes.clone())),
                Some(Float(4.0)),
                Some(Double(4.0)),
                Some(Decimal("4.0000".to_string())), //  NewDecimal(vec![128, 0, 4, 0, 0])
            ],
        };
        let row = UpdateRowData::new(before_update, after_update);
        let values = vec![row];
        match update_row {
            UpdateRows(UpdateRowsEvent { table_id, rows, .. }) => {
                assert_eq!(*table_id, 208);

                let rows_ = rows.clone();
                let len = &values.len();
                for i in 0..*len {
                    assert_eq!(rows_.get(i).unwrap(), values.get(i).unwrap());
                }
            }
            _ => panic!("should be update_row_v2"),
        }
    }

    #[test]
    fn test_delete_rows_v2() {
        let input = include_bytes!("../../events/5.7/32_delete_rows_v2/log.bin");
        let mut factory = EventFactory::new(false);
        let (remain, output) = factory
            .parser_bytes(input, &EventReaderOption::default())
            .unwrap();
        assert_eq!(remain.len(), 0);
        match output.get(16).unwrap() {
            DeleteRows(DeleteRowsEvent {
                table_id,
                columns_number,
                rows: _,
                ..
            }) => {
                assert_eq!(*table_id, 112);
                assert_eq!(*columns_number, 2);
                // assert_eq!(
                //     *rows,
                //     vec![vec![
                //         Long(vec![1, 0, 0, 0]),
                //         VarChar(vec![97, 98, 99, 100, 101])
                //     ]]
                // )
            }
            _ => panic!("should be delete rows v2"),
        }
    }

    #[test]
    fn test_gtid() {
        let input = include_bytes!("../../events/5.7/33_35_gtid_prev_gtid/log.bin");
        let mut factory = EventFactory::new(false);
        let (remain, output) = factory
            .parser_bytes(input, &EventReaderOption::default())
            .unwrap();

        let gt = Gtid::new(
            Uuid::parse("80549ecc-d2f2-11ea-b790-0242ac130002".to_string()).unwrap(),
            1,
        );
        assert_eq!(remain.len(), 0);
        match output.get(2).unwrap() {
            GtidLog(GtidLogEvent {
                commit_flag,
                gtid,
                lt_type,
                last_committed,
                sequence_number,
                ..
            }) => {
                assert_eq!(*commit_flag, 1);
                assert_eq!(gtid.source_id, gt.source_id);
                assert_eq!(gtid.transaction_id, gt.transaction_id);
                assert_eq!(*lt_type, 2);
                assert_eq!(*last_committed, 0);
                assert_eq!(*sequence_number, 1);
            }
            _ => panic!("should be gtid"),
        }
    }

    #[test]
    fn test_anonymous_gtid() {
        let input = include_bytes!("../../events/5.7/34_anonymous_gtid/log.bin");
        let mut factory = EventFactory::new(false);
        let (remain, output) = factory
            .parser_bytes(input, &EventReaderOption::default())
            .unwrap();

        let gt = Gtid::new(
            Uuid::parse("00000000-0000-0000-0000-000000000000".to_string()).unwrap(),
            0,
        );
        assert_eq!(remain.len(), 0);
        match output.get(2).unwrap() {
            AnonymousGtidLog(GtidLogEvent {
                commit_flag,
                gtid,
                lt_type,
                last_committed,
                sequence_number,
                ..
            }) => {
                assert_eq!(*commit_flag, 1);

                // assert_eq!(sid, "00000000-0000-0000-0000-000000000000");
                // assert_eq!(gno, "00000000");
                assert_eq!(gtid.source_id, gt.source_id);
                assert_eq!(gtid.transaction_id, gt.transaction_id);

                assert_eq!(*lt_type, 2);
                assert_eq!(*last_committed, 0);
                assert_eq!(*sequence_number, 1);
            }
            _ => panic!("should be anonymous gtid"),
        }
    }

    #[test]
    fn test_previous_gtid() {
        let input = include_bytes!("../../events/5.7/33_35_gtid_prev_gtid/log.bin");
        let mut factory = EventFactory::new(false);
        let (remain, output) = factory
            .parser_bytes(input, &EventReaderOption::default())
            .unwrap();

        let expect_gtid = GtidSet::new();
        assert_eq!(remain.len(), 0);
        match output.get(1).unwrap() {
            PreviousGtidsLog(PreviousGtidsLogEvent { gtid_sets, .. }) => {
                // uuid_sets is vec![0, 0, 0, 0]
                assert_eq!(gtid_sets.uuid_sets.len(), expect_gtid.uuid_sets.len());
            }
            _ => panic!("should be previous gtid"),
        }
    }
}
