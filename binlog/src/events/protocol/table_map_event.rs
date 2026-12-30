use crate::binlog_server::{TABLE_MAP, TABLE_MAP_META};
use crate::decoder::table_cache_manager::TableCacheManager;
use crate::events::declare::log_event::LogEvent;
use crate::events::event_header::Header;
use crate::events::event_raw::HeaderRef;
use crate::events::log_context::{ILogContext, LogContextRef};
use crate::events::BuildType;
use crate::metadata::table_metadata::TableMetadata;
use crate::row::decimal::get_meta;
use crate::utils::{read_bitmap_little_endian_bits, read_len_enc_num, read_string};
use byteorder::{LittleEndian, ReadBytesExt};
use common::binlog::column::column_type::SrcColumnType;
use common::err::decode_error::ReError;
use common::err::CResult;
use serde::Serialize;
use std::collections::HashMap;
use std::io::{Cursor, Read, Seek, SeekFrom};
use std::sync::{Arc, Mutex};
use tracing::error;

/// The event has table defition for row events.
/// <a href="https://github.com/mysql/mysql-server/blob/mysql-cluster-8.0.22/libbinlogevents/include/rows_event.h#L521">See more</a>
#[derive(Debug, Serialize, PartialEq, Eq, Clone)]
pub struct TableMapEvent {
    header: Header,

    /////////////////////////////////////////////////////
    //  post-header
    /////////////////////////////////////////////////////
    /// 操作的表的table_id,  table_id take 6 bytes in buffer
    pub table_id: u64,
    /// 目前版本没有用，都是0，保留给之后的版本使用
    pub flags: u16,

    /////////////////////////////////////////////////////
    //  event-body
    /////////////////////////////////////////////////////
    /// Gets database name of the changed table.  the end with [00] term sign in layout
    schema_length: u8,
    /// schema
    database_name: String,

    /// Gets name of the changed table.  the end with [00] term sign in layout
    table_name_length: u8,
    pub table_name: String,

    /// len encoded integer
    columns_number: u64,

    /// Gets column types of the changed table 字段类型的枚举值， 与  column_metadata_type 对应
    column_types: Vec<u8>,
    /// Gets columns metadata meta 值
    pub column_metadata: Vec<u16>,
    /// Gets columns metadata 字段类型， 每个枚举的值与column_types 对应
    pub column_metadata_type: Vec<SrcColumnType>,

    /// 列信息，包含上述 column_types、column_metadata、column_metadata_type、null_bitmap
    column_infos: Vec<ColumnInfo>,

    /// Gets columns nullability， 用于标识某一列是否允许为 null
    pub null_bitmap: Vec<u8>,

    /// Gets table metadata for MySQL 5.6+
    pub table_metadata: Option<TableMetadata>,

    /// 构造来源： BINLOG、DUMP
    pub build_type: BuildType,
}

#[derive(Debug, Serialize, PartialEq, Eq, Clone)]
pub struct ColumnInfo {
    name: String,

    /// Gets column types of the changed table
    // Gets column types of the changed table： column_types: Vec<u8>
    b_type: Option<u8>,
    // Gets column types of the changed table： column_types: Vec<SrcColumnTypes>
    c_type: Option<SrcColumnType>,

    /// Gets columns metadata: column_metadata: Vec<SrcColumnTypes>
    meta: u16,

    /// Gets columns nullability: null_bitmap: Vec<u8>
    /// 大于0 则为true，否则为 false
    nullable: u8,

    unsigned: bool,
    pk: bool,
    set_enum_values: Vec<String>,
    charset: u8,

    geo_type: u32,
    // geo_type: u8,
    visibility: bool,
    array: bool,
}

impl Default for TableMapEvent {
    fn default() -> Self {
        TableMapEvent {
            header: Header::default(),
            table_id: 0,
            flags: 0,
            schema_length: 0,
            database_name: "".to_string(),
            table_name_length: 0,
            table_name: "".to_string(),
            columns_number: 0,
            column_types: vec![],
            column_metadata: vec![],
            column_metadata_type: vec![],
            column_infos: vec![],
            null_bitmap: vec![],
            table_metadata: Some(TableMetadata::default()),
            build_type: BuildType::BINLOG,
        }
    }
}

impl TableMapEvent {
    pub fn get_table_id(&self) -> u64 {
        self.table_id
    }

    pub fn get_columns_number(&self) -> u64 {
        self.columns_number
    }

    /// Gets column types of the changed table
    pub fn get_column_types(&self) -> Vec<u8> {
        self.column_types.clone()
    }

    /// Gets column types of the changed table
    pub fn get_column_metadata_type(&self) -> Vec<SrcColumnType> {
        self.column_metadata_type.clone()
    }

    /// 返回解析出的列信息
    pub fn get_column_infos(&self) -> &[ColumnInfo] {
        self.column_infos.as_slice()
    }

    pub fn get_database_name(&self) -> String {
        self.database_name.clone()
    }

    pub fn get_table_name(&self) -> String {
        self.table_name.clone()
    }

    pub fn len(&self) -> i32 {
        self.header.get_event_length() as i32
    }

    pub fn set_table_name(&mut self, table_name: String) {
        self.table_name = table_name;
    }
}

impl TableMapEvent {
    pub fn new(
        header: Header,
        table_id: u64,
        flags: u16,
        schema_length: u8,
        schema: String,
        table_name_length: u8,
        table_name: String,
        column_count: u64,
        column_types: Vec<u8>,
        column_metadata: Vec<u16>,
        column_metadata_type: Vec<SrcColumnType>,
        column_infos: Vec<ColumnInfo>,
        null_bitmap: Vec<u8>,
        table_metadata: Option<TableMetadata>,
    ) -> TableMapEvent {
        TableMapEvent {
            header,
            table_id,
            flags,
            schema_length,
            database_name: schema,
            table_name_length,
            table_name,
            columns_number: column_count,
            column_types,
            column_metadata,
            column_metadata_type,
            column_infos,
            null_bitmap,
            table_metadata,
            build_type: BuildType::BINLOG,
        }
    }

    pub fn copy(source: &TableMapEvent) -> Self {
        TableMapEvent::new(
            source.header.clone(),
            source.table_id.clone(),
            source.flags.clone(),
            source.schema_length.clone(),
            source.database_name.clone(),
            source.table_name_length.clone(),
            source.table_name.clone(),
            source.columns_number.clone(),
            source.column_types.clone(),
            source.column_metadata.clone(),
            source.column_metadata_type.clone(),
            source.column_infos.clone(),
            source.null_bitmap.clone(),
            source.table_metadata.clone(),
        )
    }

    fn parse_metadata(
        cursor: &mut Cursor<&[u8]>,
        column_types: &Vec<u8>,
    ) -> CResult<(u32, Vec<u16>, Vec<SrcColumnType>)> {
        let mut metadata = vec![0u16; column_types.len()];
        let mut metadata_type = Vec::<SrcColumnType>::with_capacity(column_types.len());

        let mut _size: u32 = 0u32;

        // See https://mariadb.com/kb/en/library/rows_event_v1/#column-data-formats
        for idx in 0..column_types.len() {
            let column_type = column_type_from_u8(column_types[idx])?;

            let column_type = if column_type == SrcColumnType::Array {
                let v = cursor.read_u8()?;
                column_type_from_u8(v)?
            } else {
                column_type
            };

            let (meta, meta_type) = match column_type {
                // 1 byte metadata
                // SrcColumnTypes::TinyBlob |
                // SrcColumnTypes::MediumBlob |
                // SrcColumnTypes::LongBlob |
                SrcColumnType::Blob => {
                    let meta = cursor.read_u8()?;
                    _size += 1;
                    (meta as u16, SrcColumnType::Blob)
                }
                SrcColumnType::Double => {
                    let meta = cursor.read_u8()?;
                    _size += 1;
                    (meta as u16, SrcColumnType::Double)
                }
                SrcColumnType::Float => {
                    let meta = cursor.read_u8()?;
                    _size += 1;
                    (meta as u16, SrcColumnType::Float)
                }
                SrcColumnType::Geometry => {
                    let meta = cursor.read_u8()?;
                    _size += 1;
                    (meta as u16, SrcColumnType::Geometry)
                }
                SrcColumnType::Time2 => {
                    let meta = cursor.read_u8()?;
                    _size += 1;
                    (meta as u16, SrcColumnType::Time2)
                }
                SrcColumnType::DateTime2 => {
                    let meta = cursor.read_u8()?;
                    _size += 1;
                    (meta as u16, SrcColumnType::DateTime2)
                }
                SrcColumnType::Timestamp2 => {
                    let meta = cursor.read_u8()?;
                    _size += 1;
                    (meta as u16, SrcColumnType::Timestamp2)
                }
                SrcColumnType::Json => {
                    let meta = cursor.read_u8()?;
                    _size += 1;
                    (meta as u16, SrcColumnType::Json)
                }

                // 2 bytes little endian
                SrcColumnType::Bit => {
                    let meta = cursor.read_u16::<LittleEndian>()?;
                    _size += 2;
                    (meta, /*  u16 --> 2 u8 */ SrcColumnType::Bit)
                }
                SrcColumnType::VarChar => {
                    let meta = cursor.read_u16::<LittleEndian>()?;
                    _size += 2;
                    (meta, SrcColumnType::VarChar)
                }
                SrcColumnType::Decimal | SrcColumnType::NewDecimal => {
                    // precision
                    let precision = cursor.read_u8()? as u16;
                    let decimals = cursor.read_u8()?;
                    let x = get_meta(precision, decimals);

                    _size += 2;
                    (x, SrcColumnType::NewDecimal)
                }

                // 2 bytes big endian
                // log_event.h : The first byte is always MYSQL_TYPE_VAR_STRING (i.e., 253). The second byte is the
                // field size, i.e., the number of bytes in the representation of size of the string: 3 or 4.
                SrcColumnType::Enum | SrcColumnType::Set => {
                    /*
                     * log_event.h : The first byte is always
                     * MYSQL_TYPE_VAR_STRING (i.e., 253). The second byte is the
                     * field size, i.e., the number of bytes in the
                     * representation of size of the string: 3 or 4.
                     */
                    // real_type, read_u16::<BigEndian>()?
                    let t = cursor.read_u8()? as u16;
                    let mut x = t << 8;
                    // pack or field length
                    let len = cursor.read_u8()?;
                    x += len as u16;

                    _size += 2;
                    (x, column_type.clone())
                }
                SrcColumnType::VarString => {
                    let t = cursor.read_u8()? as u16;
                    let mut x = t << 8;
                    // pack or field length
                    let len = cursor.read_u8()?;
                    x += len as u16;

                    let real_type = get_real_type(SrcColumnType::VarString as u8, x);
                    _size += 2;
                    (x, column_type_from_u8(real_type)?)
                }
                SrcColumnType::String => {
                    let t = cursor.read_u8()? as u16;
                    let mut x = t << 8;
                    // pack or field length
                    let len = cursor.read_u8()?;
                    x += len as u16;

                    let real_type = get_real_type(SrcColumnType::String as u8, x);
                    _size += 2;
                    (x, column_type_from_u8(real_type)?)
                }
                // 类型的默认 meta 值， 包含 Tiny, Short, Int24, Long, LongLong...
                _ => (0, column_type.clone()),
            };
            metadata[idx] = meta;
            metadata_type.push(meta_type);
        }

        Ok((_size, metadata, metadata_type))
    }

    fn filled_column_info(
        table_cache_manager: Option<&TableCacheManager>,
        schema: &str,
        table_name: &str,
        column_count: usize,
        column_info_maps: &mut Vec<ColumnInfo>,
    ) -> CResult<()> {
        if let Some(tm) = table_cache_manager {
            if tm.contains(table_name) {
                let cache_table_info = tm
                    .get(table_name)
                    .ok_or_else(|| ReError::Error(format!("table_cache_manager get {} error", table_name)))?;

                let _default_columns = vec![];
                let columns = cache_table_info.get_columns().unwrap_or(&_default_columns);
                if columns.len() == column_count {
                    for idx in 0..column_count {
                        if let (Some(column), Some(column_info)) =
                            (columns.get(idx), column_info_maps.get_mut(idx))
                        {
                            column_info.set_name(column.get_name());
                        }
                    }
                } else {
                    error!(
                        "TABLE_MAP_EVENT 中，库表{}.{}解析列大小 {} 与元数据列大小 {} 不一致！",
                        &schema,
                        &table_name,
                        column_count,
                        columns.len()
                    );
                }
            }
        }
        Ok(())
    }
}

/// Parse a raw column type byte into a `SrcColumnType`.
pub(crate) fn column_type_from_u8(value: u8) -> CResult<SrcColumnType> {
    SrcColumnType::try_from(value)
        .map_err(|_| ReError::Error(format!("invalid column type: {}", value)))
}

/// Resolve the real column type from the column type and metadata stored in
/// TABLE_MAP_EVENT.
///
/// MySQL packs ENUM/SET (and long CHAR fields, see MySQL bug #37426) into the
/// `MYSQL_TYPE_STRING` metadata: the first metadata byte contains the real
/// type, possibly with length bits packed into bits 4-5. `MYSQL_TYPE_VAR_STRING`
/// metadata can also carry ENUM/SET as its real type. BIT and GEOMETRY keep
/// their own type regardless of metadata bytes.
/// 
/// 覆盖 MYSQL_TYPE_STRING（含长 CHAR 的 #37426 编码及 ENUM/SET 提取）、VAR_STRING、ENUM、SET、BIT、GEOMETRY；
/// parse_metadata 与 ColumnInfo.c_type 使用解析后的真实类型；
/// 移除元数据路径中的 unwrap()/expect，改为返回 ReError；
/// 修正 nullable 位图填充方向。
pub fn get_real_type(type_: u8, meta: u16) -> u8 {
    match type_ {
        t if t == SrcColumnType::String as u8 => {
            if meta < 256 {
                return t;
            }
            let byte0 = (meta >> 8) as u8;
            if byte0 == 0 {
                return t;
            }
            let real_type = if (byte0 & 0x30) != 0x30 {
                // a long CHAR() field: see MySQL bug #37426
                byte0 | 0x30
            } else {
                byte0
            };
            match real_type {
                x if x == SrcColumnType::Enum as u8
                    || x == SrcColumnType::Set as u8
                    || x == SrcColumnType::String as u8 => real_type,
                _ => t,
            }
        }
        t if t == SrcColumnType::VarString as u8 => {
            if meta < 256 {
                return t;
            }
            let byte0 = (meta >> 8) as u8;
            match byte0 {
                x if x == SrcColumnType::Enum as u8
                    || x == SrcColumnType::Set as u8
                    || x == SrcColumnType::String as u8
                    || x == SrcColumnType::VarString as u8 => x,
                _ => t,
            }
        }
        t if t == SrcColumnType::Enum as u8
            || t == SrcColumnType::Set as u8
            || t == SrcColumnType::Bit as u8
            || t == SrcColumnType::Geometry as u8 => t,
        _ => type_,
    }
}

impl Default for ColumnInfo {
    fn default() -> Self {
        ColumnInfo {
            b_type: None,
            c_type: None,
            meta: 0,
            name: "".to_string(),
            unsigned: false,
            pk: false,
            set_enum_values: vec![],
            charset: 0,
            geo_type: 0,
            nullable: 0,
            visibility: false,
            array: false,
        }
    }
}

impl ColumnInfo {
    fn new(b_type: u8) -> CResult<Self> {
        Ok(ColumnInfo {
            b_type: Some(b_type),
            c_type: Some(column_type_from_u8(b_type)?),
            meta: 0,
            nullable: 0,
            name: "".to_string(),
            unsigned: false,
            pk: false,
            set_enum_values: vec![],
            charset: 0,
            geo_type: 0,
            visibility: false,
            array: false,
        })
    }

    fn set_c_type(&mut self, c_type: SrcColumnType) {
        self.c_type = Some(c_type);
    }

    pub fn get_charset(&self) -> u8 {
        self.charset
    }

    pub fn is_pk(&self) -> bool {
        self.pk
    }

    pub fn is_nullable(&self) -> bool {
        self.nullable != 0
    }

    pub fn is_unsigned(&self) -> bool {
        self.unsigned
    }

    pub fn get_geo_type(&self) -> u32 {
        self.geo_type
    }

    pub fn get_set_enum_values(&self) -> &[String] {
        self.set_enum_values.as_slice()
    }

    pub fn get_c_type(&self) -> Option<SrcColumnType> {
        self.c_type.clone()
    }

    pub fn get_type(&self) -> Option<u8> {
        self.b_type
    }

    pub fn get_name(&self) -> String {
        self.name.clone()
    }

    pub fn set_name(&mut self, name: String) {
        self.name = name;
    }

    pub fn set_enum_values(&mut self, set_enum_values: Vec<String>) {
        self.set_enum_values = set_enum_values;
    }

    pub fn set_unsigned(&mut self, unsigned: bool) {
        self.unsigned = unsigned;
    }

    pub fn set_pk(&mut self, pk: bool) {
        self.pk = pk;
    }

    pub fn set_charset(&mut self, charset: u8) {
        self.charset = charset;
    }

    pub fn set_visibility(&mut self, visibility: bool) {
        self.visibility = visibility;
    }

    pub fn get_meta(&self) -> u16 {
        self.meta
    }

    pub fn set_meta(&mut self, meta: u16) {
        self.meta = meta;
    }

    pub fn set_nullable(&mut self, nullable: u8) {
        self.nullable = nullable;
    }

    pub fn set_geo_type(&mut self, geo_type: u32) {
        self.geo_type = geo_type;
    }
}

impl LogEvent for TableMapEvent {
    fn get_type_name(&self) -> String {
        "TableMapEvent".to_string()
    }

    fn len(&self) -> i32 {
        self.header.get_event_length() as i32
    }

    fn parse(
        cursor: &mut Cursor<&[u8]>,
        header: HeaderRef,
        context: LogContextRef,
        _table_map: Option<&HashMap<u64, TableMapEvent>>,
        table_cache_manager: Option<&TableCacheManager>,
    ) -> Result<Self, ReError>
    where
        Self: Sized,
    {
        let _common_header_len = context.borrow().get_format_description().common_header_len;
        let _query_post_header_len = context
            .borrow()
            .get_format_description()
            .get_post_header_len(header.borrow_mut().get_event_type() as usize);

        let mut column_info_maps: Vec<ColumnInfo> = Vec::new();

        /* post-header部分 */
        let table_id = cursor.read_u48::<LittleEndian>()?;

        // Reserved bytes, Reserved for future use; currently always 0
        let flags = cursor.read_u16::<LittleEndian>()?;
        // cursor.seek(SeekFrom::Current(2))?;

        /* event-body部分 */
        // Database name is null terminated
        let schema_length = cursor.read_u8()?;
        let schema = read_string(cursor, schema_length as usize)?;
        // term is le_u8, eq 0
        cursor.seek(SeekFrom::Current(1))?;

        // Table name is null terminated
        let table_name_length = cursor.read_u8()?;
        let table_name = read_string(cursor, table_name_length as usize)?;
        // term is le_u8, eq 0
        let term = cursor.read_u8()?;
        if term != 0 {
            return Err(ReError::Error(format!(
                "invalid table map event: expected null terminator after table name, got {}",
                term
            )));
        }
        // cursor.seek(SeekFrom::Current(1))?;

        // Read column information
        let (_, column_count) = read_len_enc_num(cursor)?;
        let mut /* type is Vec<u8>*/ column_types = vec![0u8; column_count as usize];
        cursor.read_exact(&mut column_types)?;
        for t in &column_types {
            column_info_maps.push(ColumnInfo::new(*t)?);
        }
        // filled column_info_maps#name
        TableMapEvent::filled_column_info(
            table_cache_manager,
            &schema,
            &table_name,
            column_count as usize,
            &mut column_info_maps,
        )?;

        // parse_metadata len
        let (_, _column_metadata_length) = read_len_enc_num(cursor)?;
        // parse_metadata
        let (_m_size, column_metadata_val, column_metadata) =
            TableMapEvent::parse_metadata(cursor, &column_types)?;
        for idx in 0..column_metadata_val.len() {
            let column_info = column_info_maps.get_mut(idx).ok_or_else(|| {
                ReError::Error(format!("table map metadata index {} out of range", idx))
            })?;
            column_info.set_meta(column_metadata_val[idx]);
            if let Some(resolved) = column_metadata.get(idx) {
                column_info.set_c_type(resolved.clone());
            }
        }

        let null_bitmap = read_bitmap_little_endian_bits(cursor, column_count as usize)?;
        for idx in 0..column_count as usize {
            let bit = null_bitmap.get(idx).copied().unwrap_or(0);
            let column_info = column_info_maps.get_mut(idx).ok_or_else(|| {
                ReError::Error(format!("table map column index {} out of range", idx))
            })?;
            column_info.set_nullable(if bit != 0 { 1 } else { 0 });
        }

        let mut table_metadata = None;
        let position = cursor.position() as usize;
        let ref_len = cursor.get_ref().len();
        if position + 4 < ref_len {
            // Table metadata is supported in MySQL 5.6+ and MariaDB 10.5+.
            // After null_bits field, there are some new fields for extra metadata.
            let shard_column_info_maps = Arc::new(Mutex::new(&mut column_info_maps));

            let mut extra_metadata_vec = vec![0u8; (ref_len - position - 4) as usize];
            cursor.read_exact(&mut extra_metadata_vec)?;
            let mut extra_metadata_cursor = Cursor::new(extra_metadata_vec.as_slice());
            let extra_metadata = TableMetadata::read_extra_metadata(
                &mut extra_metadata_cursor,
                &column_types,
                shard_column_info_maps.clone(),
            )?;

            // Table metadata is supported in MySQL 5.6+ and MariaDB 10.5+.
            table_metadata = Some(extra_metadata);
        }

        // println!("{:?}", &column_info_maps);

        let checksum = cursor.read_u32::<LittleEndian>()?;
        header.borrow_mut().update_checksum(checksum);

        if let Ok(mut mapping) = TABLE_MAP.lock() {
            mapping.insert(table_id, column_metadata.clone());
        }
        if let Ok(mut mapping) = TABLE_MAP_META.lock() {
            mapping.insert(table_id, column_metadata_val.clone());
        }

        Ok(TableMapEvent {
            header: Header::copy(header),
            table_id,
            flags,
            schema_length,
            database_name: schema.clone(),
            table_name_length,
            table_name: table_name.clone(),
            columns_number: column_count,
            column_types,
            column_metadata: column_metadata_val,
            column_metadata_type: column_metadata,
            column_infos: column_info_maps,
            null_bitmap,
            table_metadata,
            build_type: BuildType::BINLOG,
        })
    }
}

#[cfg(test)]
mod test {
    use crate::events::declare::log_event::LogEvent;
    use crate::events::event_header::Header;
    use crate::events::event_raw::HeaderRef;
    use crate::events::log_context::LogContext;
    use crate::events::protocol::table_map_event::TableMapEvent;
    use std::cell::RefCell;
    use std::io::Cursor;
    use std::rc::Rc;

    #[test]
    fn test_1() {
        assert_eq!(1, 1);
    }

    #[test]
    fn test_get_real_type() {
        use crate::events::protocol::table_map_event::get_real_type;
        use common::binlog::column::column_type::SrcColumnType;

        let string = SrcColumnType::String as u8;
        let var_string = SrcColumnType::VarString as u8;

        // short CHAR: metadata first byte is the real type
        assert_eq!(get_real_type(string, 0xFE0A), string);
        // long CHAR(): real type is packed with the length high bits (bug #37426)
        assert_eq!(get_real_type(string, 0xEE90), string);
        assert_eq!(get_real_type(string, 0xCEFC), string);
        // ENUM / SET stored as MYSQL_TYPE_STRING
        assert_eq!(get_real_type(string, 0xF701), SrcColumnType::Enum as u8);
        assert_eq!(get_real_type(string, 0xF801), SrcColumnType::Set as u8);

        // MYSQL_TYPE_VAR_STRING keeps its type unless metadata encodes ENUM/SET
        assert_eq!(get_real_type(var_string, 0x0400), var_string);
        assert_eq!(get_real_type(var_string, 0xF701), SrcColumnType::Enum as u8);
        assert_eq!(get_real_type(var_string, 0xF801), SrcColumnType::Set as u8);

        // direct types are not reinterpreted from metadata bytes
        assert_eq!(
            get_real_type(SrcColumnType::Enum as u8, 0xF701),
            SrcColumnType::Enum as u8
        );
        assert_eq!(
            get_real_type(SrcColumnType::Set as u8, 0xF801),
            SrcColumnType::Set as u8
        );
        assert_eq!(
            get_real_type(SrcColumnType::Bit as u8, 0x0104),
            SrcColumnType::Bit as u8
        );
        assert_eq!(
            get_real_type(SrcColumnType::Geometry as u8, 4),
            SrcColumnType::Geometry as u8
        );
    }

    #[test]
    fn test_parser() {
        let header: Vec<u8> = vec![
            /* header */ 203, 140, 129, 101, 19, 1, 0, 0, 0, 60, 0, 0, 0, 165, 4, 0, 0, 0, 0,
        ];
        let payload: Vec<u8> = vec![
            /* payload */ 90, 0, 0, 0, 0, 0, 1, 0, 4, 116, 101, 115, 116, 0, 9, 105, 110, 116,
            95, 116, 97, 98, 108, 101, 0, 6, 1, 2, 9, 3, 8, 1, 0, 63, 1, 1, 0, 196, 100, 206, 107,
        ];
        let mut cursor = Cursor::new(payload.as_slice());
        let context = Rc::new(RefCell::new(LogContext::default()));

        let h = Header::parse_v4_header(&header, context.clone()).unwrap();
        let header: HeaderRef = Rc::new(RefCell::new(h));

        let e =
            TableMapEvent::parse(&mut cursor, header.clone(), context.clone(), None, None).unwrap();
        assert_eq!(e.get_table_name(), "int_table");
        assert_eq!(e.get_database_name(), "test");
    }
}
