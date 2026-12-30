use crate::events::protocol::table_map_event::{column_type_from_u8, get_real_type, ColumnInfo};
use crate::metadata::default_charset::DefaultCharset;
use crate::metadata::metadata_type::MetadataType;
use crate::utils::{read_len_enc_num, read_len_enc_str_with_cursor};
use byteorder::ReadBytesExt;
use common::binlog::column::column_type::SrcColumnType;
use common::err::decode_error::ReError;
use common::err::CResult;
use serde::Serialize;
use std::io::{Cursor, Read};
use std::sync::{Arc, Mutex};

/// Contains metadata for table columns.
///
/// <a href="https://dev.mysql.com/doc/dev/mysql-server/latest/classbinary__log_1_1Table__map__event.html">See more</a>
#[derive(Debug, Serialize, PartialEq, Eq, Clone)]
pub struct TableMetadata {
    /// Gets signedness of numeric colums.
    pub signedness: Option<Vec<bool>>,

    /// Gets charsets of character columns.
    pub default_charset: Option<DefaultCharset>,

    /// Gets charsets of character columns.
    pub column_charsets: Option<Vec<u32>>,

    /// Gets column names.
    pub column_names: Option<Vec<String>>,

    /// Gets string values of SET columns.
    pub set_string_values: Option<Vec<Vec<String>>>,

    /// Gets string values of ENUM columns
    pub enum_string_values: Option<Vec<Vec<String>>>,

    /// Gets real types of geometry columns.
    pub geometry_types: Option<Vec<u32>>,

    /// Gets primary keys without prefixes.
    pub simple_primary_keys: Option<Vec<u32>>,

    /// Gets primary keys with prefixes.
    pub primary_keys_with_prefix: Option<Vec<(u32, u32)>>,

    /// Gets charsets of ENUM and SET columns.
    pub enum_and_set_default_charset: Option<DefaultCharset>,

    /// Gets charsets of ENUM and SET columns.
    pub enum_and_set_column_charsets: Option<Vec<u32>>,

    /// Gets visibility attribute of columns.
    pub column_visibility: Option<Vec<bool>>,
}

impl Default for TableMetadata {
    fn default() -> Self {
        TableMetadata::new(
            None, None, None, None, None, None, None, None, None, None, None, None,
        )
    }
}

impl TableMetadata {
    pub fn new(
        signedness: Option<Vec<bool>>,
        default_charset: Option<DefaultCharset>,
        column_charsets: Option<Vec<u32>>,
        column_names: Option<Vec<String>>,
        set_string_values: Option<Vec<Vec<String>>>,
        enum_string_values: Option<Vec<Vec<String>>>,
        geometry_types: Option<Vec<u32>>,
        simple_primary_keys: Option<Vec<u32>>,
        primary_keys_with_prefix: Option<Vec<(u32, u32)>>,
        enum_and_set_default_charset: Option<DefaultCharset>,
        enum_and_set_column_charsets: Option<Vec<u32>>,
        column_visibility: Option<Vec<bool>>,
    ) -> Self {
        TableMetadata {
            signedness,
            default_charset,
            column_charsets,
            column_names,
            set_string_values,
            enum_string_values,
            geometry_types,
            simple_primary_keys,
            primary_keys_with_prefix,
            enum_and_set_default_charset,
            enum_and_set_column_charsets,
            column_visibility,
        }
    }

    pub fn read_extra_metadata(
        cursor: &mut Cursor<&[u8]>,
        column_types: &[u8],
        shard_column_info_maps: Arc<Mutex<&mut Vec<ColumnInfo>>>,
    ) -> Result<Self, ReError> {
        let mut signedness = None;
        let mut default_charset = None;
        let mut column_charsets = None;
        let mut column_names = None;
        let mut set_string_values = None;
        let mut enum_string_values = None;
        let mut geometry_types = None;
        let mut simple_primary_keys = None;
        let mut primary_keys_with_prefix = None;
        let mut enum_and_set_default_charset = None;
        let mut enum_and_set_column_charsets = None;
        let mut column_visibility = None;

        // defaultCharsetPairs is default_charset

        while cursor.position() < cursor.get_ref().len() as u64 {
            let type_ = cursor.read_u8()?;
            let metadata_type = metadata_type_from_u8(type_)?;
            let (_use_len, metadata_length) = read_len_enc_num(cursor)?;

            let mut metadata = vec![0u8; metadata_length as usize];
            cursor.read_exact(&mut metadata)?;

            let mut buffer = Cursor::new(metadata.as_slice());
            match metadata_type {
                MetadataType::Signedness => {
                    let numeric_count = get_numeric_column_count(column_types)?;
                    signedness = Some(read_bitmap_reverted(
                        &mut buffer,
                        numeric_count,
                        metadata_type,
                        shard_column_info_maps.clone(),
                    )?);
                }
                MetadataType::DefaultCharset => {
                    default_charset = Some(parse_default_charser(&mut buffer, metadata_type)?);
                }
                MetadataType::ColumnCharset => {
                    // parse_column_charset
                    column_charsets = Some(parse_int_array(&mut buffer, metadata_type, None)?);
                }
                MetadataType::ColumnName => {
                    // set @@global.binlog_row_metadata='FULL'
                    // 主要是补充列名相关信息
                    column_names = Some(parse_string_array(
                        &mut buffer,
                        metadata_type,
                        shard_column_info_maps.clone(),
                    )?);
                }
                MetadataType::SetStrValue => {
                    set_string_values = Some(parse_type_values(
                        &mut buffer,
                        metadata_type,
                        true,
                        shard_column_info_maps.clone(),
                    )?);
                }
                MetadataType::EnumStrValue => {
                    enum_string_values = Some(parse_type_values(
                        &mut buffer,
                        metadata_type,
                        false,
                        shard_column_info_maps.clone(),
                    )?);
                }
                MetadataType::GeometryType => {
                    geometry_types = Some(parse_int_array(
                        &mut buffer,
                        metadata_type,
                        Some(shard_column_info_maps.clone()),
                    )?);
                }
                MetadataType::SimplePrimaryKey => {
                    // stores primary key's column information extracted from field.
                    // Each column has an index and a prefix which are stored as a unit_pair.
                    // prefix is always 0 for SIMPLE_PRIMARY_KEY field.
                    simple_primary_keys = Some(parse_int_array(
                        &mut buffer,
                        metadata_type,
                        Some(shard_column_info_maps.clone()),
                    )?);
                }
                MetadataType::PrimaryKeyWithPrefix => {
                    primary_keys_with_prefix = Some(parse_int_map(
                        &mut buffer,
                        metadata_type,
                        Some(shard_column_info_maps.clone()),
                    )?);
                }
                MetadataType::EnumAndSetDefaultCharset => {
                    enum_and_set_default_charset =
                        Some(parse_default_charser(&mut buffer, metadata_type)?);
                }
                MetadataType::EnumAndSetColumnCharset => {
                    enum_and_set_column_charsets =
                        Some(parse_int_array(&mut buffer, metadata_type, None)?);
                }
                MetadataType::ColumnVisibility => {
                    column_visibility = Some(read_bitmap_reverted(
                        &mut buffer,
                        column_types.len(),
                        metadata_type,
                        shard_column_info_maps.clone(),
                    )?);
                }
            }
        }

        if default_charset.is_some()
            || column_charsets.is_some()
            || enum_and_set_default_charset.is_some()
            || enum_and_set_column_charsets.is_some()
        {
            let mut column_info_maps = shard_column_info_maps.lock().map_err(|_| {
                ReError::Error("failed to lock table map column infos".to_string())
            })?;
            assign_column_charsets(
                &mut column_info_maps,
                default_charset.as_ref(),
                column_charsets.as_deref(),
                false,
            )?;
            assign_column_charsets(
                &mut column_info_maps,
                enum_and_set_default_charset.as_ref(),
                enum_and_set_column_charsets.as_deref(),
                true,
            )?;
        }

        Ok(TableMetadata::new(
            signedness,
            default_charset,
            column_charsets,
            column_names,
            set_string_values,
            enum_string_values,
            geometry_types,
            simple_primary_keys,
            primary_keys_with_prefix,
            enum_and_set_default_charset,
            enum_and_set_column_charsets,
            column_visibility,
        ))
    }
}

fn metadata_type_from_u8(value: u8) -> CResult<MetadataType> {
    MetadataType::try_from(value)
        .map_err(|_| ReError::Error(format!("invalid table metadata type: {}", value)))
}

fn lock_column_infos<T>(mutex: &Mutex<T>) -> CResult<std::sync::MutexGuard<'_, T>> {
    mutex
        .lock()
        .map_err(|_| ReError::Error("failed to lock table map column infos".to_string()))
}

/// 是否为字符串列
fn is_character_type(column_type: u8) -> CResult<bool> {
    Ok(matches!(
        column_type_from_u8(column_type)?,
        SrcColumnType::VarChar
            | SrcColumnType::Blob
            | SrcColumnType::VarString
            | SrcColumnType::String
    ))
}

/// 是否为数字列
fn is_numeric_type(column_type: u8) -> CResult<bool> {
    Ok(matches!(
        column_type_from_u8(column_type)?,
        SrcColumnType::Tiny
            | SrcColumnType::Short
            | SrcColumnType::Int24
            | SrcColumnType::Long
            | SrcColumnType::LongLong
            | SrcColumnType::Float
            | SrcColumnType::Double
            | SrcColumnType::NewDecimal
    ))
}

/// 计算数字列的个数
fn get_numeric_column_count(column_types: &[u8]) -> CResult<usize> {
    let mut count = 0;

    for column_type in column_types {
        if is_numeric_type(*column_type)? {
            count += 1;
        }
    }

    Ok(count)
}

/// Assign charsets to character columns (or ENUM/SET columns when
/// `enum_and_set` is true).
///
/// In DEFAULT_CHARSET metadata the pair index is the 0-based index among the
/// affected kinds of columns, not the table column index; COLUMN_CHARSET is a
/// flat list in the same order.
fn assign_column_charsets(
    column_infos: &mut [ColumnInfo],
    default_charset: Option<&DefaultCharset>,
    column_charsets: Option<&[u32]>,
    enum_and_set: bool,
) -> CResult<()> {
    let mut seq_index = 0usize;
    for (column_index, column_info) in column_infos.iter_mut().enumerate() {
        let raw_type = column_info.get_type().ok_or_else(|| {
            ReError::Error(format!("column {} has no column type", column_index))
        })?;
        let real_type = get_real_type(raw_type, column_info.get_meta());
        let parsed_type = column_type_from_u8(real_type)?;
        let is_target = if enum_and_set {
            matches!(parsed_type, SrcColumnType::Enum | SrcColumnType::Set)
        } else {
            is_character_type(real_type)?
        };
        if !is_target {
            continue;
        }

        let charset = if let Some(charsets) = column_charsets {
            *charsets.get(seq_index).ok_or_else(|| {
                ReError::Error(format!(
                    "column charset metadata missing entry for column {}",
                    column_index
                ))
            })?
        } else if let Some(default_charset) = default_charset {
            default_charset
                .charset_collations_pair
                .iter()
                .find(|(index, _)| *index as usize == seq_index)
                .map(|(_, charset)| *charset)
                .unwrap_or(default_charset.default_charset)
        } else {
            seq_index += 1;
            continue;
        };
        column_info.set_charset(charset as u8);
        seq_index += 1;
    }

    Ok(())
}

/// stores the signedness flags extracted from field
fn read_bitmap_reverted(
    cursor: &mut Cursor<&[u8]>,
    bits_number /* is numeric_count */: usize,
    metadata_type: MetadataType,
    shard_column_info_maps: Arc<Mutex<&mut Vec<ColumnInfo>>>,
) -> CResult<Vec<bool>> {
    let mut result: Vec<bool> = vec![false; bits_number];
    let bytes_number = (bits_number + 7) / 8;
    for i in 0..bytes_number {
        let ut = cursor.read_u8()?;
        for y in 0..8 {
            let index = (i << 3) + y;
            if index == bits_number {
                break;
            }

            // The difference from ReadBitmap is that bits are reverted
            result[index] = (ut & (1 << (7 - y))) > 0;
        }
    }

    /* update column_info */
    let mut column_info_maps = lock_column_infos(&shard_column_info_maps)?;
    let column_count = column_info_maps.len();

    if metadata_type == MetadataType::Signedness {
        let mut idx = 0usize;
        for i in 0..column_count {
            let raw_type = column_info_maps
                .get(i)
                .and_then(|item| item.get_type())
                .ok_or_else(|| ReError::Error(format!("column {} has no column type", i)))?;
            if is_numeric_type(raw_type)? {
                let unsigned = *result.get(idx).ok_or_else(|| {
                    ReError::Error(format!("signedness metadata missing entry for column {}", i))
                })?;
                column_info_maps
                    .get_mut(i)
                    .ok_or_else(|| ReError::Error(format!("column {} out of range", i)))?
                    .set_unsigned(unsigned);
                idx += 1;
            }
        }
    } else if metadata_type == MetadataType::ColumnVisibility {
        for i in 0..column_count {
            let visible = *result.get(i).ok_or_else(|| {
                ReError::Error(format!("visibility metadata missing entry for column {}", i))
            })?;
            column_info_maps
                .get_mut(i)
                .ok_or_else(|| ReError::Error(format!("column {} out of range", i)))?
                .set_visibility(visible);
        }
    }

    Ok(result)
}

/// stores collation numbers extracted from field.
fn parse_default_charser(
    cursor: &mut Cursor<&[u8]>,
    metadata_type: MetadataType,
) -> CResult<DefaultCharset> {
    // get default_charset
    let (_, default_charset) = read_len_enc_num(cursor)?;

    let charset_collations_pair = parse_int_map(cursor, metadata_type, None)?;

    Ok(DefaultCharset::new(
        default_charset as u32,
        charset_collations_pair,
    ))
}

/// stores collation numbers extracted from field.
fn parse_int_array(
    cursor: &mut Cursor<&[u8]>,
    metadata_type: MetadataType,
    shard_column_info_maps: Option<Arc<Mutex<&mut Vec<ColumnInfo>>>>,
) -> CResult<Vec<u32>> {
    let mut result = Vec::new();

    while cursor.position() < cursor.get_ref().len() as u64 {
        let (_, col_index) = read_len_enc_num(cursor)?;

        result.push(col_index as u32);
    }

    if let Some(binding) = shard_column_info_maps {
        let mut column_info_maps = lock_column_infos(&binding)?;
        let column_count = column_info_maps.len();
        if metadata_type == MetadataType::GeometryType {
            let mut idx = 0usize;
            let geometry_type: u8 = SrcColumnType::Geometry.into();
            for i in 0..column_count {
                let column_type = column_info_maps
                    .get(i)
                    .and_then(|column| column.get_type())
                    .ok_or_else(|| ReError::Error(format!("column {} has no column type", i)))?;
                if column_type == geometry_type {
                    let geo_type = *result.get(idx).ok_or_else(|| {
                        ReError::Error(format!(
                            "geometry type metadata missing entry for column {}",
                            i
                        ))
                    })?;
                    column_info_maps
                        .get_mut(i)
                        .ok_or_else(|| ReError::Error(format!("column {} out of range", i)))?
                        .set_geo_type(geo_type);
                    idx += 1;
                }
            }
        } else if metadata_type == MetadataType::SimplePrimaryKey {
            for &col_index in &result {
                let column_info = column_info_maps.get_mut(col_index as usize).ok_or_else(|| {
                    ReError::Error(format!(
                        "simple primary key column index {} out of range",
                        col_index
                    ))
                })?;
                column_info.set_pk(true);
            }
        }
    }

    Ok(result)
}

fn parse_int_map(
    cursor: &mut Cursor<&[u8]>,
    metadata_type: MetadataType,
    shard_column_info_maps: Option<Arc<Mutex<&mut Vec<ColumnInfo>>>>,
) -> CResult<Vec<(u32, u32)>> {
    let mut result = Vec::new();

    while cursor.position() < cursor.get_ref().len() as u64 {
        let (_, col_index) = read_len_enc_num(cursor)?;
        let (_, col_charset) = read_len_enc_num(cursor)?;
        result.push((col_index as u32, col_charset as u32));
    }

    if let Some(binding) = shard_column_info_maps {
        if metadata_type == MetadataType::PrimaryKeyWithPrefix {
            let mut column_info_maps = lock_column_infos(&binding)?;
            for &(col_index, _) in &result {
                let column_info = column_info_maps.get_mut(col_index as usize).ok_or_else(|| {
                    ReError::Error(format!(
                        "primary key column index {} out of range",
                        col_index
                    ))
                })?;
                column_info.set_pk(true);
            }
        }
    }

    Ok(result)
}

fn parse_string_array(
    cursor: &mut Cursor<&[u8]>,
    metadata_type: MetadataType,
    shard_column_info_maps: Arc<Mutex<&mut Vec<ColumnInfo>>>,
) -> CResult<Vec<String>> {
    let mut result = Vec::new();

    let mut column_info_maps = lock_column_infos(&shard_column_info_maps)?;
    let mut i = 0usize;
    while cursor.position() < cursor.get_ref().len() as u64 {
        let name = read_len_enc_str_with_cursor(cursor)?;
        result.push(name.clone());

        if metadata_type == MetadataType::ColumnName {
            /* update column_info */
            let column_info = column_info_maps.get_mut(i).ok_or_else(|| {
                ReError::Error(format!("column name index {} out of range", i))
            })?;
            column_info.set_name(name);
        }
        i += 1;
    }

    Ok(result)
}

fn parse_type_values(
    cursor: &mut Cursor<&[u8]>,
    _metadata_type: MetadataType,
    set: bool,
    shard_column_info_maps: Arc<Mutex<&mut Vec<ColumnInfo>>>,
) -> CResult<Vec<Vec<String>>> {
    let mut result = Vec::new();
    while cursor.position() < cursor.get_ref().len() as u64 {
        let (_, length) = read_len_enc_num(cursor)?;

        let mut type_values = Vec::new();
        for _i in 0..length as usize {
            type_values.push(read_len_enc_str_with_cursor(cursor)?);
        }
        result.push(type_values);
    }

    let mut column_info_maps = lock_column_infos(&shard_column_info_maps)?;
    let column_count = column_info_maps.len();
    let mut idx = 0usize;
    for i in 0..column_count {
        let (raw_type, meta) = {
            let item = column_info_maps
                .get(i)
                .ok_or_else(|| ReError::Error(format!("column {} out of range", i)))?;
            (
                item.get_type()
                    .ok_or_else(|| ReError::Error(format!("column {} has no column type", i)))?,
                item.get_meta(),
            )
        };

        let real_type = get_real_type(raw_type, meta);
        let parsed_type = column_type_from_u8(real_type)?;
        let matches = if set {
            parsed_type == SrcColumnType::Set
        } else {
            parsed_type == SrcColumnType::Enum
        };
        if matches {
            let values = result.get(idx).ok_or_else(|| {
                ReError::Error(format!("type values metadata missing entry for column {}", i))
            })?;
            column_info_maps
                .get_mut(i)
                .ok_or_else(|| ReError::Error(format!("column {} out of range", i)))?
                .set_enum_values(values.clone());
            idx += 1;
        }
    }

    Ok(result)
}

#[cfg(test)]
mod test {
    #[test]
    fn test() {
        assert_eq!(1, 1);
    }
}
