/// Minimal Parquet v2 writer.
///
/// Writes a single row group with PLAIN encoding — good enough for Glue/Athena ingestion.
/// For production use with large files, integrate the `parquet` crate (requires Rust ≥ 1.81).
///
/// Parquet file layout:
///   4 bytes  magic "PAR1"
///   [row group]
///     [column chunk per column]
///       [data page]
///   [file footer — Thrift-encoded FileMetaData]
///   4 bytes  footer length (little-endian i32)
///   4 bytes  magic "PAR1"
///
/// References:
///   https://parquet.apache.org/docs/file-format/
///   https://github.com/apache/parquet-format/blob/master/src/main/thrift/parquet.thrift
use anyhow::Result;
use crate::sas::{ColType, Dataset, Value};

// ── Thrift encoding helpers ───────────────────────────────────────────────────

/// Write a Thrift i32 field (field_id, type=5)
fn thrift_i32(out: &mut Vec<u8>, field_id: i16, value: i32) {
    out.push(((field_id as u8) << 4) | 0x05); // field delta << 4 | type
    write_i32_le(out, value);
}

/// Write a Thrift i64 field (field_id, type=6)
fn thrift_i64(out: &mut Vec<u8>, field_id: i16, value: i64) {
    out.push(((field_id as u8) << 4) | 0x06);
    write_i64_le(out, value);
}

/// Write a Thrift binary/string field (field_id, type=8)
fn thrift_str(out: &mut Vec<u8>, field_id: i16, value: &str) {
    out.push(((field_id as u8) << 4) | 0x08);
    let b = value.as_bytes();
    write_i32_le(out, b.len() as i32);
    out.extend_from_slice(b);
}

/// Write a Thrift list field header (field_id, element_type, count)
fn thrift_list_header(out: &mut Vec<u8>, field_id: i16, elem_type: u8, count: usize) {
    out.push(((field_id as u8) << 4) | 0x0F); // type = list
    if count < 15 {
        out.push(((count as u8) << 4) | elem_type);
    } else {
        out.push(0xF0 | elem_type);
        write_varint(out, count as u64);
    }
}

fn thrift_stop(out: &mut Vec<u8>) {
    out.push(0x00);
}

fn write_i32_le(out: &mut Vec<u8>, v: i32) {
    out.extend_from_slice(&v.to_le_bytes());
}

fn write_i64_le(out: &mut Vec<u8>, v: i64) {
    out.extend_from_slice(&v.to_le_bytes());
}

fn write_varint(out: &mut Vec<u8>, mut v: u64) {
    loop {
        let b = (v & 0x7F) as u8;
        v >>= 7;
        if v == 0 {
            out.push(b);
            break;
        } else {
            out.push(b | 0x80);
        }
    }
}

// ── Page data encoding ────────────────────────────────────────────────────────

/// Encode a column's values as PLAIN bytes.
/// DOUBLE columns: 8-byte IEEE 754 little-endian per value, NaN for missing.
/// BYTE_ARRAY (string) columns: 4-byte length prefix + UTF-8 bytes per value.
fn encode_plain_column(values: &[Value], col_type: &ColType) -> Vec<u8> {
    let mut buf = Vec::new();
    for v in values {
        match col_type {
            ColType::Numeric => {
                let f = match v {
                    Value::Number(n) => *n,
                    _ => f64::NAN,
                };
                buf.extend_from_slice(&f.to_le_bytes());
            }
            ColType::Character => {
                let s = match v {
                    Value::Text(s) => s.as_bytes(),
                    _ => b"",
                };
                write_i32_le(&mut buf, s.len() as i32);
                buf.extend_from_slice(s);
            }
        }
    }
    buf
}

// ── Parquet type constants ────────────────────────────────────────────────────

const PARQUET_TYPE_DOUBLE:     i32 = 5;
const PARQUET_TYPE_BYTE_ARRAY: i32 = 6;
const ENCODING_PLAIN:          i32 = 0;
const COMPRESSION_UNCOMPRESSED: i32 = 0;
const PAGE_TYPE_DATA:          i32 = 0;

// ── Main writer ───────────────────────────────────────────────────────────────

pub fn write(dataset: &Dataset, row_group_size: usize, progress_every: usize) -> Result<Vec<u8>> {
    let mut out: Vec<u8> = Vec::new();

    // Magic
    out.extend_from_slice(b"PAR1");

    let n_rows = dataset.rows.len();
    let n_cols = dataset.columns.len();

    // Collect column data for the first (and only, for simplicity) row group
    // Transpose rows -> columns
    let mut col_values: Vec<Vec<Value>> = vec![Vec::with_capacity(n_rows); n_cols];
    for (i, row) in dataset.rows.iter().enumerate() {
        if progress_every > 0 && i > 0 && i % progress_every == 0 {
            eprint!("\r  {} {}/{} rows...", "→".to_string(), i, n_rows);
        }
        for (j, val) in row.iter().enumerate() {
            if j < n_cols {
                col_values[j].push(val.clone());
            }
        }
    }
    if progress_every > 0 { eprintln!(); }

    // Write each column chunk (data page + page header)
    let mut col_chunk_offsets: Vec<i64> = Vec::with_capacity(n_cols);
    let mut col_chunk_sizes:   Vec<i64> = Vec::with_capacity(n_cols);

    for (col_idx, col) in dataset.columns.iter().enumerate() {
        let chunk_start = out.len() as i64;
        col_chunk_offsets.push(chunk_start);

        // Encode values
        let page_data = encode_plain_column(&col_values[col_idx], &col.col_type);
        let num_values = col_values[col_idx].len() as i32;

        // Data page header (Thrift)
        let mut page_hdr: Vec<u8> = Vec::new();
        // PageHeader struct
        thrift_i32(&mut page_hdr, 1, PAGE_TYPE_DATA);              // page_type
        thrift_i32(&mut page_hdr, 2, page_data.len() as i32);      // uncompressed_page_size
        thrift_i32(&mut page_hdr, 3, page_data.len() as i32);      // compressed_page_size
        // DataPageHeader struct (field 5)
        {
            page_hdr.push((5 << 4) | 0x0C); // field 5, type=struct
            let mut dph: Vec<u8> = Vec::new();
            thrift_i32(&mut dph, 1, num_values);          // num_values
            thrift_i32(&mut dph, 2, ENCODING_PLAIN);      // encoding
            thrift_i32(&mut dph, 3, ENCODING_PLAIN);      // definition_level_encoding
            thrift_i32(&mut dph, 4, ENCODING_PLAIN);      // repetition_level_encoding
            thrift_stop(&mut dph);
            page_hdr.extend(dph);
        }
        thrift_stop(&mut page_hdr);

        out.extend_from_slice(&page_hdr);
        out.extend_from_slice(&page_data);

        let chunk_end = out.len() as i64;
        col_chunk_sizes.push(chunk_end - chunk_start);
    }

    // ── File footer (Thrift FileMetaData) ─────────────────────────────────────
    let footer_start = out.len();
    let mut footer: Vec<u8> = Vec::new();

    // version = 2
    thrift_i32(&mut footer, 1, 2);

    // schema list
    thrift_list_header(&mut footer, 2, 0x0C, n_cols + 1);
    // Message (root element)
    {
        thrift_str(&mut footer, 1, "schema");
        thrift_i32(&mut footer, 2, n_cols as i32); // num_children
        thrift_stop(&mut footer);
    }
    // One element per column
    for col in &dataset.columns {
        let ptype = match col.col_type {
            ColType::Numeric   => PARQUET_TYPE_DOUBLE,
            ColType::Character => PARQUET_TYPE_BYTE_ARRAY,
        };
        thrift_i32(&mut footer, 1, ptype);
        thrift_i32(&mut footer, 3, 0); // repetition_type = REQUIRED
        thrift_str(&mut footer, 4, &col.name);
        thrift_stop(&mut footer);
    }

    // num_rows
    thrift_i64(&mut footer, 3, n_rows as i64);

    // row_groups list (1 row group)
    thrift_list_header(&mut footer, 4, 0x0C, 1);
    {
        // RowGroup
        // column list
        thrift_list_header(&mut footer, 1, 0x0C, n_cols);
        for (col_idx, col) in dataset.columns.iter().enumerate() {
            let ptype = match col.col_type {
                ColType::Numeric   => PARQUET_TYPE_DOUBLE,
                ColType::Character => PARQUET_TYPE_BYTE_ARRAY,
            };
            // ColumnChunk
            {
                // MetaData (field 2, struct)
                footer.push((2 << 4) | 0x0C);
                let mut cm: Vec<u8> = Vec::new();
                thrift_i32(&mut cm, 1, ptype);                                    // type
                thrift_list_header(&mut cm, 2, 0x05, 1);                          // encodings
                write_i32_le(&mut cm, ENCODING_PLAIN);
                thrift_list_header(&mut cm, 3, 0x08, 1);                          // path_in_schema
                write_i32_le(&mut cm, col.name.len() as i32);
                cm.extend_from_slice(col.name.as_bytes());
                thrift_i32(&mut cm, 4, COMPRESSION_UNCOMPRESSED);                 // codec
                thrift_i64(&mut cm, 5, n_rows as i64);                            // num_values
                thrift_i64(&mut cm, 6, col_chunk_sizes[col_idx]);                 // total_compressed_size
                thrift_i64(&mut cm, 7, col_chunk_sizes[col_idx]);                 // total_uncompressed_size
                thrift_i64(&mut cm, 9, col_chunk_offsets[col_idx]);               // data_page_offset
                thrift_stop(&mut cm);
                footer.extend(cm);
            }
            thrift_stop(&mut footer); // end ColumnChunk
        }
        thrift_i64(&mut footer, 2, n_rows as i64);  // total_row_count
        thrift_i64(&mut footer, 3, {
            // total_byte_size = sum of chunk sizes
            col_chunk_sizes.iter().sum::<i64>()
        });
        thrift_stop(&mut footer); // end RowGroup
    }

    // created_by
    thrift_str(&mut footer, 6, "sas2parquet v0.1.0 (https://github.com/renanserrano)");

    thrift_stop(&mut footer); // end FileMetaData

    out.extend_from_slice(&footer);

    // Footer length + trailing magic
    let footer_len = (out.len() - footer_start) as i32;
    write_i32_le(&mut out, footer_len);
    out.extend_from_slice(b"PAR1");

    Ok(out)
}
