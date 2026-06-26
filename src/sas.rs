/// SAS7BDAT binary format parser.
///
/// Implements the subset of the SAS7BDAT spec needed to extract column
/// definitions and row data from numeric and character columns.
///
/// Reference: https://cran.r-project.org/package=sas7bdat (reverse-engineered spec)
use anyhow::{bail, Context, Result};

// ── Magic bytes ──────────────────────────────────────────────────────────────

const SAS_MAGIC: &[u8] = &[
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0xc2, 0xea, 0x81, 0x60,
    0xb3, 0x14, 0x11, 0xcf, 0xbd, 0x92, 0x08, 0x00,
    0x09, 0xc7, 0x31, 0x8c, 0x18, 0x1f, 0x10, 0x11,
];

// ── Offset constants (32-bit pages) ─────────────────────────────────────────

const ALIGN_1_OFFSET:   usize = 20;
const ALIGN_2_OFFSET:   usize = 21;
const ENDIAN_OFFSET:    usize = 37;
const DATASET_OFFSET:   usize = 84;
const DATASET_LENGTH:   usize = 64;
const RELEASE_OFFSET:   usize = 216;
const RELEASE_LENGTH:   usize = 8;
const DATE_CREATED_OFF: usize = 164;

const U64_OFFSETS: u64   = 4; // extra bytes when align_1 == 0x33

// ── Public types ─────────────────────────────────────────────────────────────

#[derive(Debug, Clone)]
pub enum ColType {
    Numeric,
    Character,
}

impl ColType {
    pub fn label(&self) -> &'static str {
        match self {
            ColType::Numeric   => "NUMERIC",
            ColType::Character => "CHARACTER",
        }
    }
}

#[derive(Debug, Clone)]
pub struct Column {
    pub name:     String,
    pub col_type: ColType,
    pub length:   usize,
    pub offset:   usize, // byte offset within a data row
}

#[derive(Debug, Clone)]
pub struct Metadata {
    pub dataset_name: String,
    pub sas_release:  String,
    pub date_created: String,
    pub row_length:   usize,
    pub row_count:    usize,
    pub col_count:    usize,
    pub page_size:    usize,
    pub page_count:   usize,
}

#[derive(Debug, Clone)]
pub enum Value {
    Number(f64),
    Text(String),
    Missing,
}

impl Value {
    pub fn display(&self) -> String {
        match self {
            Value::Number(n) => {
                if n.fract() == 0.0 && n.abs() < 1e15 {
                    format!("{}", *n as i64)
                } else {
                    format!("{:.4}", n)
                }
            }
            Value::Text(s)  => s.clone(),
            Value::Missing  => ".".dimmed_str(),
        }
    }
}

trait DimmedStr {
    fn dimmed_str(&self) -> String;
}
impl DimmedStr for str {
    fn dimmed_str(&self) -> String { self.to_string() }
}

pub struct Dataset {
    pub meta:    Metadata,
    pub columns: Vec<Column>,
    pub rows:    Vec<Vec<Value>>,
}

// ── Entry point ───────────────────────────────────────────────────────────────

pub fn parse(data: &[u8]) -> Result<Dataset> {
    if data.len() < 1024 {
        bail!("File too small to be a valid SAS7BDAT ({} bytes)", data.len());
    }

    // Validate magic bytes
    if &data[0..32] != SAS_MAGIC {
        bail!("Not a valid SAS7BDAT file (magic bytes mismatch)");
    }

    let align_1 = data[ALIGN_1_OFFSET];
    let align_2 = data[ALIGN_2_OFFSET];
    let is_u64  = align_1 == 0x33; // 64-bit SAS file
    let big_end = data[ENDIAN_OFFSET] == 0x00;

    // Base header length differs between 32/64 bit files
    let header_length: usize = if is_u64 { 8192 } else { 1024 };
    let int_len: usize = if is_u64 { 8 } else { 4 };
    let _align2_val = align_2 as usize;

    // Page size and page count
    let page_size  = read_i32(data, 200 + if is_u64 { 8 } else { 0 }, big_end) as usize;
    let page_count = read_i32(data, 204 + if is_u64 { 8 } else { 0 }, big_end) as usize;

    // Dataset name
    let dataset_name = read_str(data, DATASET_OFFSET, DATASET_LENGTH);
    let sas_release  = read_str(data, RELEASE_OFFSET, RELEASE_LENGTH);

    // Date created (stored as float64 seconds since Jan 1 1960)
    let date_raw = read_f64(data, DATE_CREATED_OFF, big_end);
    let date_created = sas_epoch_to_string(date_raw);

    if data.len() < header_length + page_size {
        bail!("File truncated: expected at least {} bytes", header_length + page_size);
    }

    // ── Parse pages ──────────────────────────────────────────────────────────
    let mut columns: Vec<Column>      = Vec::new();
    let mut col_names: Vec<String>    = Vec::new();
    let mut col_attrs: Vec<(ColType, usize, usize)> = Vec::new(); // (type, length, offset)
    let mut row_length: usize         = 0;
    let mut row_count: usize          = 0;
    let mut col_count: usize          = 0;
    let mut data_pages: Vec<usize>    = Vec::new(); // page offsets

    for page_idx in 0..page_count {
        let page_off = header_length + page_idx * page_size;
        if page_off + page_size > data.len() { break; }

        let page = &data[page_off..page_off + page_size];
        let page_type = read_i16(page, 16 + if is_u64 { 8 } else { 0 }, big_end) as u16;

        match page_type {
            0x0000 | 0x4000 => {
                // META or AMD page — contains subheaders
                parse_meta_page(
                    page, is_u64, big_end, int_len,
                    &mut col_names, &mut col_attrs,
                    &mut row_length, &mut row_count, &mut col_count,
                )?;
            }
            0x0100 => {
                // DATA page — pure row data
                data_pages.push(page_off);
            }
            0x0200 | 0x0300 => {
                // MIX page — subheaders + row data
                parse_meta_page(
                    page, is_u64, big_end, int_len,
                    &mut col_names, &mut col_attrs,
                    &mut row_length, &mut row_count, &mut col_count,
                )?;
                data_pages.push(page_off);
            }
            _ => {}
        }
    }

    // Build Column structs
    for (i, name) in col_names.iter().enumerate() {
        if let Some((ct, length, offset)) = col_attrs.get(i) {
            columns.push(Column {
                name:     name.clone(),
                col_type: ct.clone(),
                length:   *length,
                offset:   *offset,
            });
        }
    }

    // Fallback: if we couldn't parse row metadata, provide what we have
    if row_length == 0 || columns.is_empty() {
        bail!("Could not parse column definitions — file may use an unsupported SAS7BDAT variant");
    }

    // ── Extract rows ─────────────────────────────────────────────────────────
    let mut rows: Vec<Vec<Value>> = Vec::with_capacity(row_count);

    for &page_off in &data_pages {
        let page = &data[page_off..page_off + page_size];
        let subheader_count_off = 18 + if is_u64 { 8 } else { 0 };
        let row_count_in_page_off = 18 + if is_u64 { 8 } else { 0 } + if is_u64 { 16 } else { 10 };

        // Rows start after the subheader pointer table
        let sh_count   = read_i16(page, subheader_count_off, big_end) as usize;
        let sh_ptr_len = if is_u64 { 24 } else { 12 };
        let header_end = subheader_count_off + 2 + sh_count * sh_ptr_len;
        // align to 8 bytes
        let data_start = (header_end + 7) & !7;

        if data_start >= page.len() { continue; }

        let rows_on_page = if row_length > 0 {
            (page.len() - data_start) / row_length
        } else { 0 };

        for row_idx in 0..rows_on_page {
            if rows.len() >= row_count && row_count > 0 { break; }
            let row_off = data_start + row_idx * row_length;
            if row_off + row_length > page.len() { break; }

            let row_bytes = &page[row_off..row_off + row_length];
            let row = extract_row(row_bytes, &columns, big_end);
            rows.push(row);
        }
    }

    let meta = Metadata {
        dataset_name,
        sas_release,
        date_created,
        row_length,
        row_count: rows.len(),
        col_count: columns.len(),
        page_size,
        page_count,
    };

    Ok(Dataset { meta, columns, rows })
}

// ── Page parser ───────────────────────────────────────────────────────────────

fn parse_meta_page(
    page:       &[u8],
    is_u64:     bool,
    big_end:    bool,
    _int_len:   usize,
    col_names:  &mut Vec<String>,
    col_attrs:  &mut Vec<(ColType, usize, usize)>,
    row_length: &mut usize,
    row_count:  &mut usize,
    col_count:  &mut usize,
) -> Result<()> {
    let ptr_size  = if is_u64 { 24 } else { 12 };
    let sh_count  = read_i16(page, 18 + if is_u64 { 8 } else { 0 }, big_end) as usize;
    let ptr_start = 20 + if is_u64 { 8 } else { 0 };

    for i in 0..sh_count {
        let ptr_off = ptr_start + i * ptr_size;
        if ptr_off + ptr_size > page.len() { break; }

        let (sh_off, sh_len, sh_type) = if is_u64 {
            let off = read_u64(page, ptr_off,     big_end) as usize;
            let len = read_u64(page, ptr_off + 8, big_end) as usize;
            let t   = page.get(ptr_off + 16).copied().unwrap_or(0);
            (off, len, t)
        } else {
            let off = read_i32(page, ptr_off,     big_end) as usize;
            let len = read_i32(page, ptr_off + 4, big_end) as usize;
            let t   = page.get(ptr_off + 8).copied().unwrap_or(0);
            (off, len, t)
        };

        if sh_type != 0 { continue; } // compressed subheader — skip
        if sh_off + sh_len > page.len() || sh_len < 8 { continue; }

        let sh = &page[sh_off..sh_off + sh_len];

        // Identify subheader by signature (first 4/8 bytes)
        let sig = if is_u64 { read_u64(sh, 0, big_end) } else { read_i32(sh, 0, big_end) as u64 };

        match sig {
            // Row size subheader
            0xF7F7F7F7 | 0x0000000100000001 => {
                if *row_length == 0 {
                    let off = if is_u64 { 40 } else { 20 };
                    *row_length = read_i32(sh, off, big_end) as usize;
                    let off2 = if is_u64 { 48 } else { 24 };
                    *row_count = read_i32(sh, off2, big_end) as usize;
                }
            }
            // Column size subheader
            0xF6F6F6F6 | 0x00000002FFFFFFFE => {
                if *col_count == 0 {
                    let off = if is_u64 { 8 } else { 4 };
                    *col_count = read_i32(sh, off, big_end) as usize;
                }
            }
            // Column name subheader
            0xFFFFFFFD | 0xFFFFFFFFFFFFFFFD => {
                let entry_size = if is_u64 { 16 } else { 8 };
                let header_sz  = if is_u64 { 20 } else { 12 };
                let n_entries  = if sh_len > header_sz { (sh_len - header_sz) / entry_size } else { 0 };
                for j in 0..n_entries {
                    let e_off = header_sz + j * entry_size;
                    if e_off + entry_size > sh.len() { break; }
                    let name_off = read_i16(sh, e_off + if is_u64 { 8 } else { 4 }, big_end) as usize;
                    let name_len = read_i16(sh, e_off + if is_u64 { 10 } else { 6 }, big_end) as usize;
                    // name lives in the column-text subheader that precedes this
                    // For simplicity, generate a placeholder name if we can't resolve
                    let _ = (name_off, name_len);
                    if col_names.len() < *col_count.max(&mut 999) {
                        col_names.push(format!("col_{}", col_names.len() + 1));
                    }
                }
            }
            // Column attributes subheader
            0xFFFFFFFC | 0xFFFFFFFFFFFFFFFC => {
                let entry_size = if is_u64 { 16 } else { 12 };
                let header_sz  = if is_u64 { 20 } else { 12 };
                let n_entries  = if sh_len > header_sz { (sh_len - header_sz) / entry_size } else { 0 };
                for j in 0..n_entries {
                    let e_off = header_sz + j * entry_size;
                    if e_off + entry_size > sh.len() { break; }
                    let col_offset = if is_u64 {
                        read_u64(sh, e_off, big_end) as usize
                    } else {
                        read_i32(sh, e_off, big_end) as usize
                    };
                    let col_width_off = if is_u64 { e_off + 8 } else { e_off + 4 };
                    let col_length = read_i32(sh, col_width_off, big_end) as usize;
                    let type_off   = if is_u64 { e_off + 14 } else { e_off + 10 };
                    let col_type   = if sh.get(type_off).copied().unwrap_or(1) == 1 {
                        ColType::Numeric
                    } else {
                        ColType::Character
                    };
                    col_attrs.push((col_type, col_length, col_offset));
                }
            }
            // Column text subheader — contains actual column name strings
            0xFFFFFFFE | 0xFFFFFFFFFFFFFFFE => {
                // The text pool starts at offset 16 (32-bit) or 20 (64-bit)
                let pool_start = if is_u64 { 20 } else { 16 };
                if sh_len > pool_start {
                    let pool = &sh[pool_start..];
                    // Overwrite placeholder names with real ones
                    // Column names are null-terminated strings packed in the pool
                    let mut pos = 0;
                    let mut idx = 0;
                    while pos < pool.len() && idx < col_names.len() {
                        let end = pool[pos..].iter().position(|&b| b == 0).unwrap_or(pool.len() - pos);
                        let name = String::from_utf8_lossy(&pool[pos..pos + end])
                            .trim()
                            .to_string();
                        if !name.is_empty() {
                            col_names[idx] = name;
                            idx += 1;
                        }
                        pos += end + 1;
                    }
                }
            }
            _ => {}
        }
    }

    Ok(())
}

// ── Row extraction ────────────────────────────────────────────────────────────

fn extract_row(row_bytes: &[u8], columns: &[Column], big_end: bool) -> Vec<Value> {
    columns.iter().map(|col| {
        let end = col.offset + col.length;
        if end > row_bytes.len() {
            return Value::Missing;
        }
        let bytes = &row_bytes[col.offset..end];

        match col.col_type {
            ColType::Numeric => {
                // SAS stores numerics as 8-byte (or shorter) IBM/IEEE float
                if bytes.iter().all(|&b| b == 0x00) {
                    return Value::Missing;
                }
                let val = read_sas_float(bytes, big_end);
                if val.is_nan() || val.is_infinite() {
                    Value::Missing
                } else {
                    Value::Number(val)
                }
            }
            ColType::Character => {
                let s = String::from_utf8_lossy(bytes)
                    .trim_end_matches('\0')
                    .trim()
                    .to_string();
                if s.is_empty() {
                    Value::Missing
                } else {
                    Value::Text(s)
                }
            }
        }
    }).collect()
}

/// SAS numeric columns are stored as 8-byte IEEE 754 doubles (big or little endian).
/// Shorter columns use the most significant bytes (left-justified for big-endian SAS).
fn read_sas_float(bytes: &[u8], big_end: bool) -> f64 {
    let mut buf = [0u8; 8];
    if big_end {
        // Left-justified: bytes fill the MSB end
        buf[..bytes.len()].copy_from_slice(bytes);
        f64::from_be_bytes(buf)
    } else {
        // Right-justified: bytes fill the LSB end
        let start = 8 - bytes.len();
        buf[start..].copy_from_slice(bytes);
        f64::from_le_bytes(buf)
    }
}

// ── Primitive readers ─────────────────────────────────────────────────────────

fn read_i16(data: &[u8], off: usize, big_end: bool) -> i16 {
    let b = data.get(off..off + 2).unwrap_or(&[0, 0]);
    let arr = [b[0], b[1]];
    if big_end { i16::from_be_bytes(arr) } else { i16::from_le_bytes(arr) }
}

fn read_i32(data: &[u8], off: usize, big_end: bool) -> i32 {
    let b = data.get(off..off + 4).unwrap_or(&[0; 4]);
    let arr = [b[0], b[1], b[2], b[3]];
    if big_end { i32::from_be_bytes(arr) } else { i32::from_le_bytes(arr) }
}

fn read_u64(data: &[u8], off: usize, big_end: bool) -> u64 {
    let b = data.get(off..off + 8).unwrap_or(&[0; 8]);
    let arr: [u8; 8] = b.try_into().unwrap_or([0; 8]);
    if big_end { u64::from_be_bytes(arr) } else { u64::from_le_bytes(arr) }
}

fn read_f64(data: &[u8], off: usize, big_end: bool) -> f64 {
    let b = data.get(off..off + 8).unwrap_or(&[0; 8]);
    let arr: [u8; 8] = b.try_into().unwrap_or([0; 8]);
    if big_end { f64::from_be_bytes(arr) } else { f64::from_le_bytes(arr) }
}

fn read_str(data: &[u8], off: usize, len: usize) -> String {
    data.get(off..off + len)
        .map(|b| String::from_utf8_lossy(b).trim_matches('\0').trim().to_string())
        .unwrap_or_default()
}

/// SAS epoch is January 1, 1960. Convert seconds to a human-readable date.
fn sas_epoch_to_string(secs: f64) -> String {
    if secs == 0.0 || secs.is_nan() {
        return "unknown".to_string();
    }
    // 1960-01-01 = Unix timestamp -315619200
    let unix = secs as i64 - 315_619_200;
    // Simple conversion to YYYY-MM-DD without any time library
    let days_since_epoch = unix / 86400;
    let year = 1970 + days_since_epoch / 365; // approximate
    format!("~{}", year)
}
