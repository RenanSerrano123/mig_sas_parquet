/// Parquet footer reader.
///
/// Parses the Thrift-encoded FileMetaData from a Parquet file footer
/// to extract column names and types without reading row data.
use anyhow::{bail, Result};
use colored::Colorize;
use crate::glue::Column;

const MAGIC: &[u8; 4] = b"PAR1";

pub fn infer_schema(data: &[u8]) -> Result<Vec<Column>> {
    let meta = read_footer(data)?;
    Ok(meta.columns)
}

pub fn print_meta(data: &[u8]) -> Result<()> {
    let meta = read_footer(data)?;

    println!("{}", "── Parquet File Metadata ─────────────────────────".blue().bold());
    println!("  Format version : {}", meta.version.to_string().yellow());
    println!("  Total rows     : {}", meta.num_rows.to_string().yellow().bold());
    println!("  Row groups     : {}", meta.row_groups.len().to_string().yellow());
    println!("  Created by     : {}", meta.created_by.dimmed());
    println!();

    for (i, rg) in meta.row_groups.iter().enumerate() {
        println!(
            "  {} Row group {} — {} rows, {} bytes",
            "▸".blue(),
            i,
            rg.num_rows.to_string().yellow(),
            rg.total_byte_size.to_string().dimmed()
        );
        for col in &rg.columns {
            println!(
                "    {:<30} {:<12} enc={:<8} comp={}",
                col.name.cyan(),
                col.col_type.green(),
                col.encoding.dimmed(),
                col.compression.dimmed()
            );
        }
    }

    println!();
    println!("{}", "── Schema ─────────────────────────────────────────".blue().bold());
    println!(
        "  {:<30} {:<20} {}",
        "Column".bold(),
        "Glue Type".bold(),
        "Nullable".bold()
    );
    println!("  {}", "─".repeat(60));
    for col in &meta.columns {
        println!(
            "  {:<30} {:<20} {}",
            col.name.cyan(),
            col.glue_type.green(),
            if col.nullable { "yes".dimmed().to_string() } else { "no".yellow().to_string() }
        );
    }

    Ok(())
}

// ── Internal types ────────────────────────────────────────────────────────────

struct FileMeta {
    version:    i32,
    num_rows:   i64,
    created_by: String,
    columns:    Vec<Column>,
    row_groups: Vec<RowGroupMeta>,
}

struct RowGroupMeta {
    num_rows:        i64,
    total_byte_size: i64,
    columns:         Vec<ColChunkMeta>,
}

struct ColChunkMeta {
    name:        String,
    col_type:    String,
    encoding:    String,
    compression: String,
}

// ── Footer reader ─────────────────────────────────────────────────────────────

fn read_footer(data: &[u8]) -> Result<FileMeta> {
    if data.len() < 12 {
        bail!("File too small to be a valid Parquet file");
    }
    if &data[..4] != MAGIC || &data[data.len() - 4..] != MAGIC {
        bail!("Not a valid Parquet file (magic bytes mismatch)");
    }

    // Footer length is stored as i32 LE at bytes [-8..-4]
    let footer_len = i32::from_le_bytes([
        data[data.len() - 8],
        data[data.len() - 7],
        data[data.len() - 6],
        data[data.len() - 5],
    ]) as usize;

    let footer_start = data.len() - 8 - footer_len;
    if footer_start >= data.len() {
        bail!("Invalid footer length: {}", footer_len);
    }

    let footer = &data[footer_start..footer_start + footer_len];
    parse_file_meta(footer)
}

// ── Thrift compact parser (FileMetaData) ─────────────────────────────────────

struct ThriftReader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> ThriftReader<'a> {
    fn new(buf: &'a [u8]) -> Self { ThriftReader { buf, pos: 0 } }

    fn remaining(&self) -> usize { self.buf.len() - self.pos }

    fn read_byte(&mut self) -> Result<u8> {
        if self.pos >= self.buf.len() { bail!("Unexpected end of Thrift buffer"); }
        let b = self.buf[self.pos];
        self.pos += 1;
        Ok(b)
    }

    /// Read a Thrift compact field header.
    /// Returns (field_id, type_id) or None at stop byte.
    fn read_field_header(&mut self, last_field_id: &mut i16) -> Result<Option<(i16, u8)>> {
        let byte = self.read_byte()?;
        if byte == 0x00 { return Ok(None); } // stop

        let type_id  = byte & 0x0F;
        let delta    = (byte >> 4) as i16;

        let field_id = if delta == 0 {
            // full zig-zag i16 follows
            let raw = self.read_varint()? as i64;
            ((raw >> 1) ^ -(raw & 1)) as i16
        } else {
            *last_field_id + delta
        };

        *last_field_id = field_id;
        Ok(Some((field_id, type_id)))
    }

    fn read_varint(&mut self) -> Result<u64> {
        let mut result = 0u64;
        let mut shift  = 0u32;
        loop {
            let b = self.read_byte()? as u64;
            result |= (b & 0x7F) << shift;
            shift += 7;
            if b & 0x80 == 0 { break; }
            if shift > 63 { bail!("Varint overflow"); }
        }
        Ok(result)
    }

    fn read_i32(&mut self) -> Result<i32> {
        if self.pos + 4 > self.buf.len() { bail!("EOF reading i32"); }
        let v = i32::from_le_bytes(self.buf[self.pos..self.pos+4].try_into().unwrap());
        self.pos += 4;
        Ok(v)
    }

    fn read_i64(&mut self) -> Result<i64> {
        if self.pos + 8 > self.buf.len() { bail!("EOF reading i64"); }
        let v = i64::from_le_bytes(self.buf[self.pos..self.pos+8].try_into().unwrap());
        self.pos += 8;
        Ok(v)
    }

    fn read_binary(&mut self) -> Result<Vec<u8>> {
        let len = self.read_i32()? as usize;
        if self.pos + len > self.buf.len() { bail!("EOF reading binary"); }
        let v = self.buf[self.pos..self.pos+len].to_vec();
        self.pos += len;
        Ok(v)
    }

    fn read_string(&mut self) -> Result<String> {
        let bytes = self.read_binary()?;
        Ok(String::from_utf8_lossy(&bytes).into_owned())
    }

    /// Skip one value of the given type
    fn skip(&mut self, type_id: u8) -> Result<()> {
        match type_id {
            0x01 | 0x02 => {}                              // bool true/false
            0x03 => { self.read_byte()?; }                // i8
            0x04 => { self.read_i16_zigzag()?; }          // i16
            0x05 => { self.read_i32()?; }                 // i32
            0x06 => { self.read_i64()?; }                 // i64
            0x07 => { self.pos += 8; }                    // double
            0x08 => { self.read_binary()?; }              // binary
            0x0C => { self.skip_struct()?; }              // struct
            0x0F => { self.skip_list()?; }                // list
            0x0E => { self.skip_set()?; }                 // set
            0x0D => { self.skip_map()?; }                 // map
            _ => bail!("Unknown Thrift type: {}", type_id),
        }
        Ok(())
    }

    fn read_i16_zigzag(&mut self) -> Result<i16> {
        let raw = self.read_varint()? as i64;
        Ok(((raw >> 1) ^ -(raw & 1)) as i16)
    }

    fn skip_struct(&mut self) -> Result<()> {
        let mut last = 0i16;
        loop {
            match self.read_field_header(&mut last)? {
                None => break,
                Some((_, t)) => self.skip(t)?,
            }
        }
        Ok(())
    }

    fn skip_list(&mut self) -> Result<()> {
        let header = self.read_byte()?;
        let (count, elem_type) = if (header >> 4) == 0xF {
            let c = self.read_varint()? as usize;
            (c, header & 0x0F)
        } else {
            ((header >> 4) as usize, header & 0x0F)
        };
        for _ in 0..count { self.skip(elem_type)?; }
        Ok(())
    }

    fn skip_set(&mut self) -> Result<()> { self.skip_list() }

    fn skip_map(&mut self) -> Result<()> {
        let size = self.read_varint()? as usize;
        if size == 0 { return Ok(()); }
        let kv_types = self.read_byte()?;
        let key_type = kv_types >> 4;
        let val_type = kv_types & 0x0F;
        for _ in 0..size {
            self.skip(key_type)?;
            self.skip(val_type)?;
        }
        Ok(())
    }
}

// ── FileMetaData parser ───────────────────────────────────────────────────────

fn parse_file_meta(buf: &[u8]) -> Result<FileMeta> {
    let mut r = ThriftReader::new(buf);
    let mut version    = 0i32;
    let mut num_rows   = 0i64;
    let mut created_by = String::new();
    let mut schema_elements: Vec<SchemaElement> = Vec::new();
    let mut row_groups: Vec<RowGroupMeta> = Vec::new();
    let mut last = 0i16;

    loop {
        match r.read_field_header(&mut last)? {
            None => break,
            Some((fid, t)) => match fid {
                1 => version    = r.read_i32()?,         // version
                2 => schema_elements = read_schema_list(&mut r)?,  // schema
                3 => num_rows   = r.read_i64()?,         // num_rows
                4 => row_groups = read_row_groups(&mut r)?, // row_groups
                6 => created_by = r.read_string()?,      // created_by
                _ => r.skip(t)?,
            }
        }
    }

    // Build column list from schema elements (skip root message element)
    let columns = schema_elements
        .iter()
        .filter(|e| e.num_children.is_none()) // leaf elements only
        .map(|e| Column {
            name:      e.name.clone(),
            glue_type: parquet_type_to_glue(e.physical_type, e.converted_type.as_deref()),
            nullable:  e.repetition != Some(0), // 0 = REQUIRED
        })
        .collect();

    Ok(FileMeta { version, num_rows, created_by, columns, row_groups })
}

struct SchemaElement {
    name:           String,
    physical_type:  Option<i32>,
    converted_type: Option<String>,
    repetition:     Option<i32>,
    num_children:   Option<i32>,
}

fn read_schema_list(r: &mut ThriftReader) -> Result<Vec<SchemaElement>> {
    let header = r.read_byte()?;
    let count = if (header >> 4) == 0xF {
        r.read_varint()? as usize
    } else {
        (header >> 4) as usize
    };

    let mut elements = Vec::with_capacity(count);
    for _ in 0..count {
        elements.push(read_schema_element(r)?);
    }
    Ok(elements)
}

fn read_schema_element(r: &mut ThriftReader) -> Result<SchemaElement> {
    let mut elem = SchemaElement {
        name:           String::new(),
        physical_type:  None,
        converted_type: None,
        repetition:     None,
        num_children:   None,
    };
    let mut last = 0i16;
    loop {
        match r.read_field_header(&mut last)? {
            None => break,
            Some((fid, t)) => match fid {
                1 => elem.physical_type  = Some(r.read_i32()?),
                2 => { r.read_i32()?; } // type_length
                3 => elem.repetition     = Some(r.read_i32()?),
                4 => elem.num_children   = Some(r.read_i32()?),
                5 => elem.name           = r.read_string()?,
                6 => {
                    let ct = r.read_i32()?;
                    elem.converted_type = Some(converted_type_name(ct));
                }
                _ => r.skip(t)?,
            }
        }
    }
    Ok(elem)
}

fn read_row_groups(r: &mut ThriftReader) -> Result<Vec<RowGroupMeta>> {
    let header = r.read_byte()?;
    let count = if (header >> 4) == 0xF {
        r.read_varint()? as usize
    } else {
        (header >> 4) as usize
    };

    let mut groups = Vec::with_capacity(count);
    for _ in 0..count {
        groups.push(read_row_group(r)?);
    }
    Ok(groups)
}

fn read_row_group(r: &mut ThriftReader) -> Result<RowGroupMeta> {
    let mut rg = RowGroupMeta { num_rows: 0, total_byte_size: 0, columns: Vec::new() };
    let mut last = 0i16;
    loop {
        match r.read_field_header(&mut last)? {
            None => break,
            Some((fid, t)) => match fid {
                1 => rg.columns    = read_col_chunks(r)?,
                2 => rg.total_byte_size = r.read_i64()?,
                3 => rg.num_rows   = r.read_i64()?,
                _ => r.skip(t)?,
            }
        }
    }
    Ok(rg)
}

fn read_col_chunks(r: &mut ThriftReader) -> Result<Vec<ColChunkMeta>> {
    let header = r.read_byte()?;
    let count = if (header >> 4) == 0xF {
        r.read_varint()? as usize
    } else {
        (header >> 4) as usize
    };

    let mut chunks = Vec::with_capacity(count);
    for _ in 0..count {
        chunks.push(read_col_chunk(r)?);
    }
    Ok(chunks)
}

fn read_col_chunk(r: &mut ThriftReader) -> Result<ColChunkMeta> {
    let mut meta = ColChunkMeta {
        name: String::new(),
        col_type: String::new(),
        encoding: String::new(),
        compression: String::new(),
    };
    let mut last = 0i16;
    loop {
        match r.read_field_header(&mut last)? {
            None => break,
            Some((fid, t)) => match fid {
                2 => meta = read_col_meta(r)?,
                _ => r.skip(t)?,
            }
        }
    }
    Ok(meta)
}

fn read_col_meta(r: &mut ThriftReader) -> Result<ColChunkMeta> {
    let mut col = ColChunkMeta {
        name: String::new(),
        col_type: String::new(),
        encoding: String::new(),
        compression: String::new(),
    };
    let mut last = 0i16;
    loop {
        match r.read_field_header(&mut last)? {
            None => break,
            Some((fid, t)) => match fid {
                1 => col.col_type    = parquet_type_name(r.read_i32()?),
                2 => col.encoding    = { let h=r.read_byte()?; let c=if(h>>4)==0xF{r.read_varint()? as usize}else{(h>>4)as usize}; let mut v=0i32; for _i in 0..c{v=r.read_i32()?;} encoding_name(v) },
                3 => col.name        = { let h=r.read_byte()?; let c=if(h>>4)==0xF{r.read_varint()? as usize}else{(h>>4)as usize}; let mut s=String::new(); for _i in 0..c{s=r.read_string()?;} s },
                4 => col.compression = compression_name(r.read_i32()?),
                _ => r.skip(t)?,
            }
        }
    }
    Ok(col)
}

// ── Type mappings ─────────────────────────────────────────────────────────────

fn parquet_type_to_glue(physical_type: Option<i32>, converted: Option<&str>) -> String {
    match converted {
        Some("UTF8")       => return "string".to_string(),
        Some("DATE")       => return "date".to_string(),
        Some("TIMESTAMP_MILLIS") | Some("TIMESTAMP_MICROS") => return "timestamp".to_string(),
        Some("INT_8")      => return "tinyint".to_string(),
        Some("INT_16")     => return "smallint".to_string(),
        Some("INT_32")     => return "int".to_string(),
        Some("INT_64")     => return "bigint".to_string(),
        Some("DECIMAL")    => return "decimal(18,6)".to_string(),
        _ => {}
    }
    match physical_type {
        Some(0) => "boolean".to_string(),
        Some(1) => "int".to_string(),
        Some(2) => "bigint".to_string(),
        Some(3) => "float".to_string(),
        Some(4) => "double".to_string(),
        Some(5) => "binary".to_string(),
        Some(6) => "string".to_string(),
        Some(7) => "int".to_string(),
        _       => "string".to_string(),
    }
}

fn parquet_type_name(t: i32) -> String {
    match t {
        0 => "BOOLEAN", 1 => "INT32", 2 => "INT64",
        3 => "FLOAT", 4 => "DOUBLE", 5 => "BYTE_ARRAY",
        6 => "FIXED_LEN_BYTE_ARRAY", _ => "UNKNOWN",
    }.to_string()
}

fn converted_type_name(t: i32) -> String {
    match t {
        0 => "UTF8", 1 => "MAP", 2 => "MAP_KEY_VALUE", 3 => "LIST",
        4 => "ENUM", 5 => "DECIMAL", 6 => "DATE",
        7 => "TIME_MILLIS", 8 => "TIME_MICROS",
        9 => "TIMESTAMP_MILLIS", 10 => "TIMESTAMP_MICROS",
        11 => "UINT_8", 12 => "UINT_16", 13 => "UINT_32", 14 => "UINT_64",
        15 => "INT_8", 16 => "INT_16", 17 => "INT_32", 18 => "INT_64",
        19 => "JSON", 20 => "BSON", 21 => "INTERVAL",
        _ => "UNKNOWN",
    }.to_string()
}

fn encoding_name(e: i32) -> String {
    match e {
        0 => "PLAIN", 1 => "GROUP_VAR_INT", 2 => "PLAIN_DICTIONARY",
        3 => "RLE", 4 => "BIT_PACKED", 5 => "DELTA_BINARY_PACKED",
        6 => "DELTA_LENGTH_BYTE_ARRAY", 7 => "DELTA_BYTE_ARRAY",
        8 => "RLE_DICTIONARY", _ => "UNKNOWN",
    }.to_string()
}

fn compression_name(c: i32) -> String {
    match c {
        0 => "UNCOMPRESSED", 1 => "SNAPPY", 2 => "GZIP",
        3 => "LZO", 4 => "BROTLI", 5 => "LZ4", 6 => "ZSTD",
        _ => "UNKNOWN",
    }.to_string()
}
