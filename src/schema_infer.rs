/// Infer Glue column types from CSV data by sampling rows.
use anyhow::Result;
use crate::glue::Column;

pub fn from_csv(data: &[u8], sample_rows: usize) -> Result<Vec<Column>> {
    let mut rdr = csv::Reader::from_reader(data);
    let headers = rdr.headers()?.clone();
    let col_names: Vec<String> = headers.iter().map(|h| h.to_string()).collect();
    let n = col_names.len();

    // Track what we've seen per column: all_int, all_float, has_any
    let mut all_int:   Vec<bool> = vec![true;  n];
    let mut all_float: Vec<bool> = vec![true;  n];
    let mut has_any:   Vec<bool> = vec![false; n];
    let mut nullable:  Vec<bool> = vec![false; n];

    for result in rdr.records().take(sample_rows) {
        let record = result?;
        for (i, field) in record.iter().enumerate() {
            if i >= n { break; }
            let f = field.trim();
            if f.is_empty() {
                nullable[i] = true;
                continue;
            }
            has_any[i] = true;
            if all_int[i] && f.parse::<i64>().is_err() { all_int[i] = false; }
            if all_float[i] && f.parse::<f64>().is_err() { all_float[i] = false; }
        }
    }

    let columns = col_names.iter().enumerate().map(|(i, name)| {
        let glue_type = if !has_any[i] {
            "string".to_string()
        } else if all_int[i] {
            "bigint".to_string()
        } else if all_float[i] {
            "double".to_string()
        } else {
            "string".to_string()
        };
        Column { name: name.clone(), glue_type, nullable: nullable[i] }
    }).collect();

    Ok(columns)
}
