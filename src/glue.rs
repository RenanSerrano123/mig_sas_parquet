use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Column {
    pub name:      String,
    pub glue_type: String,
    pub nullable:  bool,
}

/// Which file format the table uses — needed to pick the right Glue SerDe.
#[derive(Debug, Clone)]
pub enum TableFormat {
    Parquet,
    Csv,
}

pub fn print_terraform(
    resource: &str,
    database: &str,
    table: &str,
    columns: &[Column],
    location: &str,
    fmt: &TableFormat,
) {
    let (serde_lib, input_fmt, output_fmt, param_key) = match fmt {
        TableFormat::Parquet => (
            "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
            "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
            "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
            "parquet.compress",
        ),
        TableFormat::Csv => (
            "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
            "org.apache.hadoop.mapred.TextInputFormat",
            "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
            "field.delim",
        ),
    };

    println!(r#"resource "aws_glue_catalog_table" "{}" {{"#, resource);
    println!(r#"  name          = "{}""#, table);
    println!(r#"  database_name = "{}""#, database);
    println!();
    println!(r#"  storage_descriptor {{"#);
    println!(r#"    location      = "{}""#, location);
    println!(r#"    input_format  = "{}""#, input_fmt);
    println!(r#"    output_format = "{}""#, output_fmt);
    println!();
    println!(r#"    ser_de_info {{"#);
    println!(r#"      serialization_library = "{}""#, serde_lib);
    println!(r#"      parameters = {{"#);
    println!(r#"        "{}" = "SNAPPY""#, param_key);
    println!(r#"      }}"#);
    println!(r#"    }}"#);
    println!();
    for col in columns {
        println!(r#"    columns {{"#);
        println!(r#"      name = "{}""#, col.name);
        println!(r#"      type = "{}""#, col.glue_type);
        println!(r#"    }}"#);
    }
    println!(r#"  }}"#);
    println!(r#"}}"#);
}

pub fn print_ddl(table: &str, columns: &[Column], location: &str, fmt: &TableFormat) {
    let serde = match fmt {
        TableFormat::Parquet => "'org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe'",
        TableFormat::Csv     => "'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'",
    };
    let input_format = match fmt {
        TableFormat::Parquet => "'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat'",
        TableFormat::Csv     => "'org.apache.hadoop.mapred.TextInputFormat'",
    };
    let output_format = match fmt {
        TableFormat::Parquet => "'org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat'",
        TableFormat::Csv     => "'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat'",
    };

    println!("CREATE EXTERNAL TABLE IF NOT EXISTS `{}` (", table);
    for (i, col) in columns.iter().enumerate() {
        let comma = if i + 1 < columns.len() { "," } else { "" };
        println!("  `{}` {}{}", col.name, col.glue_type, comma);
    }
    println!(")");
    println!("ROW FORMAT SERDE");
    println!("  {}", serde);
    println!("STORED AS INPUTFORMAT");
    println!("  {}", input_format);
    println!("OUTPUTFORMAT");
    println!("  {}", output_format);
    println!("LOCATION");
    println!("  '{}'", location);
    println!(";");
}
