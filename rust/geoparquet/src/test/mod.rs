mod geoarrow_data;

use std::path::PathBuf;
use std::sync::Arc;

use parquet::arrow::arrow_reader::ArrowReaderMetadata;
use parquet::file::metadata::{FileMetaData, ParquetMetaData};
use parquet::schema::parser::parse_message_type;
use parquet::schema::types::SchemaDescriptor;

pub(crate) fn fixture_dir() -> PathBuf {
    let p = PathBuf::from("../../fixtures");
    assert!(p.exists());
    p
}

pub(crate) fn geoarrow_data_example_files() -> PathBuf {
    fixture_dir().join("geoarrow-data/example/files")
}

pub(crate) fn geoarrow_data_example_crs_files() -> PathBuf {
    fixture_dir().join("geoarrow-data/example-crs/files")
}

pub(crate) fn schema_descr(message_type: &str) -> Arc<SchemaDescriptor> {
    let schema = Arc::new(parse_message_type(message_type).unwrap());
    Arc::new(SchemaDescriptor::new(schema))
}

/// [ArrowReaderMetadata] with no row groups and the given footer row count.
pub(crate) fn arrow_meta(descr: Arc<SchemaDescriptor>, num_rows: i64) -> ArrowReaderMetadata {
    let file_meta = FileMetaData::new(1, num_rows, None, None, descr, None);
    let parquet_meta = ParquetMetaData::new(file_meta, vec![]);
    ArrowReaderMetadata::try_new(Arc::new(parquet_meta), Default::default()).unwrap()
}
