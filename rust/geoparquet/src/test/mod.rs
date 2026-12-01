mod geoarrow_data;

use std::path::PathBuf;
use std::sync::Arc;

use parquet::arrow::arrow_reader::ArrowReaderMetadata;
use parquet::basic::{LogicalType, Type as PhysicalType};
use parquet::file::metadata::{
    ColumnChunkMetaData, FileMetaData, ParquetMetaData, RowGroupMetaData,
};
use parquet::geospatial::bounding_box::BoundingBox;
use parquet::geospatial::statistics::GeospatialStatistics;
use parquet::schema::parser::parse_message_type;
use parquet::schema::types::{SchemaDescriptor, Type};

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

/// A schema with a top-level BYTE_ARRAY `geometry` column of the given logical type and a
/// string column.
pub(crate) fn geometry_schema_descr(logical_type: LogicalType) -> Arc<SchemaDescriptor> {
    let geometry = Type::primitive_type_builder("geometry", PhysicalType::BYTE_ARRAY)
        .with_logical_type(Some(logical_type))
        .build()
        .unwrap();
    let name = Type::primitive_type_builder("name", PhysicalType::BYTE_ARRAY)
        .with_logical_type(Some(LogicalType::String))
        .build()
        .unwrap();
    let root = Type::group_type_builder("schema")
        .with_fields(vec![Arc::new(geometry), Arc::new(name)])
        .build()
        .unwrap();
    Arc::new(SchemaDescriptor::new(Arc::new(root)))
}

/// [ArrowReaderMetadata] for a GEOMETRY column with one row group per bbox in its native
/// geospatial statistics.
pub(crate) fn native_stats_arrow_meta(bboxes: &[Option<BoundingBox>]) -> ArrowReaderMetadata {
    let descr = geometry_schema_descr(LogicalType::geometry(None));
    let row_groups = bboxes
        .iter()
        .map(|bbox| {
            let stats = GeospatialStatistics::new(bbox.clone(), None);
            let geometry = ColumnChunkMetaData::builder(descr.column(0))
                .set_geo_statistics(Box::new(stats))
                .build()
                .unwrap();
            let name = ColumnChunkMetaData::builder(descr.column(1))
                .build()
                .unwrap();
            RowGroupMetaData::builder(descr.clone())
                .set_num_rows(1)
                .set_column_metadata(vec![geometry, name])
                .build()
                .unwrap()
        })
        .collect();
    let file_meta = FileMetaData::new(1, bboxes.len() as i64, None, None, descr, None);
    let parquet_meta = ParquetMetaData::new(file_meta, row_groups);
    ArrowReaderMetadata::try_new(Arc::new(parquet_meta), Default::default()).unwrap()
}
