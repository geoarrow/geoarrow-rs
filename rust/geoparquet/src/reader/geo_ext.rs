use arrow_schema::SchemaRef;
use geo_types::Rect;
use geoarrow_schema::CoordType;
use geoarrow_schema::error::{GeoArrowError, GeoArrowResult};
use parquet::arrow::arrow_reader::{ArrowPredicate, ArrowReaderBuilder, RowFilter};

use crate::metadata::GeoParquetMetadata;
use crate::reader::parse::infer_geoarrow_schema;
use crate::reader::spatial_filter::{
    ParquetBboxStatistics, bbox_arrow_predicate, bbox_row_groups, geometry_leaf_index,
    native_bbox_row_groups,
};

/// A trait that extends the [`ArrowReaderBuilder`] with methods for reading GeoParquet files.
///
/// Instead of creating _wrapper_ structs around the upstream
/// [`ParquetRecordBatchReaderBuilder`][parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder]
/// and
/// [`ParquetRecordBatchStreamBuilder`][parquet::arrow::async_reader::ParquetRecordBatchStreamBuilder],
/// which would require the `geoparquet` crate to fully duplicate all of the builder functionality
/// of the upstream `parquet` crate, this trait provides a way to extend the upstream builders
/// directly with geospatial functionality.
///
/// Once you've finished modifying your builder, call `build` and then pass the resulting reader or
/// stream to a [`GeoParquetRecordBatchReader`][crate::reader::GeoParquetRecordBatchReader] or
/// [`GeoParquetRecordBatchStream`][crate::reader::GeoParquetRecordBatchStream], respectively, to
/// read the data.
pub trait GeoParquetReaderBuilder: Sized {
    /// Parse the geospatial metadata, if any, from the parquet file metadata.
    ///
    /// Returns `None` if the file does not contain GeoParquet metadata (i.e. there is no `geo`
    /// key). Returns `Some(Err(...))` if the metadata is present but cannot be parsed.
    fn geoparquet_metadata(&self) -> Option<GeoArrowResult<GeoParquetMetadata>>;

    /// Convert the Arrow schema provided by the underlying [ArrowReaderBuilder] into one with
    /// GeoArrow metadata on each geometry column described in the GeoParquet metadata.
    ///
    /// The [`GeoParquetMetadata`] can be constructed from the
    /// [`geoparquet_metadata`][Self::geoparquet_metadata] method.
    ///
    /// If you wish to parse geometries to their native representation, set `parse_to_native` to
    /// `true`. If you want to leave geometries as WKB, set it to `false`.
    fn geoarrow_schema(
        &self,
        geo_metadata: &GeoParquetMetadata,
        parse_to_native: bool,
        coord_type: CoordType,
    ) -> GeoArrowResult<SchemaRef>;

    /// Construct a spatial [ArrowPredicate] that keeps rows that intersect with the provided
    /// `bbox`.
    ///
    /// Note that this will **replace** any existing [`RowFilter`]s. If you want to use more than
    /// one filter, you should create [`ArrowPredicate`]s directly and pass in your own
    /// [`RowFilter`] to [`ArrowReaderBuilder::with_row_filter`].
    ///
    /// Note that the `bbox` must be in the same coordinate system as the geometries in the
    /// designated geometry column.
    ///
    /// If `column_name` is `None`, the primary geometry column will be used.
    fn intersecting_arrow_predicate(
        &self,
        bbox: Rect,
        geo_metadata: &GeoParquetMetadata,
        column_name: Option<&str>,
    ) -> GeoArrowResult<Box<dyn ArrowPredicate>>;

    /// Apply a spatial intersection [RowFilter] to this [`ArrowReaderBuilder`].
    ///
    /// Note that this will **replace** any existing [`RowFilter`]s on the builder. If you want to
    /// use more than one [`ArrowPredicate`] in your [`RowFilter`], use
    /// `Self::intersecting_arrow_predicate` to create the [`ArrowPredicate`] yourself. Then create
    /// your own [`RowFilter`] that you pass to [`ArrowReaderBuilder::with_row_filter`].
    ///
    /// If `column_name` is `None`, the primary geometry column will be used.
    fn with_intersecting_row_filter(
        self,
        bbox: Rect,
        geo_metadata: &GeoParquetMetadata,
        column_name: Option<&str>,
    ) -> GeoArrowResult<Self>;

    /// Find the row groups that intersect with the bounding box.
    ///
    /// Note that the `bbox` must be in the same coordinate system as the geometries in the
    /// designated geometry column.
    ///
    /// If `column_name` is `None`, the primary geometry column will be used.
    fn intersecting_row_groups(
        &self,
        bbox: Rect,
        geo_metadata: &GeoParquetMetadata,
        column_name: Option<&str>,
    ) -> GeoArrowResult<Vec<usize>>;

    /// Select row groups to read based on the bounding box.
    ///
    /// Note that this will **replace** any existing row group selection. If you want more detailed
    /// selection of row groups, use [`ArrowReaderBuilder::with_row_groups`] yourself.
    ///
    /// If `column_name` is `None`, the primary geometry column will be used.
    fn with_intersecting_row_groups(
        self,
        bbox: Rect,
        geo_metadata: &GeoParquetMetadata,
        column_name: Option<&str>,
    ) -> GeoArrowResult<Self>;
}

impl<T> GeoParquetReaderBuilder for ArrowReaderBuilder<T> {
    fn geoparquet_metadata(&self) -> Option<GeoArrowResult<GeoParquetMetadata>> {
        GeoParquetMetadata::from_parquet_meta(self.metadata().file_metadata())
    }

    fn geoarrow_schema(
        &self,
        geo_metadata: &GeoParquetMetadata,
        parse_to_native: bool,
        coord_type: CoordType,
    ) -> GeoArrowResult<SchemaRef> {
        infer_geoarrow_schema(self.schema(), geo_metadata, parse_to_native, coord_type)
    }

    fn intersecting_arrow_predicate(
        &self,
        bbox: Rect,
        geo_metadata: &GeoParquetMetadata,
        column_name: Option<&str>,
    ) -> GeoArrowResult<Box<dyn ArrowPredicate>> {
        let (column_name, column_meta) = geo_metadata.geometry_column(column_name)?;
        let bbox_covering =
            column_meta
                .bbox_covering(column_name)
                .ok_or(GeoArrowError::GeoParquet(format!(
                    "No covering metadata found for column: {column_name}",
                )))?;

        let bbox_cols = ParquetBboxStatistics::try_new(self.parquet_schema(), &bbox_covering)?;

        bbox_arrow_predicate(self.parquet_schema(), bbox_cols, bbox)
    }

    fn with_intersecting_row_filter(
        self,
        bbox: Rect,
        geo_metadata: &GeoParquetMetadata,
        column_name: Option<&str>,
    ) -> GeoArrowResult<Self> {
        let predicate = self.intersecting_arrow_predicate(bbox, geo_metadata, column_name)?;
        Ok(self.with_row_filter(RowFilter::new(vec![predicate])))
    }

    fn intersecting_row_groups(
        &self,
        bbox: Rect,
        geo_metadata: &GeoParquetMetadata,
        column_name: Option<&str>,
    ) -> GeoArrowResult<Vec<usize>> {
        let (column_name, column_meta) = geo_metadata.geometry_column(column_name)?;
        if let Some(bbox_covering) = column_meta.bbox_covering(column_name) {
            let bbox_cols = ParquetBboxStatistics::try_new(self.parquet_schema(), &bbox_covering)?;
            bbox_row_groups(self.metadata().row_groups(), &bbox_cols, bbox)
        } else {
            let leaf_idx = geometry_leaf_index(self.parquet_schema(), column_name)?;
            native_bbox_row_groups(self.metadata().row_groups(), leaf_idx, bbox)
        }
    }

    fn with_intersecting_row_groups(
        self,
        bbox: Rect,
        geo_metadata: &GeoParquetMetadata,
        column_name: Option<&str>,
    ) -> GeoArrowResult<Self> {
        let row_groups = self.intersecting_row_groups(bbox, geo_metadata, column_name)?;
        Ok(self.with_row_groups(row_groups))
    }
}

#[cfg(test)]
mod test {
    use std::sync::Arc;

    use arrow_array::cast::AsArray;
    use arrow_array::types::Int64Type;
    use arrow_array::{BinaryArray, Float64Array, Int64Array, RecordBatch, StructArray};
    use arrow_schema::{DataType, Field, Fields, Schema};
    use bytes::Bytes;
    use geo_types::coord;
    use parquet::arrow::ArrowWriter;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::basic::LogicalType;
    use parquet::file::metadata::KeyValue;
    use parquet::file::properties::WriterProperties;

    use super::*;

    fn wkb_point(x: f64, y: f64) -> Vec<u8> {
        let mut buf = vec![0x01, 0x01, 0x00, 0x00, 0x00];
        buf.extend_from_slice(&x.to_le_bytes());
        buf.extend_from_slice(&y.to_le_bytes());
        buf
    }

    fn write_geoparquet(
        batch: &RecordBatch,
        options: &crate::writer::GeoParquetWriterOptions,
    ) -> ParquetRecordBatchReaderBuilder<Bytes> {
        use crate::writer::GeoParquetRecordBatchEncoder;

        let mut encoder = GeoParquetRecordBatchEncoder::try_new(&batch.schema(), options).unwrap();
        let mut buf = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buf, encoder.target_schema(), None).unwrap();
        writer
            .write(&encoder.encode_record_batch(batch).unwrap())
            .unwrap();
        writer.append_key_value_metadata(encoder.into_keyvalue().unwrap());
        writer.close().unwrap();
        ParquetRecordBatchReaderBuilder::try_new(Bytes::from(buf)).unwrap()
    }

    fn wkb_points(metadata: geoarrow_schema::Metadata) -> RecordBatch {
        use geoarrow_schema::WkbType;

        let field = Field::new("geometry", DataType::Binary, true)
            .with_extension_type(WkbType::new(metadata.into()));
        let points = BinaryArray::from_iter_values([wkb_point(1.0, 2.0), wkb_point(3.0, 4.0)]);
        RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![Arc::new(points)]).unwrap()
    }

    fn logical_type(builder: &ParquetRecordBatchReaderBuilder<Bytes>) -> Option<LogicalType> {
        builder.parquet_schema().columns()[0]
            .self_type()
            .get_basic_info()
            .logical_type_ref()
            .cloned()
    }

    /// Without a covering, 2.0 output prunes from the native statistics.
    #[test]
    fn v2_unknown_crs_round_trip() {
        let builder = write_geoparquet(&wkb_points(Default::default()), &Default::default());
        let geo_meta = builder.geoparquet_metadata().unwrap().unwrap();
        assert_eq!(geo_meta.version, "2.0.0");
        assert_eq!(
            geo_meta.columns["geometry"].crs,
            Some(serde_json::Value::Null)
        );
        assert_eq!(
            logical_type(&builder),
            Some(LogicalType::geometry(Some("srid:0".to_string())))
        );

        let hit = Rect::new(coord! { x: 0.0, y: 0.0 }, coord! { x: 10.0, y: 10.0 });
        let miss = Rect::new(coord! { x: 100.0, y: 100.0 }, coord! { x: 110.0, y: 110.0 });
        assert_eq!(
            builder
                .intersecting_row_groups(hit, &geo_meta, None)
                .unwrap(),
            vec![0]
        );
        assert!(
            builder
                .intersecting_row_groups(miss, &geo_meta, None)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn v2_crs_and_edges_match_the_logical_type() {
        use geoarrow_schema::{Crs, Edges, Metadata};
        use parquet::basic::EdgeInterpolationAlgorithm;

        let projjson = serde_json::json!({"type": "GeographicCRS", "name": "custom"});
        let metadata = Metadata::new(Crs::from_projjson(projjson.clone()), Some(Edges::Karney));
        let builder = write_geoparquet(&wkb_points(metadata), &Default::default());
        let column = &builder.geoparquet_metadata().unwrap().unwrap().columns["geometry"];
        assert_eq!(column.crs, Some(projjson.clone()));
        assert_eq!(column.edges.as_deref(), Some("karney"));
        assert_eq!(
            logical_type(&builder),
            Some(LogicalType::geography(
                Some(projjson.to_string()),
                Some(EdgeInterpolationAlgorithm::KARNEY)
            ))
        );
    }

    #[test]
    fn v1_1_output_keeps_plain_byte_array() {
        use crate::metadata::GeoParquetVersion;
        use crate::writer::GeoParquetWriterOptions;

        let options = GeoParquetWriterOptions {
            version: GeoParquetVersion::V1_1,
            ..Default::default()
        };
        let builder = write_geoparquet(&wkb_points(Default::default()), &options);
        let geo_meta = builder.geoparquet_metadata().unwrap().unwrap();
        assert_eq!(geo_meta.version, "1.1.0");
        assert_eq!(geo_meta.columns["geometry"].crs, None);
        assert_eq!(logical_type(&builder), None);
    }

    #[test]
    fn v2_crs84_authority_code_needs_no_projjson() {
        use geoarrow_schema::{Crs, Metadata};

        let metadata = Metadata::new(Crs::from_authority_code("EPSG:4326".to_string()), None);
        let builder = write_geoparquet(&wkb_points(metadata), &Default::default());
        let column = &builder.geoparquet_metadata().unwrap().unwrap().columns["geometry"];
        assert_eq!(column.crs, None);
        assert_eq!(logical_type(&builder), Some(LogicalType::geometry(None)));
    }

    #[test]
    fn v2_bbox_has_m_only_with_z() {
        use geoarrow_array::GeoArrowArray;
        use geoarrow_array::builder::PointBuilder;
        use geoarrow_schema::{Dimension, PointType};

        use crate::metadata::GeoParquetBbox;

        let cases = [
            (
                "POINT M (1 2 100)",
                Dimension::XYM,
                GeoParquetBbox::XY([1.0, 2.0, 1.0, 2.0]),
            ),
            (
                "POINT ZM (1 2 3 100)",
                Dimension::XYZM,
                GeoParquetBbox::XYZM([1.0, 2.0, 3.0, 100.0, 1.0, 2.0, 3.0, 100.0]),
            ),
        ];
        for (wkt, dimension, expected) in cases {
            let wkt: wkt::Wkt<f64> = wkt.parse().unwrap();
            let wkt::Wkt::Point(point) = wkt else {
                panic!("not a point");
            };
            let mut points = PointBuilder::new(PointType::new(dimension, Default::default()));
            points.push_point(Some(&point));
            let points = points.finish();
            let schema = Schema::new(vec![points.data_type().to_field("geometry", true)]);
            let batch =
                RecordBatch::try_new(Arc::new(schema), vec![points.to_array_ref()]).unwrap();

            let builder = write_geoparquet(&batch, &Default::default());
            let column = &builder.geoparquet_metadata().unwrap().unwrap().columns["geometry"];
            assert_eq!(column.bbox, Some(expected));
        }
    }

    /// The covering fields can come in any order.
    #[test]
    fn bbox_row_filter_keeps_intersecting_rows() {
        // Row i covers x in [10i, 10i + 1] and y in [10i + 100, 10i + 101].
        let bbox_fields: Fields = vec![
            Field::new("ymax", DataType::Float64, false),
            Field::new("xmin", DataType::Float64, false),
            Field::new("ymin", DataType::Float64, false),
            Field::new("xmax", DataType::Float64, false),
        ]
        .into();
        let child = |offset: f64| {
            Arc::new(Float64Array::from_iter_values(
                (0..4).map(|i| i as f64 * 10.0 + offset),
            )) as _
        };
        let bbox = StructArray::new(
            bbox_fields.clone(),
            vec![child(101.0), child(0.0), child(100.0), child(1.0)],
            None,
        );
        let geometry: BinaryArray = (0..4)
            .map(|i| Some(wkb_point(i as f64 * 10.0 + 0.5, i as f64 * 10.0 + 100.5)))
            .collect();
        let ids = Int64Array::from_iter_values(0..4);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("geometry", DataType::Binary, false),
            Field::new("bbox", DataType::Struct(bbox_fields), false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(ids), Arc::new(geometry), Arc::new(bbox)],
        )
        .unwrap();

        let geo = serde_json::json!({
            "version": "1.1.0",
            "primary_column": "geometry",
            "columns": {
                "geometry": {
                    "encoding": "WKB",
                    "geometry_types": [],
                    "covering": {
                        "bbox": {
                            "xmin": ["bbox", "xmin"],
                            "ymin": ["bbox", "ymin"],
                            "xmax": ["bbox", "xmax"],
                            "ymax": ["bbox", "ymax"]
                        }
                    }
                }
            }
        });
        let props = WriterProperties::builder()
            .set_key_value_metadata(Some(vec![KeyValue::new(
                "geo".to_string(),
                geo.to_string(),
            )]))
            .build();
        let mut buf = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buf, schema, Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(buf)).unwrap();
        let geo_meta = builder.geoparquet_metadata().unwrap().unwrap();
        let query = Rect::new(coord! { x: 8.0, y: 108.0 }, coord! { x: 21.0, y: 121.0 });
        let reader = builder
            .with_intersecting_row_filter(query, &geo_meta, None)
            .unwrap()
            .build()
            .unwrap();
        let kept: Vec<i64> = reader
            .flat_map(|batch| {
                let batch = batch.unwrap();
                batch
                    .column(0)
                    .as_primitive::<Int64Type>()
                    .values()
                    .to_vec()
            })
            .collect();
        assert_eq!(kept, vec![1, 2]);
    }
}
