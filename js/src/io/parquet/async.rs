use crate::error::{GeoArrowWasmError, WasmResult};
use crate::io::parquet::options::JsParquetReaderOptions;
use arrow_wasm::{RecordBatch, Table};
use futures::stream::StreamExt;
use futures::TryStreamExt;
use geo_traits::CoordTrait;
use geoarrow_schema::CoordType;
use geoparquet::reader::{
    GeoParquetDatasetMetadata, GeoParquetReaderBuilder, GeoParquetReaderMetadata,
    GeoParquetRecordBatchStream,
};
use indexmap::IndexMap;
use object_store::ObjectStore;
use object_store_wasm::http::HttpStore;
use parquet::arrow::arrow_reader::ArrowReaderMetadata;
use parquet::arrow::async_reader::{ParquetObjectReader, ParquetRecordBatchStreamBuilder};
use std::sync::Arc;
use url::Url;
use wasm_bindgen::prelude::*;

/// Parse options from JsValue, defaulting only on null/undefined.
fn parse_options(options: JsValue) -> WasmResult<JsParquetReaderOptions> {
    if options.is_undefined() || options.is_null() {
        Ok(JsParquetReaderOptions::default())
    } else {
        Ok(serde_wasm_bindgen::from_value(options)?)
    }
}

#[wasm_bindgen]
pub struct ParquetFile {
    path: object_store::path::Path,
    geoparquet_meta: GeoParquetReaderMetadata,
    store: Arc<dyn ObjectStore>,
}

#[wasm_bindgen]
impl ParquetFile {
    #[wasm_bindgen(constructor)]
    pub async fn new(url: String) -> WasmResult<ParquetFile> {
        let parsed_url = Url::parse(&url)?;
        let base_url = Url::parse(&parsed_url.origin().unicode_serialization())?;
        let store = Arc::new(HttpStore::new(base_url));
        let path = object_store::path::Path::parse(parsed_url.path())?;
        let mut reader = ParquetObjectReader::new(store.clone(), path.clone());
        let arrow_meta = ArrowReaderMetadata::load_async(&mut reader, Default::default()).await?;
        let geoparquet_meta = GeoParquetReaderMetadata::from_arrow_meta(arrow_meta)?;
        Ok(Self {
            path,
            geoparquet_meta,
            store,
        })
    }

    /// The number of rows in this file.
    #[wasm_bindgen(getter, js_name = numRows)]
    pub fn num_rows(&self) -> usize {
        self.geoparquet_meta.num_rows()
    }

    /// The number of row groups in this file.
    #[wasm_bindgen(getter, js_name = numRowGroups)]
    pub fn num_row_groups(&self) -> usize {
        self.geoparquet_meta.num_row_groups()
    }

    /// Get the bounds of a single row group.
    ///
    /// This fetches bounds for the row group from the column statistics in the row group metadata.
    #[wasm_bindgen(js_name = rowGroupBounds)]
    pub fn row_group_bounds(
        &self,
        row_group_idx: usize,
        column_name: Option<String>,
    ) -> WasmResult<Option<Vec<f64>>> {
        if let Some(bounds) = self
            .geoparquet_meta
            .row_group_bounds(row_group_idx, column_name.as_deref())?
        {
            Ok(Some(vec![
                bounds.min().x(),
                bounds.min().y(),
                bounds.max().x(),
                bounds.max().y(),
            ]))
        } else {
            Ok(None)
        }
    }

    /// Access the bounding box of the given column for the entire file
    ///
    /// If no column name is passed, retrieves the bbox from the primary geometry column.
    ///
    /// An Err will be returned if the column name does not exist in the dataset
    /// None will be returned if the metadata does not contain bounding box information.
    #[wasm_bindgen(js_name = fileBbox)]
    pub fn file_bbox(&self, column_name: Option<String>) -> WasmResult<Option<Vec<f64>>> {
        let name = column_name.as_deref();
        let bbox = self.geoparquet_meta.file_bbox(name)?;
        Ok(bbox.map(|b| b.to_vec()))
    }

    #[wasm_bindgen]
    pub async fn read(&self, options: JsValue) -> WasmResult<Table> {
        let options = parse_options(options)?;
        let reader = ParquetObjectReader::new(self.store.clone(), self.path.clone());

        let geo_meta = self.geoparquet_meta.geo_metadata().clone();
        let target_schema =
            self.geoparquet_meta
                .geoarrow_schema(true, CoordType::Interleaved)?;

        let mut builder = ParquetRecordBatchStreamBuilder::new_with_metadata(
            reader,
            self.geoparquet_meta.arrow_metadata().clone(),
        );
        if let Some(batch_size) = options.batch_size {
            builder = builder.with_batch_size(batch_size);
        }
        if let Some(limit) = options.limit {
            builder = builder.with_limit(limit);
        }
        if let Some(offset) = options.offset {
            builder = builder.with_offset(offset);
        }
        if let Some(bbox) = options.bbox_rect()? {
            builder = builder.with_intersecting_row_groups(bbox, &geo_meta, None)?;
            builder = builder.with_intersecting_row_filter(bbox, &geo_meta, None)?;
        }

        let stream = builder.build()?;
        let geo_stream = GeoParquetRecordBatchStream::try_new(stream, target_schema)?;
        let schema = geo_stream.schema();
        let batches: Vec<_> = geo_stream.try_collect().await?;
        Ok(Table::new(schema, batches))
    }

    #[wasm_bindgen]
    pub async fn read_stream(
        &self,
        options: JsValue,
    ) -> WasmResult<wasm_streams::readable::sys::ReadableStream> {
        let options = parse_options(options)?;
        let reader = ParquetObjectReader::new(self.store.clone(), self.path.clone());

        let geo_meta = self.geoparquet_meta.geo_metadata().clone();
        let target_schema =
            self.geoparquet_meta
                .geoarrow_schema(true, CoordType::Interleaved)?;

        let mut builder = ParquetRecordBatchStreamBuilder::new_with_metadata(
            reader,
            self.geoparquet_meta.arrow_metadata().clone(),
        );
        if let Some(batch_size) = options.batch_size {
            builder = builder.with_batch_size(batch_size);
        }
        if let Some(limit) = options.limit {
            builder = builder.with_limit(limit);
        }
        if let Some(offset) = options.offset {
            builder = builder.with_offset(offset);
        }
        if let Some(bbox) = options.bbox_rect()? {
            builder = builder.with_intersecting_row_groups(bbox, &geo_meta, None)?;
            builder = builder.with_intersecting_row_filter(bbox, &geo_meta, None)?;
        }

        let stream = builder.build()?;
        let geo_stream = GeoParquetRecordBatchStream::try_new(stream, target_schema)?;

        let out_stream = geo_stream
            .map(|maybe_batch| {
                let batch = maybe_batch.map_err(JsError::from)?;
                Ok(RecordBatch::new(batch).into())
            })
            .boxed_local();
        Ok(wasm_streams::ReadableStream::from_stream(out_stream).into_raw())
    }
}

#[wasm_bindgen]
pub struct ParquetDataset {
    meta: GeoParquetDatasetMetadata,
    store: Arc<dyn ObjectStore>,
}

/// Create a reader per path with the given ObjectStore instance.
async fn fetch_arrow_metadata_objects(
    paths: Vec<String>,
    store: Arc<dyn ObjectStore>,
) -> Result<IndexMap<String, ArrowReaderMetadata>, GeoArrowWasmError> {
    let paths: Vec<object_store::path::Path> = paths.into_iter().map(|path| path.into()).collect();
    let mut readers = paths
        .iter()
        .map(|path| ParquetObjectReader::new(store.clone(), path.clone()))
        .collect::<Vec<_>>();
    let parquet_meta_futures = readers
        .iter_mut()
        .map(|reader| ArrowReaderMetadata::load_async(reader, Default::default()));
    let parquet_metas = futures::future::join_all(parquet_meta_futures)
        .await
        .into_iter()
        .collect::<Result<Vec<_>, parquet::errors::ParquetError>>()?;

    let mut map: IndexMap<String, ArrowReaderMetadata> = IndexMap::new();
    for (path, arrow_meta) in paths.iter().zip(parquet_metas) {
        map.insert(path.to_string(), arrow_meta);
    }

    Ok(map)
}

#[wasm_bindgen]
impl ParquetDataset {
    #[wasm_bindgen(constructor)]
    pub async fn new(root_url: String, fragment_urls: Vec<String>) -> WasmResult<ParquetDataset> {
        let store = Arc::new(HttpStore::new(Url::parse(&root_url)?));
        let meta = fetch_arrow_metadata_objects(fragment_urls, store.clone()).await?;

        Ok(Self {
            meta: GeoParquetDatasetMetadata::from_files(meta)?,
            store,
        })
    }

    /// The total number of rows across all files.
    #[wasm_bindgen(getter, js_name = numRows)]
    pub fn num_rows(&self) -> usize {
        self.meta.num_rows()
    }

    /// The total number of row groups across all files
    #[wasm_bindgen(getter, js_name = numRowGroups)]
    pub fn num_row_groups(&self) -> usize {
        self.meta.num_row_groups()
    }

    #[wasm_bindgen]
    pub async fn read(&self, options: JsValue) -> WasmResult<Table> {
        let options = parse_options(options)?;
        let target_schema = self
            .meta
            .geoarrow_schema(true, CoordType::Interleaved)?;
        let geo_meta = self.meta.geo_metadata().clone();
        let bbox = options.bbox_rect()?;

        // Build all streams synchronously, then collect concurrently
        let mut streams = Vec::new();
        for (path, arrow_meta) in self.meta.files() {
            let reader =
                ParquetObjectReader::new(self.store.clone(), path.as_str().into());
            let mut builder =
                ParquetRecordBatchStreamBuilder::new_with_metadata(reader, arrow_meta.clone());

            if let Some(batch_size) = options.batch_size {
                builder = builder.with_batch_size(batch_size);
            }
            if let Some(limit) = options.limit {
                builder = builder.with_limit(limit);
            }
            if let Some(offset) = options.offset {
                builder = builder.with_offset(offset);
            }
            if let Some(bbox) = bbox {
                builder =
                    builder.with_intersecting_row_groups(bbox, &geo_meta, None)?;
                builder =
                    builder.with_intersecting_row_filter(bbox, &geo_meta, None)?;
            }

            let stream = builder.build()?;
            let geo_stream =
                GeoParquetRecordBatchStream::try_new(stream, target_schema.clone())?;
            streams.push(geo_stream);
        }

        // Collect all streams concurrently
        let collect_futures = streams.into_iter().map(|stream| async move {
            stream
                .try_collect::<Vec<_>>()
                .await
                .map_err(geoarrow_schema::error::GeoArrowError::from)
        });
        let results = futures::future::join_all(collect_futures).await;

        let mut all_batches = vec![];
        for result in results {
            all_batches.extend(result?);
        }

        Ok(Table::new(target_schema, all_batches))
    }
}
