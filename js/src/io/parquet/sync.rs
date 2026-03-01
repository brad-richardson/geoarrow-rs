use arrow_array::RecordBatchReader;
use arrow_wasm::Table;
use bytes::Bytes;
use geoarrow_schema::CoordType;
use geoparquet::reader::{GeoParquetReaderBuilder, GeoParquetRecordBatchReader};
use geoparquet::writer::GeoParquetRecordBatchEncoder;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use wasm_bindgen::prelude::*;

use crate::error::WasmResult;

/// Read a GeoParquet file into GeoArrow memory
///
/// Example:
///
/// ```js
/// import { tableFromIPC } from "apache-arrow";
/// // Edit the `parquet-wasm` import as necessary
/// import { readParquet } from "parquet-wasm/node2";
///
/// const resp = await fetch("https://example.com/file.parquet");
/// const parquetUint8Array = new Uint8Array(await resp.arrayBuffer());
/// const arrowUint8Array = readParquet(parquetUint8Array);
/// const arrowTable = tableFromIPC(arrowUint8Array);
/// ```
///
/// @param file Uint8Array containing GeoParquet data
/// @returns Uint8Array containing Arrow data in [IPC Stream format](https://arrow.apache.org/docs/format/Columnar.html#ipc-streaming-format). To parse this into an Arrow table, pass to `tableFromIPC` in the Arrow JS bindings.
#[wasm_bindgen(js_name = readGeoParquet)]
pub fn read_geoparquet(file: Vec<u8>) -> WasmResult<Table> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(file))?;
    let geo_meta = builder
        .geoparquet_metadata()
        .ok_or_else(|| geoarrow_schema::error::GeoArrowError::GeoParquet(
            "No GeoParquet metadata found in file".to_string(),
        ))??;
    let target_schema = builder.geoarrow_schema(&geo_meta, true, CoordType::Interleaved)?;
    let reader = builder.with_batch_size(65536).build()?;
    let geo_reader = GeoParquetRecordBatchReader::try_new(reader, target_schema)?;
    let schema = geo_reader.schema();
    let batches = geo_reader.collect::<Result<Vec<_>, _>>()?;
    Ok(Table::new(schema, batches))
}

/// Write table to GeoParquet
///
/// Note that this consumes the table input
#[wasm_bindgen(js_name = writeGeoParquet)]
pub fn write_geoparquet(table: Table) -> WasmResult<Vec<u8>> {
    let (schema, batches) = table.into_inner();
    let mut encoder = GeoParquetRecordBatchEncoder::try_new(&schema, &Default::default())?;
    let mut output_file: Vec<u8> = vec![];
    let mut writer = ArrowWriter::try_new(&mut output_file, encoder.target_schema(), None)?;
    for batch in &batches {
        let encoded = encoder.encode_record_batch(batch)?;
        writer.write(&encoded)?;
    }
    let kv = encoder.into_keyvalue()?;
    writer.append_key_value_metadata(kv);
    writer.close()?;
    Ok(output_file)
}
