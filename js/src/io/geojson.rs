use arrow_wasm::Table;
use geoarrow_geojson::writer::GeoJsonWriter;
use wasm_bindgen::prelude::*;

use crate::error::WasmResult;

// NOTE: readGeoJSON is not available — the upstream geoarrow-geojson crate does not yet
// have a reader. A GeoJSON decoder using arrow-json's custom DecoderFactory is planned
// (https://github.com/geoarrow/geoarrow-rs/issues/1416), pending
// https://github.com/apache/arrow-rs/pull/9021.

/// Write a GeoArrow Table to GeoJSON
///
/// Note that this consumes the table input
#[wasm_bindgen(js_name = writeGeoJSON)]
pub fn write_geojson(table: Table) -> WasmResult<Vec<u8>> {
    let (_schema, batches) = table.into_inner();
    let mut output: Vec<u8> = vec![];
    let mut writer = GeoJsonWriter::new(&mut output)?;
    for batch in &batches {
        writer.write(batch)?;
    }
    writer.finish()?;
    Ok(output)
}
