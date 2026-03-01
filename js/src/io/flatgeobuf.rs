use std::io::Cursor;

use arrow_array::RecordBatchReader;
use arrow_wasm::Table;
use flatgeobuf::FgbReader;
use geoarrow_flatgeobuf::reader::{
    FlatGeobufHeaderExt, FlatGeobufReaderOptions, FlatGeobufRecordBatchIterator,
};
use geoarrow_schema::CoordType;
use wasm_bindgen::prelude::*;

use crate::error::WasmResult;

/// Read a FlatGeobuf file into GeoArrow memory
///
/// @param file Uint8Array containing FlatGeobuf data
/// @param batch_size Optional batch size for reading
/// @returns a Table object
#[wasm_bindgen(js_name = readFlatGeobuf)]
pub fn read_flatgeobuf(file: &[u8], batch_size: Option<usize>) -> WasmResult<Table> {
    let cursor = Cursor::new(file);
    let fgb_reader = FgbReader::open(cursor)?;
    let header = fgb_reader.header();
    let properties_schema = header
        .properties_schema(true)
        .unwrap_or_else(|| std::sync::Arc::new(arrow_schema::Schema::empty()));
    let geometry_type = header.geoarrow_type(CoordType::Interleaved)?;
    let selection = fgb_reader.select_all_seq()?;
    let options = FlatGeobufReaderOptions::new(properties_schema, geometry_type)
        .with_batch_size(batch_size.unwrap_or(65536));
    let iter = FlatGeobufRecordBatchIterator::try_new(selection, options)?;
    let schema = iter.schema();
    let batches = iter.collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(Table::new(schema, batches))
}
