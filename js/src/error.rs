use arrow_wasm::error::ArrowWasmError;
use thiserror::Error;
use wasm_bindgen::JsError;

#[derive(Error, Debug)]
pub enum GeoArrowWasmError {
    #[error(transparent)]
    ArrowError(#[from] arrow_schema::ArrowError),

    #[error(transparent)]
    ArrowWasmError(Box<ArrowWasmError>),

    #[error(transparent)]
    GeoArrowError(#[from] geoarrow_schema::error::GeoArrowError),

    #[cfg(feature = "io_flatgeobuf")]
    #[error(transparent)]
    FlatGeobufError(#[from] flatgeobuf::Error),

    #[cfg(feature = "io_object_store")]
    #[error(transparent)]
    ObjectStoreError(#[from] object_store::Error),

    #[cfg(feature = "io_parquet")]
    #[error(transparent)]
    ParquetError(#[from] parquet::errors::ParquetError),

    #[error(transparent)]
    IoError(#[from] std::io::Error),

    #[error("Internal error: `{0}`")]
    InternalError(String),
}

pub type Result<T> = std::result::Result<T, GeoArrowWasmError>;
pub type WasmResult<T> = std::result::Result<T, JsError>;
