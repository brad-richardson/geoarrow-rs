use geo::coord;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct JsParquetReaderOptions {
    /// The number of rows in each batch. If not provided, the upstream [parquet] default is 1024.
    pub batch_size: Option<usize>,

    /// See [parquet::arrow::arrow_reader::ArrowReaderBuilder::with_limit]
    pub limit: Option<usize>,

    /// See [parquet::arrow::arrow_reader::ArrowReaderBuilder::with_offset]
    pub offset: Option<usize>,

    pub bbox: Option<Vec<f64>>,
}

impl JsParquetReaderOptions {
    pub fn bbox_rect(&self) -> Option<geo::Rect> {
        self.bbox.as_ref().map(|item| {
            assert!(
                item.len() >= 4,
                "bbox must have at least 4 elements [minx, miny, maxx, maxy], got {}",
                item.len()
            );
            geo::Rect::new(
                coord! {x: item[0], y: item[1]},
                coord! {x: item[2], y: item[3]},
            )
        })
    }
}
