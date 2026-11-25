//! vxcat publishes an Iceberg table for Vortex files that already live in an
//! object store. A background scan writes the metadata. Query engines read it
//! back from the bucket; there is no catalog process on the query path.

mod catalog_file;
mod error;
mod iceberg;
mod inspect;
mod location;
mod model;
mod scan;

pub use error::Error;
pub use error::Result;
pub use model::ScanOptions;
pub use model::ScanReport;
pub use scan::scan;
