//! Readers of snapshot listings shared by the commands: snapshot metadata
//! (`meta`), the item stream (`stream`), the batched whole-listing read
//! (`batched`), path-scoped reads through the listing's key index
//! ([`ListingView`], `index`) and the walk over a set of distinct tree
//! chunks (`walk`). `commands::list` and `commands::mark` re-export the
//! items of `meta`, `stream`, `batched` and `walk` under their old paths.

pub(crate) mod batched;
mod index;
pub(crate) mod meta;
pub(crate) mod stream;
pub(crate) mod walk;

pub use self::index::*;
