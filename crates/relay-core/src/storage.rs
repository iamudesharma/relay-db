use crate::{Document, Mutation, Result, SqlRows, SqlValue};

pub(crate) const MAX_DOCUMENT_BYTES: usize = 32 * 1024;
pub(crate) const MAX_PAGE_ROWS: u32 = 100;

pub(crate) trait ShardReader: Send {
    fn get(&self, tenant: &str, collection: &str, id: &str) -> Result<Option<Document>>;

    fn list(
        &self,
        tenant: &str,
        collection: &str,
        after_id: &str,
        limit: u32,
    ) -> Result<Vec<Document>>;

    fn query(&self, sql: &str, parameters: &[SqlValue], limit: u32) -> Result<SqlRows>;
}

pub(crate) trait ShardWriter: Send {
    fn transact(&mut self, tenant: &str, mutations: &[Mutation]) -> Result<()>;
}
