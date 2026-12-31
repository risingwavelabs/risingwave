// Copyright 2024 RisingWave Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::sync::LazyLock;

use risingwave_common::array::stream_record::RecordType;
use risingwave_common::array::{ArrayBuilderImpl, Op, StreamChunk};
use risingwave_common::bitmap::BitmapBuilder;
use risingwave_common::log::LogSuppressor;
use risingwave_common::types::{
    Datum, DatumCow, ScalarRefImpl, ToDatumRef, ToText, datum_ref_type_match,
};
use risingwave_common::util::iter_util::ZipEqFast;
use risingwave_connector_codec::decoder::{AccessError, AccessResult};
use risingwave_pb::plan_common::additional_column::ColumnType as AdditionalColumnType;
use smallvec::SmallVec;
use thiserror_ext::AsReport;

use super::MessageMeta;
use crate::parser::utils::{
    extract_delivery_attempt_from_meta, extract_header_inner_from_meta, extract_headers_from_meta,
    extract_message_id_from_meta, extract_pulsar_message_id_data_from_meta,
    extract_subject_from_meta, extract_timestamp_from_meta,
};
use crate::source::{SourceColumnDesc, SourceColumnType, SourceCtrlOpts, SourceMeta};

/// Maximum number of rows in a transaction. If a transaction is larger than this, it will be force
/// committed to avoid potential OOM.
const MAX_TRANSACTION_SIZE: usize = 4096;

/// Maximum bytes written to a jsonb array in one chunk, including jsonb nested in structs, lists and
/// maps. If a chunk (or transaction) reaches this, it will be force committed. This is half of the
/// `2^29 - 1` bytes allowed by jsonbb's internal offsets, as all values of a jsonb array are encoded
/// as a single jsonbb array value. The size is checked after each record, so the other half leaves
/// room for the last record and finishing.
const MAX_JSONB_ARRAY_BYTES: usize = 256 << 20;

/// Represents an ongoing transaction.
struct Transaction {
    id: Box<str>,
    len: usize,
}

/// A builder for building a [`StreamChunk`] from [`SourceColumnDesc`].
///
/// Output chunk size is controlled by `source_ctrl_opts.chunk_size` and `source_ctrl_opts.split_txn`.
/// During building process, it's possible that multiple chunks are built even without any explicit
/// call to `finish_current_chunk`. This mainly happens when we find more than one records in one
/// `SourceMessage` when parsing it. User of this builder should call `consume_ready_chunks` to consume
/// the built chunks from time to time, to avoid the buffer from growing too large.
pub struct SourceStreamChunkBuilder {
    column_descs: Vec<SourceColumnDesc>,
    source_ctrl_opts: SourceCtrlOpts,
    builders: Vec<ArrayBuilderImpl>,
    op_builder: Vec<Op>,
    vis_builder: BitmapBuilder,
    ongoing_txn: Option<Transaction>,
    ready_chunks: SmallVec<[StreamChunk; 1]>,
}

impl SourceStreamChunkBuilder {
    pub fn new(column_descs: Vec<SourceColumnDesc>, source_ctrl_opts: SourceCtrlOpts) -> Self {
        let (builders, op_builder, vis_builder) =
            Self::create_builders(&column_descs, source_ctrl_opts.chunk_size);

        Self {
            column_descs,
            source_ctrl_opts,
            builders,
            op_builder,
            vis_builder,
            ongoing_txn: None,
            ready_chunks: SmallVec::new(),
        }
    }

    fn create_builders(
        column_descs: &[SourceColumnDesc],
        chunk_size: usize,
    ) -> (Vec<ArrayBuilderImpl>, Vec<Op>, BitmapBuilder) {
        let reserved_capacity = chunk_size + 1; // it's possible to have an additional `U-` at the end
        let builders = column_descs
            .iter()
            .map(|desc| desc.data_type.create_array_builder(reserved_capacity))
            .collect();
        let op_builder = Vec::with_capacity(reserved_capacity);
        let vis_builder = BitmapBuilder::with_capacity(reserved_capacity);
        (builders, op_builder, vis_builder)
    }

    /// Begin a (CDC) transaction with the given `txn_id`.
    pub fn begin_transaction(&mut self, txn_id: Box<str>) {
        if let Some(ref txn) = self.ongoing_txn {
            tracing::warn!(
                ongoing_txn_id = txn.id,
                new_txn_id = txn_id,
                "already in a transaction"
            );
        }
        tracing::debug!(txn_id, "begin upstream transaction");
        self.ongoing_txn = Some(Transaction { id: txn_id, len: 0 });
    }

    /// Commit the ongoing transaction with the given `txn_id`.
    pub fn commit_transaction(&mut self, txn_id: Box<str>) {
        if let Some(txn) = self.ongoing_txn.take() {
            if txn.id != txn_id {
                tracing::warn!(
                    expected_txn_id = txn.id,
                    actual_txn_id = txn_id,
                    "unexpected transaction id"
                );
            }
            tracing::debug!(txn_id, "commit upstream transaction");

            if self.current_chunk_len() >= self.source_ctrl_opts.chunk_size {
                // if `split_txn` is on, we should've finished the chunk already
                assert!(!self.source_ctrl_opts.split_txn);
                self.finish_current_chunk();
            }
        } else {
            tracing::warn!(txn_id, "no ongoing transaction to commit");
        }
    }

    /// Check if the builder is in an ongoing transaction.
    pub fn is_in_transaction(&self) -> bool {
        self.ongoing_txn.is_some()
    }

    /// Get a row writer for parser to write records to the builder.
    pub fn row_writer(&mut self) -> SourceStreamChunkRowWriter<'_> {
        SourceStreamChunkRowWriter {
            builder: self,
            visible: true, // write visible rows by default
            row_meta: None,
        }
    }

    /// Write a heartbeat record to the builder. The builder will decide whether to finish the
    /// current chunk or not. Currently it ensures that heartbeats are always in separate chunks.
    pub fn heartbeat(&mut self, meta: MessageMeta<'_>) {
        if self.current_chunk_len() > 0 {
            // If there are records in the chunk, finish it first.
            // If there's an ongoing transaction, `finish_current_chunk` will handle it properly.
            // Note this
            self.finish_current_chunk();
        }

        _ = self
            .row_writer()
            .invisible()
            .with_meta(meta)
            .do_insert(|_| Ok(Datum::None));
        self.finish_current_chunk(); // each heartbeat should be a separate chunk
    }

    /// Finish and build a [`StreamChunk`] from the current pending records in the builder,
    /// no matter whether the builder is in a transaction or not, `split_txn` or not. The
    /// built chunk will be appended to the `ready_chunks` and the builder will be reset.
    pub fn finish_current_chunk(&mut self) {
        if self.op_builder.is_empty() {
            return;
        }

        let (builders, op_builder, vis_builder) =
            Self::create_builders(&self.column_descs, self.source_ctrl_opts.chunk_size);
        let chunk = StreamChunk::with_visibility(
            std::mem::replace(&mut self.op_builder, op_builder),
            std::mem::replace(&mut self.builders, builders)
                .into_iter()
                .map(|builder| builder.finish().into())
                .collect(),
            std::mem::replace(&mut self.vis_builder, vis_builder).finish(),
        );
        self.ready_chunks.push(chunk);

        if let Some(ref mut txn) = self.ongoing_txn {
            tracing::warn!(
                txn_id = txn.id,
                len = txn.len,
                "splitting an ongoing transaction"
            );
            txn.len = 0;
        }
    }

    /// Consumes and returns the ready [`StreamChunk`]s.
    pub fn consume_ready_chunks(&mut self) -> impl ExactSizeIterator<Item = StreamChunk> + '_ {
        self.ready_chunks.drain(..)
    }

    fn current_chunk_len(&self) -> usize {
        self.op_builder.len()
    }

    /// Commit a newly-written record by appending `op` and `vis` to the corresponding builders.
    /// This is supposed to be called via the `row_writer` only.
    fn commit_record(&mut self, op: Op, vis: bool) {
        self.op_builder.push(op);
        self.vis_builder.append(vis);

        let curr_chunk_size = self.current_chunk_len();
        let max_chunk_size = self.source_ctrl_opts.chunk_size;
        let jsonb_limit_reached = self
            .builders
            .iter()
            .any(|builder| builder.jsonb_limit_reached(MAX_JSONB_ARRAY_BYTES));

        if let Some(ref mut txn) = self.ongoing_txn {
            txn.len += 1;

            if txn.len >= MAX_TRANSACTION_SIZE
                || jsonb_limit_reached
                || (self.source_ctrl_opts.split_txn && curr_chunk_size >= max_chunk_size)
            {
                self.finish_current_chunk();
            }
        } else if curr_chunk_size >= max_chunk_size || jsonb_limit_reached {
            self.finish_current_chunk();
        }
    }
}

/// `SourceStreamChunkRowWriter` is responsible to write one or more records to the [`StreamChunk`],
/// where each contains either one row (Insert/Delete) or two rows (Update) that can be written atomically.
///
/// Callers are supposed to call one of the `insert`, `delete` or `update` methods to write a record,
/// providing a closure that produces one or two [`Datum`]s by corresponding [`SourceColumnDesc`].
/// Specifically,
/// - only columns with [`SourceColumnType::Normal`] need to be handled;
/// - missing non-primary key columns are filled with their default value, or `NULL` if none is set;
/// - other access errors for non-primary key columns are ignored and filled with `NULL`;
/// - other errors will be propagated.
pub struct SourceStreamChunkRowWriter<'a> {
    builder: &'a mut SourceStreamChunkBuilder,

    /// Whether the rows written by this writer should be visible in output `StreamChunk`.
    visible: bool,

    /// An optional meta data of the original message.
    ///
    /// When this is set by `with_meta`, it'll be used to fill the columns of types other than [`SourceColumnType::Normal`].
    row_meta: Option<MessageMeta<'a>>,
}

impl<'a> SourceStreamChunkRowWriter<'a> {
    /// Set the meta data of the original message for this row writer.
    ///
    /// This should always be called except for tests.
    pub fn with_meta(mut self, row_meta: MessageMeta<'a>) -> Self {
        self.row_meta = Some(row_meta);
        self
    }

    pub fn row_meta(&self) -> Option<MessageMeta<'a>> {
        self.row_meta
    }

    pub fn source_meta(&self) -> &'a SourceMeta {
        self.row_meta
            .map(|m| m.source_meta)
            .unwrap_or(&SourceMeta::Empty)
    }

    /// Convert the row writer to invisible row writer.
    pub fn invisible(mut self) -> Self {
        self.visible = false;
        self
    }
}

impl SourceStreamChunkRowWriter<'_> {
    fn do_action<'a, A: RowWriterAction>(
        &'a mut self,
        mut f: impl FnMut(&SourceColumnDesc) -> AccessResult<A::Output<'a>>,
    ) -> AccessResult<()> {
        let mut parse_field = |desc: &SourceColumnDesc| {
            match f(desc) {
                Ok(output) => {
                    // Defensive: validate the datum's shape matches expected column type before appending.
                    A::type_check(desc, &output)?;
                    Ok(output)
                }

                // Throw error for failed access to primary key columns.
                Err(e) if desc.is_pk => Err(e),
                // Buffered CDC events may predate ADD COLUMN. Fill missing fields with the
                // same default used when reading older rows from storage.
                Err(AccessError::Undefined { .. }) if desc.default_value.is_some() => {
                    Ok(A::output_for(desc.default_value.clone()))
                }
                // Ignore error for other columns and fill in `NULL` instead.
                Err(error) => {
                    // TODO: decide whether the error should not be ignored (e.g., even not a valid Debezium message)
                    // TODO: not using tracing span to provide `split_id` and `offset` due to performance concern,
                    //       see #13105
                    static LOG_SUPPRESSOR: LazyLock<LogSuppressor> =
                        LazyLock::new(LogSuppressor::default);
                    if let Ok(suppressed_count) = LOG_SUPPRESSOR.check() {
                        tracing::warn!(
                            error = %error.as_report(),
                            split_id = self.row_meta.as_ref().map(|m| m.split_id),
                            offset = self.row_meta.as_ref().map(|m| m.offset),
                            column = desc.name,
                            suppressed_count,
                            "failed to parse non-pk column, padding with `NULL`"
                        );
                    }
                    Ok(A::output_for(Datum::None))
                }
            }
        };

        let mut wrapped_f = |desc: &SourceColumnDesc| {
            match (&desc.column_type, &desc.additional_column.column_type) {
                (&SourceColumnType::Offset | &SourceColumnType::RowId, _) => {
                    // SourceColumnType is for CDC source only.
                    Ok(A::output_for(
                        self.row_meta
                            .as_ref()
                            .and_then(|row_meta| row_meta.value_for_column(desc)),
                    ))
                }
                (&SourceColumnType::Meta, _)
                    if matches!(
                        &self.row_meta.map(|ele| ele.source_meta),
                        &Some(SourceMeta::Kafka(_) | SourceMeta::DebeziumCdc(_))
                    ) =>
                {
                    // SourceColumnType is for CDC source only.
                    Ok(A::output_for(
                        self.row_meta
                            .as_ref()
                            .and_then(|row_meta| row_meta.value_for_column(desc)),
                    ))
                }

                (_, Some(column_type))
                    if desc.is_pk
                        && self.visible
                        && let Some(SourceMeta::GooglePubsub(pubsub_meta)) =
                            self.row_meta.map(|ele| ele.source_meta)
                        && pubsub_meta.is_missing(column_type) =>
                {
                    // Reject the message like the parser does for a missing primary key. Otherwise
                    // all messages without the metadata would overwrite each other. The message is
                    // not acknowledged, so Pub/Sub redelivers it or moves it to the dead-letter topic.
                    //
                    // Invisible rows are kept, because their offsets are needed to acknowledge messages.
                    Err(AccessError::Undefined {
                        name: desc.name.clone(),
                        path: String::new(),
                    })
                }

                (
                    _,
                    &Some(AdditionalColumnType::DatabaseName(_))
                    | &Some(AdditionalColumnType::TableName(_)),
                ) => parse_field(desc),
                (_, &Some(AdditionalColumnType::Timestamp(_))) => match self.row_meta {
                    Some(row_meta) => Ok(A::output_for(extract_timestamp_from_meta(
                        row_meta.source_meta,
                    ))),
                    None => parse_field(desc), // parse from payload
                },
                (_, &Some(AdditionalColumnType::Key(_)))
                    if let Some(SourceMeta::GooglePubsub(pubsub_meta)) =
                        self.row_meta.map(|ele| ele.source_meta) =>
                {
                    // The ordering key is not passed to the parser as the message key.
                    Ok(A::output_for(pubsub_meta.extract_ordering_key()))
                }
                (_, &Some(AdditionalColumnType::CollectionName(_))) => {
                    // collection name for `mongodb-cdc` should be parsed from the message payload
                    parse_field(desc)
                }
                (_, &Some(AdditionalColumnType::Subject(_))) => Ok(A::output_for(
                    self.row_meta
                        .as_ref()
                        .and_then(|ele| extract_subject_from_meta(ele.source_meta))
                        .unwrap_or(None),
                )),
                (_, &Some(AdditionalColumnType::Partition(_))) => {
                    // the meta info does not involve spec connector
                    Ok(A::output_for(
                        self.row_meta
                            .as_ref()
                            .map(|ele| ScalarRefImpl::Utf8(ele.split_id)),
                    ))
                }
                (_, &Some(AdditionalColumnType::Offset(_))) => {
                    // the meta info does not involve spec connector
                    Ok(A::output_for(
                        self.row_meta
                            .as_ref()
                            .map(|ele| ScalarRefImpl::Utf8(ele.offset)),
                    ))
                }
                (_, &Some(AdditionalColumnType::HeaderInner(ref header_inner))) => {
                    Ok(A::output_for(
                        self.row_meta
                            .as_ref()
                            .and_then(|ele| {
                                extract_header_inner_from_meta(
                                    ele.source_meta,
                                    header_inner.inner_field.as_ref(),
                                    header_inner.data_type.as_ref(),
                                )
                            })
                            .unwrap_or(Datum::None.into()),
                    ))
                }
                (_, &Some(AdditionalColumnType::Headers(_))) => Ok(A::output_for(
                    self.row_meta
                        .as_ref()
                        .and_then(|ele| extract_headers_from_meta(ele.source_meta))
                        .unwrap_or(None),
                )),
                (_, &Some(AdditionalColumnType::PulsarMessageIdData(_))) => {
                    // message_id_data is derived internally, so it's not included here
                    Ok(A::output_for(
                        self.row_meta
                            .as_ref()
                            .and_then(|ele| {
                                extract_pulsar_message_id_data_from_meta(ele.source_meta)
                            })
                            .unwrap_or(None),
                    ))
                }
                (_, &Some(AdditionalColumnType::MessageId(_))) => Ok(A::output_for(
                    self.row_meta
                        .as_ref()
                        .and_then(|ele| extract_message_id_from_meta(ele.source_meta))
                        .unwrap_or(None),
                )),
                (_, &Some(AdditionalColumnType::DeliveryAttempt(_))) => Ok(A::output_for(
                    self.row_meta
                        .as_ref()
                        .and_then(|ele| extract_delivery_attempt_from_meta(ele.source_meta))
                        .unwrap_or(None),
                )),
                (_, &Some(AdditionalColumnType::Filename(_))) => {
                    // Filename is used as partition in FS connectors
                    Ok(A::output_for(
                        self.row_meta
                            .as_ref()
                            .map(|ele| ScalarRefImpl::Utf8(ele.split_id)),
                    ))
                }
                (_, &Some(AdditionalColumnType::Payload(_))) => {
                    // ingest the whole payload as a single column
                    // do special logic in `KvEvent::access_field`
                    parse_field(desc)
                }
                (_, _) => {
                    // For normal columns, call the user provided closure.
                    parse_field(desc)
                }
            }
        };

        // Columns that changes have been applied to. Used to rollback when an error occurs.
        let mut applied_columns = 0;

        let result = (self.builder.column_descs.iter())
            .zip_eq_fast(self.builder.builders.iter_mut())
            .try_for_each(|(desc, builder)| {
                wrapped_f(desc).map(|output| {
                    A::apply(builder, output);
                    applied_columns += 1;
                })
            });

        match result {
            Ok(_) => {
                // commit the action by appending `Op`s and visibility
                for op in A::RECORD_TYPE.ops() {
                    self.builder.commit_record(*op, self.visible);
                }

                Ok(())
            }
            Err(e) => {
                for builder in &mut self.builder.builders[..applied_columns] {
                    A::rollback(builder);
                }
                Err(e)
            }
        }
    }

    /// Write an `Insert` record to the [`StreamChunk`], with the given fallible closure that
    /// produces one [`Datum`] by corresponding [`SourceColumnDesc`].
    ///
    /// See the [struct-level documentation](SourceStreamChunkRowWriter) for more details.
    #[inline(always)]
    pub fn do_insert<'a, D>(
        &mut self,
        mut f: impl FnMut(&SourceColumnDesc) -> AccessResult<D>,
    ) -> AccessResult<()>
    where
        D: Into<DatumCow<'a>>,
    {
        self.do_action::<InsertAction>(|desc| f(desc).map(Into::into))
    }

    /// Write a `Delete` record to the [`StreamChunk`], with the given fallible closure that
    /// produces one [`Datum`] by corresponding [`SourceColumnDesc`].
    ///
    /// See the [struct-level documentation](SourceStreamChunkRowWriter) for more details.
    #[inline(always)]
    pub fn do_delete<'a, D>(
        &mut self,
        mut f: impl FnMut(&SourceColumnDesc) -> AccessResult<D>,
    ) -> AccessResult<()>
    where
        D: Into<DatumCow<'a>>,
    {
        self.do_action::<DeleteAction>(|desc| f(desc).map(Into::into))
    }

    /// Write a `Update` record to the [`StreamChunk`], with the given fallible closure that
    /// produces two [`Datum`]s as old and new value by corresponding [`SourceColumnDesc`].
    ///
    /// See the [struct-level documentation](SourceStreamChunkRowWriter) for more details.
    #[inline(always)]
    pub fn do_update<'a, D1, D2>(
        &mut self,
        mut f: impl FnMut(&SourceColumnDesc) -> AccessResult<(D1, D2)>,
    ) -> AccessResult<()>
    where
        D1: Into<DatumCow<'a>>,
        D2: Into<DatumCow<'a>>,
    {
        self.do_action::<UpdateAction>(|desc| f(desc).map(|(old, new)| (old.into(), new.into())))
    }
}

trait RowWriterAction {
    type Output<'a>;
    const RECORD_TYPE: RecordType;

    fn output_for<'a>(datum: impl Into<DatumCow<'a>>) -> Self::Output<'a>;

    fn type_check(desc: &SourceColumnDesc, output: &Self::Output<'_>) -> AccessResult<()>;

    fn apply(builder: &mut ArrayBuilderImpl, output: Self::Output<'_>);

    fn rollback(builder: &mut ArrayBuilderImpl);
}

#[inline(always)]
fn check_datum_type(
    desc: &SourceColumnDesc,
    datum: risingwave_common::types::DatumRef<'_>,
) -> AccessResult<()> {
    if datum_ref_type_match(&desc.data_type, datum) {
        Ok(())
    } else {
        let (got, value) = match datum {
            None => unreachable!("datum_ref_type_match returned false for NULL"),
            // Use `to_text` (regardless of type) since we are in the mismatch path.
            Some(s) => (s.get_ident().to_owned(), s.to_text()),
        };
        Err(AccessError::TypeError {
            expected: desc.data_type.to_string(),
            got,
            value,
        })
    }
}

struct InsertAction;

impl RowWriterAction for InsertAction {
    type Output<'a> = DatumCow<'a>;

    const RECORD_TYPE: RecordType = RecordType::Insert;

    #[inline(always)]
    fn output_for<'a>(datum: impl Into<DatumCow<'a>>) -> Self::Output<'a> {
        datum.into()
    }

    #[inline(always)]
    fn type_check(desc: &SourceColumnDesc, output: &DatumCow<'_>) -> AccessResult<()> {
        check_datum_type(desc, output.to_datum_ref())
    }

    #[inline(always)]
    fn apply(builder: &mut ArrayBuilderImpl, output: DatumCow<'_>) {
        builder.append(output)
    }

    #[inline(always)]
    fn rollback(builder: &mut ArrayBuilderImpl) {
        builder.pop().unwrap()
    }
}

struct DeleteAction;

impl RowWriterAction for DeleteAction {
    type Output<'a> = DatumCow<'a>;

    const RECORD_TYPE: RecordType = RecordType::Delete;

    #[inline(always)]
    fn output_for<'a>(datum: impl Into<DatumCow<'a>>) -> Self::Output<'a> {
        datum.into()
    }

    #[inline(always)]
    fn type_check(desc: &SourceColumnDesc, output: &DatumCow<'_>) -> AccessResult<()> {
        check_datum_type(desc, output.to_datum_ref())
    }

    #[inline(always)]
    fn apply(builder: &mut ArrayBuilderImpl, output: DatumCow<'_>) {
        builder.append(output)
    }

    #[inline(always)]
    fn rollback(builder: &mut ArrayBuilderImpl) {
        builder.pop().unwrap()
    }
}

struct UpdateAction;

impl RowWriterAction for UpdateAction {
    type Output<'a> = (DatumCow<'a>, DatumCow<'a>);

    const RECORD_TYPE: RecordType = RecordType::Update;

    #[inline(always)]
    fn output_for<'a>(datum: impl Into<DatumCow<'a>>) -> Self::Output<'a> {
        let datum = datum.into();
        (datum.clone(), datum)
    }

    #[inline(always)]
    fn type_check(
        desc: &SourceColumnDesc,
        output: &(DatumCow<'_>, DatumCow<'_>),
    ) -> AccessResult<()> {
        check_datum_type(desc, output.0.to_datum_ref())?;
        check_datum_type(desc, output.1.to_datum_ref())
    }

    #[inline(always)]
    fn apply(builder: &mut ArrayBuilderImpl, output: (DatumCow<'_>, DatumCow<'_>)) {
        builder.append(output.0);
        builder.append(output.1);
    }

    #[inline(always)]
    fn rollback(builder: &mut ArrayBuilderImpl) {
        builder.pop().unwrap();
        builder.pop().unwrap();
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use risingwave_common::array::{JsonbArray, ListValue, MapValue};
    use risingwave_common::catalog::ColumnId;
    use risingwave_common::row::Row;
    use risingwave_common::types::{DataType, JsonbVal, MapType, ScalarImpl, Timestamptz};

    use super::*;
    use crate::parser::additional_columns::build_additional_column_desc;
    use crate::source::google_pubsub::GooglePubsubMeta;
    use crate::source::kafka::KafkaMeta;
    use crate::source::{GOOGLE_PUBSUB_CONNECTOR, KAFKA_CONNECTOR};

    #[test]
    fn test_jsonb_bytes_split_transaction() {
        // Jsonb nested in a map is checked through the map's list, struct and jsonb builders.
        let ty = DataType::Map(MapType::from_kv(DataType::Varchar, DataType::Jsonb));
        let columns = vec![SourceColumnDesc::simple("payload", ty, ColumnId::from(0))];
        let mut builder = SourceStreamChunkBuilder::new(columns, SourceCtrlOpts::for_test());

        // Each value takes exactly 1 MiB in the jsonbb buffer: a 4-byte length plus the string.
        let jsonb = JsonbVal::from(serde_json::Value::String("a".repeat((1 << 20) - 4)));
        let keys = ListValue::from_iter(["k"]);
        let values = ListValue::new(JsonbArray::from_iter([jsonb]).into());
        let value: Datum = Some(ScalarImpl::Map(
            MapValue::try_from_kv(keys, values).unwrap(),
        ));

        // 520 rows in one transaction.
        builder.begin_transaction("txn".into());
        let mut chunk_lens = vec![];
        for _ in 0..520 {
            builder
                .row_writer()
                .do_insert(|_| Ok(value.clone()))
                .unwrap();
            let chunks = builder.consume_ready_chunks();
            chunk_lens.extend(chunks.map(|c| c.cardinality()));
        }
        builder.commit_transaction("txn".into());
        builder.finish_current_chunk();
        let chunks = builder.consume_ready_chunks();
        chunk_lens.extend(chunks.map(|c| c.cardinality()));

        // 256 rows of 1 MiB reach `MAX_JSONB_ARRAY_BYTES`.
        assert_eq!(chunk_lens, vec![256, 256, 8]);
    }

    #[test]
    fn test_google_pubsub_additional_columns() {
        let columns = [
            "key",
            "timestamp",
            "message_id",
            "delivery_attempt",
            "header",
        ]
        .map(|col_type| {
            let desc = build_additional_column_desc(
                ColumnId::from(0),
                GOOGLE_PUBSUB_CONNECTOR,
                col_type,
                None,
                None,
                None,
                true,
                false,
            )
            .unwrap();
            SourceColumnDesc::from(&desc)
        })
        .to_vec();
        let mut builder = SourceStreamChunkBuilder::new(columns, SourceCtrlOpts::for_test());

        let publish_time = Timestamptz::from_secs(1_700_000_000).unwrap();
        let metas = [
            GooglePubsubMeta {
                publish_time: Some(publish_time),
                attributes: HashMap::from([("a".to_owned(), "1".to_owned())]),
                ordering_key: Some("order-1".to_owned()),
                message_id: "42".to_owned(),
                delivery_attempt: Some(3),
            },
            GooglePubsubMeta {
                publish_time: None,
                attributes: HashMap::new(),
                ordering_key: None,
                message_id: "43".to_owned(),
                delivery_attempt: None,
            },
        ];
        for meta in metas {
            builder
                .row_writer()
                .with_meta(MessageMeta {
                    source_meta: &SourceMeta::GooglePubsub(Box::new(meta)),
                    split_id: "0",
                    offset: "ack-1",
                })
                .do_insert(|desc| -> AccessResult<Datum> {
                    panic!("column {} should be read from the metadata", desc.name)
                })
                .unwrap();
        }
        builder.finish_current_chunk();

        let chunk = builder.consume_ready_chunks().next().unwrap();
        let row = chunk.row_at(0).1;
        assert_eq!(row.datum_at(0), Some(ScalarRefImpl::Bytea(b"order-1")));
        assert_eq!(
            row.datum_at(1),
            Some(ScalarRefImpl::Timestamptz(publish_time))
        );
        assert_eq!(row.datum_at(2), Some(ScalarRefImpl::Utf8("42")));
        assert_eq!(row.datum_at(3), Some(ScalarRefImpl::Int32(3)));
        assert!(row.datum_at(4).is_some());

        let row = chunk.row_at(1).1;
        assert_eq!(row.datum_at(0), None);
        assert_eq!(row.datum_at(1), None);
        assert_eq!(row.datum_at(2), Some(ScalarRefImpl::Utf8("43")));
        assert_eq!(row.datum_at(3), None);
        assert_eq!(row.datum_at(4), None);
    }

    #[test]
    fn test_google_pubsub_metadata_as_primary_key() {
        let full_meta = GooglePubsubMeta {
            publish_time: Timestamptz::from_secs(1_700_000_000),
            attributes: HashMap::from([("a".to_owned(), "1".to_owned())]),
            ordering_key: Some("order-1".to_owned()),
            message_id: "42".to_owned(),
            delivery_attempt: Some(3),
        };
        let empty_meta = GooglePubsubMeta {
            publish_time: None,
            attributes: HashMap::new(),
            ordering_key: None,
            message_id: "43".to_owned(),
            delivery_attempt: None,
        };
        let [full_meta, empty_meta] =
            [full_meta, empty_meta].map(|meta| SourceMeta::GooglePubsub(Box::new(meta)));

        for (col_type, inner_field) in [
            ("key", None),
            ("timestamp", None),
            ("header", None),
            ("header", Some("a")),
            ("delivery_attempt", None),
        ] {
            // The primary key is `(message_id, col_type)`.
            let columns = [
                ("message_id", None),
                (col_type, inner_field),
                ("offset", None),
            ]
            .map(|(col_type, inner_field)| {
                let desc = build_additional_column_desc(
                    ColumnId::from(0),
                    GOOGLE_PUBSUB_CONNECTOR,
                    col_type,
                    None,
                    inner_field,
                    None,
                    true,
                    false,
                )
                .unwrap();
                SourceColumnDesc {
                    is_pk: col_type != "offset",
                    ..SourceColumnDesc::from(&desc)
                }
            })
            .to_vec();
            let mut builder = SourceStreamChunkBuilder::new(columns, SourceCtrlOpts::for_test());

            let mut insert = |source_meta| {
                builder
                    .row_writer()
                    .with_meta(MessageMeta {
                        source_meta,
                        split_id: "0",
                        offset: "ack-1",
                    })
                    .do_insert(|_| Ok(Datum::None))
            };
            assert!(
                matches!(insert(&empty_meta), Err(AccessError::Undefined { .. })),
                "{col_type}"
            );
            insert(&full_meta).unwrap();

            // A message without data still needs a row to be acknowledged.
            builder.heartbeat(MessageMeta {
                source_meta: &empty_meta,
                split_id: "0",
                offset: "ack-2",
            });

            let chunks = builder.consume_ready_chunks().collect::<Vec<_>>();
            assert_eq!(chunks.len(), 2);
            assert_eq!(chunks[0].capacity(), 1);
            let (_, row) = chunks[0].rows().next().unwrap();
            assert_eq!(row.datum_at(0), Some(ScalarRefImpl::Utf8("42")));
            assert!(row.datum_at(1).is_some(), "{col_type}");

            assert_eq!(chunks[1].capacity(), 1);
            assert_eq!(chunks[1].cardinality(), 0);
            assert_eq!(
                chunks[1].column_at(2).value_at(0),
                Some(ScalarRefImpl::Utf8("ack-2"))
            );
        }
    }

    #[test]
    fn test_additional_columns_with_internal_names() {
        let timestamp = Timestamptz::from_secs(1_700_000_000).unwrap();
        let kafka_meta = SourceMeta::Kafka(KafkaMeta {
            timestamp: rdkafka::Timestamp::CreateTime(timestamp.timestamp_millis()),
            headers: None,
        });
        let pubsub_meta = SourceMeta::GooglePubsub(Box::new(GooglePubsubMeta {
            publish_time: Some(timestamp),
            attributes: HashMap::new(),
            ordering_key: Some("order-1".to_owned()),
            message_id: "42".to_owned(),
            delivery_attempt: Some(3),
        }));

        for (connector, source_meta, columns) in [
            (
                KAFKA_CONNECTOR,
                kafka_meta,
                vec![
                    ("partition", "_rw_offset", ScalarRefImpl::Utf8("0")),
                    ("offset", "_rw_table_name_1", ScalarRefImpl::Utf8("100")),
                    (
                        "timestamp",
                        "_rw_kafka_timestamp",
                        ScalarRefImpl::Timestamptz(timestamp),
                    ),
                ],
            ),
            (
                GOOGLE_PUBSUB_CONNECTOR,
                pubsub_meta,
                vec![
                    ("delivery_attempt", "_rw_offset", ScalarRefImpl::Int32(3)),
                    ("message_id", "_row_id", ScalarRefImpl::Utf8("42")),
                    ("key", "_rw_table_name", ScalarRefImpl::Bytea(b"order-1")),
                    (
                        "offset",
                        "_rw_kafka_timestamp_1",
                        ScalarRefImpl::Utf8("100"),
                    ),
                ],
            ),
        ] {
            let descs = columns
                .iter()
                .map(|(col_type, name, _)| {
                    let desc = build_additional_column_desc(
                        ColumnId::from(1),
                        connector,
                        col_type,
                        Some(name.to_string()),
                        None,
                        None,
                        true,
                        false,
                    )
                    .unwrap();
                    SourceColumnDesc::from(&desc)
                })
                .collect();
            let mut builder = SourceStreamChunkBuilder::new(descs, SourceCtrlOpts::for_test());

            builder
                .row_writer()
                .with_meta(MessageMeta {
                    source_meta: &source_meta,
                    split_id: "0",
                    offset: "100",
                })
                .do_insert(|desc| -> AccessResult<Datum> {
                    panic!("column {} should be read from the metadata", desc.name)
                })
                .unwrap();
            builder.finish_current_chunk();

            let chunk = builder.consume_ready_chunks().next().unwrap();
            let row = chunk.row_at(0).1;
            for (i, (_, name, expected)) in columns.into_iter().enumerate() {
                assert_eq!(row.datum_at(i), Some(expected), "{connector} {name}");
            }
        }
    }
}
