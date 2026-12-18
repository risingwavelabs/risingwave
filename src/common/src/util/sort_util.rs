// Copyright 2022 RisingWave Labs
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

use std::cmp::Ordering;
use std::fmt;
use std::sync::Arc;

use parse_display::Display;
use risingwave_common_estimate_size::EstimateSize;
use risingwave_pb::common::{PbColumnOrder, PbDirection, PbNullsAre, PbOrderType};

use super::iter_util::ZipEqDebug;
use crate::array::{Array, DataChunk};
use crate::catalog::{FieldDisplay, Schema};
use crate::dispatch_array_variants;
use crate::row::Row;
use crate::types::{DefaultOrdered, ToDatumRef};

/// Sort direction, ascending/descending.
#[derive(PartialEq, Eq, Hash, Copy, Clone, Debug, Display, Default)]
pub enum Direction {
    #[default]
    #[display("ASC")]
    Ascending,
    #[display("DESC")]
    Descending,
}

impl Direction {
    fn from_protobuf(direction: &PbDirection) -> Self {
        match direction {
            PbDirection::Ascending => Self::Ascending,
            PbDirection::Descending => Self::Descending,
            PbDirection::Unspecified => unreachable!(),
        }
    }

    fn to_protobuf(self) -> PbDirection {
        match self {
            Self::Ascending => PbDirection::Ascending,
            Self::Descending => PbDirection::Descending,
        }
    }
}

impl Direction {
    fn reverse(self) -> Self {
        match self {
            Self::Ascending => Self::Descending,
            Self::Descending => Self::Ascending,
        }
    }
}

/// Nulls are largest/smallest.
#[derive(PartialEq, Eq, Hash, Copy, Clone, Debug, Display, Default)]
enum NullsAre {
    #[default]
    #[display("LARGEST")]
    Largest,
    #[display("SMALLEST")]
    Smallest,
}

impl NullsAre {
    fn from_protobuf(nulls_are: &PbNullsAre) -> Self {
        match nulls_are {
            PbNullsAre::Largest => Self::Largest,
            PbNullsAre::Smallest => Self::Smallest,
            PbNullsAre::Unspecified => unreachable!(),
        }
    }

    fn to_protobuf(self) -> PbNullsAre {
        match self {
            Self::Largest => PbNullsAre::Largest,
            Self::Smallest => PbNullsAre::Smallest,
        }
    }
}

/// Order type of a column.
#[derive(PartialEq, Eq, Hash, Copy, Clone, Debug, Default)]
pub struct OrderType {
    direction: Direction,
    nulls_are: NullsAre,
}

impl OrderType {
    pub fn from_protobuf(order_type: &PbOrderType) -> OrderType {
        OrderType {
            direction: Direction::from_protobuf(&order_type.direction()),
            nulls_are: NullsAre::from_protobuf(&order_type.nulls_are()),
        }
    }

    pub fn to_protobuf(self) -> PbOrderType {
        PbOrderType {
            direction: self.direction.to_protobuf() as _,
            nulls_are: self.nulls_are.to_protobuf() as _,
        }
    }
}

impl OrderType {
    fn new(direction: Direction, nulls_are: NullsAre) -> Self {
        Self {
            direction,
            nulls_are,
        }
    }

    fn nulls_first(direction: Direction) -> Self {
        match direction {
            Direction::Ascending => Self::new(direction, NullsAre::Smallest),
            Direction::Descending => Self::new(direction, NullsAre::Largest),
        }
    }

    fn nulls_last(direction: Direction) -> Self {
        match direction {
            Direction::Ascending => Self::new(direction, NullsAre::Largest),
            Direction::Descending => Self::new(direction, NullsAre::Smallest),
        }
    }

    pub fn from_bools(asc: Option<bool>, nulls_first: Option<bool>) -> Self {
        let direction = match asc {
            None => Direction::default(),
            Some(true) => Direction::Ascending,
            Some(false) => Direction::Descending,
        };
        match nulls_first {
            None => Self::new(direction, NullsAre::default()),
            Some(true) => Self::nulls_first(direction),
            Some(false) => Self::nulls_last(direction),
        }
    }

    // TODO(rc): Many places that call `ascending` should've call `default`.
    /// Create an `ASC` order type.
    pub fn ascending() -> Self {
        Self {
            direction: Direction::Ascending,
            nulls_are: NullsAre::default(),
        }
    }

    /// Create a `DESC` order type.
    pub fn descending() -> Self {
        Self {
            direction: Direction::Descending,
            nulls_are: NullsAre::default(),
        }
    }

    /// Create an `ASC NULLS FIRST` order type.
    pub fn ascending_nulls_first() -> Self {
        Self::nulls_first(Direction::Ascending)
    }

    /// Create an `ASC NULLS LAST` order type.
    pub fn ascending_nulls_last() -> Self {
        Self::nulls_last(Direction::Ascending)
    }

    /// Create a `DESC NULLS FIRST` order type.
    pub fn descending_nulls_first() -> Self {
        Self::nulls_first(Direction::Descending)
    }

    /// Create a `DESC NULLS LAST` order type.
    pub fn descending_nulls_last() -> Self {
        Self::nulls_last(Direction::Descending)
    }

    pub fn direction(&self) -> Direction {
        self.direction
    }

    pub fn is_ascending(&self) -> bool {
        self.direction == Direction::Ascending
    }

    pub fn is_descending(&self) -> bool {
        self.direction == Direction::Descending
    }

    pub fn nulls_are_largest(&self) -> bool {
        self.nulls_are == NullsAre::Largest
    }

    pub fn nulls_are_smallest(&self) -> bool {
        self.nulls_are == NullsAre::Smallest
    }

    pub fn nulls_are_first(&self) -> bool {
        self.is_ascending() && self.nulls_are_smallest()
            || self.is_descending() && self.nulls_are_largest()
    }

    pub fn nulls_are_last(&self) -> bool {
        !self.nulls_are_first()
    }

    pub fn reverse(self) -> Self {
        Self::new(self.direction.reverse(), self.nulls_are)
    }

    pub fn all() -> Vec<Self> {
        vec![
            Self::ascending_nulls_first(),
            Self::ascending_nulls_last(),
            Self::descending_nulls_first(),
            Self::descending_nulls_last(),
        ]
    }
}

impl fmt::Display for OrderType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.direction)?;
        if self.nulls_are != NullsAre::default() {
            write!(
                f,
                " NULLS {}",
                if self.nulls_are_first() {
                    "FIRST"
                } else {
                    "LAST"
                }
            )?;
        }
        Ok(())
    }
}

/// Column index with an order type (ASC or DESC). Used to represent a sort key
/// (`Vec<ColumnOrder>`).
///
/// Corresponds to protobuf [`PbColumnOrder`].
#[derive(Clone, PartialEq, Eq, Hash, Copy)]
pub struct ColumnOrder {
    pub column_index: usize,
    pub order_type: OrderType,
}

impl ColumnOrder {
    pub fn new(column_index: usize, order_type: OrderType) -> Self {
        Self {
            column_index,
            order_type,
        }
    }

    /// Shift the column index with offset.
    pub fn shift_with_offset(&mut self, offset: isize) {
        self.column_index = (self.column_index as isize + offset) as usize;
    }
}

impl ColumnOrder {
    pub fn from_protobuf(column_order: &PbColumnOrder) -> Self {
        ColumnOrder {
            column_index: column_order.column_index as _,
            order_type: OrderType::from_protobuf(column_order.get_order_type().unwrap()),
        }
    }

    pub fn to_protobuf(self) -> PbColumnOrder {
        PbColumnOrder {
            column_index: self.column_index as _,
            order_type: Some(self.order_type.to_protobuf()),
        }
    }
}

impl fmt::Display for ColumnOrder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "${} {}", self.column_index, self.order_type)
    }
}

impl fmt::Debug for ColumnOrder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self)
    }
}

/// Returns the index of the first `ORDER BY` column of a streaming TopN operator if watermarks on
/// that column can be forwarded by the operator, i.e. when the column is ordered `ASC NULLS LAST`.
///
/// A watermark `wm` on a column promises that no row with the column value `< wm` will ever arrive
/// again. To forward it, the operator must guarantee that it will never emit any change (insertion,
/// deletion or update) to rows with the column value `< wm` afterwards. A row arriving at a TopN
/// operator can only change its own output and the output of rows ordered *after* it, by evicting
/// them from or restoring them into the top N. When the first `ORDER BY` column is ordered
/// `ASC NULLS LAST`, all such rows are not smaller than the arriving row in that column, which is
/// `>= wm` (or NULL, treated as the largest) by the watermark guarantee. With `DESC` or
/// `ASC NULLS FIRST` ordering, an arriving row may evict rows with values `< wm` instead, so
/// watermarks on the column must be dropped.
///
/// The rule is shared by the optimizer and the executors so that they stay in sync.
pub fn topn_watermark_forwardable_order_key(order_by: &[ColumnOrder]) -> Option<usize> {
    let first = order_by.first()?;
    (first.order_type.is_ascending() && first.order_type.nulls_are_largest())
        .then_some(first.column_index)
}

pub struct ColumnOrderDisplay<'a> {
    pub column_order: &'a ColumnOrder,
    pub input_schema: &'a Schema,
}

impl fmt::Display for ColumnOrderDisplay<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let that = self.column_order;
        write!(
            f,
            "{} {}",
            FieldDisplay(self.input_schema.fields.get(that.column_index).unwrap()),
            that.order_type
        )
    }
}

#[derive(Clone, Debug)]
pub struct HeapElem {
    column_orders: Arc<Vec<ColumnOrder>>,
    chunk: DataChunk,
    chunk_idx: usize,
    elem_idx: usize,
    /// `DataChunk` can be encoded to accelerate the comparison.
    /// Use `risingwave_common::util::encoding_for_comparison::encode_chunk`
    /// to perform encoding, otherwise the comparison will be performed
    /// column by column.
    encoded_chunk: Option<Arc<Vec<Vec<u8>>>>,
    estimated_size: usize,
}

impl HeapElem {
    pub fn new(
        column_orders: Arc<Vec<ColumnOrder>>,
        chunk: DataChunk,
        chunk_idx: usize,
        elem_idx: usize,
        encoded_chunk: Option<Arc<Vec<Vec<u8>>>>,
    ) -> Self {
        let estimated_size = encoded_chunk
            .as_ref()
            .map(|inner| inner.iter().map(|i| i.capacity()).sum())
            .unwrap_or(0);

        Self {
            column_orders,
            chunk,
            chunk_idx,
            elem_idx,
            encoded_chunk,
            estimated_size,
        }
    }

    #[inline(always)]
    pub fn chunk_idx(&self) -> usize {
        self.chunk_idx
    }

    #[inline(always)]
    pub fn elem_idx(&self) -> usize {
        self.elem_idx
    }

    pub fn chunk(&self) -> &DataChunk {
        &self.chunk
    }
}

impl Ord for HeapElem {
    fn cmp(&self, other: &Self) -> Ordering {
        let ord = if let (Some(lhs_encoded_chunk), Some(rhs_encoded_chunk)) =
            (self.encoded_chunk.as_ref(), other.encoded_chunk.as_ref())
        {
            lhs_encoded_chunk[self.elem_idx]
                .as_slice()
                .cmp(rhs_encoded_chunk[other.elem_idx].as_slice())
        } else {
            compare_rows_in_chunk(
                &self.chunk,
                self.elem_idx,
                &other.chunk,
                other.elem_idx,
                self.column_orders.as_ref(),
            )
        };
        ord.reverse()
    }
}

impl EstimateSize for HeapElem {
    fn estimated_heap_size(&self) -> usize {
        self.estimated_size
    }
}

impl PartialOrd for HeapElem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for HeapElem {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for HeapElem {}

fn generic_partial_cmp<T: PartialOrd>(
    lhs: Option<&T>,
    rhs: Option<&T>,
    order_type: OrderType,
) -> Option<Ordering> {
    let ord = match (lhs, rhs, order_type.nulls_are) {
        (Some(l), Some(r), _) => l.partial_cmp(r),
        (None, None, _) => Some(Ordering::Equal),
        (Some(_), None, NullsAre::Largest) => Some(Ordering::Less),
        (Some(_), None, NullsAre::Smallest) => Some(Ordering::Greater),
        (None, Some(_), NullsAre::Largest) => Some(Ordering::Greater),
        (None, Some(_), NullsAre::Smallest) => Some(Ordering::Less),
    };
    ord.map(|o| {
        if order_type.is_descending() {
            o.reverse()
        } else {
            o
        }
    })
}

fn compare_values_in_array<'a, T>(
    lhs_array: &'a T,
    lhs_idx: usize,
    rhs_array: &'a T,
    rhs_idx: usize,
    order_type: OrderType,
) -> Ordering
where
    T: Array,
    <T as Array>::RefItem<'a>: PartialOrd,
{
    generic_partial_cmp(
        lhs_array.value_at(lhs_idx).as_ref(),
        rhs_array.value_at(rhs_idx).as_ref(),
        order_type,
    )
    .expect("items in the same `Array` type should be able to compare")
}

/// Compares row `lhs_idx` of `lhs_data_chunk` with row `rhs_idx` of `rhs_data_chunk` by `column_orders`.
pub fn compare_rows_in_chunk(
    lhs_data_chunk: &DataChunk,
    lhs_idx: usize,
    rhs_data_chunk: &DataChunk,
    rhs_idx: usize,
    column_orders: &[ColumnOrder],
) -> Ordering {
    for column_order in column_orders {
        let lhs_array = lhs_data_chunk.column_at(column_order.column_index);
        let rhs_array = rhs_data_chunk.column_at(column_order.column_index);

        let res = dispatch_array_variants!(&**lhs_array, lhs_inner, {
            #[expect(
                clippy::unnecessary_fallible_conversions,
                reason = "FIXME: Array's `into` is not safe. We should revise it."
            )]
            let rhs_inner = (&**rhs_array).try_into().unwrap_or_else(|_| {
                panic!(
                    "Unmatched array types, lhs array is: {}, rhs array is: {}",
                    lhs_array.get_ident(),
                    rhs_array.get_ident(),
                )
            });
            compare_values_in_array(
                lhs_inner,
                lhs_idx,
                rhs_inner,
                rhs_idx,
                column_order.order_type,
            )
        });

        if res != Ordering::Equal {
            return res;
        }
    }
    Ordering::Equal
}

/// Partial compare two `Datum`s with specified order type.
pub fn partial_cmp_datum(
    lhs: impl ToDatumRef,
    rhs: impl ToDatumRef,
    order_type: OrderType,
) -> Option<Ordering> {
    let lhs = lhs.to_datum_ref().map(DefaultOrdered);
    let rhs = rhs.to_datum_ref().map(DefaultOrdered);
    generic_partial_cmp(lhs.as_ref(), rhs.as_ref(), order_type)
}

/// Compare two `Datum`s with specified order type.
///
/// # Panics
///
/// Panics if the data types of `lhs` and `rhs` are not matched.
pub fn cmp_datum(lhs: impl ToDatumRef, rhs: impl ToDatumRef, order_type: OrderType) -> Ordering {
    let lhs = lhs.to_datum_ref();
    let rhs = rhs.to_datum_ref();
    partial_cmp_datum(lhs, rhs, order_type)
        .unwrap_or_else(|| panic!("cannot compare {lhs:?} with {rhs:?}"))
}

/// Compare two `Datum` iterators with specified order types.
pub fn partial_cmp_datum_iter(
    lhs: impl IntoIterator<Item = impl ToDatumRef>,
    rhs: impl IntoIterator<Item = impl ToDatumRef>,
    order_types: impl IntoIterator<Item = OrderType>,
) -> Option<Ordering> {
    let mut order_types_iter = order_types.into_iter();
    lhs.into_iter().partial_cmp_by(rhs, |x, y| {
        let order_type = order_types_iter.next()?;
        partial_cmp_datum(x, y, order_type)
    })
}

/// Compare two `Datum` iterators with specified order types.
///
/// # Panics
///
/// Panics if the number of `OrderType`s is smaller than the number of `Datum`s,
/// or if the data types of `lhs` and `rhs` are not matched.
pub fn cmp_datum_iter(
    lhs: impl IntoIterator<Item = impl ToDatumRef>,
    rhs: impl IntoIterator<Item = impl ToDatumRef>,
    order_types: impl IntoIterator<Item = OrderType>,
) -> Ordering {
    let mut order_types_iter = order_types.into_iter();
    lhs.into_iter().cmp_by(rhs, |x, y| {
        let order_type = order_types_iter
            .next()
            .expect("number of `OrderType`s is not enough");
        cmp_datum(x, y, order_type)
    })
}

/// Partial compare two `Row`s with specified order types.
///
/// NOTE: This function returns `None` if two rows have different schema.
pub fn partial_cmp_rows(
    lhs: impl Row,
    rhs: impl Row,
    order_types: &[OrderType],
) -> Option<Ordering> {
    if lhs.len() != rhs.len() {
        return None;
    }
    lhs.iter()
        .zip_eq_debug(rhs.iter())
        .zip_eq_debug(order_types)
        .try_fold(Ordering::Equal, |acc, ((l, r), order_type)| match acc {
            Ordering::Equal => partial_cmp_datum(l, r, *order_type),
            acc => Some(acc),
        })
}

/// Compare two `Row`s with specified order types.
///
/// # Panics
///
/// Panics if the length of `lhs`, `rhs` and `order_types` are not equal,
/// or, if the schemas of `lhs` and `rhs` are not matched.
pub fn cmp_rows(lhs: impl Row, rhs: impl Row, order_types: &[OrderType]) -> Ordering {
    assert_eq!(lhs.len(), rhs.len());
    lhs.iter()
        .zip_eq_debug(rhs.iter())
        .zip_eq_debug(order_types)
        .fold(Ordering::Equal, |acc, ((l, r), order_type)| match acc {
            Ordering::Equal => cmp_datum(l, r, *order_type),
            acc => acc,
        })
}

/// Compare two rows column-by-column, assuming all columns are in ascending order.
/// This function avoids the allocation of `order_types` before each call.
///
/// # Panics
///
/// See [`cmp_rows`]
pub fn cmp_rows_ascending(lhs: impl Row, rhs: impl Row) -> Ordering {
    assert_eq!(lhs.len(), rhs.len());
    let order_type = OrderType::ascending();
    lhs.iter()
        .zip_eq_debug(rhs.iter())
        .fold(Ordering::Equal, |acc, (l, r)| match acc {
            Ordering::Equal => cmp_datum(l, r, order_type),
            acc => acc,
        })
}

#[cfg(test)]
mod tests {
    use itertools::Itertools;

    use super::*;
    use crate::array::{ListValue, StructValue};
    use crate::row::OwnedRow;
    use crate::types::{DataType, Datum, ScalarImpl, ScalarRefImpl, StructType};

    #[test]
    fn test_varchar_comparison_is_utf8_binary() {
        let values = ["", "A", "a", "aa", "z", "é", "中", "😀"];
        for pair in values.windows(2) {
            let lhs = Some(ScalarRefImpl::Utf8(pair[0]));
            let rhs = Some(ScalarRefImpl::Utf8(pair[1]));
            assert_eq!(
                cmp_datum(lhs, rhs, OrderType::ascending()),
                pair[0].as_bytes().cmp(pair[1].as_bytes())
            );
            assert_eq!(
                cmp_datum(lhs, rhs, OrderType::descending()),
                pair[0].as_bytes().cmp(pair[1].as_bytes()).reverse()
            );
        }

        // Canonically equivalent Unicode strings remain distinct under the C/binary contract.
        let decomposed = "e\u{301}";
        let precomposed = "é";
        assert_eq!(
            cmp_datum(
                Some(ScalarRefImpl::Utf8(decomposed)),
                Some(ScalarRefImpl::Utf8(precomposed)),
                OrderType::ascending(),
            ),
            decomposed.as_bytes().cmp(precomposed.as_bytes())
        );
    }

    #[test]
    fn test_order_type() {
        assert_eq!(OrderType::default(), OrderType::ascending());
        assert_eq!(
            OrderType::default(),
            OrderType::new(Direction::Ascending, NullsAre::Largest)
        );
        assert_eq!(
            OrderType::default(),
            OrderType::from_bools(Some(true), Some(false))
        );
        assert_eq!(OrderType::default(), OrderType::from_bools(None, None));

        assert!(OrderType::ascending().is_ascending());
        assert!(OrderType::ascending().nulls_are_largest());
        assert!(OrderType::ascending().nulls_are_last());

        assert!(OrderType::descending().is_descending());
        assert!(OrderType::descending().nulls_are_largest());
        assert!(OrderType::descending().nulls_are_first());

        assert!(OrderType::ascending_nulls_first().is_ascending());
        assert!(OrderType::ascending_nulls_first().nulls_are_smallest());
        assert!(OrderType::ascending_nulls_first().nulls_are_first());

        assert!(OrderType::ascending_nulls_last().is_ascending());
        assert!(OrderType::ascending_nulls_last().nulls_are_largest());
        assert!(OrderType::ascending_nulls_last().nulls_are_last());

        assert!(OrderType::descending_nulls_first().is_descending());
        assert!(OrderType::descending_nulls_first().nulls_are_largest());
        assert!(OrderType::descending_nulls_first().nulls_are_first());

        assert!(OrderType::descending_nulls_last().is_descending());
        assert!(OrderType::descending_nulls_last().nulls_are_smallest());
        assert!(OrderType::descending_nulls_last().nulls_are_last());

        assert_eq!(OrderType::ascending().reverse(), OrderType::descending());
        assert_eq!(OrderType::descending().reverse(), OrderType::ascending());
        assert_eq!(
            OrderType::ascending_nulls_first().reverse(),
            OrderType::descending_nulls_last()
        );
        assert_eq!(
            OrderType::ascending_nulls_last().reverse(),
            OrderType::descending_nulls_first()
        );
    }

    #[test]
    fn test_compare_rows_in_chunk() {
        let v10 = Some(ScalarImpl::Int32(42));
        let v11 = Some(ScalarImpl::Utf8("hello".into()));
        let v12 = Some(ScalarImpl::Float32(4.0.into()));
        let v20 = Some(ScalarImpl::Int32(42));
        let v21 = Some(ScalarImpl::Utf8("hell".into()));
        let v22 = Some(ScalarImpl::Float32(3.0.into()));

        let row1 = OwnedRow::new(vec![v10, v11, v12]);
        let row2 = OwnedRow::new(vec![v20, v21, v22]);
        let chunk = DataChunk::from_rows(
            &[row1, row2],
            &[DataType::Int32, DataType::Varchar, DataType::Float32],
        );
        let column_orders = vec![
            ColumnOrder::new(0, OrderType::ascending()),
            ColumnOrder::new(1, OrderType::descending()),
        ];

        assert_eq!(
            Ordering::Equal,
            compare_rows_in_chunk(&chunk, 0, &chunk, 0, &column_orders)
        );
        assert_eq!(
            Ordering::Less,
            compare_rows_in_chunk(&chunk, 0, &chunk, 1, &column_orders)
        );
    }

    #[test]
    fn test_compare_all_types() {
        let row1 = OwnedRow::new(vec![
            Some(ScalarImpl::Int16(16)),
            Some(ScalarImpl::Int32(32)),
            Some(ScalarImpl::Int64(64)),
            Some(ScalarImpl::Float32(3.2.into())),
            Some(ScalarImpl::Float64(6.4.into())),
            Some(ScalarImpl::Utf8("hello".into())),
            Some(ScalarImpl::Bool(true)),
            Some(ScalarImpl::Decimal(10.into())),
            Some(ScalarImpl::Interval(Default::default())),
            Some(ScalarImpl::Date(Default::default())),
            Some(ScalarImpl::Timestamp(Default::default())),
            Some(ScalarImpl::Time(Default::default())),
            Some(ScalarImpl::Struct(StructValue::new(vec![
                Some(ScalarImpl::Int32(1)),
                Some(ScalarImpl::Float32(3.0.into())),
            ]))),
            Some(ScalarImpl::List(ListValue::from_iter([1, 2]))),
        ]);
        let row2 = OwnedRow::new(vec![
            Some(ScalarImpl::Int16(16)),
            Some(ScalarImpl::Int32(32)),
            Some(ScalarImpl::Int64(64)),
            Some(ScalarImpl::Float32(3.2.into())),
            Some(ScalarImpl::Float64(6.4.into())),
            Some(ScalarImpl::Utf8("hello".into())),
            Some(ScalarImpl::Bool(true)),
            Some(ScalarImpl::Decimal(10.into())),
            Some(ScalarImpl::Interval(Default::default())),
            Some(ScalarImpl::Date(Default::default())),
            Some(ScalarImpl::Timestamp(Default::default())),
            Some(ScalarImpl::Time(Default::default())),
            Some(ScalarImpl::Struct(StructValue::new(vec![
                Some(ScalarImpl::Int32(1)),
                Some(ScalarImpl::Float32(33333.0.into())), // larger than row1
            ]))),
            Some(ScalarImpl::List(ListValue::from_iter([1, 2]))),
        ]);

        let column_orders = (0..row1.len())
            .map(|i| ColumnOrder::new(i, OrderType::ascending()))
            .collect_vec();

        let chunk = DataChunk::from_rows(
            &[row1, row2],
            &[
                DataType::Int16,
                DataType::Int32,
                DataType::Int64,
                DataType::Float32,
                DataType::Float64,
                DataType::Varchar,
                DataType::Boolean,
                DataType::Decimal,
                DataType::Interval,
                DataType::Date,
                DataType::Timestamp,
                DataType::Time,
                StructType::unnamed(vec![DataType::Int32, DataType::Float32]).into(),
                DataType::Int32.list(),
            ],
        );
        assert_eq!(
            Ordering::Equal,
            compare_rows_in_chunk(&chunk, 0, &chunk, 0, &column_orders)
        );
        assert_eq!(
            Ordering::Less,
            compare_rows_in_chunk(&chunk, 0, &chunk, 1, &column_orders)
        );
    }

    fn common_compare_datum<CmpFn>(compare: CmpFn)
    where
        CmpFn: Fn(Datum, Datum, OrderType) -> Ordering,
    {
        assert_eq!(
            Ordering::Equal,
            compare(Some(42.into()), Some(42.into()), OrderType::default(),)
        );
        assert_eq!(Ordering::Equal, compare(None, None, OrderType::default(),));
        assert_eq!(
            Ordering::Less,
            compare(Some(42.into()), Some(100.into()), OrderType::ascending(),)
        );
        assert_eq!(
            Ordering::Greater,
            compare(Some(42.into()), None, OrderType::ascending_nulls_first(),)
        );
        assert_eq!(
            Ordering::Less,
            compare(Some(42.into()), None, OrderType::ascending_nulls_last(),)
        );
        assert_eq!(
            Ordering::Greater,
            compare(Some(42.into()), None, OrderType::descending_nulls_first(),)
        );
        assert_eq!(
            Ordering::Less,
            compare(Some(42.into()), None, OrderType::descending_nulls_last(),)
        );
    }

    fn common_compare_rows<CmpFn>(compare: CmpFn)
    where
        CmpFn: Fn(OwnedRow, OwnedRow, &[OrderType]) -> Ordering,
    {
        assert_eq!(
            Ordering::Equal,
            compare(
                OwnedRow::new(vec![Some(42.into()), Some(42.into())]),
                OwnedRow::new(vec![Some(42.into()), Some(42.into())]),
                &[OrderType::ascending(), OrderType::ascending()],
            )
        );

        assert_eq!(
            Ordering::Greater,
            compare(
                OwnedRow::new(vec![Some(42.into()), Some(42.into())]),
                OwnedRow::new(vec![Some(42.into()), Some(100.into())]),
                &[OrderType::ascending(), OrderType::descending()],
            )
        );

        assert_eq!(
            Ordering::Less,
            compare(
                OwnedRow::new(vec![Some(42.into()), Some(42.into())]),
                OwnedRow::new(vec![Some(42.into()), Some(100.into())]),
                &[OrderType::ascending(), OrderType::ascending()],
            )
        );
    }

    #[test]
    fn test_compare_datum() {
        common_compare_datum(cmp_datum);
    }

    #[test]
    fn test_compare_rows() {
        common_compare_rows(cmp_rows);
    }

    #[test]
    fn test_partial_compare_datum() {
        common_compare_datum(|lhs, rhs, order| partial_cmp_datum(lhs, rhs, order).unwrap());

        assert_eq!(
            None,
            partial_cmp_datum(
                Some(ScalarImpl::from(42)),
                Some(ScalarImpl::from("abc")),
                OrderType::default()
            )
        )
    }

    #[test]
    fn test_partial_compare_rows() {
        common_compare_rows(|lhs, rhs, orders| partial_cmp_rows(lhs, rhs, orders).unwrap());

        assert_eq!(
            None,
            partial_cmp_rows(
                OwnedRow::new(vec![Some(42.into())]),
                OwnedRow::new(vec![Some("abc".into())]),
                &[OrderType::default()]
            )
        )
    }
}
