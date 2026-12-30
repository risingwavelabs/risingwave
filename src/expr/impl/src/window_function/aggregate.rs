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

use std::collections::BTreeSet;

use educe::Educe;
use futures_util::FutureExt;
use risingwave_common::array::{DataChunk, Op, StreamChunk};
use risingwave_common::types::{DataType, Datum};
use risingwave_common::util::iter_util::ZipEqFast;
use risingwave_common::{bail, must_match};
use risingwave_common_estimate_size::{EstimateSize, KvSize};
use risingwave_expr::Result;
use risingwave_expr::aggregate::{
    AggCall, AggType, AggregateFunction, AggregateState as AggImplState, BoxedAggregateFunction,
    PbAggKind, build_append_only,
};
use risingwave_expr::sig::FUNCTION_REGISTRY;
use risingwave_expr::window_function::{
    BoxedWindowState, FrameBounds, Readiness, StateEvictHint, StateKey, StatePos, WindowFuncCall,
    WindowFuncKind, WindowState,
};
use smallvec::SmallVec;

use super::buffer::{RangeWindow, RowsWindow, SessionWindow, WindowBuffer, WindowImpl};

type StateValue = SmallVec<[Datum; 2]>;

struct AggregateState<W>
where
    W: WindowImpl<Key = StateKey, Value = StateValue>,
{
    agg_impl: AggImpl,
    arg_data_types: Vec<DataType>,
    ignore_nulls: bool,
    buffer: WindowBuffer<W>,
    buffer_heap_size: KvSize,
}

pub(super) fn new(call: &WindowFuncCall) -> Result<BoxedWindowState> {
    new_with_builtin(call, std::convert::identity)
}

fn new_with_builtin(
    call: &WindowFuncCall,
    wrap: impl FnOnce(BoxedAggregateFunction) -> BoxedAggregateFunction,
) -> Result<BoxedWindowState> {
    if call.frame.bounds.validate().is_err() {
        bail!("the window frame must be valid");
    }
    let agg_type = must_match!(&call.kind, WindowFuncKind::Aggregate(agg_type) => agg_type);
    let arg_data_types = call.args.arg_types().to_vec();
    let agg_call = AggCall {
        agg_type: agg_type.clone(),
        args: call.args.clone(),
        return_type: call.return_type.clone(),
        column_orders: Vec::new(), // the input is already sorted
        // TODO(rc): support filter on window function call
        filter: None,
        // TODO(rc): support distinct on window function call? PG doesn't support it either.
        distinct: false,
        direct_args: vec![],
    };

    let (agg_impl, enable_delta) = match agg_type {
        AggType::Builtin(PbAggKind::FirstValue) => (AggImpl::Shortcut(Shortcut::FirstValue), false),
        AggType::Builtin(PbAggKind::LastValue) => (AggImpl::Shortcut(Shortcut::LastValue), false),
        AggType::Builtin(kind) => {
            let agg_func_sig = FUNCTION_REGISTRY
                .get(*kind, &arg_data_types, &call.return_type)
                .expect("the agg func must exist");
            let agg_func = wrap(agg_func_sig.build_aggregate(&agg_call)?);
            let (agg_impl, enable_delta) = if matches!(call.frame.bounds, FrameBounds::Session(_))
                && call.frame.exclusion.is_no_others()
            {
                // A session changes as a whole. Avoid materializing inserts and
                // retractions for all of its rows at each session boundary.
                (AggImpl::Session(agg_func, None), false)
            } else if agg_func_sig.is_retractable() && call.frame.exclusion.is_no_others() {
                let init_state = agg_func.create_state()?;
                (AggImpl::Incremental(agg_func, init_state), true)
            } else {
                (AggImpl::Full(agg_func), false)
            };
            (agg_impl, enable_delta)
        }
        AggType::UserDefined(_) => {
            // TODO(rc): utilize `retract` method of embedded UDAF to do incremental aggregation
            (AggImpl::Full(build_append_only(&agg_call)?), false)
        }
        AggType::WrapScalar(_) => {
            // we have to feed the wrapped scalar function with all the rows in the window,
            // instead of doing incremental aggregation
            (AggImpl::Full(build_append_only(&agg_call)?), false)
        }
    };

    let this = match &call.frame.bounds {
        FrameBounds::Rows(frame_bounds) => Box::new(AggregateState {
            agg_impl,
            arg_data_types,
            ignore_nulls: call.ignore_nulls,
            buffer: WindowBuffer::<RowsWindow<StateKey, StateValue>>::new(
                RowsWindow::new(frame_bounds.clone()),
                call.frame.exclusion,
                enable_delta,
            ),
            buffer_heap_size: KvSize::new(),
        }) as BoxedWindowState,
        FrameBounds::Range(frame_bounds) => Box::new(AggregateState {
            agg_impl,
            arg_data_types,
            ignore_nulls: call.ignore_nulls,
            buffer: WindowBuffer::<RangeWindow<StateValue>>::new(
                RangeWindow::new(frame_bounds.clone()),
                call.frame.exclusion,
                enable_delta,
            ),
            buffer_heap_size: KvSize::new(),
        }) as BoxedWindowState,
        FrameBounds::Session(frame_bounds) => Box::new(AggregateState {
            agg_impl,
            arg_data_types,
            ignore_nulls: call.ignore_nulls,
            buffer: WindowBuffer::<SessionWindow<StateValue>>::new(
                SessionWindow::new(frame_bounds.clone()),
                call.frame.exclusion,
                enable_delta,
            ),
            buffer_heap_size: KvSize::new(),
        }) as BoxedWindowState,
    };
    Ok(this)
}

impl<W> AggregateState<W>
where
    W: WindowImpl<Key = StateKey, Value = StateValue>,
{
    fn slide_inner(&mut self) -> StateEvictHint {
        let removed_keys: BTreeSet<_> = self
            .buffer
            .slide()
            .map(|(k, v)| {
                v.iter().for_each(|arg| {
                    self.buffer_heap_size.sub_val(arg);
                });
                self.buffer_heap_size.sub_val(&k);
                k
            })
            .collect();
        if removed_keys.is_empty() {
            StateEvictHint::CannotEvict(
                self.buffer
                    .smallest_key()
                    .expect("sliding without removing, must have some entry in the buffer")
                    .clone(),
            )
        } else {
            // A SESSION frame evicts its rows together when the last row
            // slides out. This also covers slides that skip their output.
            if let AggImpl::Session(_, cached) = &mut self.agg_impl {
                *cached = None;
            }
            StateEvictHint::CanEvict(removed_keys)
        }
    }
}

impl<W> WindowState for AggregateState<W>
where
    W: WindowImpl<Key = StateKey, Value = StateValue>,
{
    fn append(&mut self, key: StateKey, args: SmallVec<[Datum; 2]>) {
        args.iter().for_each(|arg| {
            self.buffer_heap_size.add_val(arg);
        });
        self.buffer_heap_size.add_val(&key);
        self.buffer.append(key, args);
    }

    fn curr_window(&self) -> StatePos<'_> {
        let window = self.buffer.curr_window();
        StatePos {
            key: window.key,
            is_ready: window.following_saturated,
        }
    }

    fn readiness(&self) -> Readiness {
        self.buffer.readiness()
    }

    fn is_empty(&self) -> bool {
        self.buffer.is_empty()
    }

    fn slide(&mut self) -> Result<(Datum, StateEvictHint)> {
        let output = match self.agg_impl {
            AggImpl::Full(ref agg_func) => {
                let wrapper = AggregatorWrapper {
                    agg_func: agg_func.as_ref(),
                    arg_data_types: &self.arg_data_types,
                };
                wrapper.aggregate(self.buffer.curr_window_values())
            }
            AggImpl::Session(ref agg_func, ref mut cached) => {
                // Appending to a still-open session can extend its frame. Within
                // one session the frame is append-only, so the length suffices.
                let len = self.buffer.frame_len();
                if let Some((cached_len, output)) = cached.as_ref()
                    && *cached_len == len
                {
                    Ok(output.clone())
                } else {
                    let wrapper = AggregatorWrapper {
                        agg_func: agg_func.as_ref(),
                        arg_data_types: &self.arg_data_types,
                    };
                    let output = wrapper.aggregate(self.buffer.curr_window_values())?;
                    *cached = Some((len, output.clone()));
                    Ok(output)
                }
            }
            AggImpl::Incremental(ref agg_func, ref mut state) => {
                let wrapper = AggregatorWrapper {
                    agg_func: agg_func.as_ref(),
                    arg_data_types: &self.arg_data_types,
                };
                wrapper.update(state, self.buffer.consume_curr_window_values_delta())
            }
            AggImpl::Shortcut(shortcut) => match shortcut {
                Shortcut::FirstValue => Ok(if !self.ignore_nulls {
                    // no `IGNORE NULLS`
                    self.buffer
                        .curr_window_values()
                        .next()
                        .and_then(|args| args[0].clone())
                } else {
                    // filter out NULLs
                    self.buffer
                        .curr_window_values()
                        .find(|args| args[0].is_some())
                        .and_then(|args| args[0].clone())
                }),
                Shortcut::LastValue => Ok(if !self.ignore_nulls {
                    self.buffer
                        .curr_window_values()
                        .next_back()
                        .and_then(|args| args[0].clone())
                } else {
                    self.buffer
                        .curr_window_values()
                        .rev()
                        .find(|args| args[0].is_some())
                        .and_then(|args| args[0].clone())
                }),
            },
        }?;
        let evict_hint = self.slide_inner();
        Ok((output, evict_hint))
    }

    fn slide_no_output(&mut self) -> Result<StateEvictHint> {
        match self.agg_impl {
            AggImpl::Full(..) | AggImpl::Session(..) => {}
            AggImpl::Incremental(ref agg_func, ref mut state) => {
                // for incremental agg, we need to update the state even if the caller doesn't need
                // the output
                let wrapper = AggregatorWrapper {
                    agg_func: agg_func.as_ref(),
                    arg_data_types: &self.arg_data_types,
                };
                wrapper.update(state, self.buffer.consume_curr_window_values_delta())?;
            }
            AggImpl::Shortcut(..) => {}
        };
        Ok(self.slide_inner())
    }
}

impl<W> EstimateSize for AggregateState<W>
where
    W: WindowImpl<Key = StateKey, Value = StateValue>,
{
    fn estimated_heap_size(&self) -> usize {
        // Does not count the overhead of the `VecDeque` in the buffer itself.
        let cached_size = match &self.agg_impl {
            AggImpl::Session(_, Some((_, datum))) => datum.estimated_heap_size(),
            _ => 0,
        };
        self.arg_data_types.estimated_heap_size() + self.buffer_heap_size.size() + cached_size
    }
}

#[derive(Educe)]
#[educe(Debug)]
enum AggImpl {
    Incremental(#[educe(Debug(ignore))] BoxedAggregateFunction, AggImplState),
    Full(#[educe(Debug(ignore))] BoxedAggregateFunction),
    /// The outer option distinguishes a cached SQL NULL from an empty cache.
    Session(
        #[educe(Debug(ignore))] BoxedAggregateFunction,
        Option<(usize, Datum)>,
    ),
    Shortcut(Shortcut),
}

#[derive(Debug, Clone, Copy)]
enum Shortcut {
    FirstValue,
    LastValue,
}

struct AggregatorWrapper<'a> {
    agg_func: &'a dyn AggregateFunction,
    arg_data_types: &'a [DataType],
}

impl AggregatorWrapper<'_> {
    fn aggregate<V>(&self, values: impl IntoIterator<Item = V>) -> Result<Datum>
    where
        V: AsRef<[Datum]>,
    {
        let mut state = self.agg_func.create_state()?;
        self.update(
            &mut state,
            values.into_iter().map(|args| (Op::Insert, args)),
        )
    }

    fn update<V>(
        &self,
        state: &mut AggImplState,
        delta: impl IntoIterator<Item = (Op, V)>,
    ) -> Result<Datum>
    where
        V: AsRef<[Datum]>,
    {
        let mut args_builders = self
            .arg_data_types
            .iter()
            .map(|data_type| data_type.create_array_builder(0 /* bad! */))
            .collect::<Vec<_>>();
        let mut ops = Vec::new();
        let mut n_rows = 0;
        for (op, value) in delta {
            n_rows += 1;
            ops.push(op);
            for (builder, datum) in args_builders.iter_mut().zip_eq_fast(value.as_ref()) {
                builder.append(datum);
            }
        }
        let columns = args_builders
            .into_iter()
            .map(|builder| builder.finish().into())
            .collect::<Vec<_>>();
        let chunk = StreamChunk::from_parts(ops, DataChunk::new(columns, n_rows));

        self.agg_func
            .update(state, &chunk)
            .now_or_never()
            .expect("we don't support UDAF currently, so the function should return immediately")?;
        self.agg_func
            .get_result(state)
            .now_or_never()
            .expect("we don't support UDAF currently, so the function should return immediately")
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use risingwave_common::row::OwnedRow;
    use risingwave_common::types::ScalarImpl;
    use risingwave_common::util::memcmp_encoding;
    use risingwave_common::util::sort_util::OrderType;
    use risingwave_expr::aggregate::AggArgs;
    use risingwave_expr::window_function::{
        Frame, FrameExclusion, SessionFrameBounds, SessionFrameGap,
    };
    use smallvec::smallvec;

    use super::*;

    fn session(kind: PbAggKind, exclusion: FrameExclusion) -> BoxedWindowState {
        typed_session(kind, exclusion, DataType::Int64)
    }

    fn session_bounds() -> SessionFrameBounds {
        SessionFrameBounds {
            order_data_type: DataType::Int64,
            order_type: OrderType::ascending(),
            gap_data_type: DataType::Int64,
            gap: SessionFrameGap::new_for_test(
                ScalarImpl::Int64(5),
                &DataType::Int64,
                &DataType::Int64,
            ),
        }
    }

    fn typed_session(kind: PbAggKind, exclusion: FrameExclusion, ty: DataType) -> BoxedWindowState {
        new(&session_call(kind, exclusion, ty)).unwrap()
    }

    fn session_call(kind: PbAggKind, exclusion: FrameExclusion, ty: DataType) -> WindowFuncCall {
        WindowFuncCall {
            kind: WindowFuncKind::Aggregate(kind.into()),
            return_type: ty.clone(),
            args: AggArgs::from_iter([(ty, 0)]),
            ignore_nulls: false,
            frame: Frame {
                bounds: FrameBounds::Session(session_bounds()),
                exclusion,
            },
        }
    }

    fn append_row(state: &mut BoxedWindowState, order: i64, pk: i64, value: Option<i64>) {
        let key = StateKey {
            order_key: memcmp_encoding::encode_value(
                Some(ScalarImpl::from(order)),
                OrderType::ascending(),
            )
            .unwrap(),
            pk: OwnedRow::new(vec![Some(ScalarImpl::from(pk))]).into(),
        };
        state.append(key, smallvec![value.map(ScalarImpl::from)]);
    }

    fn append(state: &mut BoxedWindowState, order: i64, value: i64) {
        append_row(state, order, order, Some(value));
    }

    fn slide(state: &mut BoxedWindowState) -> i64 {
        state.slide().unwrap().0.unwrap().into_int64()
    }

    #[test]
    fn test_session_aggregate_memoized_within_session() {
        let mut state = session(PbAggKind::Sum, FrameExclusion::NoOthers);
        append(&mut state, 1, 10);
        append(&mut state, 3, 20);
        assert_eq!(slide(&mut state), 30);
        // The session grows, so the memoized output must not be reused.
        append(&mut state, 4, 5);
        assert_eq!(slide(&mut state), 35);
        append(&mut state, 20, 7);
        append(&mut state, 21, 8);
        assert_eq!(slide(&mut state), 35);
        assert_eq!(slide(&mut state), 15);
        assert_eq!(slide(&mut state), 15);
    }

    struct CountingAggregate {
        inner: BoxedAggregateFunction,
        calls: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl AggregateFunction for CountingAggregate {
        fn return_type(&self) -> DataType {
            self.inner.return_type()
        }

        fn create_state(&self) -> Result<AggImplState> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            self.inner.create_state()
        }

        async fn update(&self, state: &mut AggImplState, input: &StreamChunk) -> Result<()> {
            self.inner.update(state, input).await
        }

        async fn update_range(
            &self,
            state: &mut AggImplState,
            input: &StreamChunk,
            range: std::ops::Range<usize>,
        ) -> Result<()> {
            self.inner.update_range(state, input, range).await
        }

        async fn get_result(&self, state: &AggImplState) -> Result<Datum> {
            self.inner.get_result(state).await
        }
    }

    #[test]
    fn test_session_aggregate_skips_recomputation() {
        let calls = Arc::new(AtomicUsize::new(0));
        let call = session_call(PbAggKind::Sum, FrameExclusion::NoOthers, DataType::Int64);
        let mut state = new_with_builtin(&call, |inner| {
            Box::new(CountingAggregate {
                inner,
                calls: calls.clone(),
            })
        })
        .unwrap();

        // Each full aggregation creates one state, even if the sum stays the same.
        append(&mut state, 1, 10);
        append(&mut state, 2, 20);
        assert_eq!(slide(&mut state), 30);
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        append(&mut state, 3, 0);
        assert_eq!(slide(&mut state), 30);
        assert_eq!(calls.load(Ordering::Relaxed), 2);
        for order in 20..23 {
            append(&mut state, order, 10);
        }
        assert_eq!(slide(&mut state), 30);
        assert_eq!(calls.load(Ordering::Relaxed), 2);
        // The next session has the same length and sum, but needs its own result.
        for _ in 0..3 {
            assert_eq!(slide(&mut state), 30);
            assert_eq!(calls.load(Ordering::Relaxed), 3);
        }
    }

    #[test]
    fn test_session_aggregate_all_null_and_single_row_sessions() {
        let mut state = session(PbAggKind::Sum, FrameExclusion::NoOthers);
        append_row(&mut state, 1, 1, None);
        append_row(&mut state, 3, 3, None);
        append(&mut state, 20, 7);
        append(&mut state, 40, 8);
        assert!(state.slide().unwrap().0.is_none());
        assert!(state.slide().unwrap().0.is_none());
        assert_eq!(slide(&mut state), 7);
        assert_eq!(slide(&mut state), 8);
    }

    #[test]
    fn test_session_aggregate_exclude_current_row_not_memoized() {
        let mut state = session(PbAggKind::Sum, FrameExclusion::CurrentRow);
        append(&mut state, 1, 10);
        append(&mut state, 3, 20);
        append(&mut state, 20, 7);
        assert_eq!(slide(&mut state), 20);
        assert_eq!(slide(&mut state), 10);
        assert!(state.slide().unwrap().0.is_none());
    }

    #[test]
    fn test_session_cached_output_counted_in_heap_size() {
        let mut cached = typed_session(PbAggKind::Min, FrameExclusion::NoOthers, DataType::Varchar);
        let mut uncached = typed_session(
            PbAggKind::Min,
            FrameExclusion::CurrentRow,
            DataType::Varchar,
        );
        let value = ScalarImpl::from("cached text");
        for state in [&mut cached, &mut uncached] {
            for order in [1_i64, 2, 10] {
                let key = StateKey {
                    order_key: memcmp_encoding::encode_value(
                        Some(ScalarImpl::from(order)),
                        OrderType::ascending(),
                    )
                    .unwrap(),
                    pk: OwnedRow::new(vec![Some(ScalarImpl::from(order))]).into(),
                };
                state.append(key, smallvec![Some(value.clone())]);
            }
            assert_eq!(state.slide().unwrap().0, Some(value.clone()));
        }
        assert_eq!(
            cached.estimated_heap_size(),
            uncached.estimated_heap_size() + value.estimated_heap_size()
        );
        cached.slide_no_output().unwrap();
        uncached.slide_no_output().unwrap();
        assert_eq!(cached.estimated_heap_size(), uncached.estimated_heap_size());
    }

    #[test]
    fn test_session_equal_lengths_and_skipped_outputs() {
        let mut state = session(PbAggKind::Min, FrameExclusion::NoOthers);
        append_row(&mut state, 1, 1, Some(7));
        append_row(&mut state, 1, 2, Some(5));
        append_row(&mut state, 6, 3, Some(9));
        append_row(&mut state, 7, 4, Some(10));
        assert_eq!(slide(&mut state), 5);
        state.slide_no_output().unwrap();
        assert_eq!(slide(&mut state), 9);
        assert_eq!(slide(&mut state), 9);
        assert!(state.is_empty());
    }

    #[test]
    fn test_session_count_with_duplicate_order_values() {
        let mut state = session(PbAggKind::Count, FrameExclusion::NoOthers);
        append_row(&mut state, 1, 1, None);
        append_row(&mut state, 1, 2, Some(8));
        append_row(&mut state, 1, 3, Some(2));
        append_row(&mut state, 7, 4, None);
        state.slide_no_output().unwrap();
        assert_eq!(slide(&mut state), 2);
        assert_eq!(slide(&mut state), 2);
        assert_eq!(slide(&mut state), 0);
    }

    extern crate test;

    #[bench]
    fn bench_session_min(b: &mut test::Bencher) {
        const ROWS: i64 = 512;
        b.iter(|| {
            let mut state = session(PbAggKind::Min, FrameExclusion::NoOthers);
            for i in 0..ROWS {
                append(&mut state, i, ROWS - i);
            }
            for _ in 0..ROWS {
                assert_eq!(slide(&mut state), 1);
            }
        });
    }
}
