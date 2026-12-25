// Copyright 2026 RisingWave Labs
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

//! Runtime support for [`try_stream`](crate::try_stream).

use std::pin::Pin;
use std::task::{Context, Poll, ready};

#[doc(hidden)]
pub use futures::Stream;
use futures::stream::{MapErr, TryStreamExt};
use pin_project::pin_project;

/// A step of a [`Generator`].
pub enum Step<T, R> {
    /// An item. More steps follow.
    Yield(T),
    /// The return value. This is the last step.
    Return(R),
}

/// A fallible asynchronous generator that yields items and finally returns a value or an error.
///
/// It is created by `#[try_stream(.., ret = <type>)]` and consumed by `yield_from!` in the body of
/// another `#[try_stream]`. It is not a [`Stream`] on purpose, because the return value would be easy
/// to miss.
#[must_use = "generators do nothing unless consumed by `yield_from!`"]
#[pin_project]
pub struct Generator<S> {
    #[pin]
    steps: S,
}

impl<S, T, R, E> Generator<S>
where
    S: Stream<Item = Result<Step<T, R>, E>>,
{
    /// Used by the expansion of `#[try_stream(.., ret = <type>)]`. The last item of `steps` must be
    /// either [`Step::Return`] or an error.
    #[doc(hidden)]
    pub fn new(steps: S) -> Self {
        Self { steps }
    }

    /// Maps the items of this generator, like [`TryStreamExt::map_ok`] for streams.
    pub fn map_ok<T2, F>(self, mut f: F) -> Generator<impl Stream<Item = Result<Step<T2, R>, E>>>
    where
        F: FnMut(T) -> T2,
    {
        Generator {
            steps: self.steps.map_ok(move |step| match step {
                Step::Yield(item) => Step::Yield(f(item)),
                Step::Return(value) => Step::Return(value),
            }),
        }
    }

    /// Maps the error of this generator, like [`TryStreamExt::map_err`] for streams.
    pub fn map_err<E2, F>(self, f: F) -> Generator<MapErr<S, F>>
    where
        F: FnMut(E) -> E2,
    {
        Generator {
            steps: self.steps.map_err(f),
        }
    }
}

/// Used by the expansion of `yield_from!`. Adapts a [`Generator`], or a fallible stream as a
/// generator that returns `()`, to a stream of steps that never ends by itself.
///
/// The error is a part of [`Step::Return`] instead of wrapping the step, as this makes the
/// forwarding of items faster.
#[doc(hidden)]
#[pin_project]
pub struct Steps<G> {
    #[pin]
    generator: G,
}

impl<G> Steps<G> {
    pub fn new(generator: G) -> Self
    where
        // Report an unsupported argument of `yield_from!` at the argument.
        Self: Stream,
    {
        Self { generator }
    }
}

impl<S, T, E> Stream for Steps<S>
where
    S: Stream<Item = Result<T, E>>,
{
    type Item = Step<T, Result<(), E>>;

    #[inline]
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let step = match ready!(self.project().generator.poll_next(cx)) {
            Some(Ok(item)) => Step::Yield(item),
            Some(Err(e)) => Step::Return(Err(e)),
            None => Step::Return(Ok(())),
        };
        Poll::Ready(Some(step))
    }
}

impl<S, T, R, E> Stream for Steps<Generator<S>>
where
    S: Stream<Item = Result<Step<T, R>, E>>,
{
    type Item = Step<T, Result<R, E>>;

    #[inline]
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let steps = self.project().generator.project().steps;
        let step = match ready!(steps.poll_next(cx)) {
            Some(Ok(Step::Yield(item))) => Step::Yield(item),
            Some(Ok(Step::Return(value))) => Step::Return(Ok(value)),
            Some(Err(e)) => Step::Return(Err(e)),
            // `#[try_stream]` cannot rewrite a `return` that comes from another macro.
            None => panic!("a generator must not use `return Ok(())` from within another macro"),
        };
        Poll::Ready(Some(step))
    }
}
