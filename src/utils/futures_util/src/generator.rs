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

use std::ops::{Coroutine, CoroutineState};
use std::pin::Pin;
use std::ptr::NonNull;
use std::task::{Context, Poll};

#[doc(hidden)]
pub use futures::Stream;

/// The outcome of driving a [`TryGenerator`] to its next suspension point.
///
/// This has the same shape as [`CoroutineState`], so converting between them is free.
pub enum Step<T, R> {
    Yield(T),
    Return(R),
}

/// A fallible asynchronous generator that yields items and finally returns a value or an error.
///
/// Every fallible [`Stream`] is a generator that returns `()`. `#[try_stream(.., ret = R)]` creates
/// generators that return `R`. Use `yield_from!` in a `#[try_stream]` body to delegate to one.
pub trait TryGenerator {
    type Ok;
    type Error;
    type Return;

    /// Must not be called again after it returns [`Step::Return`].
    #[expect(clippy::type_complexity)]
    fn poll_step(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Step<Self::Ok, Result<Self::Return, Self::Error>>>;

    /// Maps the error of this generator. This is `TryStreamExt::map_err` for generators, under
    /// another name because every fallible stream is also a generator.
    fn map_error<E, F>(self, f: F) -> MapError<Self, F>
    where
        Self: Sized,
        F: FnMut(Self::Error) -> E,
    {
        MapError { generator: self, f }
    }
}

pin_project_lite::pin_project! {
    /// See [`TryGenerator::map_error`].
    pub struct MapError<G, F> {
        #[pin]
        generator: G,
        f: F,
    }
}

impl<G, E, F> TryGenerator for MapError<G, F>
where
    G: TryGenerator,
    F: FnMut(G::Error) -> E,
{
    type Error = E;
    type Ok = G::Ok;
    type Return = G::Return;

    #[inline]
    fn poll_step(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Step<Self::Ok, Result<Self::Return, Self::Error>>> {
        let this = self.project();
        this.generator.poll_step(cx).map(|step| match step {
            Step::Yield(item) => Step::Yield(item),
            Step::Return(result) => Step::Return(result.map_err(this.f)),
        })
    }
}

impl<S, T, E> TryGenerator for S
where
    S: Stream<Item = Result<T, E>>,
{
    type Error = E;
    type Ok = T;
    type Return = ();

    #[inline]
    fn poll_step(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Step<Self::Ok, Result<Self::Return, Self::Error>>> {
        self.poll_next(cx).map(|item| match item {
            Some(Ok(item)) => Step::Yield(item),
            Some(Err(e)) => Step::Return(Err(e)),
            None => Step::Return(Ok(())),
        })
    }
}

/// Used by the expansion of `yield_from!`. Exposes the steps of a generator as a stream, so that
/// `#[for_await]` polls the generator directly. The stream never ends by itself.
#[doc(hidden)]
#[repr(transparent)]
pub struct Steps<G>(pub G);

impl<G: TryGenerator> Stream for Steps<G> {
    type Item = Step<G::Ok, Result<G::Return, G::Error>>;

    #[inline]
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // SAFETY: Structural pinning of the only field.
        let generator = unsafe { self.map_unchecked_mut(|this| &mut this.0) };
        generator.poll_step(cx).map(Some)
    }
}

/// The task context passed to a coroutine on each resumption, with its lifetimes erased.
#[doc(hidden)]
#[derive(Clone, Copy)]
pub struct ResumeContext(NonNull<Context<'static>>);

// SAFETY: The pointer is only dereferenced while the `poll_step` call that created it is running.
unsafe impl Send for ResumeContext {}
// SAFETY: Same as above.
unsafe impl Sync for ResumeContext {}

impl ResumeContext {
    /// # Safety
    ///
    /// Must be called on the value of the latest resumption, and the result must not be held across
    /// a `yield`.
    #[inline]
    pub unsafe fn get<'a, 'b>(self) -> &'a mut Context<'b> {
        // SAFETY: Guaranteed by the caller.
        unsafe { &mut *self.0.as_ptr().cast() }
    }
}

/// Used by the expansion of `#[try_stream(.., ret = R)]`.
#[doc(hidden)]
pub fn from_coroutine<G, T, R, E>(coroutine: G) -> impl TryGenerator<Ok = T, Error = E, Return = R>
where
    G: Coroutine<ResumeContext, Yield = Poll<T>, Return = Result<R, E>>,
{
    CoroutineGenerator(coroutine)
}

struct CoroutineGenerator<G>(G);

impl<G, T, R, E> TryGenerator for CoroutineGenerator<G>
where
    G: Coroutine<ResumeContext, Yield = Poll<T>, Return = Result<R, E>>,
{
    type Error = E;
    type Ok = T;
    type Return = R;

    #[inline]
    fn poll_step(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Step<Self::Ok, Result<Self::Return, Self::Error>>> {
        // SAFETY: Structural pinning of the only field.
        let coroutine = unsafe { self.map_unchecked_mut(|this| &mut this.0) };
        match coroutine.resume(ResumeContext(NonNull::from(cx).cast())) {
            CoroutineState::Yielded(item) => item.map(Step::Yield),
            CoroutineState::Complete(result) => Poll::Ready(Step::Return(result)),
        }
    }
}
