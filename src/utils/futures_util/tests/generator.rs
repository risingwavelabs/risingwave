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

#![feature(coroutines)]
#![feature(proc_macro_hygiene)]
#![feature(stmt_expr_attributes)]

use std::cell::Cell;
use std::rc::Rc;

use futures::executor::block_on;
use futures::stream::{self, Stream, StreamExt, TryStreamExt};
use rw_futures_util::try_stream;

#[derive(Debug, PartialEq)]
struct InnerError;

#[derive(Debug, PartialEq)]
struct OuterError;

impl From<InnerError> for OuterError {
    fn from(_: InnerError) -> Self {
        Self
    }
}

/// Suspends once, to cover the wake-up path.
async fn suspend() {
    tokio::task::yield_now().await
}

fn collect<T, E>(stream: impl Stream<Item = Result<T, E>>) -> Vec<Result<T, E>> {
    block_on(stream.collect())
}

struct Counter(u32);

impl Counter {
    #[try_stream(ok = u32, error = InnerError)]
    async fn count<'a>(&'a mut self, n: u32) {
        for _ in 0..n {
            self.0 += 1;
            suspend().await;
            yield self.0;
        }
    }

    /// Returns whether to continue.
    #[try_stream(ok = u32, error = OuterError, ret = bool)]
    async fn count_below(&mut self, limit: &u32) {
        suspend().await;
        yield_from!(self.count(2));
        if self.0 >= *limit {
            return Ok(false);
        }
        self.0 += 1;
        Ok(true)
    }

    #[try_stream(ok = u32, error = OuterError)]
    async fn run(mut self) {
        // Both the generators and their return values are used across mutable borrows of `self`.
        while yield_from!(self.count_below(&5)) {}
        yield 100;
    }
}

#[test]
fn test_return_value() {
    assert_eq!(
        collect(Counter(0).run()),
        [1, 2, 4, 5, 100].map(Ok::<_, OuterError>)
    );
}

#[test]
fn test_error() {
    #[try_stream(ok = u32, error = OuterError, ret = u32)]
    async fn inner(fail: bool) {
        yield_from!(stream::iter(
            [Ok(1), Err(InnerError)].into_iter().take(1 + fail as usize)
        ));
        Ok(2)
    }

    #[try_stream(ok = u32, error = OuterError)]
    async fn outer() {
        yield yield_from!(inner(false));
        yield yield_from!(inner(true));
        unreachable!();
    }

    assert_eq!(collect(outer()), [Ok(1), Ok(2), Ok(1), Err(OuterError)]);
}

#[test]
fn test_resume_only_when_polled() {
    #[try_stream(ok = u32, error = OuterError, ret = ())]
    async fn inner(resumed: Rc<Cell<bool>>) {
        yield 1;
        resumed.set(true);
        Ok(())
    }

    #[try_stream(ok = u32, error = OuterError)]
    async fn outer(resumed: Rc<Cell<bool>>) {
        yield_from!(inner(resumed));
    }

    // An executor must not run past a yielded barrier until the downstream asks for more.
    let resumed = Rc::new(Cell::new(false));
    let mut stream = Box::pin(outer(resumed.clone()));
    assert_eq!(block_on(stream.next()), Some(Ok(1)));
    assert!(!resumed.get());
    assert_eq!(block_on(stream.next()), None);
    assert!(resumed.get());
}

#[test]
fn test_for_await_in_generator() {
    #[try_stream(ok = u32, error = OuterError, ret = u32)]
    async fn sum(item: u32) {
        // Variables of the expansion must not shadow those of the user.
        let stream = 10;
        let mut sum = 0;
        #[for_await]
        'outer: for x in stream::iter(0..100) {
            for _ in 0..1 {
                match x {
                    1 => continue 'outer,
                    4 => break 'outer,
                    _ => {}
                }
            }
            suspend().await;
            sum += x;
            yield x + item + stream;
        }
        Ok(sum)
    }

    #[try_stream(ok = u32, error = OuterError)]
    async fn outer() {
        yield yield_from!(sum(100));
    }

    assert_eq!(
        collect(outer()),
        [110, 112, 113, 5].map(Ok::<_, OuterError>)
    );
}

#[test]
fn test_async_block() {
    let stream = #[try_stream]
    async move {
        yield_from!(stream::iter([Ok::<_, OuterError>(1)]));
        yield 2;
    };

    assert_eq!(collect::<u32, OuterError>(stream), [Ok(1), Ok(2)]);
}

#[test]
fn test_nested_async_block() {
    #[try_stream(ok = u32, error = OuterError)]
    async fn outer() {
        let nested = || {
            #[try_stream]
            async move {
                yield_from!(stream::iter([Ok::<_, OuterError>(1)]));
                yield 2;
            }
        };
        yield_from!(nested().map_err(|e: OuterError| e));
    }

    assert_eq!(collect(outer()), [Ok(1), Ok(2)]);
}

#[test]
fn test_send() {
    #[try_stream(ok = u32, error = OuterError, ret = u32)]
    async fn inner(s: &mut String) {
        suspend().await;
        s.push('a');
        yield 1;
        Ok(2)
    }

    #[try_stream(ok = u32, error = OuterError)]
    async fn outer() {
        let mut s = String::new();
        yield yield_from!(inner(&mut s));
    }

    assert_eq!(collect(outer().boxed()), [Ok(1), Ok(2)]);
}

#[test]
fn test_return_scope() {
    #[try_stream(ok = u32, error = InnerError, ret = u32)]
    async fn inner(n: u32) {
        #[expect(clippy::needless_return)]
        let double = |x: u32| {
            return x * 2;
        };
        let add_one = async {
            if n > 1 {
                return n + 1;
            }
            n
        };
        let n = add_one.await;
        for i in 0.. {
            if i == n {
                return Ok(double(i));
            }
            yield i;
        }
        Err(InnerError)
    }

    #[try_stream(ok = u32, error = InnerError)]
    async fn outer() {
        yield yield_from!(inner(1));
        yield yield_from!(inner(2));
    }

    assert_eq!(collect(outer()), [0, 2, 0, 1, 2, 6].map(Ok));
}

#[test]
#[should_panic = "from within another macro"]
fn test_return_from_macro() {
    macro_rules! finish {
        () => {
            return Ok(())
        };
    }

    #[try_stream(ok = u32, error = InnerError, ret = ())]
    async fn inner() {
        yield 1;
        finish!();
    }

    #[try_stream(ok = u32, error = InnerError)]
    async fn outer() {
        yield_from!(inner());
    }

    collect(outer());
}

#[test]
fn test_return_value_in_array() {
    #[try_stream(ok = u32, error = InnerError, ret = u32)]
    async fn inner() {
        yield 1;
        Ok(2)
    }

    #[try_stream(ok = u32, error = InnerError, ret = [u32; 2])]
    async fn repeat() {
        Ok([yield_from!(inner()); 2])
    }

    #[try_stream(ok = u32, error = InnerError)]
    async fn outer() {
        for i in yield_from!(repeat()) {
            yield i;
        }
    }

    assert_eq!(collect(outer()), [Ok(1), Ok(2), Ok(2)]);
}

#[test]
fn test_nested_yield_from() {
    #[try_stream(ok = u32, error = InnerError, ret = u32)]
    async fn add_one(x: u32) {
        yield x;
        Ok(x + 1)
    }

    #[try_stream(ok = u32, error = InnerError)]
    async fn outer() {
        yield yield_from!(add_one(yield_from!(add_one(1)))).max(10);
    }

    assert_eq!(collect(outer()), [Ok(1), Ok(2), Ok(10)]);
}

#[test]
fn test_unreachable_end() {
    macro_rules! fail {
        () => {
            return Err(InnerError)
        };
    }

    /// Returns the first item that is not less than `min`.
    #[try_stream(ok = T, error = InnerError, ret = T)]
    async fn skip_until<T>(items: impl Iterator<Item = T>, (min, _): (T, ()))
    where
        T: PartialOrd,
    {
        for item in items {
            if item >= min {
                return Ok(item);
            }
            yield item;
        }
        fail!();
    }

    #[try_stream(ok = u32, error = InnerError)]
    async fn outer() {
        yield yield_from!(skip_until(1..5, (3, ()))) * 10;
        yield yield_from!(skip_until(1..3, (3, ()))) * 10;
    }

    assert_eq!(
        collect(outer()),
        [Ok(1), Ok(2), Ok(30), Ok(1), Ok(2), Err(InnerError)]
    );
}

#[test]
fn test_ref_argument() {
    #[try_stream(ok = String, error = InnerError, ret = u32)]
    async fn inner(ref s: String, ref mut n: u32) {
        yield s.clone();
        *n += 1;
        yield format!("{s}{n}");
        Ok(*n)
    }

    #[try_stream(ok = String, error = InnerError)]
    async fn outer() {
        let n = yield_from!(inner("a".to_owned(), 1));
        yield n.to_string();
    }

    assert_eq!(collect(outer()), ["a", "a2", "2"].map(|x| Ok(x.to_owned())));
}

#[test]
fn test_map_ok() {
    #[try_stream(ok = u32, error = InnerError, ret = u32)]
    async fn inner() {
        yield 1;
        yield 2;
        Ok(3)
    }

    #[try_stream(ok = String, error = InnerError)]
    async fn outer() {
        // The return value is not mapped.
        let ret: u32 = yield_from!(inner().map_ok(|x| x.to_string()));
        yield format!("return {ret}");
    }

    assert_eq!(
        collect(outer()),
        ["1", "2", "return 3"].map(|x| Ok(x.to_owned()))
    );
}

#[test]
fn test_map_err() {
    #[try_stream(ok = u32, error = InnerError, ret = u32)]
    async fn inner(fail: bool) {
        yield 1;
        if fail {
            return Err(InnerError);
        }
        Ok(2)
    }

    #[try_stream(ok = u32, error = String)]
    async fn outer() {
        let context = "context".to_owned();
        yield yield_from!(inner(false).map_err(|e| format!("{context}: {e:?}")));
        let _ = yield_from!(inner(true).map_err(|e| format!("{context}: {e:?}")));
    }

    assert_eq!(
        collect(outer().boxed()),
        [Ok(1), Ok(2), Ok(1), Err("context: InnerError".to_owned())]
    );
}
