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

use proc_macro2::{Delimiter, Ident, Span, TokenStream, TokenTree};
use quote::{ToTokens, quote, quote_spanned};
use syn::parse::{Parse, ParseStream};
use syn::spanned::Spanned;
use syn::visit_mut::{self, VisitMut};
use syn::{
    Block, Expr, ExprMacro, Item, ItemFn, Macro, Result, ReturnType, Stmt, StmtMacro, Token, Type,
    parse_quote, parse_quote_spanned,
};

/// A drop-in replacement for `futures_async_stream::try_stream` with support for delegating to
/// another generator, similar to `yield from` in Python.
///
/// # `yield_from!`
///
/// `yield_from!(<generator>)` in the body yields all items of `<generator>`, propagates its error
/// with `?`, and evaluates to its return value. `<generator>` is either a fallible stream, which
/// returns `()`, or a function with `ret` as described below.
///
/// Discarding a return value other than `()` with `yield_from!(..);` is reported as a warning. Write
/// `let _ = yield_from!(..);` if this is intended.
///
/// # `ret`
///
/// A function with a `ret = <type>` argument returns a value of that type when it finishes. It
/// creates a `TryGenerator` instead of a `Stream`, so it can only be consumed by `yield_from!`.
///
/// Such a function must end with an explicit `Ok(<value>)`. Without `ret`, the final `Ok(())` is
/// added automatically.
///
/// ```ignore
/// #[try_stream(ok = Message, error = StreamExecutorError)]
/// async fn execute_inner(mut self) {
///     while yield_from!(self.execute_epoch()) {}
/// }
///
/// /// Returns whether there are more epochs.
/// #[try_stream(ok = Message, error = StreamExecutorError, ret = bool)]
/// async fn execute_epoch(&mut self) {
///     yield self.next_message().await?;
///     Ok(self.has_next())
/// }
/// ```
///
/// `yield_from!` is not a standalone macro. It has to be expanded here, because `yield` and
/// `.await` in a coroutine rely on a task context that is hidden from other macros by hygiene. Like
/// them, it cannot be used in the arguments of another macro.
#[proc_macro_attribute]
pub fn try_stream(
    args: proc_macro::TokenStream,
    input: proc_macro::TokenStream,
) -> proc_macro::TokenStream {
    let args = TokenStream::from(args);
    expand(args, input.into())
        .unwrap_or_else(|e| e.into_compile_error())
        .into()
}

fn expand(args: TokenStream, input: TokenStream) -> Result<TokenStream> {
    let input = expand_yield_from(input)?;
    if has_ret(&args) {
        expand_generator(args, input)
    } else {
        Ok(quote! {
            #[::futures_async_stream::try_stream(#args)]
            #input
        })
    }
}

/// Whether there is a `ret = ..` argument.
fn has_ret(args: &TokenStream) -> bool {
    let mut args = args.clone().into_iter().peekable();
    while let Some(token) = args.next() {
        if matches!(&token, TokenTree::Ident(ident) if ident == "ret")
            && args.peek().is_some_and(|t| is_punct(t, '='))
        {
            return true;
        }
    }
    false
}

fn is_punct(token: &TokenTree, ch: char) -> bool {
    matches!(token, TokenTree::Punct(punct) if punct.as_char() == ch)
}

/// Expands each `yield_from!(<generator>)` in the body of a function or an async block.
fn expand_yield_from(input: TokenStream) -> Result<TokenStream> {
    let mut tokens: Vec<_> = input.into_iter().collect();
    // The body is the last `{ .. }`. Everything else is passed through as it is.
    let body = tokens.iter_mut().rfind(
        |token| matches!(token, TokenTree::Group(group) if group.delimiter() == Delimiter::Brace),
    );
    if let Some(TokenTree::Group(body)) = body {
        let mut block: Block = syn::parse2(body.to_token_stream())?;
        YieldFrom { in_generator: true }.visit_block_mut(&mut block);
        *body = syn::parse2(block.into_token_stream())?;
    }
    Ok(tokens.into_iter().collect())
}

/// Expands `yield_from!` wherever `yield` is allowed. Any other one is left as it is, so that the
/// compiler reports an unknown macro.
struct YieldFrom {
    /// Whether the current scope is the generator itself, instead of a closure or an async block.
    in_generator: bool,
}

impl VisitMut for YieldFrom {
    fn visit_stmt_mut(&mut self, stmt: &mut Stmt) {
        match stmt {
            Stmt::Macro(StmtMacro {
                attrs,
                mac,
                semi_token,
            }) if self.should_expand(mac) => {
                let mut expr = self.expand(mac);
                if semi_token.is_some() {
                    expr = warn_if_discarded(mac.path.span(), expr);
                }
                *stmt = parse_quote!(#(#attrs)* #expr #semi_token);
            }
            _ => visit_mut::visit_stmt_mut(self, stmt),
        }
    }

    fn visit_expr_mut(&mut self, expr: &mut Expr) {
        match expr {
            Expr::Macro(ExprMacro { attrs, mac }) if self.should_expand(mac) => {
                let expanded = self.expand(mac);
                *expr = parse_quote!(#(#attrs)* #expanded);
            }
            _ => {
                let in_generator = match expr {
                    Expr::Async(e) => e.attrs.iter().any(|a| a.path().is_ident("try_stream")),
                    Expr::Closure(_) => false,
                    _ => self.in_generator,
                };
                visit_mut::visit_expr_mut(&mut Self { in_generator }, expr);
            }
        }
    }

    fn visit_item_mut(&mut self, _: &mut Item) {
        // Do not recurse into nested items.
    }
}

impl YieldFrom {
    fn should_expand(&self, mac: &Macro) -> bool {
        self.in_generator && mac.path.is_ident("yield_from")
    }

    fn expand(&mut self, mac: &Macro) -> Expr {
        let mut generator: Expr = match mac.parse_body() {
            Ok(generator) => generator,
            Err(e) => return Expr::Verbatim(e.into_compile_error()),
        };
        self.visit_expr_mut(&mut generator);

        parse_quote_spanned! {hygienic(mac.path.span())=>
            'generator: {
                #[for_await]
                for step in ::rw_futures_util::generator::Steps(#generator) {
                    match step {
                        ::rw_futures_util::generator::Step::Yield(item) => yield item,
                        ::rw_futures_util::generator::Step::Return(result) => {
                            break 'generator result?
                        }
                    }
                }
                ::std::unreachable!()
            }
        }
    }
}

/// Expands `yield_from!(..);`, which discards the return value, to report it unless it is `()`.
fn warn_if_discarded(span: Span, yield_from: Expr) -> Expr {
    // Unlike `#[must_use]`, `unused_results` ignores `()`. The statement needs the span of the user
    // code, because lints are not reported in the expansion of external macros.
    let ret = Ident::new("ret", hygienic(span));
    let discard = quote_spanned! {span=>
        #[warn(unused_results)]
        ::std::convert::identity(#ret);
    };
    parse_quote_spanned! {hygienic(span)=>
        {
            let #ret = #yield_from;
            #discard
        }
    }
}

struct GeneratorArgs {
    ok: Type,
    error: Type,
    ret: Type,
}

impl Parse for GeneratorArgs {
    fn parse(input: ParseStream<'_>) -> Result<Self> {
        let (mut ok, mut error, mut ret) = (None, None, None);
        while !input.is_empty() {
            let name: Ident = input.parse()?;
            let arg = match name.to_string().as_str() {
                "ok" => &mut ok,
                "error" => &mut error,
                "ret" => &mut ret,
                _ => {
                    return Err(syn::Error::new(
                        name.span(),
                        "expected `ok`, `error` or `ret`",
                    ));
                }
            };
            input.parse::<Token![=]>()?;
            if arg.replace(input.parse()?).is_some() {
                return Err(syn::Error::new(name.span(), "duplicate argument"));
            }
            if !input.is_empty() {
                input.parse::<Token![,]>()?;
            }
        }
        let missing = |name| input.error(format!("missing argument `{name} = <type>`"));
        Ok(Self {
            ok: ok.ok_or_else(|| missing("ok"))?,
            error: error.ok_or_else(|| missing("error"))?,
            ret: ret.ok_or_else(|| missing("ret"))?,
        })
    }
}

/// Expands a function with `ret` to a coroutine whose return type is `Result<ret, error>`.
///
/// `futures_async_stream` only supports coroutines that return `Result<(), error>`.
fn expand_generator(args: TokenStream, input: TokenStream) -> Result<TokenStream> {
    let GeneratorArgs { ok, error, ret } = syn::parse2(args)?;
    let ItemFn {
        attrs,
        vis,
        mut sig,
        mut block,
    } = syn::parse2(input)?;

    if sig.asyncness.take().is_none() {
        return Err(syn::Error::new(sig.fn_token.span, "must be an `async fn`"));
    }
    if let ReturnType::Type(_, ty) = &sig.output {
        return Err(syn::Error::new(
            ty.span(),
            "use `ret = <type>` to specify the return type",
        ));
    }
    sig.output = parse_quote! {
        -> impl ::rw_futures_util::generator::TryGenerator<Ok = #ok, Error = #error, Return = #ret>
    };

    CoroutineBody.visit_block_mut(&mut block);
    let cx = context_ident();
    // Ensure that the closure below is a coroutine even if it never suspends.
    block.stmts.insert(
        0,
        parse_quote! {
            if false {
                #cx = yield ::std::task::Poll::Pending;
            }
        },
    );
    Ok(quote! {
        #(#attrs)*
        #vis #sig {
            ::rw_futures_util::generator::from_coroutine(
                #[coroutine]
                static move |mut #cx: ::rw_futures_util::generator::ResumeContext|
                    -> ::std::result::Result<#ret, #error>
                #block
            )
        }
    })
}

/// Returns a span for generated code that reports errors at `span`, while hiding local variables
/// from the user code.
fn hygienic(span: Span) -> Span {
    Span::mixed_site().located_at(span)
}

fn context_ident() -> Ident {
    Ident::new("cx", Span::mixed_site())
}

/// Desugars `yield`, `.await` and `#[for_await]` in the same way as `futures_async_stream`.
struct CoroutineBody;

impl CoroutineBody {
    /// Drives `poll`, an expression of type `Poll<_>` that may use `cx`, to completion.
    fn poll_loop(span: Span, poll: TokenStream) -> TokenStream {
        let cx = context_ident();
        quote_spanned! {span=>
            loop {
                // SAFETY: `cx` comes from the latest resumption and is not held across the `yield`.
                let poll = {
                    let cx = unsafe { #cx.get() };
                    #poll
                };
                match poll {
                    ::std::task::Poll::Ready(output) => break output,
                    ::std::task::Poll::Pending => #cx = yield ::std::task::Poll::Pending,
                }
            }
        }
    }
}

impl VisitMut for CoroutineBody {
    fn visit_expr_mut(&mut self, expr: &mut Expr) {
        // These have their own `.await` and `yield` scope.
        if matches!(expr, Expr::Async(_) | Expr::Closure(_)) {
            return;
        }
        visit_mut::visit_expr_mut(self, expr);

        match expr {
            Expr::Yield(e) => {
                let cx = context_ident();
                let item = match &e.expr {
                    Some(item) => item.to_token_stream(),
                    None => quote!(()),
                };
                *expr = parse_quote_spanned! {hygienic(e.yield_token.span)=>
                    #cx = yield ::std::task::Poll::Ready(#item)
                };
            }
            Expr::Await(e) => {
                let span = hygienic(e.await_token.span);
                let base = &e.base;
                let output = Self::poll_loop(
                    span,
                    quote_spanned!(span=> ::std::future::Future::poll(future.as_mut(), cx)),
                );
                *expr = parse_quote_spanned! {span=>
                    match ::std::future::IntoFuture::into_future(#base) {
                        future => {
                            let mut future = ::std::pin::pin!(future);
                            #output
                        }
                    }
                };
            }
            Expr::ForLoop(e) => {
                let Some(i) = e.attrs.iter().position(|a| a.path().is_ident("for_await")) else {
                    return;
                };
                e.attrs.remove(i);
                let span = hygienic(e.for_token.span);
                let (attrs, label, pat, stream) = (&e.attrs, &e.label, &e.pat, &e.expr);
                let stmts = &e.body.stmts;
                let next = Self::poll_loop(
                    span,
                    quote_spanned! {span=>
                        ::rw_futures_util::generator::Stream::poll_next(stream.as_mut(), cx)
                    },
                );
                *expr = parse_quote_spanned! {span=>
                    {
                        let stream = #stream;
                        let mut stream = ::std::pin::pin!(stream);
                        #(#attrs)*
                        #label while let ::std::option::Option::Some(item) = #next {
                            let #pat = item;
                            #(#stmts)*
                        }
                    }
                };
            }
            _ => {}
        }
    }

    fn visit_item_mut(&mut self, _: &mut Item) {
        // Do not recurse into nested items.
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_warn_if_discarded() {
        let warns = |body: &str| {
            let input = format!("async fn f() {{ {body} }}").parse().unwrap();
            let output = expand_yield_from(input).unwrap().to_string();
            output.contains("unused_results")
        };

        assert!(warns("yield_from!(a);"));
        assert!(warns("if b {} yield_from!(a);"));
        assert!(warns("#[b] yield_from!(a);"));

        assert!(!warns("yield_from!(a)"));
        assert!(!warns("let _ = yield_from!(a);"));
        assert!(!warns("while yield_from!(a) {}"));
        assert!(!warns("[yield_from!(a); 2];"));
        assert!(!warns("vec! { yield_from!(a); 2 };"));
    }
}
