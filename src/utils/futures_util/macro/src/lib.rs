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
    Block, Expr, ExprBreak, ExprMacro, FnArg, Item, ItemFn, Lifetime, Macro, Pat, PatIdent,
    PatType, Result, ReturnType, Stmt, StmtMacro, Token, Type, parse_quote, parse_quote_spanned,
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
/// creates a `Generator` instead of a `Stream`, so it can only be consumed by `yield_from!`.
///
/// Such a function must not reach its end without a value: it ends with an explicit `Ok(<value>)`,
/// unless the end is unreachable. Without `ret`, the final `Ok(())` is added automatically.
///
/// `return Ok(..)` cannot come from another macro, neither from its arguments nor from its
/// expansion. `return Err(..)` can, for example from `bail!`.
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
        YieldFrom {
            in_generator: true,
            depth: 0,
        }
        .visit_block_mut(&mut block);
        *body = syn::parse2(block.into_token_stream())?;
    }
    Ok(tokens.into_iter().collect())
}

/// Expands `yield_from!` wherever `yield` is allowed. Any other one is left as it is, so that the
/// compiler reports an unknown macro.
struct YieldFrom {
    /// Whether the current scope is the generator itself, instead of a closure or an async block.
    in_generator: bool,
    /// The number of `yield_from!` around the current expression.
    depth: usize,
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
                visit_mut::visit_expr_mut(
                    &mut Self {
                        in_generator,
                        ..*self
                    },
                    expr,
                );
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
        Self {
            depth: self.depth + 1,
            ..*self
        }
        .visit_expr_mut(&mut generator);

        let span = hygienic(mac.path.span());
        // The compiler warns if nested labels have the same name.
        let label = Lifetime::new(&format!("'generator{}", self.depth), span);
        parse_quote_spanned! {span=>
            #label: {
                #[for_await]
                for step in ::rw_futures_util::generator::Steps::new(#generator) {
                    match step {
                        ::rw_futures_util::generator::Step::Yield(item) => yield item,
                        ::rw_futures_util::generator::Step::Return(result) => {
                            break #label result?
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

/// Expands a function with `ret` to one that returns a `Generator`, a stream that yields a
/// `Step::Yield` for each item and finally a `Step::Return`.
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
        -> ::rw_futures_util::generator::Generator<
            impl ::rw_futures_util::generator::Stream<
                Item = ::std::result::Result<
                    ::rw_futures_util::generator::Step<#ok, #ret>,
                    #error,
                >,
            >,
        >
    };

    // A `ref` argument borrows from the generator, so it can only be bound in the body.
    for (i, arg) in sig.inputs.iter_mut().enumerate() {
        if let FnArg::Typed(PatType { pat, .. }) = arg
            && let Pat::Ident(PatIdent {
                by_ref: Some(_),
                mutability,
                ident,
                ..
            }) = &**pat
        {
            let arg = Ident::new(&format!("arg{i}"), hygienic(ident.span()));
            let owned = parse_quote!(#mutability #arg);
            block.stmts.insert(0, parse_quote!(let #pat = #arg;));
            **pat = owned;
        }
    }

    GeneratorBody.visit_block_mut(&mut block);
    let body = body_label(block.brace_token.span.join());
    // The variable must not be visible in the user code.
    let result = Ident::new("result", Span::mixed_site());
    Ok(quote! {
        #(#attrs)*
        #vis #sig {
            ::rw_futures_util::generator::Generator::new(::futures_async_stream::try_stream_block! {
                let #result: ::std::result::Result<#ret, #error> = #body: #block;
                // The body may never finish, for example if it is an infinite loop.
                #[allow(unreachable_code)]
                { yield ::rw_futures_util::generator::Step::Return(#result?); }
            })
        }
    })
}

/// Returns a span for generated code that reports errors at `span`, while hiding local variables
/// from the user code.
fn hygienic(span: Span) -> Span {
    Span::mixed_site().located_at(span)
}

fn body_label(span: Span) -> Lifetime {
    Lifetime::new("'body", hygienic(span))
}

/// Rewrites the body of a function with `ret`:
///
/// - `yield <item>` to `yield Step::Yield(<item>)`
/// - `return <result>` to `break 'body <result>`
struct GeneratorBody;

impl VisitMut for GeneratorBody {
    fn visit_expr_mut(&mut self, expr: &mut Expr) {
        // These have their own `yield` and `return` scope.
        if matches!(expr, Expr::Async(_) | Expr::Closure(_)) {
            return;
        }
        visit_mut::visit_expr_mut(self, expr);

        match expr {
            Expr::Yield(e) => {
                let item = e.expr.take().unwrap_or_else(|| parse_quote!(()));
                e.expr = Some(parse_quote_spanned! {hygienic(e.yield_token.span)=>
                    ::rw_futures_util::generator::Step::Yield(#item)
                });
            }
            Expr::Return(e) => {
                *expr = Expr::Break(ExprBreak {
                    attrs: std::mem::take(&mut e.attrs),
                    break_token: Token![break](hygienic(e.return_token.span)),
                    label: Some(body_label(e.return_token.span)),
                    expr: e.expr.take(),
                });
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
