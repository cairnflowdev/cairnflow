// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

//! Procedural macros for defining Cairnflow services, virtual objects, and workflows
//! (`#[cairnflow::service]`, `#[cairnflow::object]`, `#[cairnflow::workflow]`).

use proc_macro::TokenStream;
use proc_macro2::Span;
use quote::{format_ident, quote};
use syn::{
    parse_macro_input, Attribute, FnArg, Ident, ImplItem, ImplItemFn, ItemImpl, LitStr, ReturnType,
    Type,
};

#[derive(Copy, Clone, Eq, PartialEq)]
enum MacroServiceKind {
    Service,
    Object,
    Workflow,
}

#[derive(Copy, Clone, Eq, PartialEq)]
enum MethodAttrKind {
    Handler,
    Shared,
    Main,
}

struct HandlerMeta {
    fn_ident: Ident,
    wire_name: String,
    kind: MethodAttrKind,
    input_ty: Option<Type>,
    output_ty: Type,
}

/// Marks an `impl` block as a stateless Cairnflow `SERVICE`.
///
/// Generates `cairnflow::BindableService` for the struct and a typed in-handler
/// `<StructName>Client` implementing `cairnflow::FromServiceContext`.
#[proc_macro_attribute]
pub fn service(attr: TokenStream, item: TokenStream) -> TokenStream {
    expand_service(MacroServiceKind::Service, attr, item)
}

/// Marks an `impl` block as a keyed Cairnflow `VIRTUAL_OBJECT`.
///
/// Methods annotated with `#[handler]` take `ObjectContext<'_>` (exclusive) and methods
/// annotated with `#[shared]` take `SharedObjectContext<'_>` (read-only concurrent).
/// Generates `<StructName>Client` implementing `cairnflow::FromObjectContext`.
#[proc_macro_attribute]
pub fn object(attr: TokenStream, item: TokenStream) -> TokenStream {
    expand_service(MacroServiceKind::Object, attr, item)
}

/// Marks an `impl` block as a keyed Cairnflow `WORKFLOW`.
///
/// Exactly one method must be annotated with `#[main]` (or `#[handler]`) taking
/// `WorkflowContext<'_>`, and any number of `#[shared]` methods taking
/// `SharedWorkflowContext<'_>`.
/// Generates `<StructName>Client` implementing `cairnflow::FromObjectContext`.
#[proc_macro_attribute]
pub fn workflow(attr: TokenStream, item: TokenStream) -> TokenStream {
    expand_service(MacroServiceKind::Workflow, attr, item)
}

fn expand_service(kind: MacroServiceKind, attr: TokenStream, item: TokenStream) -> TokenStream {
    let custom_name = match parse_name_attr(attr) {
        Ok(n) => n,
        Err(e) => return e.to_compile_error().into(),
    };
    let mut impl_block = parse_macro_input!(item as ItemImpl);

    let self_ident = match extract_type_ident(&impl_block.self_ty) {
        Ok(id) => id,
        Err(e) => return e.to_compile_error().into(),
    };
    let service_name = custom_name.unwrap_or_else(|| self_ident.to_string());

    let mut handlers: Vec<HandlerMeta> = Vec::new();
    for item in &mut impl_block.items {
        let ImplItem::Fn(method) = item else {
            continue;
        };
        match extract_handler_meta(kind, method) {
            Ok(Some(meta)) => handlers.push(meta),
            Ok(None) => {}
            Err(e) => return e.to_compile_error().into(),
        }
    }

    if handlers.is_empty() {
        return syn::Error::new(
            Span::call_site(),
            "a Cairnflow service impl must contain at least one #[handler], #[shared], or #[main] method",
        )
        .to_compile_error()
        .into();
    }

    if kind == MacroServiceKind::Workflow {
        let main_count = handlers
            .iter()
            .filter(|h| matches!(h.kind, MethodAttrKind::Main | MethodAttrKind::Handler))
            .count();
        if main_count != 1 {
            return syn::Error::new(
                Span::call_site(),
                format!("a #[workflow] impl must declare exactly one #[main] (or #[handler]) method, found {main_count}"),
            )
            .to_compile_error()
            .into();
        }
    }

    let service_kind_tokens = match kind {
        MacroServiceKind::Service => quote!(::cairnflow::service::ServiceKind::Service),
        MacroServiceKind::Object => quote!(::cairnflow::service::ServiceKind::VirtualObject),
        MacroServiceKind::Workflow => quote!(::cairnflow::service::ServiceKind::Workflow),
    };

    let mut handler_defs = Vec::new();
    let mut client_methods = Vec::new();

    for h in &handlers {
        let fn_ident = &h.fn_ident;
        let wire_name = &h.wire_name;
        let output_ty = &h.output_ty;

        let (handler_kind_tokens, ctx_ctor) = match (kind, h.kind) {
            (MacroServiceKind::Service, MethodAttrKind::Handler) => (
                quote!(::cairnflow::service::HandlerKind::Default),
                quote!(::cairnflow::context::Context::from_turn(turn)),
            ),
            (MacroServiceKind::Object, MethodAttrKind::Handler) => (
                quote!(::cairnflow::service::HandlerKind::Exclusive),
                quote!(::cairnflow::context::ObjectContext::from_turn(turn)),
            ),
            (MacroServiceKind::Object, MethodAttrKind::Shared) => (
                quote!(::cairnflow::service::HandlerKind::Shared),
                quote!(::cairnflow::context::SharedObjectContext::from_turn(turn)),
            ),
            (MacroServiceKind::Workflow, MethodAttrKind::Main | MethodAttrKind::Handler) => (
                quote!(::cairnflow::service::HandlerKind::Workflow),
                quote!(::cairnflow::context::WorkflowContext::from_turn(turn)),
            ),
            (MacroServiceKind::Workflow, MethodAttrKind::Shared) => (
                quote!(::cairnflow::service::HandlerKind::Shared),
                quote!(::cairnflow::context::SharedWorkflowContext::from_turn(turn)),
            ),
            _ => {
                return syn::Error::new(
                    fn_ident.span(),
                    "handler attribute is not valid for this service kind",
                )
                .to_compile_error()
                .into();
            }
        };

        let invoke_call = if let Some(ref in_ty) = h.input_ty {
            quote! {
                let decoded: #in_ty = ::cairnflow::codec::decode_input(&input)?;
                let ctx = #ctx_ctor;
                let out = svc.#fn_ident(ctx, decoded).await?;
                ::cairnflow::codec::encode_json(&out)
            }
        } else {
            quote! {
                let ctx = #ctx_ctor;
                let out = svc.#fn_ident(ctx).await?;
                ::cairnflow::codec::encode_json(&out)
            }
        };

        handler_defs.push(quote! {
            ::cairnflow::service::HandlerDef {
                name: #wire_name.to_string(),
                kind: #handler_kind_tokens,
                options: ::cairnflow::service::HandlerOptions::default(),
                body: ::std::sync::Arc::new({
                    let svc = ::std::sync::Arc::clone(&svc);
                    move |turn: ::cairnflow::core::TurnHandle, input: ::cairnflow::bytes::Bytes| {
                        let svc = ::std::sync::Arc::clone(&svc);
                        ::std::boxed::Box::pin(async move {
                            #invoke_call
                        })
                    }
                }),
            }
        });

        let send_ident = format_ident!("send_{}", fn_ident);
        let with_ident = format_ident!("{}_with", fn_ident);
        let decode_fn = quote! {
            |res| match res {
                ::cairnflow::core::JournalResult::Value(b) => ::cairnflow::codec::decode_json(&b),
                ::cairnflow::core::JournalResult::Void => ::cairnflow::codec::decode_json(b"null"),
                ::cairnflow::core::JournalResult::Failure { code, message } => {
                    Err(::cairnflow::TerminalError::with_code(code, message).into())
                }
                ::cairnflow::core::JournalResult::StateKeys(keys) => {
                    let b = ::cairnflow::codec::encode_json(&keys)?;
                    ::cairnflow::codec::decode_json(&b)
                }
            }
        };

        if let Some(ref in_ty) = h.input_ty {
            client_methods.push(quote! {
                pub fn #fn_ident(
                    &self,
                    input: &#in_ty,
                ) -> ::cairnflow::HandlerResult<::cairnflow::future::CairnFuture<#output_ty>> {
                    self.#with_ident(input, ::cairnflow::context::CallOptions::default())
                }

                pub fn #with_ident(
                    &self,
                    input: &#in_ty,
                    opts: ::cairnflow::context::CallOptions,
                ) -> ::cairnflow::HandlerResult<::cairnflow::future::CairnFuture<#output_ty>> {
                    let bytes = ::cairnflow::codec::encode_json(input)?;
                    let spec = ::cairnflow::core::CallSpec {
                        service: #service_name.to_string(),
                        handler: #wire_name.to_string(),
                        key: self.key.clone(),
                        input: bytes,
                        idempotency_key: opts.idempotency_key,
                        scope: opts.scope,
                        limit_key: opts.limit_key,
                        spread: opts.spread,
                        tags: opts.tags,
                        name: opts.name.unwrap_or_default(),
                    };
                    let ticket = self.turn.call(spec)?;
                    Ok(::cairnflow::future::CairnFuture::new(
                        self.turn.clone(),
                        ticket,
                        true,
                        #decode_fn,
                    ))
                }

                pub fn #send_ident(
                    &self,
                    input: &#in_ty,
                    delay: ::std::time::Duration,
                ) -> ::cairnflow::HandlerResult<()> {
                    let bytes = ::cairnflow::codec::encode_json(input)?;
                    let spec = ::cairnflow::core::CallSpec {
                        service: #service_name.to_string(),
                        handler: #wire_name.to_string(),
                        key: self.key.clone(),
                        input: bytes,
                        ..::cairnflow::core::CallSpec::default()
                    };
                    self.turn.send(spec, delay)
                }
            });
        } else {
            client_methods.push(quote! {
                pub fn #fn_ident(
                    &self,
                ) -> ::cairnflow::HandlerResult<::cairnflow::future::CairnFuture<#output_ty>> {
                    self.#with_ident(::cairnflow::context::CallOptions::default())
                }

                pub fn #with_ident(
                    &self,
                    opts: ::cairnflow::context::CallOptions,
                ) -> ::cairnflow::HandlerResult<::cairnflow::future::CairnFuture<#output_ty>> {
                    let spec = ::cairnflow::core::CallSpec {
                        service: #service_name.to_string(),
                        handler: #wire_name.to_string(),
                        key: self.key.clone(),
                        input: ::cairnflow::bytes::Bytes::from_static(b"null"),
                        idempotency_key: opts.idempotency_key,
                        scope: opts.scope,
                        limit_key: opts.limit_key,
                        spread: opts.spread,
                        tags: opts.tags,
                        name: opts.name.unwrap_or_default(),
                    };
                    let ticket = self.turn.call(spec)?;
                    Ok(::cairnflow::future::CairnFuture::new(
                        self.turn.clone(),
                        ticket,
                        true,
                        #decode_fn,
                    ))
                }

                pub fn #send_ident(
                    &self,
                    delay: ::std::time::Duration,
                ) -> ::cairnflow::HandlerResult<()> {
                    let spec = ::cairnflow::core::CallSpec {
                        service: #service_name.to_string(),
                        handler: #wire_name.to_string(),
                        key: self.key.clone(),
                        input: ::cairnflow::bytes::Bytes::from_static(b"null"),
                        ..::cairnflow::core::CallSpec::default()
                    };
                    self.turn.send(spec, delay)
                }
            });
        }
    }

    let self_ty = &impl_block.self_ty;
    let client_ident = format_ident!("{}Client", self_ident);

    // Preserve any generics and where-clause from the `impl` block, adding `Self: Send + Sync + 'static`.
    let mut bind_generics = impl_block.generics.clone();
    let where_clause = bind_generics.make_where_clause();
    where_clause
        .predicates
        .push(syn::parse_quote!(#self_ty: ::std::marker::Send + ::std::marker::Sync + 'static));
    let (impl_generics, _, bind_where) = bind_generics.split_for_impl();

    let client_trait_impl = match kind {
        MacroServiceKind::Service => quote! {
            impl ::cairnflow::context::FromServiceContext for #client_ident {
                fn from_service_turn(turn: ::cairnflow::core::TurnHandle) -> Self {
                    Self {
                        turn,
                        key: ::std::string::String::new(),
                    }
                }
            }
        },
        MacroServiceKind::Object | MacroServiceKind::Workflow => quote! {
            impl ::cairnflow::context::FromObjectContext for #client_ident {
                fn from_object_turn(
                    turn: ::cairnflow::core::TurnHandle,
                    key: ::std::string::String,
                ) -> Self {
                    Self { turn, key }
                }
            }
        },
    };

    let expanded = quote! {
        #impl_block

        impl #impl_generics ::cairnflow::service::BindableService for #self_ty #bind_where {
            fn into_service_def(self) -> ::cairnflow::service::ServiceDef {
                let svc = ::std::sync::Arc::new(self);
                ::cairnflow::service::ServiceDef {
                    name: #service_name.to_string(),
                    kind: #service_kind_tokens,
                    options: ::cairnflow::service::HandlerOptions::default(),
                    handlers: vec![
                        #(#handler_defs),*
                    ],
                }
            }
        }

        /// Typed in-handler durable client generated for this service.
        #[derive(Clone)]
        pub struct #client_ident {
            turn: ::cairnflow::core::TurnHandle,
            key: ::std::string::String,
        }

        #client_trait_impl

        impl #client_ident {
            #(#client_methods)*
        }
    };

    expanded.into()
}

fn parse_name_attr(attr: TokenStream) -> syn::Result<Option<String>> {
    if attr.is_empty() {
        return Ok(None);
    }
    let meta: syn::MetaNameValue = syn::parse(attr)?;
    if !meta.path.is_ident("name") {
        return Err(syn::Error::new_spanned(
            meta.path,
            "expected `name = \"...\"`",
        ));
    }
    if let syn::Expr::Lit(syn::ExprLit {
        lit: syn::Lit::Str(s),
        ..
    }) = meta.value
    {
        Ok(Some(s.value()))
    } else {
        Err(syn::Error::new_spanned(
            meta.value,
            "expected string literal for `name`",
        ))
    }
}

fn extract_type_ident(ty: &Type) -> syn::Result<Ident> {
    if let Type::Path(tp) = ty {
        if let Some(seg) = tp.path.segments.last() {
            return Ok(seg.ident.clone());
        }
    }
    Err(syn::Error::new_spanned(
        ty,
        "expected a concrete struct type in `impl` block",
    ))
}

fn extract_handler_meta(
    service_kind: MacroServiceKind,
    method: &mut ImplItemFn,
) -> syn::Result<Option<HandlerMeta>> {
    let mut matches: Vec<(usize, MethodAttrKind, Option<String>)> = Vec::new();
    for (i, attr) in method.attrs.iter().enumerate() {
        let kind = if attr.path().is_ident("handler") {
            MethodAttrKind::Handler
        } else if attr.path().is_ident("shared") {
            MethodAttrKind::Shared
        } else if attr.path().is_ident("main") {
            MethodAttrKind::Main
        } else {
            continue;
        };
        let custom_name = parse_method_name(attr)?;
        matches.push((i, kind, custom_name));
    }

    if matches.is_empty() {
        return Ok(None);
    }
    if matches.len() > 1 {
        return Err(syn::Error::new_spanned(
            &method.sig.ident,
            "method may have at most one of #[handler], #[shared], or #[main]",
        ));
    }

    let (attr_idx, kind, custom_name) = matches.pop().unwrap();
    method.attrs.remove(attr_idx);

    if service_kind == MacroServiceKind::Service && kind != MethodAttrKind::Handler {
        return Err(syn::Error::new_spanned(
            &method.sig.ident,
            "plain #[service] only supports #[handler] methods",
        ));
    }
    if service_kind == MacroServiceKind::Object && kind == MethodAttrKind::Main {
        return Err(syn::Error::new_spanned(
            &method.sig.ident,
            "#[object] does not support #[main]; use #[handler] or #[shared]",
        ));
    }
    if method.sig.asyncness.is_none() {
        return Err(syn::Error::new_spanned(
            &method.sig.ident,
            "Cairnflow handler methods must be `async fn`",
        ));
    }

    let mut args = method.sig.inputs.iter();
    match args.next() {
        Some(FnArg::Receiver(r)) if r.reference.is_some() && r.mutability.is_none() => {}
        _ => {
            return Err(syn::Error::new_spanned(
                &method.sig,
                "Cairnflow handler methods must take immutable `&self` as first argument",
            ))
        }
    }
    if args.next().is_none() {
        return Err(syn::Error::new_spanned(
            &method.sig,
            "Cairnflow handler methods must take a context parameter as second argument",
        ));
    }
    let input_ty = match args.next() {
        Some(FnArg::Typed(pt)) => Some((*pt.ty).clone()),
        Some(FnArg::Receiver(_)) => unreachable!(),
        None => None,
    };
    if args.next().is_some() {
        return Err(syn::Error::new_spanned(
            &method.sig,
            "Cairnflow handler methods take at most one input argument after the context",
        ));
    }

    let output_ty = extract_handler_result_ok_type(&method.sig.output)?;
    let wire_name = custom_name.unwrap_or_else(|| method.sig.ident.to_string());

    Ok(Some(HandlerMeta {
        fn_ident: method.sig.ident.clone(),
        wire_name,
        kind,
        input_ty,
        output_ty,
    }))
}

fn parse_method_name(attr: &Attribute) -> syn::Result<Option<String>> {
    match &attr.meta {
        syn::Meta::Path(_) => Ok(None),
        syn::Meta::List(list) => {
            let mut name: Option<String> = None;
            list.parse_nested_meta(|meta| {
                if meta.path.is_ident("name") {
                    let val = meta.value()?;
                    let lit: LitStr = val.parse()?;
                    name = Some(lit.value());
                    Ok(())
                } else {
                    Err(meta.error("supported attribute parameter: `name = \"...\"`"))
                }
            })?;
            Ok(name)
        }
        syn::Meta::NameValue(_) => Err(syn::Error::new_spanned(
            attr,
            "expected #[handler] or #[handler(name = \"...\")]",
        )),
    }
}

fn extract_handler_result_ok_type(ret: &ReturnType) -> syn::Result<Type> {
    let ReturnType::Type(_, ty) = ret else {
        return Err(syn::Error::new_spanned(
            ret,
            "Cairnflow handler methods must return `HandlerResult<T>` or `Result<T, HandlerError>`",
        ));
    };
    if let Type::Path(tp) = ty.as_ref() {
        if let Some(seg) = tp.path.segments.last() {
            let ident_name = seg.ident.to_string();
            if ident_name == "HandlerResult" || ident_name == "Result" {
                if let syn::PathArguments::AngleBracketed(ab) = &seg.arguments {
                    if let Some(syn::GenericArgument::Type(ok_ty)) = ab.args.first() {
                        return Ok(ok_ty.clone());
                    }
                }
            }
        }
    }
    Err(syn::Error::new_spanned(
        ty,
        "Cairnflow handler methods must return `HandlerResult<T>` or `Result<T, HandlerError>`",
    ))
}
