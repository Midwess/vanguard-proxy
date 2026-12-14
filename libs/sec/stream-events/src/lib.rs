use proc_macro::TokenStream;
use proc_macro_crate::{FoundCrate, crate_name};
use proc_macro2::{Ident, Span};
use quote::quote;
use syn::{ItemFn, parse_macro_input, parse_quote};

#[proc_macro_attribute]
pub fn stream_events(args: TokenStream, input: TokenStream) -> TokenStream {
    let mut function = parse_macro_input!(input as ItemFn);
    if !args.is_empty() || function.sig.asyncness.is_none() || function.sig.receiver().is_some() {
        return syn::Error::new_spanned(
            &function.sig,
            "#[stream_events] takes no arguments and requires an async handler without a receiver",
        )
        .into_compile_error()
        .into();
    }

    let sec = match crate_name("sec") {
        Ok(FoundCrate::Itself) => Ident::new("sec", Span::call_site()),
        Ok(FoundCrate::Name(name)) => Ident::new(&name, Span::call_site()),
        Err(error) => {
            return syn::Error::new_spanned(&function.sig, error)
                .into_compile_error()
                .into();
        }
    };
    let emitter = Ident::new("__sec_stream_emitter", Span::mixed_site());
    function
        .sig
        .inputs
        .push(parse_quote!(#emitter: ::#sec::__private::StreamEmitter<'_>));
    function.block.stmts.insert(
        0,
        parse_quote! {
            macro_rules! yield_event {
                ($event:expr $(,)?) => { #emitter.emit($event).await };
            }
        },
    );
    quote!(#function).into()
}
