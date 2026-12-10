// Copyright 2025 TiDB Cloud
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

use proc_macro::TokenStream;
use quote::{quote, quote_spanned};
use syn::ext::IdentExt;
use syn::{spanned::Spanned, Data, DeriveInput, Field, Fields, LitStr};

pub fn serde_bend_derive(tokens_input: TokenStream) -> TokenStream {
    let item = syn::parse_macro_input!(tokens_input as DeriveInput);
    match expand(&item) {
        Ok(tokens) => tokens,
        Err(err) => err.into_compile_error().into(),
    }
}

fn expand(item: &DeriveInput) -> syn::Result<TokenStream> {
    let struct_name = &item.ident;
    let Data::Struct(data) = &item.data else {
        return Err(syn::Error::new(
            struct_name.span(),
            "serde_bend requires a struct",
        ));
    };
    let Fields::Named(fields) = &data.fields else {
        return Err(syn::Error::new(
            struct_name.span(),
            "serde_bend requires named fields",
        ));
    };
    let read_only = parse_read_only(item)?;
    let fields = fields
        .named
        .iter()
        .map(|field| Ok((field, FieldOptions::parse(field)?)))
        .collect::<syn::Result<Vec<_>>>()?;
    let (impl_generics, ty_generics, where_clause) = item.generics.split_for_impl();

    // Result columns are matched by position: the k-th column is read into the
    // k-th field that is not `skip_deserializing`. `?fields` lists the same
    // fields in the same order, so `SELECT ?fields` always lines up.
    let mut read_index = 0usize;
    let from_row_fields = fields.iter().map(|(field, options)| {
        let field_name = &field.ident;
        if options.skip_deserializing {
            quote_spanned! {field.span() => #field_name: ::core::default::Default::default(), }
        } else {
            let index = read_index;
            read_index += 1;
            let column_name = &options.column_name;
            let field_type = &field.ty;
            quote_spanned! {field.span() =>
                #field_name: ::lake_driver::_macro_internal::decode_orm_field::<#field_type>(
                    &schema, &mut values, #index, #column_name,
                )?,
            }
        }
    });
    // Struct literal fields are evaluated in source order, which keeps the
    // shared column iterator aligned with the field positions above.
    let from_row_fields = from_row_fields.collect::<Vec<_>>();
    let query_field_names = fields
        .iter()
        .filter(|(_, options)| !options.skip_deserializing)
        .map(|(_, options)| &options.column_name);
    let read_values = if read_index > 0 {
        quote! {
            let schema = row.schema();
            let mut values = row.into_iter();
        }
    } else {
        quote! { let _ = row; }
    };

    let write_impls = if read_only {
        quote! {}
    } else {
        let write_fields = fields
            .iter()
            .filter(|(_, options)| !options.skip_serializing);
        let insert_field_names = write_fields
            .clone()
            .map(|(_, options)| &options.column_name);
        let to_values_fields = write_fields.map(|(field, _)| {
            let field_name = &field.ident;
            quote_spanned! {field.span() => (&self.#field_name).into() }
        });
        quote! {
            impl #impl_generics #struct_name #ty_generics #where_clause {
                pub fn field_names() -> ::std::vec::Vec<&'static str> {
                    <Self as ::lake_driver::RowORM>::field_names()
                }

                pub fn insert_field_names() -> ::std::vec::Vec<&'static str> {
                    <Self as ::lake_driver::RowORM>::insert_field_names()
                }

                pub fn to_values(&self) -> ::std::vec::Vec<::lake_driver::Value> {
                    <Self as ::lake_driver::RowORM>::to_values(self)
                }
            }

            impl #impl_generics ::lake_driver::RowORM for #struct_name #ty_generics #where_clause {
                fn insert_field_names() -> ::std::vec::Vec<&'static str> {
                    ::std::vec![#(#insert_field_names),*]
                }

                fn to_values(&self) -> ::std::vec::Vec<::lake_driver::Value> {
                    ::std::vec![#(#to_values_fields),*]
                }
            }
        }
    };

    Ok(quote! {
        impl #impl_generics ::core::convert::TryFrom<::lake_driver::Row>
            for #struct_name #ty_generics #where_clause
        {
            type Error = ::lake_driver::Error;

            fn try_from(row: ::lake_driver::Row) -> ::lake_driver::Result<Self> {
                #read_values
                Ok(Self { #(#from_row_fields)* })
            }
        }

        impl #impl_generics #struct_name #ty_generics #where_clause {
            pub fn query_field_names() -> ::std::vec::Vec<&'static str> {
                <Self as ::lake_driver::FromRowORM>::query_field_names()
            }
        }

        impl #impl_generics ::lake_driver::FromRowORM for #struct_name #ty_generics #where_clause {
            fn query_field_names() -> ::std::vec::Vec<&'static str> {
                ::std::vec![#(#query_field_names),*]
            }

            fn decode_row(row: ::lake_driver::Row) -> ::lake_driver::Result<Self> {
                <Self as ::core::convert::TryFrom<::lake_driver::Row>>::try_from(row)
            }
        }

        #write_impls
    }
    .into())
}

fn parse_read_only(item: &DeriveInput) -> syn::Result<bool> {
    let mut read_only = false;
    for attr in item
        .attrs
        .iter()
        .filter(|attr| attr.path().is_ident("serde_bend"))
    {
        attr.parse_nested_meta(|meta| {
            if !meta.path.is_ident("read_only") {
                return Err(meta.error("expected `read_only` on a struct"));
            }
            if read_only {
                return Err(meta.error("duplicate `read_only`"));
            }
            read_only = true;
            Ok(())
        })?;
    }
    Ok(read_only)
}

struct FieldOptions {
    column_name: LitStr,
    skip_serializing: bool,
    skip_deserializing: bool,
}

impl FieldOptions {
    fn parse(field: &Field) -> syn::Result<Self> {
        let mut rename = None;
        let mut skip_serializing = false;
        let mut skip_deserializing = false;
        for attr in field
            .attrs
            .iter()
            .filter(|attr| attr.path().is_ident("serde_bend"))
        {
            attr.parse_nested_meta(|meta| {
                let flag = if meta.path.is_ident("rename") {
                    if rename.is_some() {
                        return Err(meta.error("duplicate `rename`"));
                    }
                    let name: LitStr = meta.value()?.parse()?;
                    if name.value().is_empty() {
                        return Err(syn::Error::new(name.span(), "column name cannot be empty"));
                    }
                    rename = Some(name);
                    return Ok(());
                } else if meta.path.is_ident("skip_serializing") {
                    &mut skip_serializing
                } else if meta.path.is_ident("skip_deserializing") {
                    &mut skip_deserializing
                } else {
                    return Err(meta.error(
                        "expected `rename`, `skip_serializing` or `skip_deserializing` on a field",
                    ));
                };
                if *flag {
                    return Err(meta.error("duplicate serde_bend attribute"));
                }
                *flag = true;
                Ok(())
            })?;
        }

        let ident = field.ident.as_ref().expect("named field");
        Ok(Self {
            column_name: rename
                .unwrap_or_else(|| LitStr::new(&ident.unraw().to_string(), ident.span())),
            skip_serializing,
            skip_deserializing,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use syn::parse_quote;

    #[test]
    fn parses_field_options_without_matching_rename_contents() {
        let field: Field = parse_quote! {
            #[serde_bend(rename = r"skip_serializing_flag", skip_deserializing)]
            value: String
        };
        let options = FieldOptions::parse(&field).unwrap();
        assert_eq!(options.column_name.value(), "skip_serializing_flag");
        assert!(options.skip_deserializing);
        assert!(!options.skip_serializing);
    }

    #[test]
    fn rejects_invalid_attributes() {
        let input: DeriveInput = parse_quote! { #[serde_bend(unknown)] struct Row {} };
        assert!(parse_read_only(&input).is_err());
        let input: DeriveInput = parse_quote! { #[serde_bend(read_only = false)] struct Row {} };
        assert!(parse_read_only(&input).is_err());
        let field: Field = parse_quote! { #[serde_bend(unknown)] value: String };
        assert!(FieldOptions::parse(&field).is_err());
        let field: Field = parse_quote! { #[serde_bend(rename = unknown)] value: String };
        assert!(FieldOptions::parse(&field).is_err());
        let field: Field = parse_quote! { #[serde_bend(rename = "a", rename = "b")] value: String };
        assert!(FieldOptions::parse(&field).is_err());
    }
}
