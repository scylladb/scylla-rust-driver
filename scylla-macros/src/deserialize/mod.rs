use darling::{FromAttributes, FromField};
use proc_macro2::Span;
use syn::parse_quote;

use crate::transparent::{TransparentField, TransparentStructAttrs};

pub(crate) mod row;
pub(crate) mod value;

/// Common attributes that all deserialize impls should understand.
trait DeserializeCommonStructAttrs {
    /// The path to either `scylla` or `scylla_cql` crate.
    fn crate_path(&self) -> Option<&syn::Path>;

    /// The path to `macro_internal` module,
    /// which contains exports used by macros.
    fn macro_internal_path(&self) -> syn::Path {
        match self.crate_path() {
            Some(path) => parse_quote!(#path::_macro_internal),
            None => parse_quote!(scylla::_macro_internal),
        }
    }
}

/// Provides access to attributes that are common to DeserializeValue
/// and DeserializeRow traits.
trait DeserializeCommonFieldAttrs {
    /// Does this field need to implement relevant deserialization trait?
    /// Generally only false for skipped fields.
    fn needs_deserialization_impl(&self) -> bool;

    /// Does the type of this field need Default to be implemented?
    fn needs_default(&self) -> bool;

    /// The type of the field, i.e. what this field deserializes to.
    fn deserialize_target(&self) -> &syn::Type;

    /// Generates `Default::default()` for the field's type.
    fn default_value(&self) -> syn::Expr {
        // The type is named, because the new trait solver can choose between
        // bounds like `W<'a, T>: Default` and `W<'b, T>: Default` only then.
        let typ = self.deserialize_target();
        parse_quote!(<#typ as ::std::default::Default>::default())
    }
}

/// A structure helpful in implementing DeserializeValue and DeserializeRow.
///
/// It implements some common logic for both traits:
/// - Generates a unique lifetime that binds all other lifetimes in both structs,
/// - Adds appropriate trait bounds (DeserializeValue + Default)
struct StructDescForDeserialize<Attrs, Field> {
    name: syn::Ident,
    attrs: Attrs,
    fields: Vec<Field>,
    // Set for a transparent struct, whose `fields` are empty.
    transparent: Option<TransparentField>,
    constraint_trait: syn::Path,
    constraint_lifetimes: (syn::Lifetime, syn::Lifetime),

    generics: syn::Generics,
}

impl<Attrs, Field> StructDescForDeserialize<Attrs, Field>
where
    Attrs: FromAttributes + DeserializeCommonStructAttrs + TransparentStructAttrs,
    Field: FromField + DeserializeCommonFieldAttrs,
{
    fn new(
        input: &syn::DeriveInput,
        trait_name: &str,
        constraint_trait: syn::Path,
    ) -> Result<Self, syn::Error> {
        let attrs = Attrs::from_attributes(&input.attrs)?;

        let macro_internal = attrs.macro_internal_path();
        let constraint_trait = parse_quote!(#macro_internal::#constraint_trait);

        let transparent = TransparentField::new(input, &attrs)?;
        let fields = match &transparent {
            // The field's bound is added by `generate_impl`.
            Some(_) => Vec::new(),
            // TODO: support structs with unnamed fields.
            // A few things to consider:
            // - such support would necessarily require `enforce_order` and `skip_name_checks` attributes to be passed,
            // - either:
            //      - the inner code would have to represent unnamed fields differently and handle the errors differently,
            //      - or we could use `.0, .1` or `0`, `1` as names for consecutive fields, making representation and error handling uniform.
            None => crate::parser::parse_named_fields(input, trait_name)?
                .named
                .iter()
                .map(Field::from_field)
                .collect::<Result<_, _>>()?,
        };

        let constraint_lifetimes = generate_pair_of_unique_lifetimes_for_impl(&input.generics);

        Ok(Self {
            name: input.ident.clone(),
            attrs,
            fields,
            transparent,
            constraint_trait,
            constraint_lifetimes,
            generics: input.generics.clone(),
        })
    }

    fn struct_attrs(&self) -> &Attrs {
        &self.attrs
    }

    fn constraint_lifetimes(&self) -> &(syn::Lifetime, syn::Lifetime) {
        &self.constraint_lifetimes
    }

    fn fields(&self) -> &[Field] {
        &self.fields
    }

    fn generate_impl(
        &self,
        trait_: syn::Path,
        items: impl IntoIterator<Item = syn::ImplItem>,
    ) -> syn::ItemImpl {
        let (frame_lifetime, metadata_lifetime) = self.constraint_lifetimes();
        let mut generics = self.generics.clone();
        generics.params.insert(0, parse_quote!(#frame_lifetime));
        generics.params.insert(1, parse_quote!(#metadata_lifetime));
        // `split_for_impl` drops parameter defaults, which impls must not have.
        let (impl_generics, _, _) = generics.split_for_impl();
        let (_, ty_generics, _) = self.generics.split_for_impl();

        let macro_internal = self.attrs.macro_internal_path();
        let struct_name = &self.name;
        let trait_: syn::Path = parse_quote!(#macro_internal::#trait_);
        // The field of a transparent struct is deserialized with the implemented
        // trait. Its impl may require the trait's lifetimes to be the struct's
        // ones, e.g. `ColumnIterator<'f, 'm>` only implements
        // `DeserializeRow<'f, 'm>`, so in a generic struct the field is always
        // bounded. `field_bounds` skips fields without type parameters, because
        // their bounds can be ambiguous with each other, which can't happen with
        // a single field. Without generic parameters, the bound is left out, so
        // that a field type without the impl is reported at the derive, not at
        // its first use.
        let transparent_bound = self
            .transparent
            .as_ref()
            .filter(|_| !self.generics.params.is_empty())
            .map(|field| {
                let field_type = field.ty();
                parse_quote!(#field_type: #trait_<#frame_lifetime, #metadata_lifetime>)
            });
        let predicates = generate_constraints_for_impl(
            &self.generics,
            &self.fields,
            self.constraint_trait.clone(),
            frame_lifetime,
            metadata_lifetime,
        )
        .chain(generate_default_constraints(&self.generics, &self.fields))
        .chain(transparent_bound);
        let items = items.into_iter();

        parse_quote! {
            #[automatically_derived]
            impl #impl_generics
                #trait_<#frame_lifetime, #metadata_lifetime> for #struct_name #ty_generics
            where #(#predicates),*
            {
                #(#items)*
            }
        }
    }
}

/// Generates T: Default constraints for those fields that need it.
fn generate_default_constraints<'a, Field: DeserializeCommonFieldAttrs>(
    generics: &'a syn::Generics,
    fields: &'a [Field],
) -> impl Iterator<Item = syn::WherePredicate> + use<'a, Field> {
    crate::generics::field_bounds(
        generics,
        fields
            .iter()
            .filter(|f| f.needs_default())
            .map(|f| f.deserialize_target()),
        parse_quote!(::std::default::Default),
    )
}

/// Helps introduce constraints to an `impl` definition that constrains
/// other lifetimes and types.
///
/// The original use case is DeserializeValue and DeserializeRow. Both of those traits
/// are parametrized with two lifetimes. If T: DeserializeValue<'frame, 'metadata> then
/// this means that you can deserialize T as some CQL value from a frame that has
/// lifetime 'frame, using metadata that has lifetime 'metadata, similarly for
/// DeserializeRow. In impls for those traits, two additional lifetimes must be
/// introduced, and the frame lifetime must be properly constrained.
///
/// The other use case is generics: if struct has type parameter T, then without any
/// additional constraints Rust won't be able to verify the impl.
fn generate_constraints_for_impl<'a, Field: DeserializeCommonFieldAttrs>(
    generics: &'a syn::Generics,
    fields: &'a [Field],
    trait_full_name: syn::Path,
    frame_lifetime: &'a syn::Lifetime,
    metadata_lifetime: &'a syn::Lifetime,
) -> impl Iterator<Item = syn::WherePredicate> + use<'a, Field> {
    // Constrain the new lifetime with the existing lifetime parameters
    //     'frame_lifetime: 'a + 'b + 'c ...
    let mut lifetimes = generics.lifetimes().map(|l| &l.lifetime).peekable();
    let lifetime_constraints = std::iter::from_fn(move || {
        let lifetimes = lifetimes.by_ref();
        lifetimes
            .peek()
            .is_some()
            .then::<syn::WherePredicate, _>(|| parse_quote!(#frame_lifetime: #(#lifetimes)+*))
    });

    // Constrain the fields that need it like this:
    //     FieldType: DeserializeValue<'frame_lifetime, 'metadata_lifetime>,
    let type_constraints = crate::generics::field_bounds(
        generics,
        fields
            .iter()
            .filter(|f| f.needs_deserialization_impl())
            .map(|f| f.deserialize_target()),
        parse_quote!(#trait_full_name<#frame_lifetime, #metadata_lifetime>),
    );

    // The struct may already have some `where` constraints
    // on its definition. We should copy them to the impl.
    let original_constraints = generics
        .where_clause
        .clone()
        .map(|clause| clause.predicates)
        .unwrap_or_default()
        .into_iter();

    lifetime_constraints
        .chain(type_constraints)
        .chain(original_constraints)
}

/// Generates a pair of new lifetime parameters, with a different name to any of the
/// existing generic lifetimes.
fn generate_pair_of_unique_lifetimes_for_impl(
    generics: &syn::Generics,
) -> (syn::Lifetime, syn::Lifetime) {
    let mut constraint_lifetime_name = "'lifetime".to_string();
    fn lifetime_occupied(generics: &syn::Generics, lifetime_name: &str) -> bool {
        generics
            .lifetimes()
            .any(|l| l.lifetime.to_string() == lifetime_name)
    }

    while lifetime_occupied(generics, &constraint_lifetime_name) {
        // Extend the lifetime name with another underscore.
        constraint_lifetime_name += "_";
    }

    let lifetime1 = syn::Lifetime::new(&constraint_lifetime_name, Span::call_site());
    constraint_lifetime_name += "_";

    while lifetime_occupied(generics, &constraint_lifetime_name) {
        // Extend the lifetime name with another underscore.
        constraint_lifetime_name += "_";
    }
    let lifetime2 = syn::Lifetime::new(&constraint_lifetime_name, Span::call_site());

    (lifetime1, lifetime2)
}
