//! `#[scylla(transparent)]` support shared by all derive macros.

use darling::util::Flag;

/// Struct attributes of a derive macro that supports `#[scylla(transparent)]`.
pub(crate) trait TransparentStructAttrs {
    fn transparent(&self) -> Flag;

    /// The attributes that can't be used together with `transparent`,
    /// and whether each of them was given.
    fn incompatible_attrs(&self) -> impl IntoIterator<Item = (&'static str, bool)>;
}

/// The only field of a `#[scylla(transparent)]` struct, to which the derived
/// impl delegates.
pub(crate) struct TransparentField {
    member: syn::Member,
    field: syn::Field,
}

impl TransparentField {
    /// Returns `None` if the struct isn't `#[scylla(transparent)]`.
    pub(crate) fn new(
        input: &syn::DeriveInput,
        attrs: &impl TransparentStructAttrs,
    ) -> Result<Option<Self>, syn::Error> {
        let transparent = attrs.transparent();
        if !transparent.is_present() {
            return Ok(None);
        }

        let (member, field) = only_field(input)?;

        let attr_errors = attrs
            .incompatible_attrs()
            .into_iter()
            .filter(|&(_, given)| given)
            .map(|(name, _)| {
                syn::Error::new(
                    transparent.span(),
                    format!("`transparent` can't be used together with `{name}`"),
                )
            });
        let field_attr_errors = field
            .attrs
            .iter()
            .filter(|attr| attr.path().is_ident("scylla"))
            .map(|attr| {
                syn::Error::new_spanned(
                    attr,
                    "field attributes can't be used together with `transparent`",
                )
            });
        if let Some(error) = attr_errors
            .chain(field_attr_errors)
            .reduce(|mut all, error| {
                all.combine(error);
                all
            })
        {
            return Err(error);
        }

        Ok(Some(Self {
            member,
            field: field.clone(),
        }))
    }

    /// The field name, or its index in a tuple struct.
    pub(crate) fn member(&self) -> &syn::Member {
        &self.member
    }

    pub(crate) fn ty(&self) -> &syn::Type {
        &self.field.ty
    }
}

fn only_field(input: &syn::DeriveInput) -> Result<(syn::Member, &syn::Field), syn::Error> {
    let data = match &input.data {
        syn::Data::Struct(data) => data,
        syn::Data::Enum(data) => {
            return Err(syn::Error::new_spanned(
                data.enum_token,
                "`transparent` can only be used on structs",
            ));
        }
        syn::Data::Union(data) => {
            return Err(syn::Error::new_spanned(
                data.union_token,
                "`transparent` can only be used on structs",
            ));
        }
    };

    let mut fields = data.fields.members().zip(&data.fields);
    match (fields.next(), fields.next()) {
        (Some(field), None) => Ok(field),
        _ => Err(syn::Error::new_spanned(
            data.struct_token,
            "`transparent` requires a struct with exactly one field",
        )),
    }
}
